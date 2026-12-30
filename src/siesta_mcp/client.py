"""Client of the Siesta REST API.

Siesta runs most requests as tasks. The client submits them with ``Prefer: respond-async``, which
answers ``202`` at once with the task pid, then follows the task through ``/tasks/logs`` (which
returns its state and its new log lines in one call) and fetches the result from
``/tasks/retrieve``, with its actual status code and media type. See "The API contract" in the
Siesta README.
"""
import json
import logging
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Mapping

import anyio
import httpx

from siesta_mcp import __version__

logger = logging.getLogger(__name__)

# The major version of the REST API contract this server is written against. A Siesta whose
# contract has another major version is refused, as the contract asks of its clients.
SUPPORTED_API_MAJOR = 1

ACTIVE_STATES = ("queued", "running")

ProgressCallback = Callable[[float, str | None], Awaitable[None]]


class SiestaError(Exception):
    """A failed request, with a message meant for the agent: what went wrong and what to do."""

    def __init__(self, message: str, *, status: int | None = None, pid: str | None = None):
        super().__init__(message)
        self.status = status
        self.pid = pid


@dataclass
class TaskOutcome:
    """The stored response of a finished task."""
    pid: str
    status: int
    media_type: str
    content: bytes

    @property
    def is_json(self) -> bool:
        return self.media_type.split(";")[0].strip() == "application/json"

    def json(self) -> Any:
        return json.loads(self.content)


@dataclass
class TaskPending:
    """A task that was still queued or running when the client stopped waiting for it."""
    pid: str
    state: str
    last_message: str | None
    waited: float


class SiestaClient:
    """Asynchronous client of one Siesta API.

    Args:
        base_url: URL of the API, e.g. ``http://localhost:8000``.
        timeout: Timeout of a single HTTP request, in seconds.
        poll_seconds: Interval between two checks of a running task.
        transport: An httpx transport, for tests (e.g. ``httpx.ASGITransport``).
    """

    def __init__(self, base_url: str, *, timeout: float = 60.0, poll_seconds: float = 1.0,
                 transport: httpx.AsyncBaseTransport | None = None, admin_token: str | None = None):
        self.base_url = base_url.rstrip("/")
        self.poll_seconds = poll_seconds
        headers = {"User-Agent": f"siesta-mcp/{__version__}"}
        if admin_token:
            headers["X-Siesta-Admin-Token"] = admin_token
        self._http = httpx.AsyncClient(base_url=self.base_url, timeout=timeout, transport=transport, headers=headers)
        self._api_version: str | None = None

    async def aclose(self) -> None:
        await self._http.aclose()

    # ------------------------------------------------------------------
    # Requests
    # ------------------------------------------------------------------

    async def api_version(self) -> str:
        """Return the version of the REST API contract, checking that this client supports it.

        Raises:
            SiestaError: If Siesta cannot be reached or its contract has another major version.
        """
        if self._api_version is None:
            body = _json(await self._send("GET", "/health"))
            version = str(body.get("api_version", ""))
            major = version.split(".")[0]
            if not major.isdigit() or int(major) != SUPPORTED_API_MAJOR:
                raise SiestaError(
                    f"Siesta at {self.base_url} speaks API version {version or 'unknown'}, but this MCP server "
                    f"supports {SUPPORTED_API_MAJOR}.x. Upgrade siesta-mcp (or Siesta) so that they match.")
            self._api_version = version
        return self._api_version

    async def call(self, method: str, path: str, *, params: Mapping[str, Any] | None = None,
                   json_body: Any = None) -> Any:
        """Send a request to an endpoint that is not run as a task, and return its JSON body.

        Raises:
            SiestaError: If the request fails.
        """
        await self.api_version()
        response = await self._send(method, path, params=params, json=json_body)
        if response.status_code >= 400:
            raise SiestaError(_failure_message(response), status=response.status_code)
        return _json(response)

    async def fetch(self, path: str, *, params: Mapping[str, Any] | None = None, pid: str = "") -> TaskOutcome:
        """GET an endpoint that may answer with a file, and return the response as it is.

        Raises:
            SiestaError: If the request fails.
        """
        await self.api_version()
        response = await self._send("GET", path, params=params)
        if response.status_code >= 400:
            raise SiestaError(_failure_message(response), status=response.status_code)
        return TaskOutcome(pid=pid, status=response.status_code, content=response.content,
                           media_type=response.headers.get("content-type", "application/octet-stream"))

    async def submit(self, method: str, path: str, *, params: Mapping[str, Any] | None = None,
                     json_body: Any = None, files: Any = None, data: Mapping[str, Any] | None = None) -> str:
        """Submit a request to an endpoint that is run as a task, and return the task pid.

        Raises:
            SiestaError: If the request is rejected before a task starts (e.g. 422, invalid).
        """
        await self.api_version()
        response = await self._send(method, path, params=params, json=json_body, files=files, data=data,
                                    headers={"Prefer": "respond-async"})
        if response.status_code == 202:
            return _json(response)["pid"]
        if response.status_code >= 400:
            raise SiestaError(_failure_message(response), status=response.status_code)
        raise SiestaError(f"{method} {path} is not run as a task by this Siesta (HTTP {response.status_code}).")

    async def run(self, method: str, path: str, *, wait_seconds: float, on_progress: ProgressCallback | None = None,
                  **request: Any) -> TaskOutcome | TaskPending:
        """Submit a task and wait at most ``wait_seconds`` for its result.

        If the caller is cancelled while it waits (e.g. the MCP client cancels the tool call),
        the Siesta task is cancelled too.

        Returns:
            The outcome of the task, successful or not, or ``TaskPending`` if it still runs.
        """
        pid = await self.submit(method, path, **request)
        try:
            return await self.wait(pid, wait_seconds=wait_seconds, on_progress=on_progress)
        except anyio.get_cancelled_exc_class():
            with anyio.CancelScope(shield=True), anyio.move_on_after(10):
                await self.cancel(pid, quiet=True)
            raise

    async def wait(self, pid: str, *, wait_seconds: float, on_progress: ProgressCallback | None = None
                   ) -> TaskOutcome | TaskPending:
        """Follow a task until it finishes, or until ``wait_seconds`` have passed.

        Each new log line of the task is reported to ``on_progress``, with the elapsed seconds.
        """
        start = time.monotonic()
        since, state, last_message = 0, "queued", None
        while True:
            log = await self.task_logs(pid, since=since, limit=200)
            since, state = log["next"], log["state"]
            if log["lines"]:
                last_message = log["lines"][-1]["message"][:300]
            elapsed = time.monotonic() - start
            if on_progress is not None:
                await on_progress(elapsed, last_message)
            if state not in ACTIVE_STATES:
                outcome = await self.retrieve(pid)
                if outcome is not None:
                    return outcome
            if elapsed >= wait_seconds:
                return TaskPending(pid=pid, state=state, last_message=last_message, waited=elapsed)
            await anyio.sleep(min(self.poll_seconds, max(wait_seconds - elapsed, 0.05)))

    async def retrieve(self, pid: str) -> TaskOutcome | None:
        """Return the stored response of a task, or ``None`` while it is queued or running.

        Raises:
            SiestaError: If there is no such task, or it has no result (cancelled, interrupted, deleted).
        """
        response = await self._send("GET", "/tasks/retrieve", params={"pid": pid})
        if response.status_code == 202:
            return None
        if response.status_code in (404, 409, 410):
            raise SiestaError(_failure_message(response), status=response.status_code, pid=pid)
        return TaskOutcome(pid=pid, status=response.status_code,
                           media_type=response.headers.get("content-type", "application/octet-stream"),
                           content=response.content)

    async def task_logs(self, pid: str, *, since: int = 0, limit: int = 1000) -> dict[str, Any]:
        return await self.call("GET", "/tasks/logs", params={"pid": pid, "since": since, "limit": limit})

    async def cancel(self, pid: str, *, quiet: bool = False) -> dict[str, Any] | None:
        """Ask Siesta to cancel a task. With ``quiet``, failures are logged instead of raised."""
        try:
            return await self.call("POST", "/tasks/cancel", params={"pid": pid})
        except SiestaError:
            if not quiet:
                raise
            logger.warning("Could not cancel Siesta task %s", pid, exc_info=True)
            return None

    async def _send(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        try:
            return await self._http.request(method, path, **kwargs)
        except httpx.TimeoutException as e:
            raise SiestaError(f"Siesta at {self.base_url} did not answer {method} {path} in time ({e!r}). "
                              f"It may be overloaded; check siesta_status.") from e
        except httpx.TransportError as e:
            raise SiestaError(
                f"Cannot reach Siesta at {self.base_url} ({e.__class__.__name__}). Start it (e.g. `docker compose up -d "
                f"siesta-api`, or the all-in-one image) or point the MCP server at it with SIESTA_URL / --url.") from e


def failure_of(outcome: TaskOutcome) -> str | None:
    """Return the failure message of a task outcome, or ``None`` if the task succeeded.

    A failure is an HTTP status of 400 or higher, or a JSON body whose ``code`` is 400 or higher
    (the contract's ``ErrorResponse``).
    """
    body = None
    if outcome.is_json:
        try:
            body = outcome.json()
        except ValueError:
            body = None
    code = body.get("code") if isinstance(body, dict) else None
    if outcome.status < 400 and not (isinstance(code, int) and code >= 400):
        return None
    if isinstance(body, dict) and body.get("message"):
        message = str(body["message"])
        if body.get("details"):
            message += f" Details: {json.dumps(body['details'], default=str)[:2000]}"
        return message
    return outcome.content[:2000].decode("utf-8", "replace") or f"HTTP {outcome.status}"


def _json(response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError as e:
        raise SiestaError(f"Siesta answered {response.request.method} {response.request.url.path} with a body that "
                          f"is not JSON (HTTP {response.status_code}).") from e


def _failure_message(response: httpx.Response) -> str:
    """Turn an error response (``ErrorResponse`` or FastAPI's 422 body) into one line of text."""
    try:
        body = response.json()
    except ValueError:
        return f"HTTP {response.status_code}: {response.text[:500]}"
    if isinstance(body, dict) and isinstance(body.get("detail"), list):  # 422 from request validation.
        problems = []
        for item in body["detail"][:10]:
            location = ".".join(str(part) for part in item.get("loc", []) if part != "body")
            problems.append(f"{location or 'request'}: {item.get('msg')}")
        return "Invalid request: " + "; ".join(problems)
    if isinstance(body, dict):
        message = body.get("message") or body.get("detail") or json.dumps(body)[:500]
        if body.get("details"):
            message = f"{message} Details: {json.dumps(body['details'], default=str)[:2000]}"
        return str(message)
    return f"HTTP {response.status_code}: {json.dumps(body)[:500]}"
