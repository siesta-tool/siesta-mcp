"""A fake Siesta REST API that follows the task protocol of the real one (see the Siesta README,
"The API contract"): task endpoints answer ``Prefer: respond-async`` with 202 and a pid, and their
results are served by ``/tasks/logs``, ``/tasks/retrieve`` and ``/tasks/cancel``.

Handlers are registered per endpoint and return the stored response of the task.
"""
import itertools
import json
from dataclasses import dataclass, field
from typing import Any, Callable

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route


@dataclass
class Task:
    pid: str
    endpoint: str
    state: str = "running"
    status: int = 200
    media_type: str = "application/json"
    content: bytes = b""
    lines: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class Call:
    method: str
    path: str
    params: dict[str, str]
    json: Any
    form: dict[str, Any] | None
    headers: dict[str, str]


Handler = Callable[[Call], Any]


class FakeSiesta:
    def __init__(self, api_version: str = "1.2.0"):
        self.api_version = api_version
        self.tasks: dict[str, Task] = {}
        self.task_handlers: dict[tuple[str, str], Handler] = {}
        self.plain_handlers: dict[tuple[str, str], Handler] = {}
        self.held: set[str] = set()  # Paths whose tasks keep running until released.
        self.calls: list[Call] = []
        self.cancelled: list[str] = []
        self._pids = (f"pid-{i}" for i in itertools.count(1))
        self.app = Starlette(routes=[Route("/{path:path}", self._dispatch, methods=["GET", "POST", "PUT", "DELETE"])])

    # ------------------------------------------------------------------
    # Configuration by the tests
    # ------------------------------------------------------------------

    def task(self, method: str, path: str, handler: Handler | Any) -> None:
        """Register a task endpoint. A non-callable handler is returned as the result as it is."""
        self.task_handlers[(method, path)] = handler if callable(handler) else (lambda call, value=handler: value)

    def plain(self, method: str, path: str, handler: Handler | Any) -> None:
        self.plain_handlers[(method, path)] = handler if callable(handler) else (lambda call, value=handler: value)

    def release(self, pid: str) -> None:
        self.tasks[pid].state = "completed"

    def calls_to(self, path: str) -> list[Call]:
        return [call for call in self.calls if call.path == path]

    # ------------------------------------------------------------------
    # Requests
    # ------------------------------------------------------------------

    async def _dispatch(self, request: Request) -> Response:
        path = "/" + request.path_params["path"]
        body = await request.body()
        form = None
        content_type = request.headers.get("content-type", "")
        if content_type.startswith("multipart/form-data"):
            parsed = await request.form()
            form = {key: (value.filename, await value.read()) if hasattr(value, "filename") else value
                    for key, value in parsed.items()}
        call = Call(request.method, path, dict(request.query_params),
                    json.loads(body) if body and content_type.startswith("application/json") else None,
                    form, dict(request.headers))
        self.calls.append(call)

        if path == "/health":
            return JSONResponse({"status": "ok", "message": "Siesta API is healthy.", "api_version": self.api_version})
        if path.startswith("/tasks/"):
            return self._tasks(path, call)
        key = (request.method, path)
        if key in self.task_handlers:
            assert call.headers.get("prefer") == "respond-async", "task endpoints must be called asynchronously"
            pid = next(self._pids)
            task = Task(pid=pid, endpoint=f"{request.method} {path}")
            task.lines.append({"time": "2026-01-01T00:00:00Z", "level": "INFO", "logger": "fake",
                               "message": f"started {path}"})
            self._store(task, self.task_handlers[key](call))
            if path not in self.held:
                task.state = "failed" if task.status >= 400 or _error_code(task) else "completed"
            self.tasks[pid] = task
            return JSONResponse({"code": 202, "message": f"Task {pid} accepted.", "pid": pid}, status_code=202,
                                headers={"X-Siesta-PID": pid, "Location": f"/tasks/retrieve?pid={pid}"})
        if key in self.plain_handlers:
            result = self.plain_handlers[key](call)
            if isinstance(result, Response):
                return result
            return JSONResponse(result)
        return JSONResponse({"code": 404, "message": f"No endpoint {key}"}, status_code=404)

    def _tasks(self, path: str, call: Call) -> Response:
        if path == "/tasks/list":
            return JSONResponse({"code": 200, "total": len(self.tasks), "tasks": [
                {"pid": t.pid, "endpoint": t.endpoint, "state": t.state, "params": {}, "submitted_at": "",
                 "finished_at": None, "error": None} for t in reversed(self.tasks.values())]})
        task = self.tasks.get(call.params.get("pid", ""))
        if task is None:
            return JSONResponse({"code": 404, "message": f"There is no task {call.params.get('pid')}."}, status_code=404)
        if path == "/tasks/logs":
            since, limit = int(call.params.get("since", 0)), int(call.params.get("limit", 1000))
            lines = task.lines[since:since + limit]
            return JSONResponse({"code": 200, "pid": task.pid, "state": task.state, "lines": lines,
                                 "next": since + len(lines), "more": since + len(lines) < len(task.lines)})
        if path == "/tasks/retrieve":
            if task.state in ("queued", "running"):
                return JSONResponse({"code": 202, "message": "running", "pid": task.pid}, status_code=202)
            if task.state == "cancelled":
                return JSONResponse({"code": 409, "message": f"Task {task.pid} was cancelled."}, status_code=409)
            return Response(task.content, status_code=task.status, media_type=task.media_type)
        if path == "/tasks/cancel":
            if task.state not in ("queued", "running"):
                return JSONResponse({"code": 409, "message": f"Task {task.pid} is already {task.state}."},
                                    status_code=409)
            task.state = "cancelled"
            self.cancelled.append(task.pid)
            return JSONResponse({"code": 200, "message": f"Cancellation of task {task.pid} requested.",
                                 "pid": task.pid})
        return JSONResponse({"code": 404, "message": path}, status_code=404)

    @staticmethod
    def _store(task: Task, result: Any) -> None:
        if isinstance(result, Response):
            task.status, task.media_type, task.content = result.status_code, result.media_type, result.body
        else:
            task.content = json.dumps(result).encode()


def _error_code(task: Task) -> bool:
    if task.media_type != "application/json":
        return False
    body = json.loads(task.content)
    return isinstance(body, dict) and isinstance(body.get("code"), int) and body["code"] >= 400
