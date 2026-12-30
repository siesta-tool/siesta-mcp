"""Settings of the MCP server: command-line options, with environment variables as defaults."""
import os
from dataclasses import dataclass, field
from pathlib import Path

# Groups of tools that can be enabled separately (--toolsets). ``admin`` holds the destructive
# tools and is never enabled by default.
TOOLSETS = ("core", "ingest", "pipelines", "admin")
DEFAULT_TOOLSETS = ("core", "ingest", "pipelines")


@dataclass(frozen=True)
class Settings:
    """How the MCP server reaches Siesta and what it exposes.

    Attributes:
        url: Base URL of the Siesta REST API.
        namespace: Storage namespace used when a tool call names none.
        toolsets: The groups of tools to expose (see ``TOOLSETS``).
        read_only: Expose only the tools that change nothing in Siesta.
        wait_seconds: How long a tool waits for its Siesta task before returning the pid, so that
            the agent can follow it with ``siesta_check_task``.
        poll_seconds: Interval between two checks of a running task.
        request_timeout: Timeout of a single HTTP request to Siesta, in seconds.
        max_result_chars: Upper bound on the size of a tool result, in characters of JSON. Larger
            results are truncated (Claude Code, for one, refuses results over ~25k tokens).
        file_roots: Directories from which ``siesta_index_log`` may read files. ``None`` allows
            any file the server process can read; an empty tuple allows none.
    """
    url: str = "http://localhost:8000"
    namespace: str = "siesta"
    toolsets: tuple[str, ...] = DEFAULT_TOOLSETS
    read_only: bool = False
    wait_seconds: float = 300.0
    poll_seconds: float = 1.0
    request_timeout: float = 60.0
    max_result_chars: int = 60_000
    file_roots: tuple[Path, ...] | None = None
    admin_token: str | None = field(default=None, repr=False)

    @property
    def destructive_allowed(self) -> bool:
        """Whether destructive operations (deleting logs, clearing a log before indexing) are allowed."""
        return "admin" in self.toolsets and not self.read_only


def env(name: str, default: str | None = None) -> str | None:
    """Return an environment variable, treating an empty value as unset."""
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def env_bool(name: str, default: bool = False) -> bool:
    value = env(name)
    return default if value is None else value.strip().lower() in ("1", "true", "yes", "on")


def parse_toolsets(value: str) -> tuple[str, ...]:
    """Parse a comma-separated list of toolsets; ``all`` names every toolset.

    Raises:
        ValueError: If a name is not a toolset.
    """
    names = [part.strip().lower() for part in value.split(",") if part.strip()]
    if "all" in names:
        return TOOLSETS
    unknown = sorted(set(names) - set(TOOLSETS))
    if unknown:
        raise ValueError(f"Unknown toolset(s) {', '.join(unknown)}; choose from {', '.join(TOOLSETS)} or 'all'.")
    return tuple(name for name in TOOLSETS if name in names)


def parse_roots(values: list[str]) -> tuple[Path, ...]:
    return tuple(Path(value).expanduser().resolve() for value in values if value)
