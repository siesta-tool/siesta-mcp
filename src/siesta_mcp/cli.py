"""Command line of the Siesta MCP server.

    siesta-mcp                                   # stdio, for Claude Code / Claude Desktop / Cursor / VS Code
    siesta-mcp --transport http --port 8001      # Streamable HTTP at http://127.0.0.1:8001/mcp

Every option has an environment variable, listed in ``--help``.
"""
import argparse
import logging
import os
import sys

from mcp.server.transport_security import TransportSecuritySettings

from siesta_mcp import __version__
from siesta_mcp.server import build_server
from siesta_mcp.settings import DEFAULT_TOOLSETS, TOOLSETS, Settings, env, env_bool, parse_roots, parse_toolsets

LOCAL_HOSTS = ["127.0.0.1:*", "localhost:*", "[::1]:*"]
LOCAL_ORIGINS = ["http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="siesta-mcp", description="MCP server for Siesta: event-log indexing, querying, mining and analysis.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument("--version", action="version", version=f"siesta-mcp {__version__}")
    parser.add_argument("--url", default=env("SIESTA_URL", "http://localhost:8000"),
                        help="URL of the Siesta REST API [SIESTA_URL]")
    parser.add_argument("--namespace", default=env("SIESTA_NAMESPACE", "siesta"),
                        help="Default storage namespace [SIESTA_NAMESPACE]")
    parser.add_argument("--toolsets", default=env("SIESTA_MCP_TOOLSETS", ",".join(DEFAULT_TOOLSETS)),
                        help=f"Comma-separated toolsets among {', '.join(TOOLSETS)}, or 'all'. 'admin' adds the "
                             f"destructive tools [SIESTA_MCP_TOOLSETS]")
    parser.add_argument("--read-only", action="store_true", default=env_bool("SIESTA_MCP_READ_ONLY"),
                        help="Expose only the tools that change nothing [SIESTA_MCP_READ_ONLY]")
    parser.add_argument("--wait-seconds", type=float, default=float(env("SIESTA_MCP_WAIT_SECONDS", "300")),
                        help="How long a tool waits for its Siesta task before returning its pid "
                             "[SIESTA_MCP_WAIT_SECONDS]")
    parser.add_argument("--max-result-chars", type=int, default=int(env("SIESTA_MCP_MAX_RESULT_CHARS", "60000")),
                        help="Upper bound on the JSON size of a tool result [SIESTA_MCP_MAX_RESULT_CHARS]")
    parser.add_argument("--file-root", action="append", default=None,
                        help="Directory from which siesta_index_log may read files; repeatable. Default: any file "
                             "with stdio, none with HTTP [SIESTA_MCP_FILE_ROOTS, separated by the OS path separator]")
    parser.add_argument("--transport", choices=("stdio", "http"), default=env("SIESTA_MCP_TRANSPORT", "stdio"),
                        help="stdio for a local client, http for Streamable HTTP [SIESTA_MCP_TRANSPORT]")
    parser.add_argument("--host", default=env("SIESTA_MCP_HOST", "127.0.0.1"),
                        help="HTTP: address to listen on [SIESTA_MCP_HOST]")
    parser.add_argument("--port", type=int, default=int(env("SIESTA_MCP_PORT", "8001")),
                        help="HTTP: port [SIESTA_MCP_PORT]")
    parser.add_argument("--path", default=env("SIESTA_MCP_PATH", "/mcp"), help="HTTP: endpoint path [SIESTA_MCP_PATH]")
    parser.add_argument("--allowed-host", action="append", default=None,
                        help="HTTP: further Host header value to accept, e.g. 'mcp.example.org' or 'siesta-mcp:*'; "
                             "localhost is always accepted [SIESTA_MCP_ALLOWED_HOSTS, comma-separated]")
    parser.add_argument("--allowed-origin", action="append", default=None,
                        help="HTTP: further browser Origin to accept [SIESTA_MCP_ALLOWED_ORIGINS, comma-separated]")
    parser.add_argument("--log-level", default=env("SIESTA_MCP_LOG_LEVEL", "WARNING"),
                        choices=("DEBUG", "INFO", "WARNING", "ERROR"), help="Log level, on stderr [SIESTA_MCP_LOG_LEVEL]")
    return parser.parse_args(argv)


def settings_from(args: argparse.Namespace) -> Settings:
    if args.file_root is not None:
        roots = parse_roots(args.file_root)
    elif env("SIESTA_MCP_FILE_ROOTS") is not None:
        roots = parse_roots(env("SIESTA_MCP_FILE_ROOTS").split(os.pathsep))
    else:
        roots = None if args.transport == "stdio" else ()
    return Settings(url=args.url, namespace=args.namespace, toolsets=parse_toolsets(args.toolsets),
                    read_only=args.read_only, wait_seconds=args.wait_seconds,
                    max_result_chars=args.max_result_chars, file_roots=roots, admin_token=env("SIESTA_ADMIN_TOKEN"))


def _list(values: list[str] | None, variable: str) -> list[str]:
    if values is None:
        values = (env(variable) or "").split(",")
    return [value.strip() for value in values if value.strip()]


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    # stdout carries the protocol with stdio: everything else goes to stderr.
    logging.basicConfig(level=args.log_level, stream=sys.stderr, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        settings = settings_from(args)
    except ValueError as e:
        sys.exit(f"siesta-mcp: {e}")
    server = build_server(settings)
    if args.transport == "stdio":
        server.run("stdio")
        return
    # DNS-rebinding protection is kept on whatever the address (the SDK enables it on its own only
    # for loopback addresses): only localhost and the configured hosts and origins are accepted.
    security = TransportSecuritySettings(
        enable_dns_rebinding_protection=True,
        allowed_hosts=LOCAL_HOSTS + _list(args.allowed_host, "SIESTA_MCP_ALLOWED_HOSTS"),
        allowed_origins=LOCAL_ORIGINS + _list(args.allowed_origin, "SIESTA_MCP_ALLOWED_ORIGINS"),
    )
    logging.getLogger(__name__).warning("Siesta MCP server on http://%s:%d%s, for Siesta at %s",
                                        args.host, args.port, args.path, settings.url)
    server.run("streamable-http", host=args.host, port=args.port, streamable_http_path=args.path,
               stateless_http=True, transport_security=security)


if __name__ == "__main__":
    main()
