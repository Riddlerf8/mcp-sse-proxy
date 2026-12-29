#!/usr/bin/env python3
"""
mcp-sse-proxy — Bridge stdio MCP clients to SSE-based MCP servers.

Connects a stdio-speaking MCP client (such as Claude Code or OpenCode) to
an MCP server that uses the SSE transport defined by the MCP specification.

Supports two server styles:
  - Servers that return JSON-RPC responses in the HTTP POST body (status 200).
  - Standard MCP SSE servers that accept POSTs with 202 and deliver all
    responses (including replies) over the SSE stream.

Usage:
    mcp-sse-proxy --url http://localhost:8080/mcp/sse
    MCP_SSE_URL=http://localhost:8080/mcp/sse mcp-sse-proxy
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.request

__version__ = "0.1.1"

# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------
DEFAULT_URL = "http://localhost:8080/mcp/sse"
DEFAULT_TIMEOUT = 30  # seconds for POST requests
DEFAULT_CONNECT_TIMEOUT = 15  # seconds to wait for the SSE endpoint event
SSE_RECONNECT_DELAY = 2  # seconds between reconnect attempts
MAX_RECONNECT_ATTEMPTS = 5

# ---------------------------------------------------------------------------
# Thread-safe stdout
# ---------------------------------------------------------------------------

_stdout_lock = threading.Lock()


def write_stdout(data: str) -> None:
    """Write a complete line to stdout, serialised across threads."""
    with _stdout_lock:
        sys.stdout.write(data + "\n")
        sys.stdout.flush()


# ---------------------------------------------------------------------------
# SSE reader
# ---------------------------------------------------------------------------


def read_sse_event(stream) -> tuple[str | None, str | None] | None:
    """Read one complete SSE event from a byte stream.

    Returns ``(event_type, data)`` or ``None`` on EOF / stream error.
    """
    event_type: str | None = None
    data_parts: list[str] = []
    has_content = False

    try:
        for raw in stream:
            line = raw.decode("utf-8", errors="replace").rstrip("\n\r")
            # Per the SSE format, the space after the colon is optional
            if line.startswith("event:"):
                event_type = line[6:].removeprefix(" ")
                has_content = True
            elif line.startswith("data:"):
                data_parts.append(line[5:].removeprefix(" "))
                has_content = True
            elif line == "":
                if has_content:
                    data = "\n".join(data_parts) if data_parts else None
                    return (event_type, data)
                # Double blank line — reset and keep reading
                event_type = None
                data_parts = []
                has_content = False
    except (OSError, ValueError):
        pass

    return None


# ---------------------------------------------------------------------------
# SSE connection
# ---------------------------------------------------------------------------


def connect_sse(
    sse_url: str,
    headers: dict[str, str],
    connect_timeout: float,
) -> tuple[object, str, object]:
    """Open the SSE stream and return ``(stream, post_url, process_or_response)``.

    Uses ``curl -sN`` for a reliable streaming SSE connection.
    Falls back to ``urllib`` if curl is not available.

    Raises ``ConnectionError`` if the endpoint event is not received.
    """
    import shutil
    import subprocess as _subprocess

    curl_path = shutil.which("curl")

    if curl_path:
        # Pass headers via --config stdin so they don't appear in `ps`
        config_lines = []
        for name, value in headers.items():
            # curl config strings use backslash escapes inside double quotes
            escaped = f"{name}: {value}".replace("\\", "\\\\").replace('"', '\\"')
            config_lines.append(f'header = "{escaped}"')
        config_lines.append('header = "Accept: text/event-stream"')
        config_data = "\n".join(config_lines).encode() + b"\n"

        proc = _subprocess.Popen(
            [curl_path, "-sN",
             "--connect-timeout", str(int(connect_timeout)),
             "--config", "-",
             sse_url],
            stdin=_subprocess.PIPE,
            stdout=_subprocess.PIPE,
            stderr=_subprocess.DEVNULL,
        )
        proc.stdin.write(config_data)
        proc.stdin.close()
        stream = proc.stdout
        cleanup = proc
    else:
        # Fallback: urllib (may not stream well on all platforms)
        req = urllib.request.Request(sse_url, headers={**headers, "Accept": "text/event-stream"})
        resp = urllib.request.urlopen(req, timeout=connect_timeout)
        stream = resp
        cleanup = resp

    # Wait for the endpoint event with a timeout (without killing the stream)
    endpoint_result: list = [None]

    def _read_endpoint():
        endpoint_result[0] = read_sse_event(stream)

    t = threading.Thread(target=_read_endpoint, daemon=True)
    t.start()
    t.join(timeout=connect_timeout)

    ev = endpoint_result[0]
    if t.is_alive() or ev is None or ev[0] != "endpoint" or not ev[1]:
        try:
            if hasattr(cleanup, "terminate"):
                cleanup.terminate()
            elif hasattr(cleanup, "close"):
                cleanup.close()
        except Exception:
            pass
        raise ConnectionError("SSE stream did not provide an endpoint event")

    endpoint = ev[1].strip()

    # Build the full POST URL
    if endpoint.startswith("http://") or endpoint.startswith("https://"):
        post_url = endpoint
    else:
        # Relative path — resolve against the SSE URL's origin
        from urllib.parse import urlparse

        parsed = urlparse(sse_url)
        post_url = f"{parsed.scheme}://{parsed.netloc}{endpoint}"

    log(f"connected — POST endpoint: {post_url}")

    return stream, post_url, cleanup


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

_quiet = False


def log(msg: str) -> None:
    """Write a diagnostic message to stderr (suppressed with --quiet)."""
    if not _quiet:
        sys.stderr.write(f"mcp-sse-proxy: {msg}\n")
        sys.stderr.flush()


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------


def run(
    sse_url: str,
    headers: dict[str, str],
    timeout: float,
    connect_timeout: float,
) -> None:
    """Run the proxy until stdin is closed or the process is interrupted."""

    shutdown = threading.Event()
    stream_ended = threading.Event()

    def handle_signal(signum, _frame):
        # Raise: setting a flag would not interrupt a blocking stdin read
        if not shutdown.is_set():
            shutdown.set()
            raise SystemExit(1 if stream_ended.is_set() else 0)

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    # --- Connect SSE ---
    attempts = 0
    post_url = ""

    stream = None
    cleanup = None

    while not shutdown.is_set():
        try:
            stream, post_url, cleanup = connect_sse(sse_url, headers, connect_timeout)
            break
        except Exception as exc:
            attempts += 1
            if attempts >= MAX_RECONNECT_ATTEMPTS:
                log(f"failed to connect after {attempts} attempts: {exc}")
                sys.exit(1)
            log(f"connection attempt {attempts} failed: {exc} — retrying in {SSE_RECONNECT_DELAY}s")
            time.sleep(SSE_RECONNECT_DELAY)

    if stream is None:
        return

    # IDs of requests whose reply has not reached the client yet
    pending: set[str] = set()
    pending_cond = threading.Condition()

    def finish(msg_id) -> None:
        with pending_cond:
            pending.discard(json.dumps(msg_id))
            pending_cond.notify_all()

    def finish_replies(message) -> None:
        for msg in message if isinstance(message, list) else [message]:
            if isinstance(msg, dict) and "id" in msg and "method" not in msg:
                finish(msg["id"])

    def fail_request(request, reason: str) -> None:
        if isinstance(request, dict) and "id" in request and "method" in request:
            write_stdout(json.dumps({
                "jsonrpc": "2.0",
                "id": request["id"],
                "error": {"code": -32000, "message": reason},
            }))
            finish(request["id"])

    # --- Background thread: SSE notifications → stdout ---
    def sse_reader():
        while not shutdown.is_set():
            ev = read_sse_event(stream)
            if ev is None:
                if shutdown.is_set():
                    break
                log("SSE stream ended")
                stream_ended.set()
                with pending_cond:
                    lost = [json.loads(i) for i in pending]
                    pending.clear()
                    pending_cond.notify_all()
                for msg_id in lost:
                    write_stdout(json.dumps({
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "error": {"code": -32000, "message": "SSE stream ended"},
                    }))
                # Wake the main thread, which may be blocked reading stdin
                if hasattr(signal, "pthread_kill"):
                    signal.pthread_kill(threading.main_thread().ident, signal.SIGTERM)
                else:
                    os._exit(1)
                break
            ev_type, data = ev
            if ev_type == "message" and data:
                try:
                    # Validate it's JSON before forwarding
                    message = json.loads(data)
                    write_stdout(data)
                    finish_replies(message)
                except json.JSONDecodeError:
                    log(f"non-JSON SSE message ignored (length={len(data)})")
            # Silently ignore pings and non-message events

    reader_thread = threading.Thread(target=sse_reader, daemon=True, name="sse-reader")
    reader_thread.start()

    # --- Main loop: stdin → POST → stdout ---
    post_headers = {**headers, "Content-Type": "application/json"}

    try:
        for line in sys.stdin:
            if shutdown.is_set():
                break

            line = line.strip()
            if not line:
                continue

            # Validate input is JSON
            try:
                request_obj = json.loads(line)
            except json.JSONDecodeError:
                log("ignoring non-JSON input from stdin")
                continue

            # Register before the POST: an SSE reply can arrive before it returns
            if isinstance(request_obj, dict) and "id" in request_obj and "method" in request_obj:
                with pending_cond:
                    pending.add(json.dumps(request_obj["id"]))

            try:
                req = urllib.request.Request(
                    post_url,
                    data=line.encode("utf-8"),
                    headers=post_headers,
                    method="POST",
                )
                http_resp = urllib.request.urlopen(req, timeout=timeout)
                status = http_resp.status
                body = http_resp.read().decode("utf-8")

                # 202 or empty/non-JSON body → response will arrive via SSE
                if status != 202 and body.strip():
                    try:
                        reply = json.loads(body)
                        write_stdout(body.strip())
                        finish_replies(reply)
                    except json.JSONDecodeError:
                        pass  # Non-JSON body; response arrives via SSE
            except urllib.error.HTTPError as exc:
                error_body = ""
                try:
                    error_body = exc.read().decode("utf-8", errors="replace")[:200]
                except Exception:
                    pass
                log(f"POST returned HTTP {exc.code}: {error_body}")
                # Send a JSON-RPC error back to the client so it knows
                fail_request(request_obj, f"Upstream server returned HTTP {exc.code}")
            except Exception as exc:
                reason = getattr(exc, "reason", None) or exc
                log(f"POST failed: {reason}")
                fail_request(request_obj, f"POST failed: {reason}")

        # stdin closed: wait for replies still due over SSE
        with pending_cond:
            pending_cond.wait_for(lambda: not pending, timeout=timeout)
    except KeyboardInterrupt:
        pass
    finally:
        shutdown.set()
        try:
            if hasattr(cleanup, "terminate"):
                cleanup.terminate()
            elif hasattr(cleanup, "close"):
                cleanup.close()
        except Exception:
            pass
        log("shut down")
    if stream_ended.is_set():
        sys.exit(1)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def main() -> None:
    global _quiet

    parser = argparse.ArgumentParser(
        prog="mcp-sse-proxy",
        description=(
            "Bridge stdio-based MCP clients to SSE-based MCP servers. "
            "Reads JSON-RPC from stdin, POSTs to the server, and writes "
            "responses to stdout."
        ),
    )
    parser.add_argument(
        "--url",
        default=os.environ.get("MCP_SSE_URL", DEFAULT_URL),
        help=(
            "SSE endpoint URL of the MCP server "
            f"(env: MCP_SSE_URL, default: {DEFAULT_URL})"
        ),
    )
    parser.add_argument(
        "--header",
        action="append",
        default=[],
        metavar="NAME:VALUE",
        help=(
            "Extra HTTP header sent with every request (repeatable). "
            "Example: --header 'Authorization:Bearer tok_xxx'"
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=float(os.environ.get("MCP_SSE_TIMEOUT", DEFAULT_TIMEOUT)),
        help=f"POST request timeout in seconds (env: MCP_SSE_TIMEOUT, default: {DEFAULT_TIMEOUT})",
    )
    parser.add_argument(
        "--connect-timeout",
        type=float,
        default=float(os.environ.get("MCP_SSE_CONNECT_TIMEOUT", DEFAULT_CONNECT_TIMEOUT)),
        help=f"SSE connection timeout in seconds (env: MCP_SSE_CONNECT_TIMEOUT, default: {DEFAULT_CONNECT_TIMEOUT})",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        default=os.environ.get("MCP_SSE_QUIET", "").lower() in ("1", "true", "yes"),
        help="Suppress diagnostic messages on stderr (env: MCP_SSE_QUIET)",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    args = parser.parse_args()
    _quiet = args.quiet

    # Parse headers
    headers: dict[str, str] = {}
    for h in args.header:
        if ":" not in h:
            parser.error(f"invalid header (missing colon): {h}")
        name, value = h.split(":", 1)
        headers[name.strip()] = value.strip()

    # Also pick up MCP_SSE_HEADERS env var (comma-separated Name:Value pairs)
    env_headers = os.environ.get("MCP_SSE_HEADERS", "")
    if env_headers:
        for h in env_headers.split(","):
            h = h.strip()
            if ":" in h:
                name, value = h.split(":", 1)
                headers[name.strip()] = value.strip()

    log(f"v{__version__} starting — server: {args.url}")
    run(
        sse_url=args.url,
        headers=headers,
        timeout=args.timeout,
        connect_timeout=args.connect_timeout,
    )


if __name__ == "__main__":
    main()
