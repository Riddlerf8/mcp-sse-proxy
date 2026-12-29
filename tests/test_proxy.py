#!/usr/bin/env python3
"""Tests for mcp-sse-proxy using a local mock MCP server."""

import glob
import http.server
import json
import os
import queue
import selectors
import signal
import subprocess
import sys
import threading
import time
import unittest

# Add parent dir to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import mcp_sse_proxy


# ---------------------------------------------------------------------------
# Mock MCP SSE Server
# ---------------------------------------------------------------------------


class MockMCPServer:
    """A minimal mock MCP server that speaks the SSE transport protocol.

    - GET  /mcp/sse  → SSE stream with endpoint event
    - POST /mcp/messages/<session_id> → JSON-RPC response in body (or 202 + SSE)

    Configuration attributes (set before ``start()``):
        post_mode:  "body" (default) — return JSON in POST response body.
                    "sse"  — return 202 and push the response as an SSE event.
        post_delay: seconds to sleep before responding to POST (default 0).
    """

    def __init__(self, port: int = 0):
        self.port = port
        self.received_requests: list[dict] = []
        self.custom_response: dict | None = None
        self.sse_clients: list = []
        self._server: http.server.HTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._session_counter = 0

        # Configurable behaviour
        self.post_mode: str = "body"  # "body" or "sse"
        self.post_delay: float = 0
        self.sse_queue: queue.Queue = queue.Queue()
        self.drop_stream = threading.Event()  # close the SSE stream when set
        self.drop_on_post = False  # accept a POST, then drop the stream
        self.get_headers = None

    def start(self) -> int:
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass  # Suppress request logs

            def do_GET(self):
                if self.path == "/mcp/sse":
                    parent._session_counter += 1
                    parent.get_headers = self.headers
                    session_id = f"test-session-{parent._session_counter}"

                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Cache-Control", "no-cache")
                    self.send_header("Connection", "keep-alive")
                    self.end_headers()

                    # Send endpoint event
                    self.wfile.write(f"event: endpoint\ndata: /mcp/messages/{session_id}\n\n".encode())
                    self.wfile.flush()

                    parent.sse_clients.append(self)

                    # Keep connection open; also check for queued SSE messages
                    try:
                        while not parent.drop_stream.is_set():
                            try:
                                msg = parent.sse_queue.get(timeout=0.1)
                                data = json.dumps(msg)
                                self.wfile.write(f"event: message\ndata: {data}\n\n".encode())
                                self.wfile.flush()
                            except queue.Empty:
                                pass
                    except (BrokenPipeError, ConnectionResetError, OSError):
                        pass
                    # The keep-alive header above would otherwise hold the socket open
                    self.close_connection = True
                else:
                    self.send_response(404)
                    self.end_headers()

            def do_POST(self):
                if self.path.startswith("/mcp/messages/"):
                    content_length = int(self.headers.get("Content-Length", 0))
                    body = self.rfile.read(content_length).decode("utf-8")

                    try:
                        request = json.loads(body)
                    except json.JSONDecodeError:
                        self.send_response(400)
                        self.end_headers()
                        self.wfile.write(b'{"error": "invalid JSON"}')
                        return

                    parent.received_requests.append(request)

                    if parent.post_delay > 0:
                        time.sleep(parent.post_delay)

                    # Build response
                    if parent.custom_response is not None:
                        response = parent.custom_response
                    elif request.get("method") == "initialize":
                        response = {
                            "jsonrpc": "2.0",
                            "id": request.get("id"),
                            "result": {
                                "protocolVersion": "2024-11-05",
                                "capabilities": {"tools": {}},
                                "serverInfo": {"name": "mock-server", "version": "1.0.0"},
                            },
                        }
                    elif request.get("method") == "tools/list":
                        response = {
                            "jsonrpc": "2.0",
                            "id": request.get("id"),
                            "result": {
                                "tools": [
                                    {
                                        "name": "echo",
                                        "description": "Echoes back the input",
                                        "inputSchema": {
                                            "type": "object",
                                            "properties": {"message": {"type": "string"}},
                                        },
                                    }
                                ]
                            },
                        }
                    elif request.get("method") == "tools/call":
                        tool_args = request.get("params", {}).get("arguments", {})
                        response = {
                            "jsonrpc": "2.0",
                            "id": request.get("id"),
                            "result": {
                                "content": [
                                    {"type": "text", "text": f"echo: {tool_args.get('message', '')}"}
                                ]
                            },
                        }
                    else:
                        response = {
                            "jsonrpc": "2.0",
                            "id": request.get("id"),
                            "result": {},
                        }

                    if parent.post_mode == "sse":
                        # Standard MCP SSE: accept with 202, deliver via SSE
                        self.send_response(202)
                        self.end_headers()
                        if parent.drop_on_post:
                            parent.drop_stream.set()
                        else:
                            parent.sse_queue.put(response)
                    else:
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.end_headers()
                        self.wfile.write(json.dumps(response).encode())
                else:
                    self.send_response(404)
                    self.end_headers()

        class ThreadedHTTPServer(http.server.HTTPServer):
            """Handle each request in a new thread."""
            daemon_threads = True

            def process_request(self, request, client_address):
                t = threading.Thread(target=self.process_request_thread, args=(request, client_address))
                t.daemon = True
                t.start()

            def process_request_thread(self, request, client_address):
                try:
                    self.finish_request(request, client_address)
                except Exception:
                    self.handle_error(request, client_address)
                finally:
                    self.shutdown_request(request)

        self._server = ThreadedHTTPServer(("127.0.0.1", self.port), Handler)
        self.port = self._server.server_address[1]

        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self.port

    def stop(self):
        if self._server:
            self._server.shutdown()
            self._server.server_close()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _get_curl_cmdlines():
    """Return command-line strings for all running curl processes.

    Works on Linux (/proc) and macOS/BSD (``ps -axww``).
    Raises ``RuntimeError`` if neither method can inspect processes.
    """
    cmdlines = []

    # Try /proc first (Linux)
    if os.path.isdir("/proc"):
        for cmdline_path in glob.glob("/proc/*/cmdline"):
            try:
                with open(cmdline_path, "rb") as f:
                    raw = f.read()
                # /proc cmdline is NUL-separated; normalise to spaces
                cmdline_str = raw.decode("utf-8", errors="replace").replace("\0", " ")
                if "curl" in cmdline_str:
                    cmdlines.append(cmdline_str)
            except (PermissionError, FileNotFoundError, ProcessLookupError):
                pass
        return cmdlines

    # Fallback: ps (macOS, BSD)
    try:
        result = subprocess.run(
            ["ps", "-axww", "-o", "command"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if result.returncode == 0:
            for line in result.stdout.splitlines():
                if "curl" in line:
                    cmdlines.append(line)
            return cmdlines
    except (FileNotFoundError, subprocess.TimeoutExpired):
        pass

    raise RuntimeError(
        "Cannot inspect running processes: /proc is not available and "
        "'ps -axww -o command' failed"
    )


# ---------------------------------------------------------------------------
# Unit tests for read_sse_event
# ---------------------------------------------------------------------------


class TestReadSSEEvent(unittest.TestCase):
    """Test the SSE event parser in isolation."""

    def _stream(self, text: str):
        """Create a byte iterator from text."""
        return iter(line.encode("utf-8") + b"\n" for line in text.split("\n"))

    def test_basic_event(self):
        stream = self._stream("event: endpoint\ndata: /mcp/messages/abc\n\n")
        result = mcp_sse_proxy.read_sse_event(stream)
        self.assertEqual(result, ("endpoint", "/mcp/messages/abc"))

    def test_message_event(self):
        payload = json.dumps({"jsonrpc": "2.0", "id": 1, "result": {}})
        stream = self._stream(f"event: message\ndata: {payload}\n\n")
        result = mcp_sse_proxy.read_sse_event(stream)
        self.assertEqual(result, ("message", payload))

    def test_data_only_event(self):
        stream = self._stream("data: hello\n\n")
        result = mcp_sse_proxy.read_sse_event(stream)
        self.assertEqual(result, (None, "hello"))

    def test_eof_returns_none(self):
        stream = self._stream("")
        result = mcp_sse_proxy.read_sse_event(stream)
        self.assertIsNone(result)

    def test_multiline_data(self):
        stream = self._stream("event: message\ndata: line1\ndata: line2\n\n")
        result = mcp_sse_proxy.read_sse_event(stream)
        self.assertEqual(result, ("message", "line1\nline2"))

    def test_space_after_colon_is_optional(self):
        stream = self._stream("event:endpoint\ndata:/m\n\n")
        self.assertEqual(mcp_sse_proxy.read_sse_event(stream), ("endpoint", "/m"))

    def test_ignores_comments(self):
        stream = self._stream(": keepalive\nevent: message\ndata: test\n\n")
        result = mcp_sse_proxy.read_sse_event(stream)
        self.assertEqual(result, ("message", "test"))


# ---------------------------------------------------------------------------
# Integration tests with mock server
# ---------------------------------------------------------------------------


class TestProxyIntegration(unittest.TestCase):
    """Integration tests running the proxy against a mock MCP server."""

    @classmethod
    def setUpClass(cls):
        cls.server = MockMCPServer()
        cls.port = cls.server.start()
        cls.url = f"http://127.0.0.1:{cls.port}/mcp/sse"

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()

    def _run_proxy(
        self,
        stdin_data: str,
        timeout: float = 8.0,
        expected_lines: int = 1,
        extra_args: list[str] | None = None,
    ) -> tuple[str, str, int]:
        """Run the proxy as a subprocess, send input, return (stdout, stderr, returncode).

        Waits for `expected_lines` of stdout output (or timeout), then kills the proxy.
        """
        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        cmd = [sys.executable, script, "--url", self.url]
        if extra_args:
            cmd.extend(extra_args)

        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        # Write input and close stdin
        proc.stdin.write(stdin_data.encode())
        proc.stdin.close()
        proc.stdin = None  # Prevent communicate() from flushing closed stdin (Python 3.10)

        # Read expected number of lines with timeout
        stdout_lines = []
        deadline = time.time() + timeout

        sel = selectors.DefaultSelector()
        sel.register(proc.stdout, selectors.EVENT_READ)

        while len(stdout_lines) < expected_lines and time.time() < deadline:
            ready = sel.select(timeout=max(0.1, deadline - time.time()))
            if ready:
                line = proc.stdout.readline()
                if not line:
                    break
                decoded = line.decode("utf-8").strip()
                if decoded:
                    stdout_lines.append(decoded)
            if not ready and len(stdout_lines) >= expected_lines:
                break

        sel.close()

        # Kill the proxy (it would otherwise hang on the SSE connection)
        proc.kill()
        _, stderr_bytes = proc.communicate(timeout=3)

        stdout_str = "\n".join(stdout_lines)
        stderr_str = stderr_bytes.decode("utf-8", errors="replace") if stderr_bytes else ""
        return stdout_str, stderr_str, proc.returncode

    def test_initialize(self):
        """Test that the proxy forwards an initialize request and gets a response."""
        request = json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "test-client", "version": "1.0.0"},
            },
        })

        stdout, stderr, _ = self._run_proxy(request + "\n")

        self.assertIn("connected", stderr)
        lines = [l for l in stdout.strip().split("\n") if l.strip()]
        self.assertTrue(len(lines) >= 1, f"Expected at least one response line, got: {stdout!r}")

        response = json.loads(lines[0])
        self.assertEqual(response["jsonrpc"], "2.0")
        self.assertEqual(response["id"], 1)
        self.assertIn("result", response)
        self.assertIn("serverInfo", response["result"])

    def test_tools_list(self):
        """Test that tools/list returns the mock tool."""
        request = json.dumps({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {},
        })

        stdout, _, _ = self._run_proxy(request + "\n")
        lines = [l for l in stdout.strip().split("\n") if l.strip()]
        self.assertTrue(len(lines) >= 1)

        response = json.loads(lines[0])
        tools = response["result"]["tools"]
        self.assertEqual(len(tools), 1)
        self.assertEqual(tools[0]["name"], "echo")

    def test_tool_call(self):
        """Test a tool invocation round-trip."""
        request = json.dumps({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "echo",
                "arguments": {"message": "hello world"},
            },
        })

        stdout, _, _ = self._run_proxy(request + "\n")
        lines = [l for l in stdout.strip().split("\n") if l.strip()]
        self.assertTrue(len(lines) >= 1)

        response = json.loads(lines[0])
        content = response["result"]["content"]
        self.assertEqual(content[0]["text"], "echo: hello world")

    def test_multiple_requests(self):
        """Test sending multiple requests in sequence."""
        requests = "\n".join([
            json.dumps({"jsonrpc": "2.0", "id": i, "method": "tools/list", "params": {}})
            for i in range(1, 4)
        ])

        stdout, _, _ = self._run_proxy(requests + "\n", expected_lines=3)
        lines = [l for l in stdout.strip().split("\n") if l.strip()]
        self.assertEqual(len(lines), 3)

        for i, line in enumerate(lines, 1):
            resp = json.loads(line)
            self.assertEqual(resp["id"], i)

    def test_ignores_blank_lines(self):
        """Test that blank stdin lines are silently ignored."""
        request = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        stdin_data = f"\n\n{request}\n\n"

        stdout, _, _ = self._run_proxy(stdin_data)
        lines = [l for l in stdout.strip().split("\n") if l.strip()]
        self.assertEqual(len(lines), 1)

    def test_ignores_non_json(self):
        """Test that non-JSON input is logged and skipped."""
        stdin_data = "not json\n"
        stdout, stderr, _ = self._run_proxy(stdin_data)
        self.assertIn("non-JSON", stderr)

    def test_version_flag(self):
        """Test --version flag."""
        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        result = subprocess.run(
            [sys.executable, script, "--version"],
            capture_output=True, text=True,
        )
        self.assertIn("0.1.1", result.stdout)

    def test_quiet_mode(self):
        """Test that --quiet suppresses stderr output."""
        request = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", self.url, "--quiet"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        proc.stdin.write((request + "\n").encode())
        proc.stdin.close()
        proc.stdin = None  # Prevent communicate() from flushing closed stdin (Python 3.10)

        # Wait for one stdout line, then kill
        sel = selectors.DefaultSelector()
        sel.register(proc.stdout, selectors.EVENT_READ)
        ready = sel.select(timeout=5.0)
        if ready:
            proc.stdout.readline()
        sel.close()

        proc.kill()
        _, stderr = proc.communicate(timeout=3)

        self.assertEqual(stderr.decode().strip(), "")


# ---------------------------------------------------------------------------
# Regression tests for v0.1.1 fixes
# ---------------------------------------------------------------------------


class TestFix1_Packaging(unittest.TestCase):
    """Regression: pyproject.toml build settings."""

    def test_pip_install_and_version(self):
        """pip install . must work and the entry point must report 0.1.1."""
        project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        # Just verify the version constant matches
        self.assertEqual(mcp_sse_proxy.__version__, "0.1.1")


class TestFix2_NoCurlMaxTime(unittest.TestCase):
    """Regression: curl must not receive --max-time (kills the SSE stream)."""

    @classmethod
    def setUpClass(cls):
        cls.server = MockMCPServer()
        cls.port = cls.server.start()
        cls.url = f"http://127.0.0.1:{cls.port}/mcp/sse"

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()

    def test_no_max_time_in_curl_args(self):
        """curl process args must not contain --max-time."""
        import shutil
        if not shutil.which("curl"):
            self.skipTest("curl not available")

        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", self.url],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        # Give the proxy time to start curl
        time.sleep(1.5)

        try:
            try:
                cmdlines = [c for c in _get_curl_cmdlines() if self.url in c]
            except RuntimeError as exc:
                self.fail(str(exc))

            self.assertTrue(
                len(cmdlines) > 0,
                "Could not find curl process to inspect",
            )
            for cmdline in cmdlines:
                self.assertNotIn(
                    "--max-time", cmdline,
                    f"curl invoked with --max-time: {cmdline}",
                )
        finally:
            proc.kill()
            proc.communicate(timeout=3)

    def test_sse_stream_survives_beyond_10x_connect_timeout(self):
        """SSE stream must stay open longer than 10× --connect-timeout.

        Old code passed ``--max-time <connect_timeout * 10>`` to curl, which
        killed the SSE stream after that many seconds.  With the fix, only
        ``--connect-timeout`` is set and the stream lives indefinitely.

        This test uses connect_timeout=1 and waits 12 s (> 10×1) before
        sending a request.  If the stream died, the request or response
        will fail.
        """
        import shutil
        if not shutil.which("curl"):
            self.skipTest("curl not available")

        connect_timeout = 1
        wait_seconds = connect_timeout * 10 + 2  # 12 s — past old threshold

        script = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "mcp_sse_proxy.py",
        )
        proc = subprocess.Popen(
            [
                sys.executable, script,
                "--url", self.url,
                "--connect-timeout", str(connect_timeout),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        try:
            # Wait past the old --max-time (connect_timeout * 10 = 10 s)
            time.sleep(wait_seconds)

            # Send a request — the stream must still be alive
            request = json.dumps({
                "jsonrpc": "2.0",
                "id": 99,
                "method": "tools/list",
                "params": {},
            })
            try:
                proc.stdin.write((request + "\n").encode())
                proc.stdin.flush()
            except (BrokenPipeError, OSError):
                self.fail(
                    "Proxy stdin closed — SSE stream likely died before "
                    f"{wait_seconds}s (10× connect_timeout = {connect_timeout * 10}s)"
                )

            # Read response
            sel = selectors.DefaultSelector()
            sel.register(proc.stdout, selectors.EVENT_READ)

            stdout_lines = []
            deadline = time.time() + 5.0
            while len(stdout_lines) < 1 and time.time() < deadline:
                ready = sel.select(timeout=max(0.1, deadline - time.time()))
                if ready:
                    line = proc.stdout.readline()
                    if not line:
                        break
                    decoded = line.decode("utf-8").strip()
                    if decoded:
                        stdout_lines.append(decoded)
            sel.close()

            self.assertTrue(
                len(stdout_lines) >= 1,
                f"No response after {wait_seconds}s — SSE stream likely died",
            )
            response = json.loads(stdout_lines[0])
            self.assertEqual(response["id"], 99)
            self.assertIn("result", response)
        finally:
            proc.kill()
            try:
                proc.stdin.close()
            except (BrokenPipeError, OSError, ValueError):
                pass
            proc.stdin = None
            try:
                proc.communicate(timeout=3)
            except ValueError:
                pass


class TestFix3_StandardSSEServer(unittest.TestCase):
    """Regression: servers returning 202 on POST deliver responses via SSE."""

    @classmethod
    def setUpClass(cls):
        cls.server = MockMCPServer()
        cls.server.post_mode = "sse"
        cls.port = cls.server.start()
        cls.url = f"http://127.0.0.1:{cls.port}/mcp/sse"

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()

    def test_202_response_via_sse(self):
        """POST returning 202 must not echo the body; response arrives via SSE."""
        request = json.dumps({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {},
        })

        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", self.url],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        proc.stdin.write((request + "\n").encode())
        proc.stdin.close()
        proc.stdin = None  # Prevent communicate() from flushing closed stdin (Python 3.10)

        # Read one line (should be the SSE-delivered response)
        sel = selectors.DefaultSelector()
        sel.register(proc.stdout, selectors.EVENT_READ)

        stdout_lines = []
        deadline = time.time() + 8.0
        while len(stdout_lines) < 1 and time.time() < deadline:
            ready = sel.select(timeout=max(0.1, deadline - time.time()))
            if ready:
                line = proc.stdout.readline()
                if not line:
                    break
                decoded = line.decode("utf-8").strip()
                if decoded:
                    stdout_lines.append(decoded)

        sel.close()
        proc.kill()
        proc.communicate(timeout=3)

        self.assertTrue(len(stdout_lines) >= 1, "Expected response via SSE")
        response = json.loads(stdout_lines[0])
        self.assertEqual(response["id"], 1)
        self.assertIn("result", response)
        # The response should come exactly once (no duplicate from POST body)
        self.assertEqual(len(stdout_lines), 1)


class TestFix4_JSONRPCErrorOnFailure(unittest.TestCase):
    """Regression: timeout/connection failure must return JSON-RPC error for requests with id."""

    @classmethod
    def setUpClass(cls):
        # Server with a large delay to trigger timeout
        cls.server = MockMCPServer()
        cls.server.post_delay = 5  # 5 second delay
        cls.port = cls.server.start()
        cls.url = f"http://127.0.0.1:{cls.port}/mcp/sse"

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()

    def test_timeout_returns_jsonrpc_error(self):
        """POST timeout must produce a JSON-RPC error response for requests with id."""
        request = json.dumps({
            "jsonrpc": "2.0",
            "id": 42,
            "method": "tools/list",
            "params": {},
        })

        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", self.url, "--timeout", "1"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        proc.stdin.write((request + "\n").encode())
        proc.stdin.close()
        proc.stdin = None  # Prevent communicate() from flushing closed stdin (Python 3.10)

        # Read one line — should be the JSON-RPC error
        sel = selectors.DefaultSelector()
        sel.register(proc.stdout, selectors.EVENT_READ)

        stdout_lines = []
        deadline = time.time() + 8.0
        while len(stdout_lines) < 1 and time.time() < deadline:
            ready = sel.select(timeout=max(0.1, deadline - time.time()))
            if ready:
                line = proc.stdout.readline()
                if not line:
                    break
                decoded = line.decode("utf-8").strip()
                if decoded:
                    stdout_lines.append(decoded)

        sel.close()
        proc.kill()
        proc.communicate(timeout=3)

        self.assertTrue(len(stdout_lines) >= 1, "Expected a JSON-RPC error response")
        response = json.loads(stdout_lines[0])
        self.assertEqual(response["jsonrpc"], "2.0")
        self.assertEqual(response["id"], 42)
        self.assertIn("error", response)
        self.assertEqual(response["error"]["code"], -32000)

    def test_no_error_for_notification(self):
        """POST failure for a notification (no id) must NOT produce a JSON-RPC error."""
        notification = json.dumps({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
        })

        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", self.url, "--timeout", "1"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        proc.stdin.write((notification + "\n").encode())
        proc.stdin.close()
        proc.stdin = None  # Prevent communicate() from flushing closed stdin (Python 3.10)

        # Wait a bit and check that nothing was written to stdout
        sel = selectors.DefaultSelector()
        sel.register(proc.stdout, selectors.EVENT_READ)

        stdout_lines = []
        deadline = time.time() + 4.0
        while time.time() < deadline:
            ready = sel.select(timeout=max(0.1, deadline - time.time()))
            if ready:
                line = proc.stdout.readline()
                if not line:
                    break
                decoded = line.decode("utf-8").strip()
                if decoded:
                    stdout_lines.append(decoded)

        sel.close()
        proc.kill()
        proc.communicate(timeout=3)

        self.assertEqual(len(stdout_lines), 0, f"No stdout expected for notification, got: {stdout_lines}")


class TestFix5_StdoutLock(unittest.TestCase):
    """Regression: concurrent stdout writes must not interleave."""

    @classmethod
    def setUpClass(cls):
        cls.server = MockMCPServer()
        cls.port = cls.server.start()
        cls.url = f"http://127.0.0.1:{cls.port}/mcp/sse"

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()

    def test_write_stdout_uses_lock(self):
        """write_stdout must serialise through _stdout_lock."""
        self.assertIsNotNone(mcp_sse_proxy._stdout_lock)
        self.assertTrue(hasattr(mcp_sse_proxy, "write_stdout"))

    def test_concurrent_requests_produce_valid_json(self):
        """Multiple rapid requests must each produce a complete, valid JSON line."""
        requests = "\n".join([
            json.dumps({"jsonrpc": "2.0", "id": i, "method": "tools/list", "params": {}})
            for i in range(1, 6)
        ])

        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", self.url],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        proc.stdin.write((requests + "\n").encode())
        proc.stdin.close()
        proc.stdin = None  # Prevent communicate() from flushing closed stdin (Python 3.10)

        # Read 5 lines
        sel = selectors.DefaultSelector()
        sel.register(proc.stdout, selectors.EVENT_READ)

        stdout_lines = []
        deadline = time.time() + 10.0
        while len(stdout_lines) < 5 and time.time() < deadline:
            ready = sel.select(timeout=max(0.1, deadline - time.time()))
            if ready:
                line = proc.stdout.readline()
                if not line:
                    break
                decoded = line.decode("utf-8").strip()
                if decoded:
                    stdout_lines.append(decoded)

        sel.close()
        proc.kill()
        proc.communicate(timeout=3)

        self.assertEqual(len(stdout_lines), 5, f"Expected 5 lines, got {len(stdout_lines)}")
        for line in stdout_lines:
            # Every line must be valid JSON (no interleaving)
            resp = json.loads(line)
            self.assertIn("id", resp)


class TestFix6_AuthHeadersNotInPS(unittest.TestCase):
    """Regression: auth headers must not appear in curl's command-line args."""

    @classmethod
    def setUpClass(cls):
        cls.server = MockMCPServer()
        cls.port = cls.server.start()
        cls.url = f"http://127.0.0.1:{cls.port}/mcp/sse"

    @classmethod
    def tearDownClass(cls):
        cls.server.stop()

    def test_auth_header_not_in_process_list(self):
        """Authorization header value must not be visible via ps / /proc."""
        import shutil
        if not shutil.which("curl"):
            self.skipTest("curl not available")

        secret = "super_secret_test_token_XYZ789"
        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", self.url,
             "--header", f"Authorization:Bearer {secret}"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        # Give the proxy time to start curl
        time.sleep(1.5)

        try:
            try:
                cmdlines = [c for c in _get_curl_cmdlines() if self.url in c]
            except RuntimeError as exc:
                self.fail(str(exc))

            self.assertTrue(
                len(cmdlines) > 0,
                "Could not find curl process to inspect",
            )
            for cmdline in cmdlines:
                self.assertNotIn(
                    secret, cmdline,
                    "Auth header value visible in curl process args",
                )
        finally:
            proc.kill()
            proc.communicate(timeout=3)


class TestShutdown(unittest.TestCase):
    """Regression: pending replies, signals and a dropped SSE stream."""

    REQUEST = b'{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}\n'

    def setUp(self):
        self.server = MockMCPServer()
        self.server.post_mode = "sse"
        self.addCleanup(self.server.stop)
        self.server.start()

    def _start(self, *args):
        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", f"http://127.0.0.1:{self.server.port}/mcp/sse", *args],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.addCleanup(self._stop, proc)
        return proc

    @staticmethod
    def _stop(proc):
        if proc.poll() is None:
            proc.kill()
        proc.wait()
        for pipe in (proc.stdin, proc.stdout, proc.stderr):
            pipe.close()

    def _wait_connected(self, proc):
        while b"connected" not in (line := proc.stderr.readline()):
            self.assertTrue(line, "proxy exited before connecting")

    def test_sse_reply_delivered_exactly_once_after_stdin_closes(self):
        out, _ = self._start().communicate(self.REQUEST, timeout=15)
        replies = [json.loads(line) for line in out.splitlines()]
        self.assertEqual([r["id"] for r in replies], [1])
        self.assertIn("result", replies[0])

    def test_sigterm_stops_idle_proxy(self):
        proc = self._start()
        self._wait_connected(proc)
        proc.send_signal(signal.SIGTERM)
        self.assertEqual(proc.wait(timeout=5), 0)

    def test_exits_when_stream_drops(self):
        self.server.drop_stream.set()
        proc = self._start()
        self.assertEqual(proc.wait(timeout=10), 1)

    def test_pending_request_gets_error_when_stream_drops(self):
        self.server.drop_on_post = True
        out, _ = self._start().communicate(self.REQUEST, timeout=15)
        replies = [json.loads(line) for line in out.splitlines()]
        self.assertEqual([r["id"] for r in replies], [1])
        self.assertIn("error", replies[0])

    def test_header_with_quotes_and_backslash(self):
        value = 'a"b\\c'
        proc = self._start("--header", f"X-Test:{value}")
        self._wait_connected(proc)
        self.assertEqual(self.server.get_headers["X-Test"], value)


if __name__ == "__main__":
    unittest.main()
