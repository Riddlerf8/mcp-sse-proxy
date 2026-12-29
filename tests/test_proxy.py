#!/usr/bin/env python3
"""Tests for mcp-sse-proxy using a local mock MCP server."""

import http.server
import json
import os
import queue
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
    - POST /mcp/messages/<session_id> → JSON-RPC response in body
    """

    def __init__(self, port: int = 0):
        self.port = port
        self.received_requests: list[dict] = []
        self.custom_response: dict | None = None
        self.sse_clients: list = []
        self._server: http.server.HTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._session_counter = 0

    def start(self) -> int:
        parent = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass  # Suppress request logs

            def do_GET(self):
                if self.path == "/mcp/sse":
                    parent._session_counter += 1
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

                    # Keep connection open until client disconnects
                    try:
                        while True:
                            time.sleep(0.1)
                    except (BrokenPipeError, ConnectionResetError, OSError):
                        pass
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

    def _run_proxy(self, stdin_data: str, timeout: float = 8.0, expected_lines: int = 1) -> tuple[str, str, int]:
        """Run the proxy as a subprocess, send input, return (stdout, stderr, returncode).

        Waits for `expected_lines` of stdout output (or timeout), then kills the proxy.
        This is necessary because the proxy keeps the SSE connection open until stdin closes,
        and stdin close races with the subprocess response time.
        """
        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp_sse_proxy.py")
        proc = subprocess.Popen(
            [sys.executable, script, "--url", self.url],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        # Write input and close stdin
        proc.stdin.write(stdin_data.encode())
        proc.stdin.close()

        # Read expected number of lines with timeout
        stdout_lines = []
        deadline = time.time() + timeout

        import selectors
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
        self.assertIn("0.1.0", result.stdout)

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

        # Wait for one stdout line, then kill
        import selectors
        sel = selectors.DefaultSelector()
        sel.register(proc.stdout, selectors.EVENT_READ)
        ready = sel.select(timeout=5.0)
        if ready:
            proc.stdout.readline()
        sel.close()

        proc.kill()
        _, stderr = proc.communicate(timeout=3)

        self.assertEqual(stderr.decode().strip(), "")


if __name__ == "__main__":
    unittest.main()
