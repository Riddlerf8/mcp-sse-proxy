# mcp-sse-proxy

A Python proxy that bridges **stdio-based MCP clients** (such as [Claude Code](https://docs.anthropic.com/en/docs/claude-code), [OpenCode](https://github.com/opencode-ai/opencode), or any client speaking [MCP](https://modelcontextprotocol.io/) over stdin/stdout) to **MCP servers that use the SSE transport**.

## The problem

The MCP specification defines two transports: **stdio** and **SSE**. Most MCP clients speak stdio — they launch a subprocess and communicate over its stdin/stdout. Some MCP servers, however, only expose an SSE endpoint. This proxy sits between them:

```
┌──────────────┐  stdio   ┌───────────────┐  HTTP/SSE  ┌────────────────┐
│  MCP Client  │ ───────► │ mcp-sse-proxy │ ─────────► │  MCP Server    │
│ (Claude Code)│ ◄─────── │               │ ◄───────── │  (SSE transport│
└──────────────┘  stdio   └───────────────┘  HTTP/SSE  └────────────────┘
```

**Supports both server styles:** servers that return JSON-RPC responses in the HTTP POST body (status 200), and standard MCP SSE servers that accept POSTs with 202 and deliver all responses — including replies — over the SSE stream.

## Install

Requires Python 3.10+. No external dependencies — uses only the standard library.

```bash
git clone https://github.com/Riddlerf8/mcp-sse-proxy.git
cd mcp-sse-proxy
# Optional: install as a CLI tool
pip install .
```

Or just download `mcp_sse_proxy.py` — it's a single self-contained file.

## Usage

### Direct

```bash
# Point at your MCP server's SSE endpoint
python mcp_sse_proxy.py --url http://localhost:8080/mcp/sse

# With authentication
python mcp_sse_proxy.py \
  --url https://mcp.example.com/sse \
  --header "Authorization:Bearer YOUR_TOKEN"
```

### With Claude Code

Add to your Claude Code MCP configuration (`~/.claude.json`):

```json
{
  "mcpServers": {
    "my-server": {
      "command": "python",
      "args": [
        "/path/to/mcp_sse_proxy.py",
        "--url", "http://localhost:8080/mcp/sse"
      ]
    }
  }
}
```

If your server requires authentication:

```json
{
  "mcpServers": {
    "my-server": {
      "command": "python",
      "args": [
        "/path/to/mcp_sse_proxy.py",
        "--url", "http://localhost:8080/mcp/sse",
        "--header", "Authorization:Bearer YOUR_TOKEN"
      ]
    }
  }
}
```

### Through an SSH tunnel

If your MCP server is on a remote machine:

```bash
# Terminal 1: open the tunnel
ssh -L 8080:localhost:8080 user@remote-host -N

# Terminal 2: run the proxy against the tunnel
python mcp_sse_proxy.py --url http://localhost:8080/mcp/sse
```

## Configuration

All options can be set via CLI flags or environment variables:

| Flag | Env var | Default | Description |
|------|---------|---------|-------------|
| `--url` | `MCP_SSE_URL` | `http://localhost:8080/mcp/sse` | SSE endpoint URL |
| `--header` | `MCP_SSE_HEADERS` | — | Extra HTTP headers (repeatable flag; comma-separated env) |
| `--timeout` | `MCP_SSE_TIMEOUT` | `30` | POST request timeout (seconds) |
| `--connect-timeout` | `MCP_SSE_CONNECT_TIMEOUT` | `15` | SSE connection timeout (seconds) |
| `--quiet` | `MCP_SSE_QUIET` | `false` | Suppress diagnostic messages |

### Environment variables

```bash
export MCP_SSE_URL="http://localhost:8080/mcp/sse"
export MCP_SSE_HEADERS="Authorization:Bearer tok_xxx"
export MCP_SSE_TIMEOUT=60
```

## How it works

1. Opens an SSE connection (GET) to the server's SSE endpoint.
2. Reads the first SSE event, which must be `event: endpoint` with the POST URL as data.
3. Skips any premature server notifications (some servers send `initialized` before the client does).
4. Starts a background thread to relay server-initiated SSE notifications to stdout.
5. Reads JSON-RPC messages from stdin, POSTs them to the server, and writes JSON response bodies to stdout (responses arriving via SSE are forwarded by step 4).
6. On stdin EOF or SIGINT/SIGTERM, closes the connection cleanly.

## Limitations

- **No streamable HTTP transport.** This proxy implements the SSE transport only, not the newer streamable HTTP transport from the MCP spec.
- **Single connection.** One proxy instance handles one SSE session. Run multiple instances for multiple sessions.
- **No automatic reconnection during a session.** If the SSE stream drops mid-session, the proxy exits. The calling client is expected to restart it.
- **Standard library only.** Uses `urllib` instead of a dedicated HTTP client. This keeps dependencies at zero but means no HTTP/2 or connection pooling.

## Running tests

```bash
python -m pytest tests/ -v
# or without pytest:
python -m unittest tests.test_proxy -v
```

Tests use a local mock MCP server — no external services needed.

## License

MIT — see [LICENSE](LICENSE).
