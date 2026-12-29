# Contributing

Contributions are welcome! Here's how to get started.

## Development setup

```bash
git clone https://github.com/Riddlerf8/mcp-sse-proxy.git
cd mcp-sse-proxy
python -m venv venv
source venv/bin/activate  # or venv\Scripts\activate on Windows
```

No dependencies to install — the project uses only the Python standard library.

## Running tests

```bash
python -m pytest tests/ -v
# or
python -m unittest tests.test_proxy -v
```

Tests use a local mock server and don't need any external services.

## Submitting changes

1. Fork the repository.
2. Create a feature branch from `main`.
3. Make your changes and add tests if applicable.
4. Run the tests and make sure they pass.
5. Submit a pull request.

## Guidelines

- Keep the zero-dependency constraint — standard library only.
- One file (`mcp_sse_proxy.py`) is the entire proxy. Keep it that way.
- Don't add features that require specific MCP server implementations.
- Never commit credentials, API keys, or personal configuration.

## Reporting bugs

Open an issue with:
- Python version
- Operating system
- Steps to reproduce
- Expected vs actual behavior

## Code of conduct

Be respectful and constructive. That's it.
