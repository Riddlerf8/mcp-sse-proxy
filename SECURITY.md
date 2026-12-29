# Security Policy

## Reporting a vulnerability

If you find a security issue, please **do not** open a public GitHub issue.

Instead, email **security@riddlerf.com** with:
- Description of the vulnerability
- Steps to reproduce
- Potential impact

I'll acknowledge within 48 hours and work on a fix.

## Supported versions

| Version | Supported |
|---------|-----------|
| 0.1.x   | ✅        |

## Security considerations

- **Credentials in arguments:** Command-line arguments (including `--header` values) may be visible in process listings (`ps`). Use the `MCP_SSE_HEADERS` environment variable for sensitive tokens in production.
- **TLS:** The proxy uses Python's default TLS verification. Never disable certificate verification.
- **No credential logging:** The proxy never logs header values or request bodies. Diagnostic messages on stderr contain only connection status and error types.
- **Local by default:** The default URL points to `localhost`. When connecting to remote servers, use HTTPS.
