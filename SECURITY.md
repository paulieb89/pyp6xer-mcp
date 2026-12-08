# Security Policy

## Supported versions

| Version | Supported |
|---|---|
| 1.3.x | ✅ |
| < 1.3.0 | ❌ — upgrade (see below) |

## Reporting a vulnerability

Please report privately — do **not** open a public issue.

- Preferred: GitHub private vulnerability reporting — [Report a vulnerability](https://github.com/paulieb89/pyp6xer-mcp/security/advisories/new)
- Or email **paul@bouch.dev** with "SECURITY" in the subject.

You should get an acknowledgement within 5 working days. We coordinate disclosure with reporters, publish a GitHub Security Advisory for confirmed issues, and credit reporters unless they prefer otherwise.

## Security model

pyp6xer-mcp is a **local, single-user MCP server**:

- It speaks MCP over **stdio only** and never opens a network listener. HTTP/SSE serving was removed in 1.3.0; legacy configuration (`FASTMCP_TRANSPORT=http`, `pyp6xer-mcp streamable-http`, `--transport/--host/--port`) makes it exit with an error. Running it behind a network bridge or proxy is not supported.
- **File access** is limited to `.xer` files (after resolving symlinks) inside the allowed directories: your home directory by default, or the folders given with `--allow-dir` / `PYP6XER_ALLOWED_DIRS`. Network (UNC) paths are refused. Files larger than `PYP6XER_MAX_FILE_MB` (default 200) are refused.
- **URL loading is off by default.** With `--allow-url-fetch` / `PYP6XER_ALLOW_URL_FETCH=1` it fetches only `https://` URLs on port 443 from hosts whose every address is public; the connection is pinned to the checked address, redirects are not followed, and size is capped. Proxy environment variables are not used.
- The MCP client (and the AI model driving it) can call any tool, so treat the allowed directories as readable and writable by that model.

## Upgrading from 1.2.1 or earlier

Versions **0.2.0, 0.3.0, 0.3.1, 1.2.0 and 1.2.1** start an unauthenticated HTTP server on all network interfaces (`0.0.0.0:8080` or `$PORT`) whenever `pyp6xer-mcp` is run, including when an MCP client launches it with a stdio configuration. Anyone who could reach that port could load `.xer` files from any path, make the machine fetch arbitrary URLs, and write files to any writable path. Versions 1.0.0 and 1.1.0 are affected when run with the `streamable-http` transport.

1. Upgrade: `uvx --from "pyp6xer-mcp>=1.3.0" pyp6xer-mcp` (or `pip install -U "pyp6xer-mcp>=1.3.0"`).
2. Make sure no old `pyp6xer-mcp` process is still running (it would be listening on port 8080).
3. Remove any `"type": "http"` configuration pointing at `pyp6xer-mcp.fly.dev` — that hosted service has been retired.
