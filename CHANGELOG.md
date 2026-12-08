# Changelog

## 1.3.0 — security release

**Upgrade strongly recommended for all users.** See [SECURITY.md](SECURITY.md) and the GitHub Security Advisory.

### Security
- The server is now **stdio only**. HTTP/SSE serving has been removed and cannot be re-enabled: `FASTMCP_TRANSPORT` set to anything other than `stdio`, a positional transport argument (e.g. `streamable-http`), or `--transport/--host/--port` makes `pyp6xer-mcp` exit with status 2. Programmatic `mcp.run(transport="http")`, `run_http_async()` and `http_app()` raise `TransportNotAllowed`.
- 1.2.1 and earlier releases (0.2.0–0.3.1, 1.2.0–1.2.1) always listened on `0.0.0.0` without authentication. That is fixed.
- Local file access is restricted to `.xer` files inside allowed directories (default: home directory; `--allow-dir` / `PYP6XER_ALLOWED_DIRS`). UNC/network paths and symlink escapes are refused; file size is capped (`PYP6XER_MAX_FILE_MB`, default 200).
- URL loading is disabled by default. When enabled with `--allow-url-fetch` / `PYP6XER_ALLOW_URL_FETCH=1`, only public HTTPS hosts are fetched, with no redirects, the connection pinned to the vetted IP, and a size cap.
- Removed the `/health`, `/metrics` and registry metadata HTTP routes and the `prometheus-client` dependency.
- The hosted endpoint `pyp6xer-mcp.fly.dev` has been retired; hosted install instructions are removed.

Thanks to Dmitry Sergeev (https://github.com/SergeevDmitry), who reported the hosted-endpoint issues, found with mcp-scanner (https://github.com/devlab-group/mcp-scanner).

### Changed
- `pyp6xer_write_file` requires an explicit `output_path` for schedules loaded from base64 or a URL.
- `pyp6xer_get_upload_url` now reports the active access policy.
- New CLI options: `--allow-dir`, `--allow-url-fetch`, `--version`.

### Migration
- **Hosted users** (`"type": "http"`, `https://pyp6xer-mcp.fly.dev/mcp`): switch to the local stdio configuration in the README.
- **Local users**: change your client config to `uvx --from "pyp6xer-mcp>=1.3.0" pyp6xer-mcp`. If your schedules live outside your home directory, add `--allow-dir <folder>`.
- **If you loaded schedules from URLs**: download them and pass a local path or `file_content`, or add `--allow-url-fetch`.
- **If you self-hosted over HTTP**: this is no longer supported. Run the server locally under your MCP client instead.
