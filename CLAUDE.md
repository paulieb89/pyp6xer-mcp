# CLAUDE.md — pyp6xer-mcp

AI agent instructions for working in this repo. See `/home/bch/dev/ops/OPS.md` for credentials, fleet overview, and release tooling.

## Repo shape

Single `server.py`. Wraps xerparser (PyP6Xer) for loading, analysing, and editing Oracle Primavera P6 `.xer` schedule files.
GitHub repo: `paulieb89/pyp6xer-mcp` (previously also on GitLab — GitLab is legacy, GitHub is canonical).
Disk path: `/home/bch/dev/00_RELEASE/p6-mcp-2/`

## Local only — no hosting

pyp6xer-mcp is a **stdio-only** local MCP server (since 1.3.0, security release).

- Do **not** add HTTP/SSE transports, `custom_route`s, a Dockerfile, `fly.toml`, or any deploy job. The hosted Fly apps (`pyp6xer-mcp`, `pyp6xer-api`, `p6-analyzer-demo`) are retired and must not be recreated.
- `StdioOnlyFastMCP` refuses network transports and `main()` fails closed on legacy config (`FASTMCP_TRANSPORT`, `--transport/--host/--port`). Keep `tests/test_security.py` green.
- File access goes through `_resolve_local_xer()` (`.xer` only, inside `POLICY.allowed_dirs`); URL loading goes through `_fetch_xer_url()` (opt-in, public HTTPS only). Never call `open()` or `httpx` on caller-supplied input directly.
- Security reports: see `SECURITY.md`. Keep fixes private (GHSA private fork) until release.

## Version bump

1. Update `version` in `pyproject.toml` and `__version__` in `server.py`
2. Update `CHANGELOG.md`
3. Commit, tag `vX.Y.Z`, push + push tags, then publish a GitHub Release
4. GitHub Actions runs tests and publishes to PyPI on release
5. Cut a new Glama release

## Do not

- Do not reintroduce HTTP serving or hosting/deploy automation
- Do not commit `.xer` sample files — they are gitignored (`samples/`); tests generate synthetic XER via `tests/xer_factory.py`
- Do not use the GitLab repo — it is legacy
- Do not commit API keys — no secrets are required for this server
