# PyP6Xer MCP Server

Maintained by BOUCH — custom tools and setup: paul@bouch.dev · [bouch.dev/products/pyp6xer-mcp](https://bouch.dev/products/pyp6xer-mcp)

<!-- mcp-name: io.github.paulieb89/pyp6xer-mcp -->

[![PyPI](https://img.shields.io/pypi/v/pyp6xer-mcp)](https://pypi.org/project/pyp6xer-mcp/)
[![SafeSkill](https://safeskill.dev/api/badge/paulieb89-pyp6xer-mcp)](https://safeskill.dev/scan/paulieb89-pyp6xer-mcp)
[![Glama](https://img.shields.io/badge/Glama-listed-orange?style=flat-square)](https://glama.ai/mcp/servers/paulieb89/pyp6xer-mcp)
[![Install in VS Code](https://img.shields.io/badge/VS_Code-Install_Server-0098FF?style=flat-square&logo=visualstudiocode&logoColor=white)](https://vscode.dev/redirect/mcp/install?name=pyp6xer&config=%7B%22type%22%3A%22stdio%22%2C%22command%22%3A%22uvx%22%2C%22args%22%3A%5B%22--from%22%2C%22pyp6xer-mcp%3E%3D1.3.0%22%2C%22pyp6xer-mcp%22%5D%7D)

AI-agent tools for Primavera P6 XER schedules. Load, analyse, compare, edit, and export `.xer` files from Claude, ChatGPT, Cursor, or any MCP-compatible client.

PyP6Xer MCP is workflow-oriented, not just a parser. Unlike basic XER readers, it gives AI agents the full project-controls loop: schedule health checks, critical path, delay comparison, progress updates, relationship edits, and write-back to XER.

> **Local only.** PyP6Xer MCP runs on your own machine over stdio. It does not open a network port, and there is no hosted version. See [Security](#security).

## Use cases

- Ask questions about a Primavera P6 XER schedule
- Run critical path and float analysis
- Compare baseline vs update XER files and identify slipping activities
- Run schedule quality and health checks
- Edit activity fields safely and batch-update progress
- Export modified XER files
- Analyse relationship changes between two XER snapshots
- Build AI workflows for delay analysis and project controls

## Example prompts

- *Load this XER and show the critical path.*
- *Compare baseline.xer and update-03.xer and list major slippages.*
- *Find activities with high float, missing logic, or long durations.*
- *Update activity A1020 to 60% complete and export the edited XER.*
- *Analyse relationship changes between two XER snapshots.*

## Connect

Requires [uv](https://docs.astral.sh/uv/). Your MCP client launches the server as a local stdio process.

### Local (uvx — no clone needed)

```json
{
  "mcpServers": {
    "pyp6xer": {
      "type": "stdio",
      "command": "uvx",
      "args": ["--from", "pyp6xer-mcp>=1.3.0", "pyp6xer-mcp"]
    }
  }
}
```

Claude Code: `claude mcp add pyp6xer -- uvx --from "pyp6xer-mcp>=1.3.0" pyp6xer-mcp`

### Local (from source)

```bash
git clone https://github.com/paulieb89/pyp6xer-mcp.git
cd pyp6xer-mcp
uv sync
```

```json
{
  "mcpServers": {
    "pyp6xer": {
      "type": "stdio",
      "command": "uv",
      "args": ["--directory", "/path/to/pyp6xer-mcp", "run", "pyp6xer-mcp"]
    }
  }
}
```

## Usage

```
1. pyp6xer_load_file       — load a .xer from a local path (inside the allowed folders) or base64 content
2. <analysis tools>        — analyse the loaded schedule
3. pyp6xer_write_file      — save edits to a .xer file (inside the allowed folders)
   pyp6xer_export_xer      — or get the edited file back as base64
```

Multiple files can be loaded simultaneously using different `cache_key` values.

### File access and options

By default the server can read and write **only `.xer` files inside your home directory**, and it **does not download from URLs**.

| Option | Environment variable | Effect |
|---|---|---|
| `--allow-dir DIR` (repeatable) | `PYP6XER_ALLOWED_DIRS` (separated by `:` on macOS/Linux, `;` on Windows) | Replace the default allowed folder(s) |
| `--allow-url-fetch` | `PYP6XER_ALLOW_URL_FETCH=1` | Let `pyp6xer_load_file` download `.xer` files from **public HTTPS** URLs (no redirects, no private/internal addresses) |
| — | `PYP6XER_MAX_FILE_MB` | Maximum file size (default 200 MB) |

Example: `"args": ["--from", "pyp6xer-mcp>=1.3.0", "pyp6xer-mcp", "--allow-dir", "D:/Projects/Schedules"]`

Call `pyp6xer_get_upload_url` from your client to see the active rules.

## Tools (29)

| Category | Tools |
|---|---|
| File | `load_file`, `list_projects`, `clear_cache`, `get_upload_url` |
| Activities | `list_activities`, `get_activity`, `search_activities`, `get_activity_schema` |
| Analysis | `critical_path`, `float_analysis`, `schedule_quality`, `schedule_health_check`, `slipping_activities`, `relationship_analysis`, `lookahead` |
| Progress / EVM | `progress_summary`, `earned_value` |
| Resources | `list_resources`, `resource_utilization` |
| Calendars | `list_calendars` |
| WBS | `wbs_analysis`, `work_package_summary` |
| Export | `export_csv`, `export_xer`, `compare_snapshots`, `generate_report` |
| Write | `update_activity`, `batch_update`, `write_file` |

All tool names are prefixed `pyp6xer_` to avoid conflicts when used alongside other MCP servers.

## Dependencies

- [fastmcp](https://github.com/jlowin/fastmcp) 3.2.4
- [xerparser](https://github.com/HassanEmam/PyP6Xer) ≥ 0.13.0
- [httpx](https://www.python-httpx.org/) ≥ 0.28.0

## Security

- **stdio only.** Since 1.3.0 the server cannot be run over HTTP/SSE. Legacy settings such as `FASTMCP_TRANSPORT=http` or `pyp6xer-mcp streamable-http` make it exit with an error instead of opening a port.
- **Upgrade from 1.2.1 and earlier.** Versions 0.2.0–0.3.1 and 1.2.0–1.2.1 start an unauthenticated HTTP server on all network interfaces. See [SECURITY.md](SECURITY.md) and the migration notes in [CHANGELOG.md](CHANGELOG.md).
- Report vulnerabilities privately — see [SECURITY.md](SECURITY.md).

## Licence

MIT
