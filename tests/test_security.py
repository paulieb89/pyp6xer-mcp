"""Security regression tests for the 1.3.0 local-only hardening.

Covers: stdio-only transport (fail closed on legacy HTTP configuration),
local file-access restrictions, URL fetching disabled by default and SSRF
guards when enabled, and end-to-end tool behaviour via an in-memory client.
"""
import asyncio
import base64
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(__file__))
from xer_factory import build_xer  # noqa: E402

import server  # noqa: E402
from server import AccessPolicy, TransportNotAllowed  # noqa: E402


@pytest.fixture
def allowed(tmp_path, monkeypatch):
    """Restrict POLICY to a temp 'allowed' dir; return (allowed_dir, outside_dir)."""
    allowed_dir = tmp_path / "allowed"
    outside_dir = tmp_path / "outside"
    allowed_dir.mkdir()
    outside_dir.mkdir()
    monkeypatch.setattr(server, "POLICY", AccessPolicy.from_sources([str(allowed_dir)], environ={}))
    return allowed_dir, outside_dir


# ---------------------------------------------------------------------------
# Transport: stdio only, fail closed
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("argv", [
    ["streamable-http"], ["sse"], ["http"],
    ["--transport", "http"], ["--transport", "streamable-http"],
    ["--host", "0.0.0.0"], ["--port", "8080"],
])
def test_main_refuses_legacy_http_arguments(argv, monkeypatch, capsys):
    monkeypatch.delenv("FASTMCP_TRANSPORT", raising=False)
    with pytest.raises(SystemExit) as exc:
        server.main(argv)
    assert exc.value.code == 2
    assert "refusing to start" in capsys.readouterr().err


@pytest.mark.parametrize("value", ["http", "streamable-http", "sse", "HTTP"])
def test_main_refuses_legacy_transport_env(value, monkeypatch, capsys):
    monkeypatch.setenv("FASTMCP_TRANSPORT", value)
    with pytest.raises(SystemExit) as exc:
        server.main([])
    assert exc.value.code == 2
    assert "FASTMCP_TRANSPORT" in capsys.readouterr().err


@pytest.mark.parametrize("transport", ["http", "streamable-http", "sse"])
def test_run_async_refuses_network_transports(transport):
    with pytest.raises(TransportNotAllowed):
        asyncio.run(server.mcp.run_async(transport=transport))


def test_run_async_default_follows_legacy_setting_and_refuses(monkeypatch):
    import fastmcp
    monkeypatch.setattr(fastmcp.settings, "transport", "http")
    with pytest.raises(TransportNotAllowed):
        asyncio.run(server.mcp.run_async())


def test_http_app_and_run_http_async_refused():
    with pytest.raises(TransportNotAllowed):
        server.mcp.http_app()
    with pytest.raises(TransportNotAllowed):
        asyncio.run(server.mcp.run_http_async())


def test_no_http_dependencies_or_routes_left():
    src = open(server.__file__, encoding="utf-8").read()
    assert "custom_route" not in src
    assert "prometheus" not in src.lower()
    assert "0.0.0.0" not in src


def test_main_invalid_allow_dir_exits(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("FASTMCP_TRANSPORT", raising=False)
    with pytest.raises(SystemExit) as exc:
        server.main(["--allow-dir", str(tmp_path / "missing")])
    assert exc.value.code == 2


# ---------------------------------------------------------------------------
# Access policy resolution
# ---------------------------------------------------------------------------

def test_policy_defaults_to_home_and_no_url_fetch():
    p = AccessPolicy.from_sources(environ={})
    assert [str(d) for d in p.allowed_dirs] == [str(server.Path.home().resolve())]
    assert p.allow_url_fetch is False


def test_policy_reads_env(tmp_path):
    p = AccessPolicy.from_sources(environ={
        "PYP6XER_ALLOWED_DIRS": str(tmp_path), "PYP6XER_ALLOW_URL_FETCH": "1",
    })
    assert p.allowed_dirs == [tmp_path.resolve()]
    assert p.allow_url_fetch is True


def test_policy_rejects_unc_dirs():
    with pytest.raises(ValueError):
        AccessPolicy.from_sources([r"\\server\share"], environ={})


# ---------------------------------------------------------------------------
# Local file access
# ---------------------------------------------------------------------------

def test_read_xer_inside_allowed_dir(allowed):
    a, _ = allowed
    f = a / "plan.xer"
    f.write_text(build_xer(10))
    assert server._resolve_local_xer(str(f), for_write=False) == f.resolve()


def test_read_outside_allowed_dir_denied(allowed):
    _, o = allowed
    f = o / "plan.xer"
    f.write_text(build_xer(10))
    with pytest.raises(PermissionError, match="outside the allowed"):
        server._resolve_local_xer(str(f), for_write=False)


def test_traversal_out_of_allowed_dir_denied(allowed):
    a, o = allowed
    (o / "plan.xer").write_text(build_xer(10))
    with pytest.raises(PermissionError):
        server._resolve_local_xer(str(a / ".." / "outside" / "plan.xer"), for_write=False)


@pytest.mark.parametrize("name", ["secret.txt", ".bashrc", "plan.xer.bak", "id_rsa"])
def test_non_xer_files_denied(allowed, name):
    a, _ = allowed
    (a / name).write_text("x")
    with pytest.raises(PermissionError, match=".xer"):
        server._resolve_local_xer(str(a / name), for_write=False)
    with pytest.raises(PermissionError):
        server._resolve_local_xer(str(a / name), for_write=True)


@pytest.mark.skipif(os.name == "nt", reason="symlinks need privileges on Windows")
def test_symlink_escapes_denied(allowed):
    a, o = allowed
    (o / "secret.txt").write_text("top secret")
    (o / "other.xer").write_text(build_xer(10))
    (a / "evil.xer").symlink_to(o / "secret.txt")
    (a / "link.xer").symlink_to(o / "other.xer")
    with pytest.raises(PermissionError):
        server._resolve_local_xer(str(a / "evil.xer"), for_write=False)
    with pytest.raises(PermissionError):
        server._resolve_local_xer(str(a / "link.xer"), for_write=False)
    with pytest.raises(PermissionError):
        server._resolve_local_xer(str(a / "link.xer"), for_write=True)


@pytest.mark.parametrize("p", [r"\\attacker\share\plan.xer", "//attacker/share/plan.xer", "file:///etc/plan.xer"])
def test_network_and_uri_paths_denied(allowed, p):
    with pytest.raises(PermissionError):
        server._resolve_local_xer(p, for_write=False)


def test_write_rules(allowed):
    a, o = allowed
    assert server._resolve_local_xer(str(a / "new.xer"), for_write=True) == (a / "new.xer").resolve()
    (a / "dir.xer").mkdir()
    with pytest.raises(PermissionError):
        server._resolve_local_xer(str(a / "dir.xer"), for_write=True)
    with pytest.raises(FileNotFoundError):
        server._resolve_local_xer(str(a / "nope" / "new.xer"), for_write=True)
    with pytest.raises(PermissionError):
        server._resolve_local_xer(str(o / "new.xer"), for_write=True)


def test_size_limit(allowed, monkeypatch):
    a, _ = allowed
    f = a / "big.xer"
    f.write_text(build_xer(10))
    monkeypatch.setattr(server.POLICY, "max_bytes", 100)
    with pytest.raises(ValueError, match="limit"):
        server._resolve_local_xer(str(f), for_write=False)
    with pytest.raises(ValueError, match="limit"):
        server._load_xer_content(None, base64.b64encode(f.read_bytes()).decode())


# ---------------------------------------------------------------------------
# URL fetching
# ---------------------------------------------------------------------------

def test_url_fetch_disabled_by_default(allowed):
    with pytest.raises(PermissionError, match="disabled"):
        server._load_xer_content("https://example.com/plan.xer", None)
    with pytest.raises(PermissionError, match="disabled"):
        server._load_xer_content("http://169.254.169.254/latest/meta-data", None)


@pytest.mark.parametrize("url", [
    "http://example.com/plan.xer",
    "ftp://example.com/plan.xer",
    "https://user:pw@example.com/plan.xer",
    "https://example.com:8443/plan.xer",
    "https://127.0.0.1/plan.xer",
    "https://localhost/plan.xer",
    "https://10.1.2.3/plan.xer",
    "https://192.168.1.10/plan.xer",
    "https://169.254.169.254/latest/meta-data",
    "https://[::1]/plan.xer",
    "https://[::ffff:127.0.0.1]/plan.xer",
    "https://0.0.0.0/plan.xer",
])
def test_url_fetch_guards_when_enabled(allowed, monkeypatch, url):
    monkeypatch.setattr(server.POLICY, "allow_url_fetch", True)
    with pytest.raises((PermissionError, ValueError)):
        server._fetch_xer_url(url)


# ---------------------------------------------------------------------------
# End to end through the MCP protocol (in-memory client)
# ---------------------------------------------------------------------------

def _text(result):
    return result.content[0].text


def test_tools_end_to_end(allowed):
    from fastmcp import Client

    a, o = allowed
    src = a / "baseline.xer"
    src.write_text(build_xer(60), encoding="cp1252", newline="")
    (o / "secret.xer").write_text(build_xer(5))
    (a / "notes.txt").write_text("hello")

    async def run():
        async with Client(server.mcp) as c:
            names = {t.name for t in await c.list_tools()}
            assert "pyp6xer_load_file" in names and "pyp6xer_write_file" in names

            r = json.loads(_text(await c.call_tool("pyp6xer_load_file", {"file_path": str(src)})))
            assert r["total_activities"] == 60

            cp = json.loads(_text(await c.call_tool("pyp6xer_critical_path", {})))
            assert cp

            exp = json.loads(_text(await c.call_tool("pyp6xer_export_xer", {})))
            assert base64.b64decode(exp["base64_content"]).startswith(b"ERMHDR")

            out = a / "edited.xer"
            w = json.loads(_text(await c.call_tool("pyp6xer_write_file", {"output_path": str(out)})))
            assert w["status"] == "written" and out.exists()

            for args in (
                {"file_path": str(o / "secret.xer")},
                {"file_path": str(a / "notes.txt")},
                {"file_path": "https://example.com/plan.xer"},
            ):
                res = await c.call_tool("pyp6xer_load_file", args, raise_on_error=False)
                assert res.is_error

            res = await c.call_tool("pyp6xer_write_file", {"output_path": str(o / "x.xer")}, raise_on_error=False)
            assert res.is_error and not (o / "x.xer").exists()

            res = await c.call_tool("pyp6xer_write_file", {"output_path": str(a / "x.txt")}, raise_on_error=False)
            assert res.is_error and not (a / "x.txt").exists()

            b64 = base64.b64encode(src.read_bytes()).decode()
            await c.call_tool("pyp6xer_load_file", {"file_content": b64, "cache_key": "up"})
            res = await c.call_tool("pyp6xer_write_file", {"cache_key": "up"}, raise_on_error=False)
            assert res.is_error

            info = json.loads(_text(await c.call_tool("pyp6xer_get_upload_url", {})))
            assert info["access_policy"]["url_fetch_enabled"] is False

    asyncio.run(run())
