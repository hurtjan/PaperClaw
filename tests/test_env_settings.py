from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

import pytest

from paperclaw_mcp import server
from paperclaw_mcp.config import Settings, env_value

REPO_ROOT = Path(__file__).resolve().parents[1]
MCP_CONFIG = REPO_ROOT / ".mcp.json"
CLAUDE_SETTINGS = REPO_ROOT / ".claude" / "settings.json"

ENV_NAMES = (
    "PAPERCLAW_PROJECT_ROOT",
    "PAPERCLAW_CORPUS_DATABASE",
    "PAPERCLAW_DEBUG",
    "PAPERCLAW_TASK_LEASE_SECONDS",
)
BLANK_VALUES = [None, "", " ", "  \t ", "\n"]
SERVER_NAMES = ("paperclaw-coordinator", "paperclaw-task", "paperclaw-query")
REQUIRED_SERVER_ENV = {
    "PAPERCLAW_PROJECT_ROOT": "${PAPERCLAW_PROJECT_ROOT:-.}",
    "PAPERCLAW_CORPUS_DATABASE": "${PAPERCLAW_CORPUS_DATABASE:-}",
}
_EXPANSION = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)


def _set(monkeypatch: pytest.MonkeyPatch, name: str, value: str | None) -> None:
    if value is None:
        monkeypatch.delenv(name, raising=False)
    else:
        monkeypatch.setenv(name, value)


def _expand(value: str, environ: dict[str, str]) -> str:
    """Mimic Claude Code's ${VAR} / ${VAR:-default} expansion for a set-or-unset parent env."""
    return _EXPANSION.sub(lambda m: environ.get(m.group(1), m.group(2) or ""), value)


def _mcp_servers() -> dict[str, dict]:
    return json.loads(MCP_CONFIG.read_text())["mcpServers"]


def _tool_names(factory) -> set[str]:
    return {tool.name for tool in asyncio.run(factory().list_tools())}


# --- helper -----------------------------------------------------------------


@pytest.mark.parametrize("blank", BLANK_VALUES)
def test_env_value_treats_blank_like_unset(monkeypatch: pytest.MonkeyPatch, blank: str | None) -> None:
    _set(monkeypatch, "PAPERCLAW_DEBUG", blank)
    assert env_value("PAPERCLAW_DEBUG") is None
    assert env_value("PAPERCLAW_DEBUG", "fallback") == "fallback"


def test_env_value_returns_set_value_unchanged(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PAPERCLAW_DEBUG", " 1 ")
    assert env_value("PAPERCLAW_DEBUG", "fallback") == " 1 "


# --- per-variable defaults and overrides ------------------------------------


@pytest.mark.parametrize("blank", BLANK_VALUES)
def test_project_root_blank_uses_default(monkeypatch: pytest.MonkeyPatch, blank: str | None) -> None:
    _set(monkeypatch, "PAPERCLAW_PROJECT_ROOT", blank)
    assert server._project_root() == Path(".")


def test_project_root_set_value_is_used(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    assert server._project_root() == tmp_path
    assert server._server_settings().root == tmp_path


@pytest.mark.parametrize("blank", BLANK_VALUES)
def test_corpus_database_blank_uses_default(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, blank: str | None) -> None:
    _set(monkeypatch, "PAPERCLAW_CORPUS_DATABASE", blank)
    assert Settings(tmp_path).corpus_database == tmp_path / "data" / "corpus.duckdb"


def test_corpus_database_set_value_is_used(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    override = tmp_path / "elsewhere" / "corpus.duckdb"
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", str(override))
    assert Settings(tmp_path / "root").corpus_database == override


def test_corpus_database_expands_user(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("PAPERCLAW_CORPUS_DATABASE", "~/corpus.duckdb")
    assert Settings(tmp_path).corpus_database == tmp_path / "corpus.duckdb"


@pytest.mark.parametrize("blank", BLANK_VALUES)
def test_debug_blank_is_disabled(monkeypatch: pytest.MonkeyPatch, blank: str | None) -> None:
    _set(monkeypatch, "PAPERCLAW_DEBUG", blank)
    assert server._server_settings().debug is False


@pytest.mark.parametrize(("value", "expected"), [("1", True), ("0", False), ("true", False)])
def test_debug_set_value_is_used(monkeypatch: pytest.MonkeyPatch, value: str, expected: bool) -> None:
    monkeypatch.setenv("PAPERCLAW_DEBUG", value)
    assert server._server_settings().debug is expected


@pytest.mark.parametrize("blank", BLANK_VALUES)
def test_task_lease_seconds_blank_uses_default(monkeypatch: pytest.MonkeyPatch, blank: str | None) -> None:
    _set(monkeypatch, "PAPERCLAW_TASK_LEASE_SECONDS", blank)
    assert server._server_settings().task_lease_seconds == 300


def test_task_lease_seconds_set_value_is_used(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PAPERCLAW_TASK_LEASE_SECONDS", "45")
    assert server._server_settings().task_lease_seconds == 45


def test_task_lease_seconds_invalid_values_still_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PAPERCLAW_TASK_LEASE_SECONDS", "soon")
    with pytest.raises(ValueError):
        server._server_settings()
    monkeypatch.setenv("PAPERCLAW_TASK_LEASE_SECONDS", "0")
    with pytest.raises(ValueError, match="task_lease_seconds must be positive"):
        server._server_settings()


def test_all_blank_environment_matches_unset_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    unset = server._server_settings()
    for name in ENV_NAMES:
        monkeypatch.setenv(name, "")
    assert server._server_settings() == unset == Settings(Path("."), debug=False, task_lease_seconds=300)
    assert unset.corpus_database == Path(".") / "data" / "corpus.duckdb"


# --- .mcp.json ---------------------------------------------------------------


def test_mcp_config_registers_the_three_servers_as_uv_stdio() -> None:
    servers = _mcp_servers()
    assert set(servers) == set(SERVER_NAMES)
    for name, spec in servers.items():
        assert spec["type"] == "stdio"
        assert spec["command"] == "uv"
        assert spec["args"] == ["run", name]


@pytest.mark.parametrize("name", SERVER_NAMES)
def test_mcp_config_server_env_forwards_root_and_database_without_uv_cache(name: str) -> None:
    env = _mcp_servers()[name]["env"]
    for key, expected in REQUIRED_SERVER_ENV.items():
        assert env[key] == expected
    # Claude Code does not sandbox MCP servers, so uv's own cache location applies.
    assert "UV_CACHE_DIR" not in env


@pytest.mark.parametrize("name", ("paperclaw-coordinator", "paperclaw-task"))
def test_mcp_config_service_servers_forward_optional_debug_and_lease(name: str) -> None:
    env = _mcp_servers()[name]["env"]
    assert env["PAPERCLAW_DEBUG"] == "${PAPERCLAW_DEBUG:-}"
    assert env["PAPERCLAW_TASK_LEASE_SECONDS"] == "${PAPERCLAW_TASK_LEASE_SECONDS:-}"
    assert env["PAPERCLAW_MAX_ATTEMPT_SECONDS"] == "${PAPERCLAW_MAX_ATTEMPT_SECONDS:-}"
    assert env["PAPERCLAW_OFFER_SECONDS"] == "${PAPERCLAW_OFFER_SECONDS:-}"


@pytest.mark.parametrize("name", SERVER_NAMES)
def test_mcp_config_env_only_uses_defaulted_expansions(name: str) -> None:
    for key, value in _mcp_servers()[name]["env"].items():
        assert _EXPANSION.fullmatch(value), f"{key} must be a single ${{VAR:-default}} expansion"
        assert ":-" in value, f"{key} needs a default so an unset host variable is not left literal"


@pytest.mark.parametrize("name", SERVER_NAMES)
def test_mcp_config_env_with_unset_host_env_resolves_to_defaults(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    for key, value in _mcp_servers()[name]["env"].items():
        if key in ENV_NAMES:
            monkeypatch.setenv(key, _expand(value, {}))
    assert server._project_root() == Path(".")
    settings = server._server_settings()
    assert settings == Settings(Path("."), debug=False, task_lease_seconds=300)
    assert settings.corpus_database == Path(".") / "data" / "corpus.duckdb"


def test_mcp_config_env_passes_host_values_through(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    parent = {
        "PAPERCLAW_PROJECT_ROOT": str(tmp_path / "project"),
        "PAPERCLAW_CORPUS_DATABASE": str(tmp_path / "shared" / "corpus.duckdb"),
        "PAPERCLAW_DEBUG": "1",
        "PAPERCLAW_TASK_LEASE_SECONDS": "60",
    }
    for key, value in _mcp_servers()["paperclaw-coordinator"]["env"].items():
        if key in ENV_NAMES:
            monkeypatch.setenv(key, _expand(value, parent))
    settings = server._server_settings()
    assert settings.root == tmp_path / "project"
    assert settings.debug is True
    assert settings.task_lease_seconds == 60
    assert settings.corpus_database == tmp_path / "shared" / "corpus.duckdb"


# --- .claude/settings.json ---------------------------------------------------


def test_claude_settings_is_valid_and_enables_the_project_servers() -> None:
    settings = json.loads(CLAUDE_SETTINGS.read_text())
    assert settings["enabledMcpjsonServers"] == list(SERVER_NAMES)


def test_claude_settings_allow_list_matches_server_tools(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("PAPERCLAW_PROJECT_ROOT", str(tmp_path))
    allow = json.loads(CLAUDE_SETTINGS.read_text())["permissions"]["allow"]
    assert len(allow) == len(set(allow))

    task_tools = _tool_names(server.task_server)
    assert task_tools == {"get_task", "read_task_lines", "submit_task", "renew_task_lease"}
    coordinator_tools = _tool_names(server.coordinator_server)

    expected = {f"mcp__paperclaw-task__{tool}" for tool in task_tools}
    expected |= {
        f"mcp__paperclaw-coordinator__{tool}"
        for tool in coordinator_tools - {"finalize_revision", "s2_fetch", "arxiv_fetch", "remove_publication", "identity_review_apply", "identity_review_undo", "run_authorize_finalize", "run_rerun_stage", "legacy_rerun", "legacy_rerun_undo"}
    }
    expected.add("mcp__paperclaw-query")  # every query tool is read-only
    assert set(allow) == expected


def test_claude_settings_never_allows_publication_or_broad_coordinator_rules() -> None:
    allow = json.loads(CLAUDE_SETTINGS.read_text())["permissions"]["allow"]
    assert "mcp__paperclaw-coordinator__finalize_revision" not in allow
    assert "mcp__paperclaw-coordinator__s2_fetch" not in allow  # network pull asks every time
    assert "mcp__paperclaw-coordinator__remove_publication" not in allow  # destructive, asks every time
    assert "mcp__paperclaw-coordinator__identity_review_apply" not in allow  # corpus write, asks every time
    assert "mcp__paperclaw-coordinator__identity_review_undo" not in allow
    assert "mcp__paperclaw-coordinator__run_authorize_finalize" not in allow  # enables corpus writes, asks every time
    assert "mcp__paperclaw-coordinator__legacy_rerun" not in allow  # spends tokens, asks every time
    assert "mcp__paperclaw-coordinator__legacy_rerun_undo" not in allow
    assert "mcp__paperclaw-coordinator" not in allow
    assert "mcp__paperclaw-coordinator__*" not in allow
    assert all(rule.startswith("mcp__paperclaw-") for rule in allow)


def test_offer_seconds_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PAPERCLAW_OFFER_SECONDS", "45")
    assert Settings(Path(".")).offer_seconds == 45
    monkeypatch.setenv("PAPERCLAW_OFFER_SECONDS", "  ")
    assert Settings(Path(".")).offer_seconds == 600


def test_max_attempt_seconds_blank_is_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PAPERCLAW_MAX_ATTEMPT_SECONDS", "")
    assert Settings(Path(".")).max_attempt_seconds == 3600
