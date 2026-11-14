"""Drift guard for the per-host PaperClaw worker profiles.

The same two worker agents are defined for Codex (`.codex/agents/*.toml`),
oh-my-pi (`.omp/agents/*.md`) and Claude Code (`.claude/agents/*.md`). Their
prompt bodies must stay identical across hosts, every worker must be limited to
the four task-MCP methods, and the session-level MCP registrations must exist.
"""

from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CODEX_DIR = ROOT / ".codex" / "agents"
OMP_DIR = ROOT / ".omp" / "agents"
CLAUDE_DIR = ROOT / ".claude" / "agents"
# Claude-only agents that are not ingestion worker profiles.
NON_WORKER_AGENTS = {"paperclaw-query"}

TASK_METHODS = ["get_task", "read_task_lines", "submit_task", "renew_task_lease"]
TASK_MCP_TOOLS = sorted(f"mcp__paperclaw-task__{name}" for name in TASK_METHODS)
TASK_SERVER = "paperclaw-task"
COORDINATOR_SERVER = "paperclaw-coordinator"
AGENT_NAMES = [
    "paperclaw-worker-mini",
    "paperclaw-worker-standard",
    "paperclaw-worker-strong",
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _normalize_body(text: str) -> str:
    """Normalize line endings and trailing whitespace/blank lines."""
    lines = [line.rstrip() for line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n")]
    while lines and not lines[0]:
        lines.pop(0)
    while lines and not lines[-1]:
        lines.pop()
    return "\n".join(lines)


def _parse_scalar(value: str):
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
        return value[1:-1]
    if value.lower() == "true":
        return True
    if value.lower() == "false":
        return False
    return value


def _split_markdown(path: Path) -> tuple[dict, str]:
    """Return (frontmatter, body) for a Markdown agent file.

    Supports the small YAML subset the profiles use: `key: scalar` lines and
    `key:` followed by `  - item` list entries (items must be plain strings).
    """
    lines = path.read_text().replace("\r\n", "\n").split("\n")
    assert lines and lines[0] == "---", f"{path} must start with YAML frontmatter"
    end = lines.index("---", 1)
    frontmatter: dict = {}
    current_list: list | None = None
    for line in lines[1:end]:
        if not line.strip():
            continue
        item = re.match(r"^\s+-\s+(.*)$", line)
        if item:
            assert current_list is not None, f"{path}: list item outside a list: {line!r}"
            current_list.append(_parse_scalar(item.group(1)))
            continue
        key_match = re.match(r"^([A-Za-z][\w-]*):(?:\s+(.*))?$", line)
        assert key_match, f"{path}: unsupported frontmatter line: {line!r}"
        key, value = key_match.groups()
        if value is None or value == "":
            current_list = []
            frontmatter[key] = current_list
        else:
            current_list = None
            frontmatter[key] = _parse_scalar(value)
    return frontmatter, "\n".join(lines[end + 1 :])


def _split_tools(value) -> list[str]:
    if isinstance(value, str):
        return sorted(part.strip() for part in value.split(",") if part.strip())
    return sorted(value)


def _load_codex_agent(name: str) -> dict:
    return tomllib.loads((CODEX_DIR / f"{name}.toml").read_text())


def _bodies(name: str) -> dict[str, str]:
    return {
        "codex": _normalize_body(_load_codex_agent(name)["developer_instructions"]),
        "omp": _normalize_body(_split_markdown(OMP_DIR / f"{name}.md")[1]),
        "claude": _normalize_body(_split_markdown(CLAUDE_DIR / f"{name}.md")[1]),
    }


def _service_worker_agents() -> set[str]:
    source = (ROOT / "src" / "paperclaw_mcp" / "task_rules.py").read_text()
    return set(re.findall(r'"(paperclaw-worker-[a-z0-9-]+)"', source))


# ---------------------------------------------------------------------------
# a. Agent name sets
# ---------------------------------------------------------------------------


def test_host_dirs_define_same_agent_names() -> None:
    codex = {p.stem for p in CODEX_DIR.glob("*.toml")}
    omp = {p.stem for p in OMP_DIR.glob("*.md")}
    claude = {p.stem for p in CLAUDE_DIR.glob("*.md")} - NON_WORKER_AGENTS
    assert codex == omp == claude
    assert codex == set(AGENT_NAMES)


@pytest.mark.parametrize("name", AGENT_NAMES)
def test_agent_name_field_matches_file_name(name: str) -> None:
    assert _load_codex_agent(name)["name"] == name
    assert _split_markdown(OMP_DIR / f"{name}.md")[0]["name"] == name
    assert _split_markdown(CLAUDE_DIR / f"{name}.md")[0]["name"] == name


def test_every_service_worker_agent_has_a_profile_on_every_host() -> None:
    returned = _service_worker_agents()
    assert returned, "no worker_agent literals found in task_rules.py"
    for directory, suffix in ((CODEX_DIR, ".toml"), (OMP_DIR, ".md"), (CLAUDE_DIR, ".md")):
        for name in returned:
            assert (directory / f"{name}{suffix}").is_file(), f"{name} missing in {directory}"


def test_no_host_defines_a_profile_the_server_cannot_return() -> None:
    returned = _service_worker_agents()
    for label, directory, pattern in (
        ("codex", CODEX_DIR, "*.toml"),
        ("omp", OMP_DIR, "*.md"),
        ("claude", CLAUDE_DIR, "*.md"),
    ):
        defined = {p.stem for p in directory.glob(pattern)} - NON_WORKER_AGENTS
        assert defined == returned, (
            f"{label} profiles {sorted(defined)} differ from the worker_agent names "
            f"task_rules.py returns {sorted(returned)}"
        )


# ---------------------------------------------------------------------------
# b. Codex MCP allowlists mirror the session-level task server
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", AGENT_NAMES)
def test_codex_agent_task_server_matches_session_config(name: str) -> None:
    session = tomllib.loads((ROOT / ".codex" / "config.toml").read_text())
    expected = session["mcp_servers"][TASK_SERVER]
    actual = _load_codex_agent(name)["mcp_servers"][TASK_SERVER]
    assert sorted(actual["enabled_tools"]) == sorted(TASK_METHODS)
    assert len(actual["enabled_tools"]) == len(TASK_METHODS)
    for key in ("command", "args", "cwd", "env"):
        assert actual.get(key) == expected.get(key), key
    assert set(_load_codex_agent(name)["mcp_servers"]) == {TASK_SERVER}


# ---------------------------------------------------------------------------
# c. OMP and Claude Code tool allowlists
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", AGENT_NAMES)
def test_omp_agent_tools_are_exactly_task_tools(name: str) -> None:
    frontmatter, _ = _split_markdown(OMP_DIR / f"{name}.md")
    assert _split_tools(frontmatter["tools"]) == TASK_MCP_TOOLS


@pytest.mark.parametrize("name", AGENT_NAMES)
def test_claude_agent_tools_and_isolation(name: str) -> None:
    frontmatter, _ = _split_markdown(CLAUDE_DIR / f"{name}.md")
    assert _split_tools(frontmatter["tools"]) == TASK_MCP_TOOLS
    assert frontmatter["mcpServers"] == [TASK_SERVER]
    assert frontmatter["omitClaudeMd"] is True


# ---------------------------------------------------------------------------
# d. Prompt bodies are identical across hosts
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", AGENT_NAMES)
def test_prompt_bodies_identical_across_hosts(name: str) -> None:
    bodies = _bodies(name)
    assert bodies["codex"], "empty prompt body"
    assert bodies["omp"] == bodies["codex"], "OMP body drifted from Codex"
    assert bodies["claude"] == bodies["codex"], "Claude body drifted from Codex"


@pytest.mark.parametrize("name", AGENT_NAMES)
def test_prompt_bodies_use_bare_task_method_names(name: str) -> None:
    body = _bodies(name)["codex"]
    for method in TASK_METHODS:
        assert method in body
    assert "mcp__" not in body, "keep prompt bodies host-neutral (bare method names)"


@pytest.mark.parametrize("name", AGENT_NAMES)
def test_prompt_bodies_contain_no_run_or_task_ids(name: str) -> None:
    id_pattern = re.compile(r"\b(?:run_[A-Za-z0-9]{8,}|t_[A-Za-z0-9]{5,})\b")
    for host, body in _bodies(name).items():
        assert not id_pattern.findall(body), f"{host} {name} prompt embeds a run or task ID"


@pytest.mark.parametrize("name", AGENT_NAMES)
def test_prompt_bodies_state_the_generic_waiver_rule(name: str) -> None:
    for host, body in _bodies(name).items():
        flat = " ".join(body.split())
        assert (
            "If your worker_instruction states that this run is authorized to proceed "
            "despite broader host tool visibility" in flat
        ), f"{host} {name} lacks the generic isolation-waiver rule"
        assert "you must still use only those four methods and your one assigned task" in flat
        assert "do not attempt the task: report the concrete unsupported-host isolation blocker" in flat


# ---------------------------------------------------------------------------
# e. Session-level registrations
# ---------------------------------------------------------------------------


def test_codex_session_config_registers_task_and_coordinator() -> None:
    servers = tomllib.loads((ROOT / ".codex" / "config.toml").read_text())["mcp_servers"]
    assert {TASK_SERVER, COORDINATOR_SERVER} <= set(servers)


@pytest.mark.parametrize("relative", [".omp/mcp.json", ".mcp.json"])
def test_json_session_configs_register_task_and_coordinator(relative: str) -> None:
    servers = json.loads((ROOT / relative).read_text())["mcpServers"]
    assert {TASK_SERVER, COORDINATOR_SERVER} <= set(servers)
