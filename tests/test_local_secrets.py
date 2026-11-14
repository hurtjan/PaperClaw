from __future__ import annotations

from pathlib import Path

import pytest

from paperclaw_mcp.config import Settings, read_local_yaml_value

S2_ENV_NAMES = ("PAPERCLAW_S2_API_KEY", "S2_API_KEY")


@pytest.fixture(autouse=True)
def clean_s2_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in S2_ENV_NAMES:
        monkeypatch.delenv(name, raising=False)


def _write_local(root: Path, text: str) -> None:
    (root / "paperclaw.local.yaml").write_text(text, encoding="utf-8")


def test_s2_key_is_read_from_local_yaml(tmp_path: Path) -> None:
    _write_local(tmp_path, "s2_api_key: abc123\n")
    assert Settings(tmp_path).s2_api_key == "abc123"


def test_local_yaml_parsing_ignores_comments_blanks_and_strips_quotes(tmp_path: Path) -> None:
    _write_local(tmp_path, "# local secrets\n\nother: x\n   s2_api_key:   'quoted-key'  \n")
    assert Settings(tmp_path).s2_api_key == "quoted-key"
    _write_local(tmp_path, 's2_api_key: "double"\n')
    assert Settings(tmp_path).s2_api_key == "double"


def test_commented_or_blank_local_value_is_unset(tmp_path: Path) -> None:
    _write_local(tmp_path, "# s2_api_key: hidden\ns2_api_key:\n")
    assert Settings(tmp_path).s2_api_key is None


@pytest.mark.parametrize("env_name", S2_ENV_NAMES)
def test_env_overrides_local_yaml(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env_name: str) -> None:
    _write_local(tmp_path, "s2_api_key: from-file\n")
    monkeypatch.setenv(env_name, "from-env")
    assert Settings(tmp_path).s2_api_key == "from-env"


def test_prefixed_env_wins_over_plain_env_and_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _write_local(tmp_path, "s2_api_key: from-file\n")
    monkeypatch.setenv("S2_API_KEY", "plain")
    monkeypatch.setenv("PAPERCLAW_S2_API_KEY", "prefixed")
    assert Settings(tmp_path).s2_api_key == "prefixed"


def test_missing_local_yaml_gives_none(tmp_path: Path) -> None:
    assert not (tmp_path / "paperclaw.local.yaml").exists()
    assert Settings(tmp_path).s2_api_key is None
    assert read_local_yaml_value(tmp_path / "paperclaw.local.yaml", "s2_api_key") is None
