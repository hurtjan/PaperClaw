import importlib.util
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

import pytest

GUARD = Path(__file__).resolve().parents[1] / "src" / "paperclaw_mcp" / "bash_guard.py"
spec = importlib.util.spec_from_file_location("bash_guard", GUARD)
bg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bg)

OUT = "$TMPDIR/paperclaw/out1.tsv"

ALLOWED = [
    "paperclaw search stranded --limit 3 | cut -f1,2",
    "paperclaw cited-by X --contexts | awk -F'\\t' '$4==\"contests\"' | cut -f1,6",
    "paperclaw sql 'select count(*) from publications'",
    "paperclaw guide",
    "paperclaw rank A B | head -20 | wc -l",
    "paperclaw refs X | jq -r '.id' | sort | uniq -c",
    "paperclaw search a 2>/dev/null; paperclaw search b",
    f"sed -n 1,50p {OUT}",
    f"grep -i foo {OUT} | head",
    f"cat < {OUT}",
    "paperclaw search a --limit=3 --no-stubs --json",
    "paperclaw related A B --method coupling --limit 5",
    "paperclaw guide --full",
    "awk -F'\\t' '$4>0.5 && /a|b/ {print $1}'",
    "paperclaw search a | grep -E 'x|y' | tr a-z A-Z",
    "paperclaw cited-by X | awk -F'\\t' '$4>0.5 && $2 ~ /a\\/b/ {print $1}'",
    "paperclaw search a | awk -F'|' '{print $1\"|\"$2}'",
    f"cat -n {OUT}",
    f"wc -l {OUT}",
]
DENIED = [
    "paperclaw sql 'select 1' > out.txt",
    "paperclaw search a > /tmp/x",
    "paperclaw ingest",
    "paperclaw cap",
    "paperclaw",
    "cat data/corpus.duckdb",
    "cat /x/data/corpus.duckdb",
    "grep foo data/corpus.duckdb",
    "duckdb data/corpus.duckdb",
    "python3 -c 1",
    "uv run pytest",
    "sh -c ls",
    "echo $(whoami)",
    "paperclaw search `id`",
    "cat <<EOF\nx\nEOF",
    "paperclaw search a; rm -rf x",
    "paperclaw search a &",
    "for i in 1 2; do paperclaw search $i; done",
    "paperclaw search $HOME",
    "paperclaw search a | awk 'BEGIN{system(\"ls\")}'",
    "paperclaw search a | awk '{print > \"f\"}'",
    "paperclaw search a | awk '{print | \"sh\"}'",
    "paperclaw search a | awk '{\"ls\" | getline x}'",
    "cat /etc/passwd",
    "cat ~/.ssh/id_rsa",
    "cat $TMPDIR/paperclaw/../x",
    "cat $TMPDIR/other/out1.tsv",
    "sed -i s/a/b/ x",
    "sed -n 1,5p README.md",
    "sort -o x y",
    "jq -f prog.jq",
    "paperclaw search 'unterminated",
    "cat -n /etc/passwd",
    "cat -b ~/.ssh/id_rsa",
    "wc -c /etc/passwd",
    "cat -d /etc/passwd",
    "cat --files0-from=x",
    "wc --files0-from=x",
    "sort --output=x y",
    "grep --file=x y",
    "grep -if x y",
    "jq --rawfile a /etc/passwd .",
    "jq --slurpfile a /etc/passwd .",
    "jq --from-file x",
    "jq -n -L /x .",
    "sed -n 1,2w x y",
    "uniq a b",
    "head -n 1 /etc/passwd",
    "cut -f1 /etc/passwd",
    "awk \"BEGIN{system\\\n(\\\"id\\\")}\"",
    "awk \"-\\\nf\" x",
    "cat\\\n /etc/passwd",
    "awk '/\"/{print > \"/tmp/x\"}'",
    "awk '/\"/ {print | \"sh\"}'",
    "awk '{print $1 > \"/tmp/x\"}'",
    "awk -e '{print}' /etc/passwd",
    "awk 'BEGIN{ARGV[1]=\"/etc/passwd\"}1'",
    "awk $'BEGIN{sys\\x74em(\"id\")}'",
    "awk \"BEGIN{sys$1tem(1)}\"",
    "awk 'BEGIN{x=\"unterminated}'",
    "cat $'\\x2fetc/passwd'",
    "cat $TMPDIR/paperclaw/out$1.tsv",
    "paperclaw search a\r; id",
    "awk 'BEGIN{ if (1) /\"/; system(\"id\"); x = \"/\" ; y = \"\\\"\" }'",
    "awk 'BEGIN{x = 1 / 2}'",
    "awk '{ print $1 } END { close(\"x\") }'",
    "awk '{ print ENVIRON[\"HOME\"] }'",
    "awk '{ print ARGV[1] }'",
    "awk '{ print PROCINFO[\"pid\"] }'",
    "awk '{ printf \"%s\", $1 > \"/tmp/x\" }'",
    f"grep {{x,/etc/passwd}} {OUT}",
    f"grep -e {{a,/etc/passwd}} {OUT}",
    f"head -n {{1,/etc/passwd}} {OUT}",
    "cut -f1 -d{x,/etc/passwd} " + OUT,
    f"grep * {OUT}",
    f"grep a? {OUT}",
    f"cat {OUT[:-5]}[0-9].tsv",
    "grep x ~",
    "grep =foo " + OUT,
    "!paperclaw schema",
    "paperclaw search a #x",
    "paperclaw search #x",
    f"< {OUT} paperclaw schema",
    "2>/dev/null paperclaw schema",
    "> /dev/null paperclaw schema",
    "paperclaw search a --lim 3",
    "paperclaw search a --limit=3 --bogus",
    "paperclaw --json search a",
    "paperclaw sql 'select 1' --max-row 5",
    "paperclaw guide --json",
    "grep a /private/tmp/paperclaw/out1.tsv",
    "grep a /var/folders/zz/T/paperclaw/out1.tsv",
    "sort -t$'\\t' -k2 " + OUT,
    "env paperclaw search a",
    "FOO=1 paperclaw search a",
]


@pytest.mark.parametrize("cmd", ALLOWED)
def test_allowed(cmd):
    bg.check(cmd)


@pytest.mark.parametrize("cmd", DENIED)
def test_denied(cmd):
    with pytest.raises(bg.Deny):
        bg.check(cmd)


def _inner(cmd):
    parts = shlex.split(bg.rewrite(cmd))
    assert parts[1:3] == [str(GUARD), "--run"] and len(parts) == 4
    return parts[3]


def test_rewrite_shape():
    pc = shlex.quote(bg.PAPERCLAW_ABS)
    assert _inner("paperclaw search a | cut -f1") == "{ " + pc + " search a | cut -f1\n} 2>&1 | " + pc + " cap"
    assert _inner("paperclaw search a; paperclaw guide").count(pc) == 3


needs_sandbox = pytest.mark.skipif(not bg.sandbox_available(), reason="macOS sandbox-exec only")


@needs_sandbox
def test_decide_json():
    ok = bg.decide({"tool_name": "Bash", "tool_input": {"command": "paperclaw guide"}})
    assert ok["permissionDecision"] == "allow" and "--run" in ok["updatedInput"]["command"]
    no = bg.decide({"tool_name": "Bash", "tool_input": {"command": "rm -rf x"}})
    assert no["permissionDecision"] == "deny" and "allowed" in no["permissionDecisionReason"]
    for tool in ("Read", "Write", "Edit"):
        assert bg.decide({"tool_name": tool, "tool_input": {}})["permissionDecision"] == "deny"


def test_denies_without_sandbox(monkeypatch):
    monkeypatch.setattr(bg, "sandbox_available", lambda: False)
    r = bg.decide({"tool_name": "Bash", "tool_input": {"command": "paperclaw guide"}})
    assert r["permissionDecision"] == "deny" and "sandbox" in r["permissionDecisionReason"]


def test_main_process_fails_closed():
    r = subprocess.run([sys.executable, str(GUARD)], input="not json", capture_output=True, text=True)
    assert json.loads(r.stdout)["hookSpecificOutput"]["permissionDecision"] == "deny"


def test_paperclaw_options_mirror_cli():
    cli = pytest.importorskip("paperclaw_mcp.cli")
    sub = next(a for a in cli._parser()._actions if a.choices).choices
    assert set(sub) - {"cap"} == bg.SUBCOMMANDS
    for name, sp in sub.items():
        if name == "cap":
            continue
        opts = {o for a in sp._actions for o in a.option_strings if o.startswith("--")} - {"--help", "--json"}
        assert opts == bg.PAPERCLAW_OPTS[name], name


def _sandbox(inner, **kw):
    return subprocess.run([sys.executable, str(GUARD), "--run", inner], capture_output=True, text=True, **kw)


@needs_sandbox
def test_sandbox_blocks_exec_write_network_read(tmp_path):
    payload = "awk 'BEGIN{ if (1) /\"/; r = system(\"/usr/bin/id\"); print \"rc=\" r; system(\"echo x > %s/evil\") }'" % tmp_path
    r = _sandbox(payload)
    assert "uid=" not in r.stdout and "rc=0" not in r.stdout
    assert not (tmp_path / "evil").exists()
    r = _sandbox(f"echo x > {tmp_path}/w")
    assert not (tmp_path / "w").exists() and "not permitted" in r.stderr
    r = _sandbox(f"cat {os.path.expanduser('~')}/.zshrc")
    assert "not permitted" in r.stderr or not r.stdout
    r = _sandbox("/usr/bin/python3 -c 'print(1)'")
    assert "not permitted" in r.stderr


@needs_sandbox
def test_sandbox_timeout(monkeypatch):
    monkeypatch.setattr(bg, "TIMEOUT", 1)
    assert bg.run_sandboxed("awk 'BEGIN{while(1){}}'") == 124


@needs_sandbox
@pytest.mark.skipif(not os.path.exists(bg.PAPERCLAW_ABS), reason="paperclaw not installed")
@pytest.mark.parametrize("cmd", [
    "paperclaw schema | grep -i publ | head -3",
    "paperclaw search a --limit 3 | awk -F'\\t' '{print $1}'",
    "paperclaw sql 'select 1'",
])
def test_trial_commands_run_in_sandbox(cmd):
    d = bg.decide({"tool_name": "Bash", "tool_input": {"command": cmd}})
    assert d["permissionDecision"] == "allow"
    r = subprocess.run(["bash", "-c", d["updatedInput"]["command"]], capture_output=True, text=True)
    assert r.returncode == 0 and r.stdout.strip() and "not permitted" not in r.stderr


@needs_sandbox
def test_sandbox_read_scope_and_tmp_writes(tmp_path):
    base = os.path.realpath(os.environ.get("TMPDIR") or "/tmp")
    for denied in ("/etc/hosts", "/etc/passwd", f"{base}", "/var/log/system.log", os.path.expanduser("~/.zshrc"),
                   os.path.join(bg.REPO, "pyproject.toml"), os.path.join(bg.REPO, "data", "archive")):
        r = _sandbox(f"cat {shlex.quote(denied)} | head -c 20; ls {shlex.quote(denied)} 2>&1 | head -c 50")
        assert "not permitted" in r.stderr + r.stdout or not r.stdout.strip(), denied
    # no tempfile-probe allowance: nothing writable in the tmp parent, only in <tmp>/paperclaw
    r = _sandbox(f"echo x > {base}/abcdefgh; echo x > {bg.overflow_dir()}/probe && echo ok")
    assert not os.path.exists(f"{base}/abcdefgh") and "ok" in r.stdout
    os.remove(os.path.join(bg.overflow_dir(), "probe"))


@needs_sandbox
def test_sandbox_env_signal_and_tmpdir():
    r = _sandbox("echo T=$TMPDIR; echo O=$PAPERCLAW_OVERFLOW_DIR; compgen -e | tr '\\n' ' '")
    assert f"T={bg.overflow_dir()}" in r.stdout and f"O={bg.overflow_dir()}" in r.stdout
    names = {n for n in r.stdout.splitlines()[-1].split() if not n.startswith("PAPERCLAW_")}
    assert names <= {"PATH", "HOME", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL", "PYTHONDONTWRITEBYTECODE", "PWD", "SHLVL",
                     "_", "OLDPWD"}, names
    victim = subprocess.Popen(["/bin/sleep", "30"])
    try:
        r = _sandbox(f"awk 'BEGIN{{system(\"/bin/kill {victim.pid}\")}}'")
        assert victim.poll() is None
    finally:
        victim.kill()


def test_rewrite_substitutes_tmpdir_and_cli_overflow_dir(monkeypatch, tmp_path):
    out = _inner("sed -n 1,5p $TMPDIR/paperclaw/out1.tsv")
    base = os.path.realpath(os.environ.get("TMPDIR") or "/tmp")
    assert f"{base}/paperclaw/out1.tsv" in out and "$TMPDIR" not in out
    cli = pytest.importorskip("paperclaw_mcp.cli")
    monkeypatch.setenv("PAPERCLAW_OVERFLOW_DIR", str(tmp_path / "ov"))
    assert str(cli._overflow_dir()) == str(tmp_path / "ov")
    monkeypatch.delenv("PAPERCLAW_OVERFLOW_DIR")
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    assert str(cli._overflow_dir()) == str(tmp_path / "paperclaw")


@needs_sandbox
@pytest.mark.skipif(not os.path.exists(bg.PAPERCLAW_ABS), reason="paperclaw not installed")
def test_overflow_then_sed_end_to_end():
    d = bg.decide({"tool_name": "Bash", "tool_input": {"command": "paperclaw search a --limit 100 | cut -f1"}})
    r = subprocess.run(["bash", "-c", d["updatedInput"]["command"]], capture_output=True, text=True)
    path = r.stdout.split("full output: ")[1].strip()
    assert os.path.dirname(path) == bg.overflow_dir()
    d = bg.decide({"tool_name": "Bash", "tool_input": {"command": f"sed -n 61,62p {path} | head -1"}})
    r = subprocess.run(["bash", "-c", d["updatedInput"]["command"]], capture_output=True, text=True)
    assert r.returncode == 0 and r.stdout.strip()


def test_profile_db_regex_is_exact_with_wal_lock_only(tmp_path):
    db = str(tmp_path / "corpus.duckdb")
    prof = bg.sandbox_profile({"PAPERCLAW_CORPUS_DATABASE": db})
    import re as _re
    [pattern] = _re.findall(r'\(regex #"([^"]*)"\)', prof)
    rx = _re.compile(pattern.replace("\\\\", "\\"))
    assert all(rx.match(db + suffix) for suffix in ("", ".wal", ".lock"))
    assert not any(rx.match(db + suffix) for suffix in (".bak", ".wal.bak", "x", "/y"))


@needs_sandbox
def test_sandbox_reads_db_siblings_only_wal_lock(tmp_path):
    d = tmp_path / "dbdir"
    d.mkdir()
    for name in ("corpus.duckdb", "corpus.duckdb.wal", "corpus.duckdb.bak"):
        (d / name).write_text("data")
    env = {**os.environ, "PAPERCLAW_CORPUS_DATABASE": str(d / "corpus.duckdb")}
    ok = _sandbox(f"cat {d}/corpus.duckdb {d}/corpus.duckdb.wal", env=env)
    assert ok.stdout.count("data") == 2
    bad = _sandbox(f"cat {d}/corpus.duckdb.bak", env=env)
    assert "data" not in bad.stdout
