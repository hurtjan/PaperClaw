#!/usr/bin/env python3
"""PreToolUse hook for the read-only `query-cli` agent. Stdin: hook JSON.

Allows only pipelines of `paperclaw` read subcommands and read-only text tools, rewrites them to end in
`paperclaw cap`. Fail-closed: anything unparseable is denied. Adapted from sust_reporting's bash_guard.
Standalone, stdlib only. Output: hook JSON on stdout, exit 0 (allow or deny).
"""
import glob
import json
import os
import re
import shlex
import sys
import tempfile

ALLOW = {"paperclaw", "grep", "egrep", "sort", "uniq", "cut", "head", "tail", "wc", "tr", "jq", "awk", "cat", "sed"}
REPO = os.path.realpath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
PAPERCLAW_ABS = os.path.join(REPO, ".venv", "bin", "paperclaw")
HINT = ("allowed: pipelines (| && ;) of `paperclaw <read subcommand>` (see `paperclaw guide`) and "
        "grep/egrep/sort/uniq/cut/head/tail/wc/tr/jq/awk/cat/sed -n A,Bp; files only $TMPDIR/paperclaw/outN.tsv; "
        "no redirects (except /dev/null), substitutions, heredocs, variables, loops, &.")
PAPERCLAW_OPTS = {  # mirrors cli._parser(); tests/test_bash_guard.py keeps them in sync
    "guide": {"--full"}, "schema": {"--py"}, "sql": {"--max-rows", "--py"}, "search": {"--limit", "--no-stubs", "--py"},
    "pub": {"--py"}, "citations": {"--py"}, "summaries": {"--py"}, "refs": {"--contexts", "--py"},
    "cited-by": {"--limit", "--offset", "--contexts", "--no-s2", "--printed-only", "--with-contexts-only", "--py"},
    "rank": {"--limit", "--reverse", "--no-s2", "--no-stubs", "--py"},
    "related": {"--method", "--limit", "--no-s2", "--no-stubs", "--py"},
    "analysis": {"--kind", "--py"}, "text": {"--lines", "--section"},
    "passages": {"--in", "--top", "--by-pub", "--count"}, "outline": {"--level"}, "read": {"--lines"}, "context": set(),
    "section": {"--lines"},
}
SUBCOMMANDS = set(PAPERCLAW_OPTS)
SAFE_LONG = {
    "paperclaw": None,  # any long option; the subcommand is checked
    "grep": {"--ignore-case", "--invert-match", "--word-regexp", "--line-regexp", "--count", "--only-matching",
             "--extended-regexp", "--fixed-strings", "--no-filename", "--with-filename", "--line-number",
             "--max-count", "--quiet", "--regexp", "--after-context", "--before-context", "--context", "--text"},
    "sort": {"--numeric-sort", "--reverse", "--key", "--field-separator", "--unique", "--ignore-case"},
    "uniq": {"--count", "--repeated", "--unique", "--ignore-case", "--skip-fields", "--skip-chars", "--check-chars"},
    "cut": {"--delimiter", "--fields", "--characters", "--bytes", "--only-delimited", "--complement", "--output-delimiter"},
    "head": {"--lines", "--bytes", "--quiet"},
    "tail": {"--lines", "--bytes", "--quiet"},
    "wc": {"--lines", "--words", "--bytes", "--chars"},
    "cat": {"--number", "--squeeze-blank", "--show-ends", "--show-tabs", "--number-nonblank"},
    "tr": {"--delete", "--squeeze-repeats", "--complement"},
    "jq": {"--raw-output", "--compact-output", "--slurp", "--null-input", "--arg", "--argjson", "--tab",
           "--sort-keys", "--raw-input", "--exit-status", "--join-output", "--ascii-output"},
    "awk": set(),
    "sed": set(),
}
SAFE_LONG["egrep"] = SAFE_LONG["grep"]
SEP = {"|", "||", "&&", ";", "\n"}


class Deny(Exception):
    pass


def lex(cmd: str):
    """-> list of (kind, text, dollar, start, end); kind 'w' or 'op'. Rejects substitutions/heredocs/subshells."""
    toks, buf, have, i, n = [], [], False, 0, len(cmd)
    tstart = 0
    dollar = False

    def flush():
        nonlocal buf, have, dollar
        if have:
            toks.append(("w", "".join(buf), dollar, tstart, i))
        buf, have, dollar = [], False, False

    while i < n:
        c = cmd[i]
        if not have and c not in " \t\n|&;<>()":
            tstart = i
        if c == "'":
            j = cmd.find("'", i + 1)
            if j < 0:
                raise Deny("unterminated quote")
            buf.append(cmd[i + 1:j]); have = True; i = j + 1
        elif c == '"':
            i += 1
            while True:
                if i >= n:
                    raise Deny("unterminated quote")
                c = cmd[i]
                if c == '"':
                    i += 1
                    break
                if c == "`" or cmd.startswith("$(", i):
                    raise Deny("command substitution")
                if c == "\\" and i + 1 < n:
                    buf.append(cmd[i + 1] if cmd[i + 1] in '"\\$`' else c + cmd[i + 1])
                    i += 2
                    continue
                if c == "$":
                    dollar = True
                buf.append(c); i += 1
            have = True
        elif c == "\\":
            if i + 1 < n and cmd[i + 1] != "\n":
                buf.append(cmd[i + 1]); have = True
            i += 2
        elif c == "`" or cmd.startswith("$(", i):
            raise Deny("command substitution")
        elif c in " \t":
            flush(); i += 1
        elif c == "\n":
            flush(); toks.append(("op", "\n", False, i, i + 1)); i += 1
        elif c in "|&;<>()":
            adj_digit = have and "".join(buf).isdigit()
            flush()
            if c in "()":
                raise Deny("subshell/grouping/process substitution")
            j = i
            while j < n and cmd[j] in "|&;<>":
                j += 1
            op = cmd[i:j]
            if "<<" in op:
                raise Deny("heredoc/here-string")
            if ("<" in op or ">" in op) and j < n and cmd[j] == "(":
                raise Deny("process substitution")
            if adj_digit and (">" in op or "<" in op):
                toks.pop()  # fd prefix like 2>
            toks.append(("op", op, False, i, j)); i = j
        else:
            if c in "*?[]{}~" or (not have and c in "=!#"):
                raise Deny(f"unquoted {c!r} not allowed (quote it)")
            if c == "$":
                dollar = True
            buf.append(c); have = True; i += 1
    flush()
    return toks


def overflow_dir() -> str:
    """Where `paperclaw cap` writes overflow files (same rule as cli._overflow_dir), resolved."""
    return os.path.realpath(os.path.join(os.environ.get("TMPDIR") or tempfile.gettempdir(), "paperclaw"))


def path_ok(arg: str):
    """File argument: only a saved overflow file <tmp>/paperclaw/outN.tsv (or /dev/null)."""
    if arg in ("/dev/null", "-"):
        return
    t = os.environ.get("TMPDIR", "")
    for v in ("$TMPDIR", "${TMPDIR}"):
        if arg.startswith(v + "/") and t:
            arg = t.rstrip("/") + arg[len(v):]
    if "$" in arg or arg.startswith("~") or ".." in arg.split("/"):
        raise Deny(f"path {arg!r} not allowed")
    if re.search(r"\.duckdb|(^|/)data(/|$)", arg):
        raise Deny("the corpus database and data/ are readable through paperclaw only")
    d = overflow_dir()
    for c in [arg] + sorted(glob.glob(arg)):
        rp = os.path.realpath(c)
        if not (re.fullmatch(r"out[0-9]+\.tsv", os.path.basename(rp)) and os.path.dirname(rp) == d):
            raise Deny(f"file {arg!r} not allowed (only $TMPDIR/paperclaw/outN.tsv overflow files)")


def awk_strip(prog: str) -> str:
    """Remove string and regex literals from an awk program; unterminated or doubtful -> Deny."""
    out, i, n = [], 0, len(prog)
    while i < n:
        c = prog[i]
        if c == '"':
            i += 1
            while i < n and prog[i] != '"':
                if prog[i] == "\\" or prog[i] == "\n":
                    if prog[i] == "\n":
                        raise Deny("awk: newline in string")
                    i += 1
                i += 1
            if i >= n:
                raise Deny("awk: unterminated string")
            i += 1
            out.append('""')
        elif c == "/":
            code = "".join(out).rstrip()
            word = re.search(r"[A-Za-z_]+$", code)
            operand = bool(code) and (code[-1] in ')]"$' or code[-1].isalnum() or code[-1] == "_") \
                and not (word and word.group(0) in ("print", "printf", "return", "in", "getline", "else", "do"))
            if operand:
                raise Deny("awk: ambiguous '/' (division or regex); rewrite without division")
            i += 1
            inbr = False
            while i < n and (inbr or prog[i] != "/"):
                if prog[i] == "\n":
                    raise Deny("awk: newline in regex")
                if prog[i] == "\\":
                    i += 1
                elif prog[i] == "[":
                    inbr = True
                elif prog[i] == "]":
                    inbr = False
                i += 1
            if i >= n:
                raise Deny("awk: unterminated regex")
            i += 1
            out.append("//")
        else:
            out.append(c); i += 1
    return "".join(out)


AWK_BANNED = re.compile(r"\b(system|getline|close|fflush|ENVIRON|PROCINFO|SYMTAB|ARGV|ARGC|popen)\b|@|/dev/")


def awk_scan(prog: str):
    if AWK_BANNED.search(prog):  # raw text, no stripping: nothing can hide these words
        raise Deny("awk: system/getline/close/fflush/ENVIRON/ARGV/@/dev not allowed")
    s = awk_strip(prog)
    for o, c in ("()", "{}", "[]"):
        if s.count(o) != s.count(c):
            raise Deny("awk: unbalanced brackets")
    if re.search(r"(?<!\|)\|(?!\|)", s):
        raise Deny("awk '|' in program (use grep -E for alternation; || is fine)")
    for m in re.finditer(r"\bprintf?\b", s):
        depth = 0
        for ch in s[m.end():]:
            if ch in ";}\n":
                break
            depth += ch == "("
            depth -= ch == ")"
            if ch == ">" and depth <= 0:
                raise Deny("awk print redirected with >")


def files_of(args: list, valued=()):
    out, skip = [], False
    for a in args:
        if skip:
            skip = False
        elif a in valued:
            skip = True
        elif a == "-" or not a.startswith("-"):
            out.append(a)
    return out


def check_cmd(cmd: str, args: list):
    name = cmd.rsplit("/", 1)[-1]
    if "$" in cmd or "=" in cmd or ("/" in cmd and os.path.normpath(cmd) != PAPERCLAW_ABS):
        raise Deny(f"command word {cmd!r} not allowed")
    if name not in ALLOW:
        raise Deny(f"command {name!r} is not on the allowlist")
    for a in args:
        if a.startswith("--") and a != "--" and SAFE_LONG[name] is not None \
                and a.split("=", 1)[0] not in SAFE_LONG[name]:
            raise Deny(f"{name}: long option {a.split('=', 1)[0]} not allowed")
    if name == "paperclaw":
        if not args or args[0] not in SUBCOMMANDS:
            raise Deny(f"paperclaw subcommand {args[0] if args else '(none)'!r} not allowed (must be the first argument)")
        ok = PAPERCLAW_OPTS[args[0]] | {"-h", "--help"} | ({"--json"} if args[0] != "guide" else set())
        for a in args[1:]:
            if a.startswith("-") and a.split("=", 1)[0] not in ok:
                raise Deny(f"paperclaw {args[0]}: option {a.split('=', 1)[0]} not allowed")
        return
    if name == "sed":
        if len(args) != 3 or args[0] != "-n" or not re.fullmatch(r"\d+(,\d+)?p", args[1]):
            raise Deny("sed: only `sed -n 'A,Bp' <overflow file>` is allowed")
        path_ok(args[2])
    elif name == "tr":
        return
    elif name == "sort":
        for a in args:
            if re.match(r"^-[^-kStT]*[oT]", a) or a.startswith("-T"):
                raise Deny("sort -o/-T not allowed")
        for f in files_of(args, ("-t", "-k", "-S")):
            path_ok(f)
    elif name in ("grep", "egrep"):
        has_e = False
        for a in args:
            if re.match(r"^-[a-zA-Z]*[rRfd]", a) and not a.startswith(("-e", "-m", "-A", "-B", "-C")):
                raise Deny("grep -r/-R/-f/-d not allowed")
            if a.startswith("-e") or a == "--regexp" or a.startswith("--regexp="):
                has_e = True
        fl = files_of(args, ("-e", "-m", "-A", "-B", "-C"))
        for f in (fl if has_e else fl[1:]):
            path_ok(f)
    elif name == "jq":
        for a in args:
            if re.match(r"^-[a-zA-Z]*[fL]", a):
                raise Deny("jq -f/-L not allowed")
            if re.search(r"\$ENV|\benv\b|input_filename|\binclude\b|\bimport\b|\$__prog", a):
                raise Deny("jq env/input_filename/modules not allowed")
        pos, i = [], 0
        while i < len(args):
            if args[i] in ("--arg", "--argjson"):
                i += 3
            else:
                if args[i] == "-" or not args[i].startswith("-"):
                    pos.append(args[i])
                i += 1
        for f in pos[1:]:
            path_ok(f)
    elif name == "awk":
        for a in args:
            if a.startswith("-") and a[:2] not in ("-F", "-v"):
                raise Deny("awk: only -F and -v options are allowed")
        fl = files_of(args, ("-F", "-v"))
        if not fl:
            raise Deny("awk: no program")
        awk_scan(fl[0])
        for f in fl[1:]:
            path_ok(f)
    elif name == "uniq":
        pos = files_of(args, ("-f", "-s", "-w"))
        if len(pos) > 1:
            raise Deny("uniq with an output file not allowed")
        for f in pos:
            path_ok(f)
    elif name == "tail":
        for a in args:
            if re.match(r"^-[a-zA-Z]*[fF]", a) and not a.startswith(("-n", "-c")):
                raise Deny("tail -f/-F not allowed")
        for f in files_of(args, ("-n", "-c")):
            path_ok(f)
    elif name in ("cat", "wc"):  # no option of these takes a value: every non-option arg is a file
        for f in files_of(args):
            path_ok(f)
    else:  # head cut (-n -c -d -f -b take a value that is not a path)
        for f in files_of(args, ("-n", "-c", "-d", "-f", "-b")):
            path_ok(f)


def check(command: str):
    if "\\\n" in command or "\r" in command or "\x00" in command:
        raise Deny("backslash-newline, CR and NUL are not allowed")
    toks = lex(command)
    segs = [[]]
    i = 0
    while i < len(toks):
        kind, t = toks[i][:2]
        if kind == "op":
            if t in SEP:
                segs.append([])
            elif t == "&":
                raise Deny("background execution")
            elif ("<" in t or ">" in t) and not segs[-1]:
                raise Deny("redirect before the command word")
            elif ">" in t:
                if i + 1 >= len(toks) or toks[i + 1][0] != "w":
                    raise Deny("redirect without target")
                target = toks[i + 1][1]
                if re.fullmatch(r"[0-9-]+", target) and t.endswith("&"):
                    pass  # 2>&1
                elif target != "/dev/null":
                    raise Deny(f"output redirection to {target!r} not allowed (only /dev/null)")
                i += 1
            elif t == "<":
                if i + 1 >= len(toks) or toks[i + 1][0] != "w":
                    raise Deny("redirect without target")
                path_ok(toks[i + 1][1])
                i += 1
            else:
                raise Deny(f"operator {t!r} not allowed")
        else:
            if toks[i][2] and not re.fullmatch(r"\$\{?TMPDIR\}?/[^$]*", t):
                raise Deny("shell expansion ($) not allowed (only $TMPDIR/... at the start of a path)")
            segs[-1].append(t)
        i += 1
    if not any(segs):
        raise Deny("empty command")
    for s in segs:
        if s:
            check_cmd(s[0], s[1:])


def rewrite(command: str) -> str:
    """Sandboxed run of `{ <cmd, paperclaw -> absolute path>\n} 2>&1 | <paperclaw> cap` (see run_sandboxed)."""
    toks = lex(command)
    out = command
    spans, first = [], True
    tmp_base = os.path.realpath(os.environ.get("TMPDIR") or tempfile.gettempdir())
    for kind, t, _, a, b in toks:
        if kind == "op":
            first = t in SEP
        else:
            if first and t == "paperclaw":
                spans.append((a, b, shlex.quote(PAPERCLAW_ABS)))
            m = re.match(r"\$\{?TMPDIR\}?(/.*)$", t)
            if m:  # the sandbox has its own TMPDIR; give the real path
                spans.append((a, b, shlex.quote(tmp_base + m.group(1))))
            first = False
    for a, b, new in reversed(spans):
        out = out[:a] + new + out[b:]
    inner = "{ " + out + "\n} 2>&1 | " + shlex.quote(PAPERCLAW_ABS) + " cap"  # newline ends a trailing # comment
    return " ".join(shlex.quote(x) for x in (sys.executable or "python3", os.path.abspath(__file__), "--run", inner))


# ---- OS backstop: macOS sandbox-exec, no network, writes only to the overflow dir, exec only allowed binaries
SANDBOX_EXEC = "/usr/bin/sandbox-exec"
TIMEOUT = 120  # seconds, whole pipeline


def sandbox_available() -> bool:
    return sys.platform == "darwin" and os.access(SANDBOX_EXEC, os.X_OK)


def _sb(path: str) -> str:
    return '"' + path.replace("\\", "\\\\").replace('"', '\\"') + '"'


def venv_prefix() -> str | None:
    """Base python install of the repo venv (outside the repo), read from pyvenv.cfg."""
    try:
        for line in open(os.path.join(REPO, ".venv", "pyvenv.cfg")):
            k, _, v = line.partition("=")
            if k.strip() == "home":
                return os.path.dirname(os.path.realpath(v.strip()))
    except OSError:
        pass
    return None


def sandbox_profile(env: dict) -> str:
    """Deny-default profile: reads only system/runtime paths, the repo's src/.venv, the corpus DB and the
    overflow dir; writes only the overflow dir and /dev/null|tty; no network; exec only allowed binaries."""
    import shutil
    tmp = overflow_dir()
    path = "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin"
    execs = {"/bin/bash"}
    for n in ALLOW - {"paperclaw"}:
        w = shutil.which(n, path=path)
        if w:
            execs |= {w, os.path.realpath(w)}
    venv = os.path.join(REPO, ".venv")
    pre = venv_prefix()
    for n in ("paperclaw", "python", "python3"):
        p = os.path.join(venv, "bin", n)
        execs |= {p, os.path.realpath(p)}
    subs = ["/usr/lib", "/usr/share", "/System", "/bin", "/usr/bin", "/Library/Preferences/Logging",
            "/private/var/db/dyld", "/dev/fd"]
    subs += [os.path.join(REPO, "src"), venv, tmp] + ([pre] if pre else [])
    db = env.get("PAPERCLAW_CORPUS_DATABASE") or os.path.join(REPO, "data", "corpus.duckdb")
    lits = ["/dev/null", "/dev/tty", "/dev/urandom", "/dev/random", "/dev/zero", REPO, os.getcwd(), "/",
            "/private", "/private/var", "/private/etc/localtime", "/etc/localtime"]
    lits += ["/private/etc/" + x for x in ("mime.types", "apache2/mime.types", "httpd/mime.types", "httpd/conf/mime.types",
                                          "apache/mime.types")]  # python mimetypes probes these at import
    lines = ["(version 1)", "(deny default)", '(import "system.sb")',
             "(deny network*)", "(deny signal (target others))",
             "(allow signal (target self))", "(allow sysctl-read)", "(allow process-fork)",
             "(allow process-exec " + " ".join("(literal %s)" % _sb(e) for e in sorted(execs)) + ")",
             "(allow file-read-metadata)",
             "(allow file-read* " + " ".join("(subpath %s)" % _sb(x) for x in subs)
             + " " + " ".join("(literal %s)" % _sb(x) for x in lits)
             + ' (regex #"^%s(\\.wal|\\.lock)?$"))' % re.escape(db),  # the DB plus its .wal/.lock siblings
             '(allow file-write* (literal "/dev/null") (literal "/dev/tty") (literal "/dev/dtracehelper") (subpath %s))' % _sb(tmp)]
    return "\n".join(lines) + "\n"


def run_sandboxed(inner: str) -> int:
    import signal
    import subprocess
    if not sandbox_available():
        print("bash_guard: sandbox-exec unavailable", file=sys.stderr)
        return 126
    out = overflow_dir()
    os.makedirs(out, exist_ok=True)
    env = {k: v for k, v in os.environ.items() if k.startswith("PAPERCLAW_") or k in ("HOME", "LANG", "LC_ALL")}
    env.update(PATH="/usr/bin:/bin", TMPDIR=out, TMP=out, TEMP=out, PAPERCLAW_OVERFLOW_DIR=out, PYTHONDONTWRITEBYTECODE="1")
    proc = subprocess.Popen([SANDBOX_EXEC, "-p", sandbox_profile(env), "/bin/bash", "-c", inner], env=env,
                            start_new_session=True)
    try:
        return proc.wait(timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()
        print(f"bash_guard: timed out after {TIMEOUT}s", file=sys.stderr)
        return 124


def decide(data: dict) -> dict:
    tool = data.get("tool_name")
    try:
        if tool != "Bash":
            raise Deny(f"tool {tool!r} is not allowed (Bash only)")
        if not sandbox_available():
            raise Deny("sandbox-exec is unavailable on this host (macOS only); the guard fails closed")
        cmd = data["tool_input"]["command"]
        check(cmd)
        return {"hookEventName": "PreToolUse", "permissionDecision": "allow",
                "updatedInput": {**data["tool_input"], "command": rewrite(cmd)}}
    except Deny as e:
        reason = f"denied: {e}. {HINT}"
    except Exception as e:  # fail closed
        reason = f"denied (cannot parse): {e}. {HINT}"
    return {"hookEventName": "PreToolUse", "permissionDecision": "deny", "permissionDecisionReason": reason}


def main():
    if sys.argv[1:2] == ["--run"] and len(sys.argv) == 3:
        return run_sandboxed(sys.argv[2])
    try:
        data = json.load(sys.stdin)
    except Exception as e:
        data = {"tool_name": f"(unreadable hook input: {e})"}
    print(json.dumps({"hookSpecificOutput": decide(data)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
