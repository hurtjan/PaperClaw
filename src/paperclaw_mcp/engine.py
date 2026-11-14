"""Script engine for the read-only query surface: a bashkit shell whose built-ins are the REGISTRY commands, the
table stages (where sort cols unique count_by head tail py ids body) and `out`; text tools come from bashkit.

Adapted from sust_reporting docq (shell.py make_bash/read_table/run_script, guard.py check_script, output.py cap_text).
One run = one fresh Bash and one RunState (the last printed header). No host filesystem, network or process access."""
from __future__ import annotations

import argparse
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Any

import duckdb
from bashkit import Bash, BashError, BuiltinResult

from . import rows
from .chain import ChainError, apply_chain
from .commands import READ_COMMANDS, REGISTRY, CliError, add_arguments, lookup, run_command
from .rows import Table, render_tsv

LIMITS = {"timeout_seconds": 30, "max_commands": 500, "max_loop_iterations": 1000, "max_memory": 256 * 1024 * 1024}
MAX_COMMANDS = 16
CAP_LINES, CAP_CHARS, CAP_LINE, CAP_LINE_READ = 60, 6000, 300, 2000
MAX_IDS = 100
MAX_SCRIPTS = 4
TEXT_TOOLS = ("grep", "sed", "awk", "cut", "head", "tail", "sort", "uniq", "wc", "tr")
STAGES = ("where", "sort", "cols", "unique", "count_by", "head", "tail", "py", "ids", "body")
ID_COLUMNS = ("id", "publication_id", "citing_id", "target_id")
ALLOWED = frozenset({"paperclaw", "out", *STAGES, *TEXT_TOOLS, *REGISTRY, *(a for c in REGISTRY.values() for a in c.aliases)})
HINT = ("allowed: paperclaw commands (" + " ".join(REGISTRY) + "), stages (" + " ".join(STAGES) + "), out N, and "
        + " ".join(TEXT_TOOLS) + ", joined by | ; && || or newlines")


class EngineError(Exception):
    """A user-facing failure inside a built-in (becomes a `# error:` line)."""


class HeaderMismatch(EngineError):
    """stdin has no header line and its columns differ from the table last printed."""


class Deny(EngineError):
    """The guard refused the script."""


# ------------------------------------------------------------------- guard

LOOP_MSG = "loops are not allowed; use pipes and '-' id lists"
_LOOP = re.compile(r"(?:^|[;&|(){}\n]|\bdo\b|\bthen\b|\belse\b|!)\s*(?:for|while|until|select)\b")
_AWK_BAN = re.compile(r"\bsystem\s*\(|\bgetline\b|\bENVIRON\b|@", re.S)


def _unquoted(script: str) -> str:
    """The script with quoted text and comments blanked (token-level view for keyword checks)."""
    out, i, n = [], 0, len(script)
    while i < n:
        c = script[i]
        if c in "'\"":
            j = i + 1
            ansi = c == "'" and i > 0 and script[i - 1] == "$"   # $'...' honours backslash escapes
            while j < n and script[j] != c:
                j += 2 if (c == '"' or ansi) and script[j] == "\\" else 1
            out.append(c * 2)
            i = j + 1
        elif c == "\\":
            raise Deny("unquoted backslash is not allowed; quote the argument")
        elif c == "#" and (i == 0 or script[i - 1] in " \t\n;&|("):
            while i < n and script[i] != "\n":
                i += 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def _awk_code(prog: str) -> str:
    """awk program without string and regex literals."""
    s = re.sub(r'"(?:\\.|[^"\\\n])*"', '""', prog)
    return re.sub(r"(?:(?<=[~(,{;!])|^)\s*/(?:\\.|[^/\\\n])*/", " //", s)


def check_awk(prog: str) -> None:
    if _AWK_BAN.search(prog):
        raise Deny("awk: system(), getline, ENVIRON and @ are not allowed")
    code = _awk_code(prog)
    for m in re.finditer(r"\bprintf?\b", code):
        depth = 0
        for k, ch in enumerate(code[m.end():], m.end()):
            if ch in ";}\n":
                break
            depth += ch == "("
            depth -= ch == ")"
            if depth <= 0 and (ch == ">" or (ch == "|" and code[k + 1:k + 2] != "|" and code[k - 1:k] != "|")):
                raise Deny("awk: print/printf may not redirect or pipe (> >> |); the result is returned to you")


def check_sed(args: list[str]) -> None:
    scripts, skip = [], False
    for k, a in enumerate(args):
        if skip:
            skip = False
        elif a in ("--in-place", "--follow-symlinks") or a.startswith("--in-place=") or re.fullmatch(r"-[A-Za-z]*i.*", a):
            raise Deny("sed -i is not allowed")
        elif a.startswith("--expression="):
            scripts.append(a.split("=", 1)[1])
        elif a in ("-e", "--expression"):
            scripts.append(args[k + 1] if k + 1 < len(args) else "")
            skip = True
        elif a in ("-f", "--file") or a.startswith("--file="):
            raise Deny("sed -f is not allowed")
        elif not a.startswith("-") or a == "-":
            scripts.append(a)
            break   # the first non-option is the script; the rest are files (none exist)
    for sc in scripts:
        for part in re.split(r"[;\n{}]", sc):
            t = re.sub(r"^[\s0-9,$!~+]*(?:/(?:\\.|[^/])*/[IM]?[\s,!]*|\\(.)(?:.)*?\1[\s,!]*)*", "", part).lstrip(" \t!")
            if t[:1] in ("w", "W", "e"):
                raise Deny("sed: w, W and e commands are not allowed")
            m = re.match(r"s(.)(?:\\.|(?!\1).)*\1(?:\\.|(?!\1).)*\1([A-Za-z0-9]*)", t)
            if m and re.search(r"[we]", m.group(2)):
                raise Deny("sed: the w and e flags of s are not allowed")

def check_script(script: str) -> list[tuple[str, list[str]]]:
    """Policy for one script (bashkit analyze(), nothing runs) -> [(command, args)] in script order. Raises Deny."""
    if not script.strip():
        raise Deny("empty script")
    try:
        a = Bash().analyze(script)
    except BashError as exc:
        raise Deny(f"shell syntax error: {str(exc).splitlines()[0][:160]}") from None
    if _LOOP.search(_unquoted(script.replace("\\\n", ""))):
        raise Deny(LOOP_MSG)
    if a.is_opaque or a.has_dynamic_commands or a.has_interpreter_reentry or a.functions:
        raise Deny("dynamic shell code (eval, variables as commands, functions, bash -c) is not allowed")
    if a.has_command_substitution or any(c.context != "direct" for c in a.commands):
        raise Deny("$(...) and backticks are not allowed: pipe the output instead")
    for r in a.redirects:
        if r.path != "/dev/null" or not r.is_write:
            raise Deny("redirects to or from files are not allowed (only 2>/dev/null); the result is returned to you. Quote < and > in expressions: where 'year > 2018'")
    if not a.commands:
        raise Deny("empty script")
    if len(a.commands) > MAX_COMMANDS:
        raise Deny(f"more than {MAX_COMMANDS} commands in one script")
    out = []
    for c in a.commands:
        if c.assignments or c.is_assignment_only:
            raise Deny("variable assignments are not allowed")
        if c.name is None:
            raise Deny("only plain commands are allowed (no & background, no variable as command)")
        if c.name not in ALLOWED:
            raise Deny(f"`{c.name}` is not allowed: {HINT}")
        if any(x is None for x in c.args):
            raise Deny("$VAR, ${...} and other expansions in arguments are not allowed: write the text out in quotes")
        if c.name == "paperclaw" and (not c.args or not (lookup(c.args[0]) or c.args[0] in STAGES or c.args[0] == "out")):
            raise Deny(f"paperclaw {c.args[0] if c.args else '(none)'}: unknown command; {HINT}")
        if c.name == "awk":
            for x in c.args:
                check_awk(x)
        elif c.name == "sed":
            check_sed(list(c.args))
        out.append((c.name, list(c.args)))
    return out


# ------------------------------------------------------------------ tables

def _field(s: str) -> Any:
    """Canonical integers/floats become numbers (so sort/where compare numerically); everything else stays text and prints as read."""
    try:
        if re.fullmatch(r"-?\d+", s) and str(int(s)) == s:
            return int(s)
        if re.fullmatch(r"-?\d+\.\d+", s) and str(float(s)) == s:
            return float(s)
    except ValueError:
        pass
    return s


def is_note(line: str) -> bool:
    return line.startswith("# ")


def resolve_col(ref: str, columns: list[str]) -> str:
    """The ONE column resolver of the stages: exact name wins, then the silent id <-> publication_id alias."""
    if ref in columns:
        return ref
    alias = {"id": "publication_id", "publication_id": "id"}.get(ref)
    if alias and alias in columns:
        return alias
    raise EngineError(f"unknown column {ref!r}; columns: {', '.join(columns)}")


def ids_of(table: Table, col: str | None = None) -> list[str]:
    """Dedupe, keep order: the values of column `col`, else of the LEFTMOST column named id / publication_id / citing_id / target_id."""
    if col is not None:
        i = table.columns.index(resolve_col(col, table.columns))
    elif table.columns == ["text"]:
        i = 0
    else:
        found = [table.columns.index(c) for c in ID_COLUMNS if c in table.columns]
        if not found:
            raise EngineError(f"no id column ({', '.join(ID_COLUMNS)}) in the piped table; columns: {', '.join(table.columns)}")
        i = min(found)
    seen: dict[str, None] = {}
    for r in table.rows:
        v = str(r[i]).strip() if i < len(r) and r[i] is not None else ""
        if v:
            seen.setdefault(v, None)
    return list(seen)


def _read_locators(table: Table, stdin: str) -> list[str]:
    """Locators (one per contiguous run of lines, max 60) of a piped read/context/section table; the pub comes from its
    `# <pub>: N lines, source ...` note. EngineError (the hint) when the table is not that."""
    hint = "piped table has no src column; use cite PUB:L12-L14, or pipe passages/search output"
    pubs = list(dict.fromkeys(re.findall(r"^# (\S+): \d+ lines, source ", stdin, re.M)))
    if "line" not in table.columns or len(pubs) != 1:
        raise EngineError(hint)
    k = table.columns.index("line")
    nums = sorted({int(m.group(1)) for r in table.rows if k < len(r) and (m := re.fullmatch(r"L(\d+)", str(r[k])))})
    if not nums:
        raise EngineError(hint)
    locs, a, b = [], nums[0], nums[0]
    for n in [*nums[1:], None]:
        if n is not None and n == b + 1 and n - a < 60:
            b = n
            continue
        locs.append(f"{pubs[0]}:L{a}" + (f"-L{b}" if b != a else ""))
        a = b = n
    return locs


def _flag_spec(argv: list[str]) -> tuple[str | None, bool, bool, bool]:
    """sort arguments -> (column ref or None, reverse, numeric, unique). Accepts `COL`, `-r`, `-n`, `-rn`, `-k2nr`, `-k 2`."""
    col, rev, num, uniq = None, False, False, False
    i = 0
    while i < len(argv):
        t = argv[i]
        if t.startswith("-k") and len(t) > 2:
            spec = t[2:]
        elif t == "-k" and i + 1 < len(argv):
            i += 1
            spec = argv[i]
        elif t.startswith("-t"):
            sep = t[2:]
            if not sep and i + 1 < len(argv):
                i += 1
                sep = argv[i]
            if sep != "\t":
                raise EngineError("only tab-separated input (-t$'\\t') is supported")
            i += 1
            continue
        elif re.fullmatch(r"-[rngu]+", t):
            rev, num, uniq = rev or "r" in t, num or bool(set(t) & set("ng")), uniq or "u" in t
            i += 1
            continue
        elif t.startswith("-") and len(t) > 1:
            raise EngineError(f"unsupported option {t}; use COL, -r, -n, -k N[nr]")
        else:
            col = t
            i += 1
            continue
        m = re.fullmatch(r"(\d+)(?:,(\d+))?([nrgbu]*)", spec)
        if not m or (m.group(2) and m.group(2) != m.group(1)):
            raise EngineError(f"bad key {spec!r}; use -kN or -kN,N")
        col = m.group(1)
        rev, num, uniq = rev or "r" in m.group(3), num or bool(set(m.group(3)) & set("ng")), uniq or "u" in m.group(3)
        i += 1
    return col, rev, num, uniq


def _count_arg(argv: list[str], default: int = 10) -> int:
    """head/tail count from `N`, `-N` or `-n N`."""
    return _count_flag(argv, default)[0]


def _count_flag(argv: list[str], default: int = 10) -> tuple[int, bool]:
    """(count, flag form?) of `N` (False) / `-N`, `-n N` (True, like text head: the header line counts)."""
    toks = [t for t in argv if t != "-n"]
    if len(toks) > 1:
        raise EngineError("expected one count, e.g. head 20")
    if not toks:
        return default, False
    t = toks[0].lstrip("-+")
    if not t.isdigit():
        raise EngineError(f"bad count {toks[0]!r}")
    return int(t), toks[0].startswith("-") or len(toks) != len(argv)


def _text_sort(lines: list[str], argv: list[str]) -> list[str]:
    col, rev, num, uniq = _flag_spec(argv)
    k = int(col) - 1 if col and col.isdigit() else None

    def key(ln: str):
        parts = ln.split("\t") if "\t" in ln else ln.split()
        f = parts[k] if k is not None and k < len(parts) else (ln if k is None else "")
        if num:
            m = re.match(r"\s*(-?\d+(?:\.\d+)?)", f)
            return float(m.group(1)) if m else 0.0
        return f

    out = sorted(lines, key=key, reverse=rev)
    return list(dict.fromkeys(out)) if uniq else out


# ------------------------------------------------------------------- state

def overflow_root() -> Path:
    if os.environ.get("PAPERCLAW_OVERFLOW_DIR"):  # optional override of the overflow root
        return Path(os.environ["PAPERCLAW_OVERFLOW_DIR"])
    return Path(os.environ.get("TMPDIR") or tempfile.gettempdir()) / "paperclaw"


def next_overflow(directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    used = [int(m.group(1)) for p in directory.glob("out*.tsv") if (m := re.fullmatch(r"out(\d+)\.tsv", p.name))]
    return directory / f"out{max(used, default=0) + 1}.tsv"


def session_dir(key: str | None) -> Path:
    key = key or "default"
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", key) or key.startswith("."):
        raise EngineError("key must be 1-64 characters of letters, digits, _ . -")
    return overflow_root() / key


class Run:
    """State of one script: the service, the session key and the header of the last table a built-in printed."""

    def __init__(self, svc: Any, key: str | None) -> None:
        self.svc, self.dir = svc, session_dir(key)
        self.header: list[str] | None = None
        self.delivered = self.input_used = False
        self.input: str | None = None      # `run(input=)`: stdin of the first command that has none
        self._parsers: dict[str, argparse.ArgumentParser] = {}

    # -- tables
    def read_table(self, stdin: str | None, stage: str) -> tuple[Table, bool]:
        """stdin TSV -> (Table, plain). Header rule (docq): a line equal to the last printed header is the header; header-less
        lines reuse it when the column count matches, else HeaderMismatch; with no header known the first line is it when it has a tab,
        else one column `text` (plain=True)."""
        lines = [ln for ln in (stdin or "").split("\n") if not is_note(ln)]
        while lines and lines[-1] == "":
            lines.pop()
        plain = False
        if self.header is None:
            if lines and "\t" in lines[0]:
                header, body = lines[0].split("\t"), lines[1:]
            else:
                header, body, plain = ["text"], lines, True
        else:
            header = list(self.header)
            hl = "\t".join(header)
            body = [ln for ln in lines if ln != hl]
            if len(body) == len(lines) and lines and len(lines[0].split("\t")) != len(header):
                raise HeaderMismatch(f"input has no header line and its columns differ from the table printed "
                                     f"({', '.join(header)}); use {stage} right after the command (before cut/awk), or the `py` stage")
        return Table(header, [[_field(x) for x in ln.split("\t")] for ln in body]), plain

    def emit(self, table: Table) -> BuiltinResult:
        self.header = list(table.columns)
        text = render_tsv(table) + "".join(f"# {n}\n" for n in [*table.notes, *table.info])
        return BuiltinResult(stdout=text, stderr="", exit_code=0)

    # -- commands
    def parser(self, cmd) -> argparse.ArgumentParser:
        if cmd.name not in self._parsers:
            p = _Parser(prog=cmd.name, add_help=False)
            add_arguments(p, cmd, common=False)
            self._parsers[cmd.name] = p
        return self._parsers[cmd.name]

    def command(self, cmd, argv: list[str], stdin: str | None) -> BuiltinResult:
        p = self.parser(cmd)
        if cmd.name == "sql" and not any(a == "--max-rows" or a.startswith("--max-rows=") for a in argv):
            argv = [*argv, "--max-rows", "500"]   # inside run the final cap and `out N` handle overflow
        col = None
        if cmd.name == "cite" and "-" in argv and "--ids-from" not in argv:
            table = self.read_table(stdin, "cite")[0]
            if "src" not in table.columns:
                locs = _read_locators(table, stdin or "")
                argv = [x for a in argv for x in (locs if a == "-" else [a])]
            else:
                argv = [*argv, "--ids-from", "src"]
        if cmd.ids_from_stdin and "-" in argv and "--ids-from" in argv:
            k = argv.index("--ids-from")
            if k + 1 >= len(argv):
                raise EngineError("--ids-from needs a column name")
            col, argv = argv[k + 1], argv[:k] + argv[k + 2:]
        if cmd.ids_from_stdin and "-" in argv:
            ids = ids_of(self.read_table(stdin, cmd.name)[0], col)
            if not ids:
                self.header = list(cmd.columns)
                return BuiltinResult(stdout="\t".join(cmd.columns) + "\n# 0 ids from stdin\n", stderr="", exit_code=0)
            if cmd.id_list:
                runs = [[x for a in argv for x in (ids if a == "-" else [a])]]
                note = []
            else:
                note = [f"first {MAX_IDS} of {len(ids)} ids used"] if len(ids) > MAX_IDS else []
                runs = [[i if a == "-" else a for a in argv] for i in ids[:MAX_IDS]]
        else:
            runs, note = [argv], []
        tables = [run_command(cmd, self.svc, p.parse_args(a), None, session_dir=self.dir, stdin_text=stdin) for a in runs]
        first = tables[0]
        merged = Table(first.columns, [r for t in tables for r in t.rows],
                       list(dict.fromkeys(n for t in tables for n in t.notes)) + note,
                       list(dict.fromkeys(n for t in tables for n in t.info)))
        return self.emit(merged)

    # -- stages
    def stage(self, name: str, argv: list[str], stdin: str | None) -> BuiltinResult:
        if name == "body":
            lines = (stdin or "").split("\n")
            hl = "\t".join(self.header or [])
            if self.header and lines and lines[0] == hl:
                lines = lines[1:]
            return BuiltinResult(stdout="\n".join(lines), stderr="", exit_code=0)
        if stdin is not None and not stdin.strip():
            return BuiltinResult(stdout="", stderr="", exit_code=0)   # an empty upstream stays empty
        if stdin is None:
            raise EngineError(f"no input; pipe a command into it, e.g. search x | {name} ...")
        if name in ("head", "tail", "sort"):
            try:
                table, plain = self.read_table(stdin, name)
            except HeaderMismatch:
                table, plain = None, True
            if plain:
                return self.text_stage(name, argv, stdin)
        else:
            table, _ = self.read_table(stdin, name)
        if name == "head" and argv:
            # bashkit hands `head -N` an input already cut to N lines (header included): count the header like text head does
            n, flagged = _count_flag(argv)
            hl = "\t".join(table.columns)
            argv = [str(max(n - 1, 0) if flagged and (stdin or "").startswith(hl + "\n") else n)]
        if name == "ids":
            if len(argv) > 1:
                raise EngineError("usage: ids [COL]")
            return self.emit(Table(["id"], [[i] for i in ids_of(table, argv[0] if argv else None)]))
        if name == "unique" and not argv:
            seen: dict[tuple, list] = {}
            for r in table.rows:
                seen.setdefault(tuple(map(str, r)), r)
            return self.emit(Table(table.columns, list(seen.values())))
        if name == "sort":
            return self.emit(self.sort_table(table, argv))
        try:
            return self.emit(self.chain(table, self._chain_for(name, argv, table)))
        except ChainError as exc:
            m = name == "where" and re.match(r"(?:unknown column|bare name) '([^']*)'", str(exc))
            if m:
                raise EngineError(f"unknown column {m.group(1)!r}; columns: {', '.join(table.columns)}") from None
            raise

    @staticmethod
    def sort_table(table: Table, argv: list[str]) -> Table:
        """bash-style sort on one column (header stays on top); with n, non-numeric keys sort last; u keeps the first row per key."""
        col, rev, num, uniq = _flag_spec(argv)
        if col is None:
            raise EngineError("name a column (sort COL, sort -r COL, sort -k2nr)")
        if col.isdigit():
            if not 1 <= int(col) <= len(table.columns):
                raise EngineError(f"column {col} out of range 1-{len(table.columns)}")
            k = int(col) - 1
        else:
            k = table.columns.index(resolve_col(col, table.columns))

        def val(r):
            v = r[k] if k < len(r) else None
            return "" if v is None else v

        rows_ = list(table.rows)
        if uniq:
            seen: dict[str, list] = {}
            for r in rows_:
                seen.setdefault(str(val(r)), r)
            rows_ = list(seen.values())
        if num:
            def numeric(v):
                return isinstance(v, (int, float)) and not isinstance(v, bool)
            good = sorted((r for r in rows_ if numeric(val(r))), key=val, reverse=rev)
            rows_ = good + [r for r in rows_ if not numeric(val(r))]
        else:
            rows_ = sorted(rows_, key=lambda r: str(val(r)), reverse=rev)
        return Table(table.columns, rows_, table.notes, table.info)

    @staticmethod
    def text_stage(name: str, argv: list[str], stdin: str | None) -> BuiltinResult:
        """head/tail/sort on header-less text (after cut/awk/uniq -c): plain line semantics."""
        lines = [ln for ln in (stdin or "").split("\n") if not is_note(ln)]
        while lines and lines[-1] == "":
            lines.pop()
        if name == "sort":
            out = _text_sort(lines, argv)
        else:
            n = _count_arg(argv)
            out = lines[:n] if name == "head" else (lines[-n:] if n else [])
        return BuiltinResult(stdout="".join(ln + "\n" for ln in out), stderr="", exit_code=0)

    def chain(self, table: Table, chain: str) -> Table:
        from .chain_graph import register_graph_steps

        register_graph_steps()
        cols, body = apply_chain(chain, table.columns, table.rows, context=self.svc)
        return Table(list(cols), [list(r) for r in body])

    @staticmethod
    def _chain_for(name: str, argv: list[str], table: Table) -> str:
        q = json.dumps
        if name == "py":
            return " ".join(argv)
        if name == "where":
            return f"where({_bare_names(' '.join(argv), table.columns)})"
        if name == "cols":
            refs = [x for a in argv for x in re.split(r"[,\s]+", a) if x]
            return f"cols({', '.join(q(int(x) if x.isdigit() else resolve_col(x, table.columns)) for x in refs)})"
        if name in ("count_by", "unique"):
            if len(argv) != 1:
                raise EngineError("expected one column name")
            return f"{name}({q(int(argv[0]) if argv[0].isdigit() else resolve_col(argv[0], table.columns))})"
        if name in ("head", "tail"):
            return f"{name}({_count_arg(argv)})"
        if name == "sort":
            col, rev, _num, _u = _flag_spec(argv)
            if col is None:
                raise EngineError("name a column (sort COL, sort -r COL, sort -k2nr)")
            if col.isdigit():
                if not 1 <= int(col) <= len(table.columns):
                    raise EngineError(f"column {col} out of range 1-{len(table.columns)}")
                col = table.columns[int(col) - 1]
            else:
                col = resolve_col(col, table.columns)
            return f"sort({q(('-' if rev else '') + col)})"
        raise EngineError(f"unknown stage {name}")

    def out(self, argv: list[str]) -> BuiltinResult:
        if len(argv) != 1 or not argv[0].isdigit():
            raise EngineError("usage: out N  (N from the footer '# n lines, showing k -> out N')")
        path = self.dir / f"out{int(argv[0])}.tsv"
        if not path.is_file():
            raise EngineError(f"no overflow file out{argv[0]}.tsv in this session")
        text = path.read_text(encoding="utf-8")
        first = text.split("\n", 1)[0]
        marker = path.with_suffix(".hdr")   # written when the file starts with a header line
        self.header = first.split("\t") if marker.is_file() else None
        return BuiltinResult(stdout=text, stderr="", exit_code=0)

    # -- dispatch
    def dispatch(self, name: str, argv: list[str], stdin: str | None) -> BuiltinResult:
        try:
            if name == "paperclaw":
                if not argv:
                    raise EngineError("paperclaw: name a command")
                name, argv = argv[0], argv[1:]
            if self.input is not None and not self.delivered:      # run(input=): the script's first command only
                self.delivered = True
                if not stdin:
                    stdin = self.input
                    self.input_used = name == "check" or name in STAGES or "-" in argv
            if name == "out":
                return self.out(argv)
            if name in STAGES:
                return self.stage(name, argv, stdin)
            cmd = lookup(name)
            if cmd is None:
                raise EngineError(f"unknown command {name}")
            return self.command(cmd, argv, stdin)
        except (ChainError, CliError, EngineError, ValueError, FileNotFoundError, duckdb.Error) as exc:
            return BuiltinResult(stdout="", stderr=f"{name}: {exc}\n", exit_code=2)


class _Parser(argparse.ArgumentParser):
    def error(self, message: str):
        raise EngineError(message)

    def exit(self, status: int = 0, message: str | None = None):
        raise EngineError(message or "bad arguments")


def _bare_names(expr: str, header: list[str]) -> str:
    """`year > 2020` -> `r.year > 2020`: bare column names (outside quotes and calls) become r.<column>."""
    names = sorted({h for h in header if re.fullmatch(r"[A-Za-z_]\w*", h)}, key=len, reverse=True)
    alias = {a: b for a, b in (("id", "publication_id"), ("publication_id", "id")) if a not in header and b in header}
    if not names:
        return expr
    pat = re.compile(r"(?<![\w.])(" + "|".join(map(re.escape, [*names, *alias])) + r")(?![\w(])")
    parts = re.split(r"""("[^"]*"|'[^']*')""", expr)
    return "".join(p if i % 2 else pat.sub(lambda m: "r." + alias.get(m.group(1), m.group(1)), p) for i, p in enumerate(parts))


# ------------------------------------------------------------------ output

def cap_output(text: str, run: Run, read: bool = False) -> str:
    """Cap once at the end: 60 lines / 6000 chars / 300 chars per line (2000 for read commands). The rest (plus the header)
    goes to out<N>.tsv of the session; the footer names it and `out N` re-emits it.
    Up to 5 trailing `# ` note lines are kept out of the cap and printed after the footer (the overflow file still has them)."""
    lines = text.split("\n")
    while lines and lines[-1] == "":
        lines.pop()
    k = len(lines)
    while k > 0 and len(lines) - k < 5 and lines[k - 1].startswith("# "):
        k -= 1
    body = lines[:k]
    limit = CAP_LINE_READ if read else CAP_LINE

    def clip(ln: str) -> str:
        return ln if len(ln) <= limit else f"{ln[:limit]}...[+{len(ln) - limit} chars]"

    notes = [clip(ln) for ln in lines[k:]]
    shown, chars = [], 0
    for ln in body:
        d = clip(ln)
        if len(shown) >= CAP_LINES or chars + len(d) + 1 > CAP_CHARS:
            break
        shown.append(d)
        chars += len(d) + 1
    if len(shown) == len(body):
        return "\n".join([*shown, *notes])
    path = next_overflow(run.dir)
    head = [lines[0]] if run.header and lines and lines[0] == "\t".join(run.header) else []
    path.write_text("\n".join(head + lines[len(shown):]) + "\n", encoding="utf-8")
    if head:
        path.with_suffix(".hdr").write_text("", encoding="utf-8")
    n = int(path.stem.removeprefix("out"))
    return "\n".join([*shown, f"# {len(lines)} lines, showing {len(shown)} -> out {n}", *notes])


def build_bash(run: Run) -> Bash:
    names = set(REGISTRY) | {a for c in REGISTRY.values() for a in c.aliases} | {"paperclaw", "out", *STAGES}
    builtins = {n: (lambda ctx, n=n: run.dispatch(n, list(ctx.argv), ctx.stdin)) for n in names}
    return Bash(custom_builtins=builtins, env={"HOME": "/home/agent", "LC_ALL": "C.UTF-8"}, cwd="/home/agent", **LIMITS)


MAX_INPUT = 200_000


def execute(script: str, key: str | None, svc: Any, stdin: str | None = None) -> tuple[str, bool]:
    """Run one script in a fresh shell -> (capped output with `# error:` lines, ok). Never raises.
    stdin (`run(input=)`) feeds the first command that has no piped input."""
    if stdin is not None and len(stdin) > MAX_INPUT:
        return f"# error: input is {len(stdin)} characters; the limit is {MAX_INPUT}", False
    try:
        run = Run(svc, key)
        run.input = stdin or None
        cmds = check_script(script)
    except EngineError as exc:
        return f"# error: {exc}", False
    if run.input is not None:
        first = cmds[0][1][0] if cmds[0][0] == "paperclaw" and cmds[0][1] else cmds[0][0]
        if first in TEXT_TOOLS and first not in STAGES:
            return "# error: input goes to the first command; start with check or cite", False
    read = any(n in READ_COMMANDS or (n == "paperclaw" and a and a[0] in READ_COMMANDS) for n, a in cmds)
    try:
        res = build_bash(run).execute_sync(script)
    except Exception as exc:  # the interpreter itself failed: report, do not crash the server
        return f"# error: {type(exc).__name__}: {exc}", False
    out = cap_output(res.stdout, run, read)
    errs = [ln.strip() for ln in (res.stderr or "").splitlines() if ln.strip()]
    if res.error:
        errs.append(str(res.error))
    errs = list(dict.fromkeys(errs))
    tail = "".join(f"\n# error: {e[:500]}" for e in errs)
    if run.input is not None and not run.input_used:
        tail = "\n# input unused" + tail
    return (out + tail).lstrip("\n"), not errs


def run_script(script: str, key: str | None, svc: Any, stdin: str | None = None) -> str:
    return execute(script, key, svc, stdin)[0]


def run_scripts(scripts: str | list[str], key: str | None, svc: Any, stdin: str | None = None) -> str:
    """One script -> its output; a list (<= 4) -> sections `## [i/n] <first 60 chars>`."""
    if isinstance(scripts, str):
        return run_script(scripts, key, svc, stdin)
    if not 1 <= len(scripts) <= MAX_SCRIPTS:
        return f"# error: give 1 to {MAX_SCRIPTS} scripts"
    return "\n".join(f"## [{i}/{len(scripts)}] {' '.join(s.split())[:60]}\n{run_script(s, key, svc, stdin)}"
                     for i, s in enumerate(scripts, 1))
