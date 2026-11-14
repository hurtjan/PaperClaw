"""Row-chain engine (adapted from sust_reporting docq): parse a chain string with `ast`, check it against an allowlist, interpret it.

A chain is calls and slices joined left to right: `grep("x", i=True).cols("page")[:5]`.
The first call may be bare; a leading slice (`[:20]`) works too. Nothing is ever passed to
eval/exec/compile: the AST is walked by hand and only the node types below are understood.
"""
from __future__ import annotations

import ast
import contextvars
import inspect
import operator
import time
from dataclasses import dataclass, field
from typing import Callable

import regex as re      # same syntax as `re`, plus a per-call timeout (no catastrophic backtracking)

MAX_CHAIN = 2000          # characters
MAX_ROWS = 50_000         # rows any intermediate result may hold
MAX_STR = 100_000         # longest string an expression may build
REGEX_BUDGET = 0.5        # seconds spent inside regex calls per chain, all grep() calls together
CHAIN_DEADLINE = 10.0     # wall-clock seconds of non-graph work per chain (graph steps extend it by their own time)
GRAPH_TOTAL_BUDGET = 30.0 # seconds of graph-step (service call) time per chain
MAX_GRAPH_STEPS = 3
MAX_EXPR_NODES = 150      # AST nodes per expression
_TICK = 1000              # rows between deadline checks
_SLOW = "chain too slow: narrow first ([:n], cols)"


@dataclass
class _State:
    """Per-call state (held in a ContextVar so concurrent chains do not interfere)."""
    ctx: object = None
    deadline: float = 0.0
    regex_left: float = REGEX_BUDGET
    graph_steps: int = 0
    graph_spent: float = 0.0


_state: contextvars.ContextVar = contextvars.ContextVar("chain_state", default=None)


def _st() -> _State:
    st = _state.get()
    if st is None:
        st = _State(deadline=time.monotonic() + CHAIN_DEADLINE, regex_left=REGEX_BUDGET)
        _state.set(st)
    return st


def _check_deadline() -> None:
    if time.monotonic() > _st().deadline:
        raise ChainError(_SLOW)


def _tick(i: int) -> None:
    if i % _TICK == 0:
        _check_deadline()


def graph_budget_left() -> float:
    """Seconds of graph-step time still available in the running chain."""
    return max(GRAPH_TOTAL_BUDGET - _st().graph_spent, 0.0)

ROOT = "ROOT"            # stand-in name so a chain starting with `[` parses


class ChainError(Exception):
    """Bad chain or bad arguments; the message carries a one-line hint."""


class _Skip(Exception):
    """Row has no such field: drop the row (never escapes the engine)."""


@dataclass
class Rows:
    header: list
    rows: list = field(default_factory=list)

    def col(self, ref, what="column") -> int:
        """0-based index of a column given by name or 1-based int."""
        if isinstance(ref, bool) or not isinstance(ref, (str, int)):
            raise ChainError(f"{what} must be a column name or a 1-based number")
        if isinstance(ref, int):
            if 1 <= ref <= len(self.header):
                return ref - 1
        elif ref in self.header:
            return self.header.index(ref)
        raise ChainError(f"unknown {what} {ref!r}. Columns: {', '.join(map(str, self.header))}")


# --- number reading ---
# magnitude words after a number; matched case-insensitively, optional trailing dot
_SUFFIX = {
    "k": 1e3, "tsd": 1e3, "thousand": 1e3,
    "m": 1e6, "mio": 1e6, "mill": 1e6, "mn": 1e6, "mln": 1e6, "million": 1e6, "millionen": 1e6,
    "bn": 1e9, "mrd": 1e9, "mia": 1e9, "billion": 1e9, "milliarden": 1e9, "milliarde": 1e9,
}
_SPACES = "       \t"
_MINUS = "−–—‒"        # unicode minus, en dash, em dash, figure dash
_CURRENCY = "€$£¥"
_BODY = re.compile(r"^(?P<num>\d[\d.,]*|[.,]\d+)\s*(?P<suf>[A-Za-z]+\.?)?$")


def _split_number(body: str, has_suffix: bool) -> float | None:
    """Turn '12.300,5' / '12,300' / '1.2' into a float using the locale heuristic."""
    dots, commas = body.count("."), body.count(",")
    if dots and commas:
        # both present: the one that comes last is the decimal mark
        dec = "." if body.rfind(".") > body.rfind(",") else ","
        thou = "," if dec == "." else "."
        if body.count(dec) > 1 or any(len(g) != 3 for g in body.split(dec)[0].split(thou)[1:]):
            return None
        body = body.replace(thou, "").replace(dec, ".")
    elif dots + commas:
        sep = "." if dots else ","
        n = dots + commas
        head, _, tail = body.partition(sep)
        if n > 1:
            # repeated mark = thousands, every group after the first must be 3 digits
            if any(len(g) != 3 for g in body.split(sep)[1:]):
                return None
            body = body.replace(sep, "")
        elif len(tail) == 3 and 1 <= len(head) <= 3 and not head.startswith("0") \
                and not has_suffix:
            body = head + tail               # '12,300' / '12.300' -> 12300
        else:
            body = head + "." + tail         # '1,2' / '1.2' / '0,500' / '1.234 Mio'
    try:
        return float(body)
    except ValueError:
        return None


def num(x) -> float | None:
    """Read a number out of report text; return a float or None (never raises).

    Handles: whitespace and nbsp/thin-space (also as thousands marks: '12 300'),
    '(450)' and a leading '-', unicode minus or en dash as negative, '%' and currency
    signs (stripped, value unchanged), magnitude words ('1.2 Mio', '1,2 Mrd', '3 bn',
    '5 k'), and both decimal conventions.

    Locale heuristic for one lone '.' or ',': exactly three digits after it, 1-3 digits
    before it (no leading 0) and no magnitude word -> thousands mark ('12,300' and
    '12.300' are both 12300); anything else -> decimal mark ('1.2', '12,30', '0,500',
    '1.234 Mio'). If both marks occur the later one is the decimal mark
    ('12.300,5' and '12,300.5' are 12300.5). A repeated mark is thousands ('1.234.567').
    A lone '-' / en dash (empty cell) and any other trailing text give None.
    """
    if x is None or isinstance(x, bool):
        return None
    if isinstance(x, (int, float)):
        return float(x)
    if not isinstance(x, str):
        return None
    s = x.strip(_SPACES + _CURRENCY).strip()
    for ch in _MINUS:
        s = s.replace(ch, "-")
    neg = False
    if s.startswith("(") and s.endswith(")"):
        neg, s = True, s[1:-1].strip(_SPACES + _CURRENCY)
    if s.startswith("-"):
        neg, s = True, s[1:].strip(_SPACES + _CURRENCY)
    elif s.startswith("+"):
        s = s[1:].strip(_SPACES + _CURRENCY)
    s = s.rstrip("%").strip(_SPACES + _CURRENCY)
    if s.upper().endswith(("EUR", "USD")):
        s = s[:-3].strip()
    if not s:
        return None
    # 'a b' digit groups ('12 300') -> join; a space before a letter stays a separator
    s = re.sub(r"(?<=\d)[" + _SPACES + r"](?=\d{3}(?!\d))", "", s)
    m = _BODY.match(s)
    if not m:
        return None
    mult = 1.0
    suf = m.group("suf")
    if suf:
        mult = _SUFFIX.get(suf.rstrip(".").lower())
        if mult is None:
            return None
    val = _split_number(m.group("num"), bool(suf))
    if val is None:
        return None
    val *= mult
    return -val if neg else val


# --- step registry -----------------------------------------------------------

@dataclass
class _Step:
    fn: Callable
    expr: bool      # arguments are expressions evaluated per row (Expr objects)


STEPS: dict[str, _Step] = {}


def step(name: str, expr: bool = False):
    """Register `fn(rows: Rows, *args, **kwargs) -> Rows` as chain step `name`."""
    def deco(fn):
        STEPS[name] = _Step(fn, expr)
        return fn
    return deco


# --- expressions ---------------------------------------------------------------

_CMP = {ast.Eq: operator.eq, ast.NotEq: operator.ne, ast.Lt: operator.lt, ast.LtE: operator.le,
        ast.Gt: operator.gt, ast.GtE: operator.ge}
_ARITH = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
          ast.Div: operator.truediv}
_HELP = "allowed: r.<column>, r[1], comparisons, and/or/not, in, + - * /, literals, num() len() lower() upper()"


def _text(v) -> str:
    return "" if v is None else str(v)


_HELPERS = {
    "num": lambda v: num(v),
    "len": lambda v: 0 if v is None else len(v),
    "lower": lambda v: _text(v).lower(),
    "upper": lambda v: _text(v).upper(),
}


def _isnum(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _compare(op, a, b) -> bool:
    if isinstance(op, (ast.In, ast.NotIn)):
        if isinstance(b, str):
            hit = _text(a) in b if isinstance(a, str) else False
        elif b is None:
            hit = isinstance(a, str) and a == ""
        else:
            hit = a in b
        return hit if isinstance(op, ast.In) else not hit
    if isinstance(op, (ast.Eq, ast.NotEq)):
        return _CMP[type(op)](a, b)
    if a is None or b is None:
        return False
    if isinstance(a, str) != isinstance(b, str):      # '1,200' vs 1000: read the text side
        a, b = (num(a), b) if isinstance(a, str) else (a, num(b))
        if a is None or b is None:
            return False
    try:
        return _CMP[type(op)](a, b)
    except TypeError:
        return False


class Expr:
    """A checked expression; `ev(header_index, row)` evaluates it for one row."""

    def __init__(self, node: ast.AST):
        self.node = node
        self.uses_row = False
        if sum(1 for _ in ast.walk(node)) > MAX_EXPR_NODES:
            raise ChainError(f"expression too large (over {MAX_EXPR_NODES} nodes); simplify it")
        self._check(node)

    @property
    def const_str(self):
        n = self.node
        return n.value if isinstance(n, ast.Constant) and isinstance(n.value, str) else None

    # validation, once, at parse time
    def _check(self, n):
        if isinstance(n, ast.Constant):
            if isinstance(n.value, bool) or not isinstance(n.value, (str, int, float)):
                raise ChainError(f"literal {n.value!r} not allowed; use str, int or float")
        elif isinstance(n, ast.Tuple):
            for e in n.elts:
                self._check(e)
        elif isinstance(n, ast.List):
            for e in n.elts:
                if not isinstance(e, ast.Constant):
                    raise ChainError("list literals may hold only str/int/float constants")
                self._check(e)
        elif isinstance(n, ast.BoolOp):
            for e in n.values:
                self._check(e)
        elif isinstance(n, ast.UnaryOp):
            if not isinstance(n.op, (ast.Not, ast.USub, ast.UAdd)):
                raise ChainError(f"operator {type(n.op).__name__} not allowed; {_HELP}")
            self._check(n.operand)
        elif isinstance(n, ast.BinOp):
            if type(n.op) not in _ARITH:
                raise ChainError(f"operator {type(n.op).__name__} not allowed; only + - * /")
            self._check(n.left)
            self._check(n.right)
        elif isinstance(n, ast.Compare):
            for op in n.ops:
                if not isinstance(op, (*_CMP, ast.In, ast.NotIn)):
                    raise ChainError("'is' / 'is not' not allowed; use == or in")
            for e in (n.left, *n.comparators):
                self._check(e)
        elif isinstance(n, ast.Attribute):
            if not (isinstance(n.value, ast.Name) and n.value.id == "r"):
                raise ChainError("attribute access only as r.<column>")
            if "__" in n.attr:
                raise ChainError("names with '__' are not allowed")
            self.uses_row = True
        elif isinstance(n, ast.Subscript):
            if not (isinstance(n.value, ast.Name) and n.value.id == "r"):
                raise ChainError("indexing only as r[1], r[2], ... (1-based)")
            i = n.slice
            if not (isinstance(i, ast.Constant) and isinstance(i.value, int)
                    and not isinstance(i.value, bool) and i.value >= 1):
                raise ChainError("r[i] needs a literal integer i >= 1 (1 = first column)")
            self.uses_row = True
        elif isinstance(n, ast.Call):
            if not (isinstance(n.func, ast.Name) and n.func.id in _HELPERS):
                name = n.func.id if isinstance(n.func, ast.Name) else "attribute call"
                raise ChainError(f"call {name!r} not allowed in an expression; helpers: "
                                 f"{', '.join(_HELPERS)}")
            if n.keywords or len(n.args) != 1 or isinstance(n.args[0], ast.Starred):
                raise ChainError(f"{n.func.id}() takes exactly one plain argument")
            self._check(n.args[0])
        elif isinstance(n, ast.Name):
            if "__" in n.id:
                raise ChainError("names with '__' are not allowed")
            raise ChainError(f"bare name {n.id!r} not allowed; use r.<column> for fields")
        elif isinstance(n, ast.Lambda):
            raise ChainError("lambda not allowed; write a where(...) expression on r")
        elif isinstance(n, (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)):
            raise ChainError("comprehensions not allowed; use where(), sort(), count_by()")
        elif isinstance(n, ast.Starred):
            raise ChainError("starred arguments not allowed")
        else:
            raise ChainError(f"{type(n).__name__} not allowed in an expression; {_HELP}")

    def ev(self, idx: dict, row: tuple):
        return self._ev(self.node, idx, row)

    def _field(self, idx, row, col, i):
        if i is None:
            if col not in idx:
                raise ChainError(f"unknown column {col!r}. Columns: {', '.join(idx)}")
            i = idx[col]
        if i >= len(row):
            raise _Skip
        return row[i]

    def _ev(self, n, idx, row):
        if isinstance(n, ast.Constant):
            return n.value
        if isinstance(n, (ast.Tuple, ast.List)):
            return tuple(self._ev(e, idx, row) for e in n.elts)
        if isinstance(n, ast.Attribute):
            return self._field(idx, row, n.attr, None)
        if isinstance(n, ast.Subscript):
            return self._field(idx, row, None, n.slice.value - 1)
        if isinstance(n, ast.BoolOp):
            isand = isinstance(n.op, ast.And)
            v = None
            for e in n.values:
                v = self._ev(e, idx, row)
                if bool(v) != isand:
                    return v
            return v
        if isinstance(n, ast.UnaryOp):
            v = self._ev(n.operand, idx, row)
            if isinstance(n.op, ast.Not):
                return not v
            if v is None or not _isnum(v):
                return None
            return -v if isinstance(n.op, ast.USub) else v
        if isinstance(n, ast.BinOp):
            a, b = self._ev(n.left, idx, row), self._ev(n.right, idx, row)
            if isinstance(n.op, ast.Mult) and (isinstance(a, str) or isinstance(b, str)):
                raise ChainError("string * number is not allowed")
            if isinstance(n.op, ast.Add) and isinstance(a, str) and isinstance(b, str):
                if len(a) + len(b) > MAX_STR:
                    raise ChainError(f"string longer than {MAX_STR} characters")
                return a + b
            if not (_isnum(a) and _isnum(b)):
                return None                  # None (e.g. unreadable num()) propagates
            try:
                return _ARITH[type(n.op)](a, b)
            except (ZeroDivisionError, OverflowError):
                return None
        if isinstance(n, ast.Compare):
            left = self._ev(n.left, idx, row)
            for op, c in zip(n.ops, n.comparators):
                right = self._ev(c, idx, row)
                if not _compare(op, left, right):
                    return False
                left = right
            return True
        if isinstance(n, ast.Call):
            return _HELPERS[n.func.id](self._ev(n.args[0], idx, row))
        raise ChainError("unsupported expression")      # unreachable after _check


# --- parsing ---------------------------------------------------------------------

def _const(node):
    """Evaluate a row-free literal argument (str, int, float, tuple, negative number)."""
    if isinstance(node, ast.Constant) and (node.value is None or isinstance(node.value, bool)):
        return node.value                   # True/False/None are fine as step options
    e = Expr(node)
    if e.uses_row:
        raise ChainError("r.<column> is only allowed in where() / sort()")
    return e.ev({}, ())


def _slice_part(n):
    return None if n is None else _const(n)


def _parse(chain: str) -> list:
    """Chain string -> list of ('call', name, args, kwargs) / ('slice', slice) / ('index', int)."""
    if len(chain) > MAX_CHAIN:
        raise ChainError(f"chain too long (max {MAX_CHAIN} characters)")
    src = chain.strip()
    bare_slice = src.startswith("[")
    try:
        tree = ast.parse(ROOT + src if bare_slice else src, mode="eval")
    except (SyntaxError, ValueError, RecursionError, MemoryError) as e:
        if bare_slice:
            try:
                if isinstance(ast.parse(src, mode="eval").body, (ast.ListComp, ast.SetComp)):
                    raise ChainError("comprehensions not allowed; use where(), sort(), count_by()")
            except SyntaxError:
                pass
        raise ChainError(f"syntax error in chain ({e.__class__.__name__}). "
                         'Example: grep("scope 2", i=True).cols("page", "text")[:10]') from None
    steps: list = []
    n = tree.body
    while True:
        if isinstance(n, ast.Call):
            f = n.func
            if isinstance(f, ast.Attribute):
                name, nxt = f.attr, f.value
            elif isinstance(f, ast.Name):
                name, nxt = f.id, None
            else:
                raise ChainError("only step calls allowed: grep(...), count(), ...")
            if "__" in name:
                raise ChainError("names with '__' are not allowed")
            steps.append(("call", name, n.args, n.keywords))
            if nxt is None:
                break
            n = nxt
        elif isinstance(n, ast.Subscript):
            sl = n.slice
            if isinstance(sl, ast.Slice):
                steps.append(("slice", sl))
            elif isinstance(sl, (ast.Constant, ast.UnaryOp)):
                steps.append(("index", sl))
            else:
                raise ChainError("only [a:b] slices or [i] allowed after a step")
            n = n.value
        elif isinstance(n, ast.Name) and bare_slice and n.id == ROOT and steps:
            break
        elif isinstance(n, (ast.ListComp, ast.GeneratorExp, ast.SetComp, ast.DictComp)):
            raise ChainError("comprehensions not allowed; use where(), sort(), count_by()")
        elif isinstance(n, ast.Lambda):
            raise ChainError("lambda not allowed; use where(...) with r.<column>")
        elif isinstance(n, ast.Name) and "__" in n.id:
            raise ChainError("names with '__' are not allowed")
        elif isinstance(n, ast.Attribute):
            raise ChainError("attribute access not allowed; steps are calls: grep(...).count()")
        else:
            raise ChainError("a chain is calls and slices only: head(5).grep(\"x\")[:3]")
    steps.reverse()
    return steps


def _bind_args(name, st: _Step, args, keywords):
    for a in args:
        if isinstance(a, ast.Starred):
            raise ChainError("starred arguments not allowed")
    for k in keywords:
        if k.arg is None:
            raise ChainError("** arguments not allowed")
        if "__" in k.arg:
            raise ChainError("names with '__' are not allowed")
    if st.expr:
        if keywords:
            raise ChainError(f"{name}() takes no keyword arguments")
        return [Expr(a) for a in args], {}
    return [_const(a) for a in args], {k.arg: _const(k.value) for k in keywords}


def _cap(t) -> None:
    if len(t.rows) > MAX_ROWS:
        raise ChainError(f"intermediate result over {MAX_ROWS} rows; narrow earlier with [:n] or where()")


def _call(t: Rows, name, args, keywords) -> Rows:
    st = STEPS.get(name)
    if st is None:
        raise ChainError(f"unknown step {name!r}. Steps: {', '.join(sorted(STEPS))}")
    a, kw = _bind_args(name, st, args, keywords)
    try:
        inspect.signature(st.fn).bind(t, *a, **kw)
    except TypeError as e:
        raise ChainError(f"bad arguments for {name}(): {e}") from None
    _check_deadline()
    try:
        out = st.fn(t, *a, **kw)
    except (ChainError, _Skip):
        raise
    except Exception:
        raise ChainError(f"internal error in chain step {name}") from None
    _cap(out)
    return out


def apply_chain(chain: str, columns: list, rows: list, context=None) -> tuple:
    """Apply `chain` to a table; return (header, rows). Raises ChainError on bad input."""
    if not isinstance(chain, str):
        raise ChainError("chain must be a string")
    if "\x00" in chain:
        raise ChainError("NUL character in chain")
    if not chain.strip():
        return list(columns), [list(r) for r in rows]
    steps = _parse(chain)
    t = Rows(list(columns), [list(r) for r in rows])
    token = _state.set(_State(ctx=context, deadline=time.monotonic() + CHAIN_DEADLINE, regex_left=REGEX_BUDGET))
    try:
        return _run(steps, t)
    finally:
        _state.reset(token)


def _run(steps, t: Rows) -> tuple:
    _cap(t)
    for s in steps:
        _check_deadline()
        if s[0] == "call":
            t = _call(t, s[1], s[2], s[3])
        elif s[0] == "slice":
            sl = s[1]
            parts = [_slice_part(p) for p in (sl.lower, sl.upper, sl.step)]
            if any(p is not None and (isinstance(p, bool) or not isinstance(p, int)) for p in parts):
                raise ChainError("slice bounds must be integers")
            if parts[2] == 0:
                raise ChainError("slice step cannot be 0")
            t = Rows(t.header, t.rows[slice(*parts)])
        else:
            i = _const(s[1])
            if isinstance(i, bool) or not isinstance(i, int):
                raise ChainError("row index must be an integer")
            t = Rows(t.header, t.rows[i:i + 1] if i != -1 else t.rows[-1:])
    return t.header, t.rows


# --- steps -------------------------------------------------------------------------

def _int(v, what) -> int:
    if isinstance(v, bool) or not isinstance(v, int):
        raise ChainError(f"{what} must be an integer")
    return v


@step("head")
def head(t: Rows, n: int = 10) -> Rows:
    return Rows(t.header, t.rows[:max(_int(n, "n"), 0)])


@step("tail")
def tail(t: Rows, n: int = 10) -> Rows:
    n = max(_int(n, "n"), 0)
    return Rows(t.header, t.rows[-n:] if n else [])


@step("grep")
def grep(t: Rows, pattern: str, i: bool = False, v: bool = False, col=None) -> Rows:
    if not isinstance(pattern, str):
        raise ChainError("grep pattern must be a string")
    try:
        rx = re.compile(pattern, re.I if i else 0)
    except re.error as e:
        raise ChainError(f"bad regex {pattern!r}: {e}") from None
    ci = None if col is None else t.col(col)

    def search(s):
        state = _st()
        t0 = time.monotonic()
        try:
            if state.regex_left <= 0:
                raise TimeoutError
            return rx.search(s, timeout=state.regex_left) is not None
        except TimeoutError:
            raise ChainError("pattern too slow, simplify it (avoid nested repeats like (a+)+)") from None
        finally:
            state.regex_left -= time.monotonic() - t0

    def hit(row):
        if ci is None:
            s = "\t".join(_text(x) for x in row)
        elif ci < len(row):
            s = _text(row[ci])
        else:
            return None                      # field missing: row is skipped either way
        return search(s)

    out = []
    for n, row in enumerate(t.rows):
        _tick(n)
        h = hit(row)
        if h is not None and h != bool(v):
            out.append(row)
    return Rows(t.header, out)


@step("count")
def count(t: Rows) -> Rows:
    return Rows(["n"], [[len(t.rows)]])


@step("cols")
def cols(t: Rows, *names) -> Rows:
    if not names:
        raise ChainError("cols() needs column names or 1-based numbers")
    idx = [t.col(x) for x in names]
    out = [[row[i] if i < len(row) else None for i in idx] for row in t.rows]
    return Rows([t.header[i] for i in idx], out)


@step("width")
def width(t: Rows, n: int) -> Rows:
    n = _int(n, "n")
    if n < 1:
        raise ChainError("width(n) needs n >= 1")

    def cut(x):
        if isinstance(x, str) and len(x) > n:
            return x[:n - 3] + "..." if n > 3 else x[:n]
        return x

    return Rows(t.header, [[cut(x) for x in row] for row in t.rows])


@step("where", expr=True)
def where(t: Rows, expr: Expr) -> Rows:
    idx = _idx(t)
    out = []
    for n, row in enumerate(t.rows):
        _tick(n)
        try:
            if expr.ev(idx, row):
                out.append(row)
        except (_Skip, TypeError, ValueError):
            continue
    return Rows(t.header, out)


def _idx(t: Rows) -> dict:
    idx: dict = {}
    for i, h in enumerate(t.header):
        idx.setdefault(h, i)
    return idx


def _rank(v):
    """Sort key that never compares unlike types; None sorts with the missing rows."""
    if v is None:
        return None
    if _isnum(v):
        return (0, float(v))
    return (1, str(v))


@step("sort", expr=True)
def sort(t: Rows, key: Expr) -> Rows:
    idx = _idx(t)
    desc = False
    name = key.const_str
    if name is not None:
        if name not in idx and name.startswith("-"):
            name, desc = name[1:], True
        if name not in idx:
            raise ChainError(f"unknown sort column {name!r}. Columns: {', '.join(t.header)}")
        key = Expr(ast.Attribute(value=ast.Name(id="r"), attr=name))
    keyed, rest = [], []
    for n, row in enumerate(t.rows):
        _tick(n)
        try:
            k = _rank(key.ev(idx, row))
        except (_Skip, TypeError, ValueError):
            k = None
        (rest if k is None else keyed).append((k, row))
    keyed.sort(key=lambda p: p[0], reverse=desc)
    return Rows(t.header, [r for _, r in keyed] + [r for _, r in rest])


def _hashable(v):
    return v if isinstance(v, (str, int, float, type(None))) else str(v)


@step("unique")
def unique(t: Rows, col) -> Rows:
    ci = t.col(col)
    seen, out = set(), []
    for n, row in enumerate(t.rows):
        _tick(n)
        if ci >= len(row):
            continue
        k = _hashable(row[ci])
        if k not in seen:
            seen.add(k)
            out.append(row)
    return Rows(t.header, out)


@step("count_by")
def count_by(t: Rows, col) -> Rows:
    ci = t.col(col)
    counts: dict = {}
    for n, row in enumerate(t.rows):
        _tick(n)
        if ci < len(row):
            k = _hashable(row[ci])
            counts[k] = counts.get(k, 0) + 1
    return Rows([t.header[ci], "n"], [[k, v] for k, v in counts.items()])




# --- extension point for steps that need the query service (graph steps) --------------

def register_step(name: str, fn: Callable) -> None:
    """Register `fn(columns, rows, args, context) -> (columns, rows)` as chain step `name`.

    `args` is the list of literal positional arguments (no keywords); `context` is whatever
    was passed to apply_chain (the QueryService). Raise ChainError for bad input.
    """
    def wrapped(t: Rows, *args) -> Rows:
        st = _st()
        if st.graph_steps >= MAX_GRAPH_STEPS:
            raise ChainError(f"at most {MAX_GRAPH_STEPS} graph steps per chain; split the question or narrow with [:n]")
        st.graph_steps += 1
        t0 = time.monotonic()
        try:
            cols_, rows_ = fn(t.header, t.rows, list(args), st.ctx)
        finally:
            spent = time.monotonic() - t0
            st.graph_spent += spent
            st.deadline += spent      # graph time does not count against CHAIN_DEADLINE
        if st.graph_spent > GRAPH_TOTAL_BUDGET:
            raise ChainError("graph steps took too long; use fewer ids ([:10])")
        return Rows(list(cols_), [list(r) for r in rows_])
    STEPS[name] = _Step(wrapped, False)
