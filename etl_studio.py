#!/usr/bin/env python3
"""استوديو خطوط بيانات ETL ببايثون | Python ETL Pipeline Studio — CLI
المبرمج مرتضى / Programmer Mortada

Stdlib-only ETL engine with the same step semantics as the web studio:
filter, derive, cast, fill, dedupe, sort, limit, groupby, join, select.

Usage:
  python3 etl_studio.py demo [outdir]
  python3 etl_studio.py run pipeline.json input.csv output.csv [--join second.csv]
  python3 etl_studio.py validate pipeline.json

Exit codes: 0 ok, 1 step error, 2 invalid config / file / input data.
"""
import argparse
import csv
import functools
import io
import json
import math
import os
import re
import statistics
import sys
from datetime import date

# ==ENGINE_START==
STEP_TYPES = ["filter", "derive", "cast", "fill", "dedupe", "sort",
              "limit", "groupby", "join", "select"]

ENUMS = {
    ("filter", "op"): ["=", "!=", ">", ">=", "<", "<=", "contains",
                       "is-empty", "not-empty"],
    ("derive", "op"): ["+", "-", "*", "/", "%", "concat"],
    ("derive", "rightMode"): ["column", "const"],
    ("cast", "to"): ["number", "text", "date", "bool"],
    ("fill", "mode"): ["constant", "mean", "median"],
    ("sort", "dir"): ["asc", "desc"],
    ("groupby", "fn"): ["sum", "avg", "count", "min", "max"],
    ("join", "how"): ["left", "inner"],
}

NUM_RE = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$")
INT_RE = re.compile(r"^[+-]?\d+$")


class StepError(Exception):
    pass


# ---------- values ----------
def convert(raw):
    """CSV cell -> None / bool / number / string (same rule as the web UI).
    Strict numbers only: no hex, NaN, Infinity or 1_000 underscores;
    overflow (1e999) stays text so a cast can fail honestly."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        return raw
    s = raw.strip()
    if s == "":
        return None
    low = s.lower()
    if low in ("true", "false"):
        return low == "true"
    if INT_RE.match(s):
        return int(s)
    if NUM_RE.match(s):
        v = float(s)
        if math.isfinite(v):
            return v
    return raw


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) \
        and math.isfinite(v)


def to_num(v):
    if is_num(v):
        return float(v)
    if isinstance(v, bool):
        return 1.0 if v else 0.0
    if isinstance(v, str):
        s = v.strip().replace(",", "")
        if NUM_RE.match(s):
            n = float(s)
            return n if math.isfinite(n) else None
    return None


def fmt(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False, separators=(",", ":"))
    if isinstance(v, float):
        if math.isnan(v):
            return "NaN"
        if math.isinf(v):
            return "Infinity" if v > 0 else "-Infinity"
        if v.is_integer():
            return str(int(v))
    return str(v)


def typed_key(v):
    """Key distinguishing null vs '' vs 1 vs '1' vs true (JS parity)."""
    if v is None:
        return '["null",null]'
    if isinstance(v, bool):
        return json.dumps(["bool", v])
    if isinstance(v, (int, float)):
        return json.dumps(["num", float(v)])
    if isinstance(v, str):
        return json.dumps(["str", v], ensure_ascii=False)
    return json.dumps(["obj", v], ensure_ascii=False, sort_keys=True,
                      default=str)


def unique_cols(cols):
    """Rename duplicate column names uniquely: a, a_2, a_3 ..."""
    reserved = set(cols)
    used, out = set(), []
    for c in cols:
        if c not in used:
            used.add(c)
            out.append(c)
            continue
        i = 2
        while f"{c}_{i}" in used or f"{c}_{i}" in reserved:
            i += 1
        name = f"{c}_{i}"
        used.add(name)
        out.append(name)
    return out


_DATE_YMD = re.compile(
    r"^(\d{4})[-/](\d{1,2})[-/](\d{1,2})"
    r"(?:[T ](\d{1,2}):(\d{2})(?::(\d{2}))?)?$")
_DATE_DMY = re.compile(
    r"^(\d{1,2})[-/](\d{1,2})[-/](\d{4})"
    r"(?:[T ](\d{1,2}):(\d{2})(?::(\d{2}))?)?$")


def parse_date(s):
    """Real-calendar dates only, anchored, optional explicit time suffix.
    Formats: YYYY-MM-DD / YYYY/MM/DD / DD-MM-YYYY / DD/MM/YYYY."""
    if not isinstance(s, str):
        return None
    s = s.strip()
    m = _DATE_YMD.match(s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        hh, mm, ss = m.group(4), m.group(5), m.group(6)
    else:
        m = _DATE_DMY.match(s)
        if not m:
            return None
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        hh, mm, ss = m.group(4), m.group(5), m.group(6)
    if hh is not None and not (int(hh) < 24 and int(mm) < 60
                               and (ss is None or int(ss) < 60)):
        return None
    try:
        return date(y, mo, d).isoformat()
    except ValueError:
        return None


# ---------- tables: {"cols": [...], "rows": [[...], ...]} ----------
def read_csv_text(text):
    text = text.lstrip("\ufeff")
    if text.strip() == "":
        raise ValueError("input CSV is empty")
    try:
        raw = list(csv.reader(io.StringIO(text), strict=True))
    except csv.Error as exc:
        raise ValueError(f"could not parse CSV: {exc}") from None
    # skip only truly blank lines; a structured all-empty row (,,) is kept
    rows = [r for r in raw if len(r) > 1 or (r and r[0].strip() != "")]
    if not rows:
        raise ValueError("input CSV is empty")
    width = max(len(r) for r in rows)
    header = rows[0] + [""] * (width - len(rows[0]))
    cols = unique_cols([
        (c.strip() if c.strip() else
         (f"extra_{i + 1}" if i >= len(rows[0]) else f"col_{i + 1}"))
        for i, c in enumerate(header)])
    out = []
    for r in rows[1:]:
        out.append([convert(r[i]) if i < len(r) else None
                    for i in range(width)])
    return {"cols": cols, "rows": out}


def _table_from_json(data):
    if isinstance(data, dict):
        data = [data]
    if not isinstance(data, list) or \
            any(not isinstance(o, dict) for o in data):
        raise ValueError("JSON input must be an array of objects "
                         "(or a single object)")
    cols = []
    for obj in data:
        for k in obj:
            if k not in cols:
                cols.append(k)
    cols = unique_cols(cols)
    return {"cols": cols,
            "rows": [[convert(obj.get(c)) if isinstance(obj.get(c), str)
                      else obj.get(c) for c in cols] for obj in data]}


def read_table(path):
    with open(path, encoding="utf-8-sig") as fh:
        text = fh.read()
    if text.strip() == "":
        raise ValueError(f"input file is empty: {path}")
    low = path.lower()
    if low.endswith(".csv"):
        return read_csv_text(text)
    if low.endswith(".json"):
        try:
            return _table_from_json(json.loads(text))
        except json.JSONDecodeError as exc:
            raise ValueError(f"could not parse JSON in {path}: {exc}") from None
    s = text.lstrip()
    if s[:1] in "[{":
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            first = s.splitlines()[0] if s.splitlines() else ""
            if "," in first:  # looks like CSV, e.g. header "[tag],b"
                return read_csv_text(text)
            raise ValueError(f"could not parse JSON in {path}") from None
        return _table_from_json(data)
    return read_csv_text(text)


def _csv_safe(v):
    """Neutralize spreadsheet formula injection in string cells."""
    s = fmt(v)
    if isinstance(v, str) and s[:1] in ("=", "+", "-", "@", "\t", "\r") \
            and not NUM_RE.match(s.strip()):
        return "'" + s
    return s


def write_csv(table, path):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow([_csv_safe(c) for c in table["cols"]])
        for r in table["rows"]:
            w.writerow([_csv_safe(v) for v in r])


def col_idx(table, name, step_type):
    if name not in table["cols"]:
        raise StepError(f"{step_type}: column '{name}' not found "
                        f"(available: {', '.join(table['cols']) or 'none'})")
    return table["cols"].index(name)


def clone(table):
    return {"cols": list(table["cols"]),
            "rows": [list(r) for r in table["rows"]]}


def _check_enum(step_type, param, value):
    allowed = ENUMS.get((step_type, param))
    if allowed is not None and value not in allowed:
        raise StepError(f"{step_type}: invalid {param} '{value}' "
                        f"(allowed: {', '.join(allowed)})")
    return value


def _param_str(p, key):
    v = p.get(key, "")
    return "" if v is None else str(v)


# ---------- steps: each returns (table, warnings, info) ----------
def step_filter(t, p, second):
    i = col_idx(t, p.get("column"), "filter")
    op = _check_enum("filter", "op", p.get("op", "="))
    raw = _param_str(p, "value")
    val = convert(raw) if raw != "" else ""
    out = []
    for r in t["rows"]:
        v = r[i]
        keep = False
        if op == "is-empty":
            keep = v is None or v == ""
        elif op == "not-empty":
            keep = not (v is None or v == "")
        elif op == "contains":
            keep = v is not None and raw.lower() in fmt(v).lower()
        elif v is not None:
            a, b = to_num(v), to_num(val)
            if a is not None and b is not None:
                x, y = a, b
            else:
                x, y = fmt(v).lower(), fmt(val).lower()
            keep = {"=": x == y, "!=": x != y, ">": x > y, ">=": x >= y,
                    "<": x < y, "<=": x <= y}[op]
        if keep:
            out.append(r)
    return {"cols": t["cols"], "rows": out}, 0, {}


def step_derive(t, p, second):
    li = col_idx(t, p.get("left"), "derive")
    name = _param_str(p, "name").strip() or "derived"
    op = _check_enum("derive", "op", p.get("op", "+"))
    _check_enum("derive", "rightMode", p.get("rightMode", "const"))
    ri = col_idx(t, p.get("right"), "derive") \
        if p.get("rightMode") == "column" else None
    const = convert(_param_str(p, "const"))
    t = clone(t)
    info = {}
    if name in t["cols"]:
        ni = t["cols"].index(name)
        info["overwrittenColumn"] = name
    else:
        t["cols"].append(name)
        ni = len(t["cols"]) - 1
        for r in t["rows"]:
            r.append(None)
    warn = 0
    for r in t["rows"]:
        a, b = r[li], (r[ri] if ri is not None else const)
        if op == "concat":
            r[ni] = ("" if a is None else fmt(a)) + \
                    ("" if b is None else fmt(b))
            continue
        x, y = to_num(a), to_num(b)
        if x is None or y is None:
            r[ni] = None
            warn += 1
            continue
        if op in ("/", "%") and y == 0:
            r[ni] = None
            warn += 1
            continue
        if op == "+":
            res = x + y
        elif op == "-":
            res = x - y
        elif op == "*":
            res = x * y
        elif op == "/":
            res = x / y
        else:  # "%": truncated modulo, same sign rule as JS
            res = math.fmod(x, y)
        if not math.isfinite(res):
            r[ni] = None
            warn += 1
        else:
            r[ni] = res
    return t, warn, info


def step_cast(t, p, second):
    i = col_idx(t, p.get("column"), "cast")
    target = _check_enum("cast", "to", p.get("to", "number"))
    t = clone(t)
    fail = 0
    for r in t["rows"]:
        v = r[i]
        if v is None:
            continue
        if target == "number":
            n = to_num(v)
            if n is None:
                r[i] = None
                fail += 1
            else:
                r[i] = n
        elif target == "text":
            r[i] = fmt(v)
        elif target == "date":
            d = parse_date(fmt(v))
            if d is None:
                r[i] = None
                fail += 1
            else:
                r[i] = d
        elif target == "bool":
            s = fmt(v).lower()
            if s in ("true", "1", "yes", "y"):
                r[i] = True
            elif s in ("false", "0", "no", "n"):
                r[i] = False
            else:
                r[i] = None
                fail += 1
    return t, fail, {"castFailures": fail}


def step_fill(t, p, second):
    i = col_idx(t, p.get("column"), "fill")
    mode = _check_enum("fill", "mode", p.get("mode", "constant"))
    t = clone(t)
    if mode in ("mean", "median"):
        nums = [n for n in (to_num(r[i]) for r in t["rows"]) if n is not None]
        if not nums:
            raise StepError("fill: no numeric values to compute " + mode)
        fill_v = statistics.fmean(nums) if mode == "mean" \
            else statistics.median(nums)
        if not math.isfinite(fill_v):
            raise StepError("fill: computed " + mode + " is not finite")
    else:
        raw = _param_str(p, "value")
        if raw.strip() == "":
            raise StepError("fill: constant value must not be empty")
        fill_v = convert(raw)
    filled = 0
    for r in t["rows"]:
        if r[i] is None or r[i] == "":
            r[i] = fill_v
            filled += 1
    return t, 0, {"filled": filled}


def step_dedupe(t, p, second):
    key = p.get("key") or ""
    if not isinstance(key, str):
        raise StepError("dedupe: key must be a column name")
    ki = col_idx(t, key, "dedupe") if key else None
    seen, out = set(), []
    for r in t["rows"]:
        k = typed_key(r[ki]) if ki is not None else \
            json.dumps([typed_key(v) for v in r])
        if k not in seen:
            seen.add(k)
            out.append(r)
    removed = len(t["rows"]) - len(out)
    return {"cols": t["cols"], "rows": out}, 0, {"duplicatesRemoved": removed}


def step_sort(t, p, second):
    i = col_idx(t, p.get("column"), "sort")
    desc = _check_enum("sort", "dir", p.get("dir", "asc")) == "desc"
    present = [r for r in t["rows"] if r[i] is not None and r[i] != ""]
    missing = [r for r in t["rows"] if r[i] is None or r[i] == ""]

    def cmp(ra, rb):
        a, b = to_num(ra[i]), to_num(rb[i])
        if a is not None and b is not None:
            c = (a > b) - (a < b)
        elif a is not None:
            c = -1
        elif b is not None:
            c = 1
        else:
            x, y = fmt(ra[i]).lower(), fmt(rb[i]).lower()
            c = (x > y) - (x < y)
        return -c if desc else c

    present.sort(key=functools.cmp_to_key(cmp))
    return {"cols": t["cols"], "rows": present + missing}, 0, {}


def step_limit(t, p, second):
    raw = p.get("n")
    if raw is None or isinstance(raw, bool) or \
            (isinstance(raw, str) and raw.strip() == ""):
        raise StepError("limit: N must be a number")
    n = to_num(raw)
    if n is None:
        raise StepError("limit: N must be a number")
    n = max(0, int(n))  # int() truncates toward zero, like Math.floor for n>=0
    if n < 0:
        n = 0
    return {"cols": t["cols"], "rows": t["rows"][:n]}, 0, {}


def step_groupby(t, p, second):
    gi = col_idx(t, p.get("group"), "groupby")
    fn = _check_enum("groupby", "fn", p.get("fn", "sum"))
    ai = col_idx(t, p.get("agg"), "groupby") if fn != "count" else None
    groups, order, dropped = {}, [], 0
    for r in t["rows"]:
        k = typed_key(r[gi])
        if k not in groups:
            groups[k] = {"key": r[gi], "vals": [], "count": 0}
            order.append(k)
        groups[k]["count"] += 1
        if ai is not None:
            n = to_num(r[ai])
            if n is not None:
                groups[k]["vals"].append(n)
            elif r[ai] is not None and r[ai] != "":
                dropped += 1
    agg_name = "row_count" if fn == "count" else f"{fn}_{p.get('agg')}"
    cols = unique_cols([p.get("group"), agg_name] +
                       ([] if fn == "count" else ["row_count"]))
    rows, warn = [], dropped
    for k in order:
        g = groups[k]
        if fn == "count":
            rows.append([g["key"], g["count"]])
            continue
        v = g["vals"]
        if not v:
            agg = None
        elif fn == "sum":
            agg = sum(v)
        elif fn == "avg":
            agg = statistics.fmean(v)
        elif fn == "min":
            agg = min(v)
        else:
            agg = max(v)
        if agg is not None and not math.isfinite(agg):
            agg = None
            warn += 1
        rows.append([g["key"], agg, g["count"]])
    info = {"groups": len(rows)}
    if dropped:
        info["droppedNonNumeric"] = dropped
    return {"cols": cols, "rows": rows}, warn, info


def step_join(t, p, second):
    how = _check_enum("join", "how", p.get("how", "left"))
    if not second or not second["cols"]:
        raise StepError("join: second source is empty — load it first")
    li = col_idx(t, p.get("leftKey"), "join")
    ri = col_idx(second, p.get("rightKey"), "join")
    index, dup_keys = {}, 0
    for r in second["rows"]:
        if r[ri] is None:
            continue  # null keys never match and never warn
        k = typed_key(r[ri])
        if k in index:
            dup_keys += 1
        else:
            index[k] = r
    right_cols = []
    for c in second["cols"]:
        name = c
        while name in t["cols"] or name in right_cols:
            name = "r_" + name
        right_cols.append(name)
    out, matched = [], 0
    for r in t["rows"]:
        m = index.get(typed_key(r[li])) if r[li] is not None else None
        if m is not None:
            matched += 1
            out.append(list(r) + list(m))
        elif how == "left":
            out.append(list(r) + [None] * len(second["cols"]))
    info = {"joinMatched": matched, "joinLeft": len(t["rows"]),
            "joinMatchPct": (100.0 * matched / len(t["rows"]))
            if t["rows"] else 0.0,
            "duplicateRightKeys": dup_keys}
    return {"cols": list(t["cols"]) + right_cols, "rows": out}, dup_keys, info


def step_select(t, p, second):
    cols = p.get("columns")
    if not isinstance(cols, list) or \
            any(not isinstance(c, str) for c in cols):
        raise StepError("select: columns must be a list of column names")
    if not cols:
        raise StepError("select: choose at least one column")
    idx = [col_idx(t, c, "select") for c in cols]
    return {"cols": unique_cols(list(cols)),
            "rows": [[r[i] for i in idx] for r in t["rows"]]}, 0, {}


STEP_FNS = {"filter": step_filter, "derive": step_derive, "cast": step_cast,
            "fill": step_fill, "dedupe": step_dedupe, "sort": step_sort,
            "limit": step_limit, "groupby": step_groupby, "join": step_join,
            "select": step_select}


def run_pipeline(table, steps, second=None):
    """Returns (output_table, stats_list). Raises StepError with step context;
    stats gathered up to the failing step are attached as exc.stats and the
    last good table as exc.last_good."""
    cur, stats = clone(table), []
    for pos, step in enumerate(steps):
        if not isinstance(step, dict):
            entry = {"step": pos + 1, "type": None, "enabled": True,
                     "rowsIn": len(cur["rows"]), "rowsOut": len(cur["rows"]),
                     "warnings": 0, "info": {},
                     "error": f"step {pos + 1}: not an object"}
            stats.append(entry)
            err = StepError(entry["error"])
            err.stats, err.last_good = stats, cur
            raise err
        stype = step.get("type")
        entry = {"step": pos + 1, "type": stype,
                 "enabled": bool(step.get("enabled", True)),
                 "rowsIn": len(cur["rows"]), "rowsOut": len(cur["rows"]),
                 "warnings": 0, "info": {}, "error": None}
        if not entry["enabled"]:
            stats.append(entry)
            continue
        params = step.get("params", {})
        if stype not in STEP_FNS:
            entry["error"] = f"unknown step type '{stype}'"
        elif not isinstance(params, dict):
            entry["error"] = f"{stype}: params must be an object"
        if entry["error"]:
            stats.append(entry)
            err = StepError(entry["error"])
            err.stats, err.last_good = stats, cur
            raise err
        try:
            cur, warn, info = STEP_FNS[stype](cur, params, second)
        except StepError as exc:
            entry["error"] = str(exc)
            stats.append(entry)
            exc.stats, exc.last_good = stats, cur
            raise
        entry["rowsOut"] = len(cur["rows"])
        entry["warnings"] = warn
        entry["info"] = info
        stats.append(entry)
    return cur, stats


def validate_pipeline(cfg):
    problems = []
    steps = cfg.get("steps") if isinstance(cfg, dict) else cfg
    if not isinstance(steps, list):
        return ["pipeline must be an object with a 'steps' list (or a bare list)"]
    required = {"filter": ["column"], "derive": ["left", "name"],
                "cast": ["column"], "fill": ["column"], "dedupe": [],
                "sort": ["column"], "limit": ["n"], "groupby": ["group"],
                "join": ["leftKey", "rightKey"], "select": ["columns"]}
    str_params = {"filter": ["column"], "derive": ["left", "name", "right"],
                  "cast": ["column"], "fill": ["column"], "dedupe": ["key"],
                  "sort": ["column"], "limit": [], "groupby": ["group", "agg"],
                  "join": ["leftKey", "rightKey"], "select": []}
    for i, s in enumerate(steps, 1):
        if not isinstance(s, dict) or s.get("type") not in STEP_TYPES:
            problems.append(f"step {i}: unknown or missing type")
            continue
        stype = s["type"]
        params = s.get("params", {})
        if not isinstance(params, dict):
            problems.append(f"step {i} ({stype}): params must be an object")
            continue
        if "enabled" in s and not isinstance(s["enabled"], bool):
            problems.append(f"step {i} ({stype}): enabled must be true/false")
        for req in required[stype]:
            if req not in params or params[req] in ("", None, []):
                problems.append(f"step {i} ({stype}): missing param '{req}'")
        for key in str_params[stype]:
            if key in params and params[key] is not None and \
                    not isinstance(params[key], str):
                problems.append(f"step {i} ({stype}): param '{key}' "
                                "must be a string")
        for (et, param), allowed in ENUMS.items():
            if et == stype and param in params and \
                    params[param] not in allowed:
                problems.append(
                    f"step {i} ({stype}): invalid {param} "
                    f"'{params[param]}' (allowed: {', '.join(allowed)})")
        if stype == "groupby" and params.get("fn", "sum") != "count" \
                and not params.get("agg"):
            problems.append(f"step {i} (groupby): missing param 'agg'")
        if stype == "derive" and params.get("rightMode") == "column" \
                and not params.get("right"):
            problems.append(f"step {i} (derive): missing param 'right'")
        if stype == "select" and "columns" in params:
            cols = params["columns"]
            if not isinstance(cols, list) or \
                    any(not isinstance(c, str) for c in cols):
                problems.append(f"step {i} (select): columns must be a "
                                "list of strings")
        if stype == "limit" and "n" in params:
            raw = params["n"]
            if raw is None or isinstance(raw, bool) or \
                    (isinstance(raw, str) and raw.strip() == "") or \
                    to_num(raw) is None:
                problems.append(f"step {i} (limit): n must be a finite number")
        if stype == "fill" and params.get("mode", "constant") == "constant" \
                and str(params.get("value", "")).strip() == "":
            problems.append(f"step {i} (fill): constant value must not be empty")
    return problems
# ==ENGINE_END==


# ---------- sample data (clearly labelled samples) ----------
SAMPLE_ORDERS = """order_id,customer_id,product,qty,price,status,order_date,region
1,101,Keyboard,2,45,completed,2026-12-01,North
2,102,Mouse,1,25,completed,2026-12-02,South
3,101,Monitor,1,180,completed,2026-12-03,North
4,103,Keyboard,3,45,cancelled,2026-12-03,East
5,104,Headset,2,,completed,2026-12-04,West
6,102,Mouse,4,25,completed,2026-12-05,South
7,105,Laptop Stand,1,60,pending,2026-12-06,North
8,103,Monitor,2,180,completed,2026-12-07,East
9,106,Keyboard,1,45,completed,2026-12-08,West
10,104,Mouse,2,25,completed,2026-12-09,West
10,104,Mouse,2,25,completed,2026-12-09,West
11,107,Headset,1,75,cancelled,2026-12-10,South
12,105,Keyboard,5,45,completed,2026-12-11,North
13,108,Monitor,1,,pending,2026-12-12,East
14,106,Mouse,3,25,completed,2026-12-13,West
"""

SAMPLE_CUSTOMERS = """id,name,city,tier
101,Amina,Baghdad,gold
102,Omar,Basra,silver
103,Layla,Erbil,gold
104,Yusuf,Mosul,bronze
105,Sara,Baghdad,silver
106,Karim,Najaf,bronze
107,Nour,Kirkuk,silver
108,Huda,Baghdad,gold
"""

SAMPLE_PIPELINE = {"name": "python-etl-pipeline-studio sample pipeline",
                   "steps": [
                       {"type": "derive", "enabled": True,
                        "params": {"name": "total", "left": "qty", "op": "*",
                                   "rightMode": "column", "right": "price",
                                   "const": ""}},
                       {"type": "filter", "enabled": True,
                        "params": {"column": "status", "op": "!=",
                                   "value": "cancelled"}},
                       {"type": "join", "enabled": True,
                        "params": {"how": "left", "leftKey": "customer_id",
                                   "rightKey": "id"}},
                       {"type": "groupby", "enabled": True,
                        "params": {"group": "region", "agg": "total",
                                   "fn": "sum"}},
                   ]}


def print_stats(stats):
    for s in stats:
        line = (f"  step {s['step']} {s['type']}: "
                f"{s['rowsIn']} -> {s['rowsOut']} rows"
                + ("" if s["enabled"] else " (disabled)"))
        if s["warnings"]:
            line += f", warnings={s['warnings']}"
        if s["info"]:
            line += ", " + ", ".join(f"{k}={v}" for k, v in s["info"].items())
        if s["error"]:
            line += f", ERROR: {s['error']}"
        print(line)


def _load_pipeline(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def cmd_demo(args):
    try:
        os.makedirs(args.outdir, exist_ok=True)
        paths = {}
        for name, text in (("sample_orders.csv", SAMPLE_ORDERS),
                           ("sample_customers.csv", SAMPLE_CUSTOMERS)):
            paths[name] = os.path.join(args.outdir, name)
            with open(paths[name], "w", encoding="utf-8") as fh:
                fh.write(text)
        pipe_path = os.path.join(args.outdir, "sample_pipeline.json")
        with open(pipe_path, "w", encoding="utf-8") as fh:
            json.dump(SAMPLE_PIPELINE, fh, indent=2)
    except OSError as exc:
        print(f"ERROR: cannot write demo files: {exc}", file=sys.stderr)
        return 2
    main = read_csv_text(SAMPLE_ORDERS)
    second = read_csv_text(SAMPLE_CUSTOMERS)
    print(f"Sample orders: {len(main['rows'])} rows x {len(main['cols'])} cols; "
          f"sample customers: {len(second['rows'])} rows")
    try:
        out, stats = run_pipeline(main, SAMPLE_PIPELINE["steps"], second)
    except StepError as exc:
        print(f"Pipeline stopped: {exc}", file=sys.stderr)
        return 1
    print_stats(stats)
    out_path = os.path.join(args.outdir, "sample_output.csv")
    try:
        write_csv(out, out_path)
    except OSError as exc:
        print(f"ERROR: cannot write output: {exc}", file=sys.stderr)
        return 2
    print(f"Output: {len(out['rows'])} rows x {len(out['cols'])} cols "
          f"-> {out_path}")
    for r in out["rows"]:
        print("  " + ", ".join(fmt(v) for v in r))
    return 0


def cmd_run(args):
    try:
        cfg = _load_pipeline(args.pipeline)
    except OSError as exc:
        print(f"ERROR: cannot read pipeline file: {exc}", file=sys.stderr)
        return 2
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        print(f"ERROR: pipeline file is not valid JSON: {exc}",
              file=sys.stderr)
        return 2
    steps = cfg.get("steps", []) if isinstance(cfg, dict) else cfg
    problems = validate_pipeline(cfg)
    if problems:
        for p in problems:
            print("INVALID:", p, file=sys.stderr)
        return 2
    try:
        main = read_table(args.input)
        second = read_table(args.join) if args.join else None
    except OSError as exc:
        print(f"ERROR: cannot read input file: {exc}", file=sys.stderr)
        return 2
    except (ValueError, UnicodeDecodeError) as exc:
        print(f"ERROR: invalid input data: {exc}", file=sys.stderr)
        return 2
    print(f"Input: {len(main['rows'])} rows x {len(main['cols'])} cols")
    try:
        out, stats = run_pipeline(main, steps, second)
    except StepError as exc:
        print_stats(exc.stats)
        print(f"Pipeline stopped: {exc}", file=sys.stderr)
        print(f"Last good table: {len(exc.last_good['rows'])} rows "
              "(not written)", file=sys.stderr)
        return 1
    print_stats(stats)
    try:
        write_csv(out, args.output)
    except OSError as exc:
        print(f"ERROR: cannot write output file: {exc}", file=sys.stderr)
        return 2
    print(f"Output: {len(out['rows'])} rows x {len(out['cols'])} cols "
          f"-> {args.output}")
    return 0


def cmd_validate(args):
    try:
        cfg = _load_pipeline(args.pipeline)
    except OSError as exc:
        print(f"ERROR: cannot read pipeline file: {exc}", file=sys.stderr)
        return 2
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        print(f"ERROR: pipeline file is not valid JSON: {exc}",
              file=sys.stderr)
        return 2
    problems = validate_pipeline(cfg)
    if problems:
        for p in problems:
            print("INVALID:", p)
        return 2
    steps = cfg.get("steps", []) if isinstance(cfg, dict) else cfg
    print(f"OK: {len(steps)} step(s): " + ", ".join(s["type"] for s in steps))
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(
        prog="etl_studio.py",
        description="Python ETL Pipeline Studio CLI — "
                    "المبرمج مرتضى / Programmer Mortada")
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("demo", help="write sample CSVs + pipeline and run them")
    d.add_argument("outdir", nargs="?", default="etl_demo")
    d.set_defaults(fn=cmd_demo)
    r = sub.add_parser("run", help="run pipeline.json on input.csv -> output.csv")
    r.add_argument("pipeline")
    r.add_argument("input")
    r.add_argument("output")
    r.add_argument("--join", help="second source CSV/JSON for join steps")
    r.set_defaults(fn=cmd_run)
    v = sub.add_parser("validate", help="validate a pipeline.json file")
    v.add_argument("pipeline")
    v.set_defaults(fn=cmd_validate)
    args = ap.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
