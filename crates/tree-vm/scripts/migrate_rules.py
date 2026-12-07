import re
import subprocess
import sys
from pathlib import Path

import yaml

BASE = "fe9b6e73d"
ROOT = Path(__file__).resolve().parents[3]
CLIENT = "crates/code-graph-incremental"
RENAMED_SHAPES = {"member", "return_value", "source_file"}
LITERALS = {"true", "false", "none", "opaque"}


class Fail(Exception):
    pass


class P:
    def __init__(self, s, params=()):
        self.s, self.i, self.params = s, 0, set(params) | {"ROOT"}

    def ws(self):
        while self.i < len(self.s) and self.s[self.i] in " \t\r\n":
            self.i += 1

    def peek(self, t):
        return self.s.startswith(t, self.i)

    def eat(self, t):
        self.ws()
        if self.peek(t):
            self.i += len(t)
            return True
        return False

    def need(self, t):
        if not self.eat(t):
            raise Fail(f"expected {t!r} at {self.i} in {self.s!r}")

    def end(self):
        self.ws()
        return self.i >= len(self.s)

    def take(self, rx):
        m = re.compile(rx).match(self.s, self.i)
        if not m:
            return None
        self.i = m.end()
        return m.group(0)

    def name(self):
        self.ws()
        return self.take(r"[A-Za-z0-9_]+")

    def kind(self):
        self.ws()
        return self.take(r"[A-Za-z0-9_.*]+")

    def quoted(self):
        self.ws()
        return self.take(r'"[^"]*"')

    def var(self, n):
        return f"${n}"

    def regex_text(self, body):
        return "/" + body.replace("/", "\\/") + "/"

    def text_item(self):
        self.ws()
        q = self.take(r'"/(?:(?!/")[^"])*/"')
        if q:
            return self.regex_text(q[2:-2])
        q = self.take(r'"\^[^"]*"')
        if q:
            return self.regex_text("^" + re.escape(q[2:-1]))
        q = self.quoted()
        if q:
            return q
        return None

    def head_alt(self):
        self.ws()
        q = self.quoted()
        if q:
            return q
        d = self.take(r"%[A-Za-z0-9_]+")
        if d:
            return d
        k = self.kind()
        if k is None:
            raise Fail(f"head at {self.i} in {self.s!r}")
        if k in self.params:
            return self.var(k)
        return k

    def p_node(self):
        self.need("(")
        heads = [self.head_alt()]
        while self.peek("|"):
            self.i += 1
            heads.append(self.head_alt())
        opt = self.eat("?")
        items = []
        while not self.eat(")"):
            items.append(self.p_item())
        out = "(" + " ".join(["|".join(heads)] + items) + ")"
        return out + ("?" if opt else "")

    def test(self):
        self.ws()
        neg = "!" if self.eat("!") else ""
        alts = [self.head_alt()]
        while self.peek("|"):
            self.i += 1
            alts.append(self.head_alt())
        return f"{neg}({'|'.join(alts)})"

    def p_elem(self):
        self.ws()
        if self.peek("("):
            return self.p_node()
        if self.peek("!"):
            self.i += 1
            return "!" + self.p_elem()
        if self.peek("$$$"):
            self.i += 3
            n = self.name()
            if self.peek(":"):
                self.i += 1
                return f"${n}:{self.test()}*"
            return f"${n}*"
        if self.peek("$"):
            self.i += 1
            n = self.name()
            opt = self.peek("?")
            if opt:
                self.i += 1
            sub = ""
            if self.peek(":"):
                self.i += 1
                self.ws()
                sub = ":" + (self.p_node() if self.peek("(") else self.test())
            if n == "ANY" and not sub:
                return "_" + ("?" if opt else "")
            return f"${n}{sub}" + ("?" if opt else "")
        if self.peek("_") and not re.match(r"_[A-Za-z0-9_]", self.s[self.i:]):
            self.i += 1
            return "_"
        raise Fail(f"pattern element at {self.i} in {self.s!r}")

    def p_item(self):
        self.ws()
        if self.peek("#"):
            self.i += 1
            neg = self.eat("!")
            n = self.name()
            return ("!" if neg else "") + "#" + n
        t = self.text_item()
        if t:
            return t
        d = self.take(r"%[A-Za-z0-9_]+")
        if d:
            return d
        save = self.i
        k = self.kind()
        if k and self.peek(":") and not self.peek("::"):
            self.i += 1
            opt = self.eat("?")
            e = self.p_elem()
            return f"{k}: {e}" + ("?" if opt else "")
        self.i = save
        return self.p_elem()

    def line(self):
        self.ws()
        alts = [self.p_elem()]
        while True:
            self.ws()
            if self.peek("|"):
                self.i += 1
                alts.append(self.p_elem())
            else:
                break
        step = None
        self.ws()
        if self.peek("--"):
            self.i += 2
            e = self.name()
            lack = None
            if self.eat("!"):
                lack = self.name()
            self.need("-->")
            self.need("$")
            step = (e, lack, self.name())
        guard = None
        self.ws()
        if self.peek("when") :
            self.i += 4
            guard = self.expr()
        if not self.end():
            raise Fail(f"trailing in line {self.s!r}")
        return "|".join(alts), step, guard

    def expr(self):
        items = [self.pipe()]
        while True:
            self.ws()
            if re.match(r"or(?![A-Za-z0-9_])", self.s[self.i:]):
                self.i += 2
                items.append(self.pipe())
            else:
                break
        return items[0] if len(items) == 1 else ("or", items)

    def pipe(self):
        head = self.eterm()
        calls = []
        while True:
            self.ws()
            if self.peek("|") and not self.peek("||"):
                self.i += 1
                calls.append(self.call())
            else:
                break
        return ("pipe", head, calls) if calls else head

    def eterm(self):
        self.ws()
        if self.peek("("):
            self.i += 1
            e = self.expr()
            self.need(")")
            return e
        m = re.compile(r"@?(\$\$\$|\$)?[A-Za-z0-9_]+").match(self.s, self.i)
        if self.peek("@") or self.peek("$"):
            self.i = m.end()
            raw = m.group(0)
            n = re.sub(r"^@?\$*", "", raw)
            return ("text", n) if raw.startswith("@") else ("var", n)
        if self.peek("%"):
            return ("lit", self.take(r"%[A-Za-z0-9_]+"))
        q = self.quoted()
        if q:
            return ("lit", q)
        lit = self.take(r"(true|false|opaque|none)(?![A-Za-z0-9_])")
        if lit:
            return ("lit", lit)
        num = self.take(r"[0-9]+(?![A-Za-z0-9_])")
        if num:
            return ("lit", num)
        if re.match(r"(mod\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+|[A-Za-z0-9_]+)\s*\(", self.s[self.i:]):
            return self.call()
        n = self.name()
        if n is None:
            raise Fail(f"expression at {self.i} in {self.s!r}")
        if n in self.params or n == "TARGET":
            return ("var", n)
        return ("lit", n)

    def call(self):
        self.ws()
        path = self.take(r"mod\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+") or self.name()
        if path is None:
            raise Fail(f"call at {self.i} in {self.s!r}")
        path = path.removeprefix("mod.")
        args = []
        if self.peek("("):
            self.i += 1
            if not self.eat(")"):
                while True:
                    args.append(self.arg())
                    if self.eat(")"):
                        break
                    self.need(",")
        return ("call", path, args)

    def arg(self):
        self.ws()
        m = re.compile(r"([A-Za-z0-9_]+)\s*=>").match(self.s, self.i)
        if m:
            self.i = m.end()
            p = m.group(1)
            had = p in self.params
            self.params.add(p)
            body = self.expr()
            if not had:
                self.params.discard(p)
            return ("lambda", p, body)
        m = re.compile(r"([A-Za-z0-9_]+)\s*:(?!:)").match(self.s, self.i)
        if m:
            self.i = m.end()
            return ("named", m.group(1), self.expr())
        if self.peek("'"):
            self.i += 1
            j = self.s.index("'", self.i)
            inner = self.s[self.i:j]
            self.i = j + 1
            sub = P(inner, self.params)
            term = "|".join([sub.p_elem()] + ([sub.p_elem() for _ in iter(lambda: sub.eat("|"), False)]))
            self.ws()
            if re.match(r"by(?![A-Za-z0-9_])", self.s[self.i:]):
                self.i += 2
                return ("index", term, self.expr())
            return ("term", term)
        m = re.compile(r"(?!mod\.)([A-Za-z0-9_]+\.[A-Za-z0-9_]+)(?=\s*[,)])").match(self.s, self.i)
        if m:
            self.i = m.end()
            return ("lit", m.group(1))
        return self.expr()

    def template(self):
        self.ws()
        if self.peek("("):
            self.i += 1
            self.ws()
            q = self.quoted()
            h = q or self.kind()
            opt = self.eat("?")
            items = []
            while not self.eat(")"):
                items.append(self.t_item())
            return "(" + " ".join([h] + items) + ")" + ("?" if opt else "")
        if self.peek("$$$("):
            self.i += 4
            e = show(self.expr())
            self.need(")")
            return self.list_tail(e)
        if self.peek("$$$"):
            self.i += 3
            return self.list_tail(f"${self.name()}", var=True)
        if self.peek("%"):
            self.i += 1
            n = self.name()
            self.need("(")
            args = []
            while True:
                self.ws()
                self.take(r"\$\$")
                self.need("$")
                args.append("$" + self.name())
                if self.eat(")"):
                    break
                self.need(",")
            return "{" + shape_call(n, args) + "}"
        m = re.compile(r"(@?)\$([A-Za-z0-9_]+)").match(self.s, self.i)
        if m:
            self.i = m.end()
            at, n = m.groups()
            if self.peek(" {") or self.peek("{"):
                self.need("{")
                items = []
                while not self.eat("}"):
                    items.append(self.template())
                return f"${n}{{{' '.join(items)}}}"
            rk = self.rekind()
            if rk and rk[0] == "=>":
                return f"({rk[1]} @${n})"
            if rk:
                return f"${n}->{rk[1]}"
            return f"@${n}" if at else f"${n}"
        raise Fail(f"template at {self.i} in {self.s!r}")

    def rekind(self):
        for op in ("->", "=>"):
            if self.peek(op):
                self.i += 2
                return (op, self.kind())
        return None

    def list_tail(self, e, var=False):
        if self.peek(":"):
            self.i += 1
            e = f"intersect({e}, {self.test()})"
            var = False
        rk = self.rekind()
        if rk and rk[0] == "=>":
            return f"{{map({e}, $x => ({rk[1]} @$x))}}"
        base = e if var else "{" + e + "}"
        return base + (f"->{rk[1]}" if rk else "")

    def t_item(self):
        self.ws()
        q = self.quoted()
        if q:
            return q
        if self.peek("@$") and not re.match(r"@\$[A-Za-z0-9_]+->", self.s[self.i:]):
            m = re.compile(r"@\$([A-Za-z0-9_]+)").match(self.s, self.i)
            save = self.i
            self.i = m.end()
            calls = []
            while True:
                self.ws()
                if self.peek("|"):
                    self.i += 1
                    calls.append(self.call())
                else:
                    break
            if calls:
                return "@{" + show(("pipe", ("var", m.group(1)), calls)) + "}"
            self.i = save
        save = self.i
        k = self.kind()
        if k and self.peek(":"):
            self.i += 1
            return f"{k}: {self.template()}"
        self.i = save
        return self.template()

    def build(self):
        self.ws()
        if re.match(r"[a-z_.]+\(", self.s[self.i:]) or re.match(r"none\s*$", self.s[self.i:]):
            e = self.expr()
            if not self.end():
                raise Fail(f"trailing rewrite {self.s!r}")
            return show(e)
        appends, main = [], None
        if self.peek("+"):
            while self.eat("+"):
                appends.append(self.template())
        elif not self.peek("#") and not self.end():
            main = self.template()
        self.ws()
        unique = None
        if re.match(r"unique(?![A-Za-z0-9_])", self.s[self.i:]):
            self.i += 6
            unique = self.p_elem()
        notes = []
        while self.eat("#"):
            n = self.name()
            at = self.kind() if self.eat("@") else None
            self.need("=")
            self.ws()
            if self.peek("$") or self.peek("@$"):
                v = self.expr()
                if v[0] == "var":
                    val = show(v)
                elif v[0] == "text":
                    val = "@$" + v[1]
                else:
                    val = "{" + show(v) + "}"
            else:
                raw = self.take(r"'[^']*'|\S+")
                raw = raw.strip("'")
                if raw == "true":
                    val = None
                elif raw in LITERALS or re.fullmatch(r"[0-9]+", raw):
                    val = raw
                else:
                    val = '"' + raw + '"'
            notes.append((at, "#" + n + ("" if val is None else "=" + val)))
        if not self.end():
            raise Fail(f"trailing build at {self.i} in {self.s!r}")
        if appends:
            main = "$ROOT{" + " ".join(appends) + "}"
        for at, note in notes:
            if main is None:
                main = "$ROOT{" + note + "}"
            elif at:
                main = insert_at(main, at, note)
            else:
                main = insert_top(main, note)
        if unique:
            u = re.sub(r"\$ROOT:([A-Za-z0-9_]+)", r"(\1 @$ROOT)", unique)
            return f"if(intersect(reach(parent($ROOT), child, 1), {u}), none, {main})"
        return main if main is not None else "none"


def insert_top(t, note):
    if t.endswith("}") and re.match(r"\$[A-Za-z0-9_]+\{", t):
        return t[:-1] + " " + note + "}"
    if t.startswith("("):
        m = re.match(r"\((\"[^\"]*\"|[A-Za-z0-9_.*]+)", t)
        return t[: m.end()] + " " + note + t[m.end():]
    return "$ROOT{" + note + "}" if t == "$ROOT" else t


def insert_at(t, kind, note):
    i = t.find("(" + kind)
    if i < 0:
        for n, (ps, body) in SHAPE_TEMPLATES.items():
            m = re.search(r"\{" + n + r"\(([^)]*)\)\}", t)
            if m and "(" + kind in body:
                args = [a.strip() for a in m.group(1).split(",")]
                for p, a in zip(ps, args):
                    body = re.sub(r"\$" + p + r"(?![A-Za-z0-9_])", a.replace("\\", "\\\\"), body)
                return insert_at(t[: m.start()] + body + t[m.end():], kind, note)
        raise Fail(f"no {kind} in {t}")
    j = i + 1 + len(kind)
    return t[:j] + " " + note + t[j:]


def shape_call(n, args):
    name = n + "_node" if n in RENAMED_SHAPES else n
    if n in SHAPES_WITH_ROOT:
        args = ["$ROOT"] + args
    return f"{name}({', '.join(args)})"


SHAPES_WITH_ROOT = set()
SHAPE_TEMPLATES = {}
SHARED = {}
IN_OVERRIDE = [False]


def show(e):
    k = e[0]
    if k == "var":
        return "$" + e[1]
    if k == "text":
        return f"text(${e[1]})"
    if k == "lit":
        return e[1]
    if k == "term":
        return e[1]
    if k == "or":
        flat = []
        for x in e[1]:
            flat.extend(x[1] if x[0] == "or" else [x])
        return " or ".join(show(x) for x in flat)
    if k == "call":
        return show_call(e[1], [show_arg(a) for a in e[2]])
    if k == "pipe":
        acc = e[1]
        if acc[0] == "call" and acc[1] == "first":
            acc = ("or", list(acc[2]))
        for c in e[2]:
            if c[1] == "first":
                acc = ("or", [acc] + list(c[2]))
            elif acc[0] == "or":
                acc = ("call", c[1], [acc] + list(c[2]))
            elif acc[0] == "pipe":
                acc = ("pipe", acc[1], acc[2] + [c])
            else:
                acc = ("pipe", acc, [c])
        if acc[0] == "pipe":
            return show(acc[1]) + "".join(" | " + show(c) for c in acc[2])
        return show(acc)
    raise Fail(f"show {e}")


def show_pipe(head, calls):
    return show(head) + "".join(" | " + show(c) for c in calls)


def show_arg(a):
    if a[0] == "lambda":
        return f"${a[1]} => {show(a[2])}"
    if a[0] == "named":
        return f"{a[1]}: {show(a[2])}"
    if a[0] == "index":
        return f"{a[1]}, by: {show(a[2])}"
    return show(a)


def show_call(path, args):
    if path == "regex_loop":
        return f"regex_fix({', '.join(args)})"
    if path == "first":
        return " or ".join(args) if args else "none"
    if path.endswith("_shared") and path[:-7] in SHARED:
        base = path[:-7]
        path = f"shared.{base}" if IN_OVERRIDE[0] else base
    if path in RENAMED_SHAPES_CALLS:
        pass
    return f"{path}({', '.join(args)})" if args else path


RENAMED_SHAPES_CALLS = set()
REGEX_FIX = "if(difference(text($s, regex, $p, $r), text($s)), regex_fix(text($s, regex, $p, $r), $p, $r), text($s))"


def expr(s, params):
    p = P(str(s), params)
    e = p.expr()
    if not p.end():
        raise Fail(f"trailing expr {s!r}")
    return show(e)


def sig(key):
    m = re.fullmatch(r"\s*(override\s+)?([A-Za-z0-9_]+)\s*(?:\((.*)\))?\s*", key)
    if not m:
        raise Fail(f"sig {key!r}")
    ov, name, ps = m.groups()
    params = [x.strip().lstrip("*$") for x in ps.split(",")] if ps and ps.strip() else []
    return bool(ov), name, params


def show_sig(ov, name, params):
    head = ("override " if ov else "") + name
    return head + ("(" + ", ".join("$" + p for p in params) + ")" if params else "")


def edge_effects(kind, spec, params):
    out = []
    for one in spec if isinstance(spec, list) else [spec]:
        src = expr(one.get("from", "$ROOT"), params)
        to = expr(one["to"], params)
        e = f"edge({kind}, {src}, {to}"
        if "site" in one:
            e += f", site: {expr(one['site'], params)}"
        if "resolution" in one:
            r = str(one["resolution"])
            if "TARGET" in r:
                e += f", resolution: $TARGET => {expr(r, params | {'TARGET'})}"
            else:
                e += f", resolution: {expr(r, params)}"
        out.append(e + ")")
    return out


def case(key, val, params, ctx, last):
    p = P(str(key), params)
    term, step, guard = p.line()
    if isinstance(val, dict):
        effects = []
        for k, v in val.items():
            effects += edge_effects(k, v, set(params))
        body = effects[0] if len(effects) == 1 else "union(" + ", ".join(effects) + ")"
        effect = True
    elif isinstance(val, list):
        body = "union(" + ", ".join(expr(v, params) for v in val) + ")"
        effect = True
    elif val is None:
        body, effect = "none", True
    else:
        if ctx == "rewrite":
            body = P(str(val), params).build()
        else:
            body = expr(val, params)
        effect = False
    if step:
        e, lack, t = step
        reach = f"reach($ROOT, {e}, 1" + (f", without: {lack}" if lack else "") + ")"
        sub = P(str(val), params | {t}) if False else None
        body = f"map({reach}, ${t} => {body})"
    may_be_empty = not (body.startswith("(") or body == "none" or body.startswith("$ROOT{") or body.startswith("edge(") or body.startswith("emit(") or body.startswith("union(edge"))
    if guard is not None:
        g = show(guard)
        body = f"if({g}, {body} or none)" if may_be_empty else f"if({g}, {body})"
    elif may_be_empty and not last:
        body = f"{body} or none"
    return term, body


def group(cases, params, ctx):
    out = {}
    items = list(cases)
    for n, (k, v) in enumerate(items):
        term, body = case(k, v, params, ctx, n == len(items) - 1)
        if term in out:
            out[term] = f"{out[term]} or {body}"
        else:
            out[term] = body
    return out


def define_body(body, params, ov):
    IN_OVERRIDE[0] = ov
    try:
        if isinstance(body, dict) and "body" in body:
            body = body["body"]
        if isinstance(body, str):
            return expr(body, params)
        if isinstance(body, dict):
            return group(body.items(), params, "define")
        if isinstance(body, list):
            return rule_list(body, params)
        raise Fail(f"define body {body!r}")
    finally:
        IN_OVERRIDE[0] = False


def rule_list(items, params=()):
    out = []
    for it in items:
        if isinstance(it, dict) and set(it) == {"use"}:
            out.append(it["use"])
        elif isinstance(it, dict) and "stage" in it:
            out.append(stage(it))
        elif isinstance(it, dict):
            out.append(group(it.items(), set(params), "rewrite"))
        else:
            raise Fail(f"rule item {it!r}")
    return out


def stage(st):
    out = {"name": st["stage"]}
    for k in ("before", "after", "repeat", "mounted", "order"):
        if k in st:
            out[k] = st[k]
    out["rules"] = rule_list(st.get("rewrite", []))
    return out


def stages(block):
    out = {}
    for ph, body in block.items():
        if isinstance(body, list):
            out[ph] = rule_list(body)
        else:
            passes = []
            for name, cases in body.items():
                merged = []
                for c in cases:
                    if set(c) == {"use"}:
                        merged.append(c["use"])
                    else:
                        merged.extend(c.items())
                pairs = [x for x in merged if isinstance(x, tuple)]
                rules = [x for x in merged if isinstance(x, str)] + ([group(pairs, set(), "rewrite")] if pairs else [])
                passes.append({"name": name, "rules": rules})
            out[ph] = passes
    return out


def module(doc):
    out = {}
    if "module" in doc:
        out["module"] = doc["module"]
    if "data" in doc:
        data = {}
        for k, v in doc["data"].items():
            if isinstance(v, dict) and v.get("extend"):
                data["override " + k] = list(v["items"]) + ["%shared." + k]
            else:
                data[k] = v
        out["data"] = data
    defs = {}
    for k, v in (doc.get("shapes") or {}).items():
        ov, name, params = sig(k)
        body = P(str(v), params)
        if "$ROOT" in str(v):
            params = ["ROOT"] + params
        tname = name + "_node" if name in RENAMED_SHAPES else name
        t = body.template()
        SHAPE_TEMPLATES[tname] = (params, t)
        defs[show_sig(ov, tname, params)] = t
    for k, v in (doc.get("fragments") or {}).items():
        defs[k] = rule_list(v)
    names = {sig(k)[1] for k in (doc.get("define") or {})}
    for k, v in (doc.get("define") or {}).items():
        ov, name, params = sig(k)
        if name.endswith("_shared") and name[:-7] in names:
            continue
        if not ov and name in SHARED and is_wrapper(v, name):
            ov2, _, p2, body = SHARED[name]
            defs[show_sig(False, name, p2)] = define_body(body, set(p2), False)
            continue
        defs[show_sig(ov, name, params)] = define_body(v, set(params), ov)
    if doc.get("module", {}).get("name") == "define":
        defs["regex_fix($s, $p, $r)"] = REGEX_FIX
    if defs:
        out["define"] = defs
    if "stages" in doc:
        out["phases"] = stages(doc["stages"])
    for k in doc:
        if k not in ("module", "data", "define", "shapes", "fragments", "stages"):
            raise Fail(f"unknown module key {k}")
    return out


def is_wrapper(v, name):
    if isinstance(v, dict) and "body" in v:
        v = v["body"]
    return isinstance(v, str) and re.fullmatch(rf"\s*{name}_shared\(.*\)\s*", v)


def pipeline(doc):
    out = dict(doc)
    for m in out.get("modules", {}).values():
        m.pop("cache", None)
    out.pop("max_passes", None)
    for ph in out.get("phases", []):
        ph.pop("define", None)
        ph.pop("builds", None)
    out["modules"] = {k: v for k, v in out.get("modules", {}).items() if v}
    return out


class Dumper(yaml.SafeDumper):
    pass


def str_rep(d, s):
    style = "'" if re.search(r"[:#{}\[\],&*!|>'\"%@`$]|^\s|\s$|^(true|false|none|yes|no|on|off|null)$|^[0-9]", s) else None
    return d.represent_scalar("tag:yaml.org,2002:str", s, style=style)


Dumper.add_representer(str, str_rep)


def files():
    out = subprocess.run(["git", "-C", str(ROOT), "ls-tree", "-r", "--name-only", BASE, CLIENT + "/config", CLIENT + "/langs"],
                         capture_output=True, text=True, check=True).stdout.split()
    return [f for f in out if f.endswith(".yaml")]


def read(f):
    return subprocess.run(["git", "-C", str(ROOT), "show", f"{BASE}:{f}"], capture_output=True, text=True, check=True).stdout


def main():
    docs = {f: yaml.safe_load(read(f)) for f in files()}
    for f, d in docs.items():
        for k, v in (d.get("define") or {}).items() if isinstance(d, dict) else []:
            ov, name, params = sig(k)
            if name.endswith("_shared"):
                SHARED[name[:-7]] = (ov, name, params, v)
        for k, v in (d.get("shapes") or {}).items() if isinstance(d, dict) else []:
            if "$ROOT" in str(v):
                SHAPES_WITH_ROOT.add(sig(k)[1])
    failed = 0
    order = sorted(docs, key=lambda f: "shapes.yaml" not in f)
    for f in order:
        d = docs[f]
        try:
            if f.endswith("pipeline.yaml"):
                new = pipeline(d)
            elif f.endswith("tables.yaml"):
                new = d
            else:
                new = module(d)
            text = yaml.dump(new, Dumper=Dumper, sort_keys=False, width=100000, allow_unicode=True)
        except Fail as e:
            failed += 1
            print(f"FAIL {f}: {e}", file=sys.stderr)
            continue
        (ROOT / f).write_text(text)
    print(f"migrated {len(docs) - failed} of {len(docs)} files")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
