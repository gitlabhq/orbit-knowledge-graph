#!/usr/bin/env python3
import re
import sys
from pathlib import Path

LAYERS = ["base", "sentinel", "tree", "syntax", "pattern", "program", "observe", "vm", "session", "run", "modules", "api"]
RANK = {m: i for i, m in enumerate(LAYERS)}
CRATE = Path(__file__).resolve().parent.parent
SRC = CRATE / "src"
CRATES = CRATE.parent
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
PATH = re.compile(r"(?:\w+::)*\w+")
PUBLIC = ("ext", "step", "stock")


def strip(text):
    text = re.sub(r"//[^\n]*", "", text)
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    return re.sub(r'"(?:\\.|[^"\\])*"', '""', text)


def line_of(text, at):
    return text.count("\n", 0, at) + 1


def heads(text, at):
    while text[at] == " ":
        at += 1
    if text[at] != "{":
        m = PATH.match(text, at)
        return [m.group()] if m else []
    depth, start = 0, at + 1
    for i in range(at, len(text)):
        depth += text[i] == "{"
        depth -= text[i] == "}"
        if depth == 0:
            return [p.strip() for p in split_top(text[start:i]) if p.strip()]
    return []


def split_top(body):
    depth, cur, parts = 0, "", []
    for c in body:
        depth += c == "{"
        depth -= c == "}"
        if c == "," and depth == 0:
            parts.append(cur)
            cur = ""
        else:
            cur += c
    return parts + [cur]


def path_of(path):
    parts = list(path.relative_to(SRC).with_suffix("").parts)
    if parts[-1] in ("mod", "lib"):
        parts.pop()
    return parts


def exported():
    names, sources = {}, {}
    for path in sorted((SRC / "api").glob("*.rs")):
        text = strip(path.read_text())
        for m in re.finditer(r"\bpub\s+use\s+crate::(\w+)((?:::\w+)*)::(\{[^;]*\}|\w+)\s*;", text):
            for name in IDENT.findall(re.sub(r"\w+::", "", m.group(3))):
                if name != "self":
                    sources.setdefault(name, []).append(f"{path.relative_to(SRC)}:{line_of(text, m.start())}")
                    names[name] = m.group(1)
    return names, sources


def macros():
    found = {}
    for path in SRC.rglob("*.rs"):
        for name in re.findall(r"macro_rules!\s*(\w+)", strip(path.read_text())):
            found[name] = path_of(path)[0]
    return found


def target(own_path, head, names):
    parts = head.split("::")
    if parts[0] == "super":
        at = list(own_path)
        while parts and parts[0] == "super":
            if not at:
                return None, "super:: climbs past the crate root"
            at.pop()
            parts.pop(0)
        if at:
            return at[0], None
        head = parts[0] if parts else ""
        return (head if head in RANK else names.get(head)), None
    if parts[0] in RANK:
        return parts[0], None
    if parts[0] in PUBLIC:
        return "api", None
    if parts[0] in names:
        return names[parts[0]], None
    return None, f"crate::{parts[0]} is not a module or root re-export"


def check_kit(names, bad):
    rules = macros()
    for path in sorted(SRC.rglob("*.rs")):
        if path == SRC / "lib.rs":
            continue
        rel = path.relative_to(SRC)
        own_path = path_of(path)
        own = own_path[0]
        if own not in RANK:
            bad.append(f"{rel}: module {own} has no layer")
            continue
        text = strip(path.read_text())
        for m in re.finditer(r"\buse crate::\*;", text):
            bad.append(f"{rel}:{line_of(text, m.start())}: glob import of the crate root hides layer edges")
        for m in re.finditer(r"(?<![\w:])(\$?crate|super)::", text):
            prefix = "super::" if m.group(1) == "super" else ""
            for head in heads(text, m.end()):
                to, error = target(own_path, prefix + head, names)
                if error:
                    bad.append(f"{rel}:{line_of(text, m.start())}: {error}")
                elif to is not None and RANK[to] > RANK[own]:
                    via = prefix + head if prefix else f"crate::{head}"
                    bad.append(f"{rel}:{line_of(text, m.start())}: {own} (layer {RANK[own] + 1}) uses {to} (layer {RANK[to] + 1}) via {via}")
        for m in re.finditer(r"(?<![\w:$])(\w+)!\s*[(\[{]", text):
            home = rules.get(m.group(1))
            if home is not None and RANK[home] > RANK[own]:
                bad.append(f"{rel}:{line_of(text, m.start())}: {own} (layer {RANK[own] + 1}) uses macro {m.group(1)}! from {home} (layer {RANK[home] + 1})")


def check_root(sources, bad):
    for line in filter(None, (l.strip() for l in strip((SRC / "lib.rs").read_text()).splitlines())):
        if not re.fullmatch(r"(?:pub\s+use\s+api::\*|mod\s+\w+);", line):
            bad.append(f"lib.rs: {line} is not a mod line or pub use api::*")
    for name, at in sorted(sources.items()):
        if len(at) > 1:
            bad.append(f"api: root name {name} is re-exported more than once ({', '.join(at)})")


def check_clients(bad):
    for path in sorted(CRATES.rglob("*.rs")):
        if CRATE in path.parents or "target" in path.parts:
            continue
        text = strip(path.read_text())
        for m in re.finditer(r"\btree_vm::([a-z_]\w*)::", text):
            if m.group(1) not in PUBLIC:
                bad.append(f"{path.relative_to(CRATES)}:{line_of(text, m.start())}: tree_vm::{m.group(1)}:: is not public; use the root or {', '.join(p + '::' for p in PUBLIC)}")


def main():
    names, sources = exported()
    names = names | macros()
    bad = []
    check_kit(names, bad)
    check_root(sources, bad)
    check_clients(bad)
    for line in bad:
        print(line)
    print(f"layers: {len(bad)} violation(s)")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
