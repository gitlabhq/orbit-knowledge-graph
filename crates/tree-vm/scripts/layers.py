#!/usr/bin/env python3
"""Fail on any use of a higher tree-vm layer from a lower one."""
import re
import sys
from pathlib import Path

LAYERS = ["base", "sentinel", "tree", "syntax", "pattern", "program", "observe", "vm", "session", "run", "modules"]
RANK = {m: i for i, m in enumerate(LAYERS)}
SRC = Path(__file__).resolve().parent.parent / "src"
IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def strip(text):
    text = re.sub(r"//[^\n]*", "", text)
    text = re.sub(r"/\*.*?\*/", "", text, flags=re.S)
    return re.sub(r'"(?:\\.|[^"\\])*"', '""', text)


def heads(text, at):
    """First path segments after `crate::` at `at`, expanding one brace group."""
    while text[at] == " ":
        at += 1
    if text[at] != "{":
        m = IDENT.match(text, at)
        return [m.group()] if m else []
    depth, start, out = 0, at + 1, []
    for i in range(at, len(text)):
        c = text[i]
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                parts = split_top(text[start:i])
                break
    else:
        return []
    for part in parts:
        m = IDENT.match(part.strip())
        if m:
            out.append(m.group())
    return out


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


def root_names(lib):
    """Map each name lib.rs re-exports to the module it comes from."""
    names = {}
    for m in re.finditer(r"pub(?:\([a-z]+\))?\s+use\s+(?:crate::)?(\w+)::([^;]+);", strip(lib)):
        module, rest = m.group(1), m.group(2)
        for name in IDENT.findall(re.sub(r"\w+::", "", rest)):
            if name not in ("self", "as"):
                names[name] = module
    return names


def module_of(path):
    rel = path.relative_to(SRC)
    return rel.parts[0] if len(rel.parts) > 1 else rel.stem


def resolve(head, names):
    if head in RANK:
        return head
    return names.get(head)


def macros():
    """Map each `#[macro_export]` macro to the module that defines it."""
    found = {}
    for path in SRC.rglob("*.rs"):
        for name in re.findall(r"#\[macro_export\]\s*macro_rules!\s*(\w+)", path.read_text()):
            found[name] = module_of(path)
    return found


def main():
    names = root_names((SRC / "lib.rs").read_text()) | macros()
    bad = 0
    for path in sorted(SRC.rglob("*.rs")):
        if path == SRC / "lib.rs":
            continue
        own = module_of(path)
        if own not in RANK:
            print(f"{path.relative_to(SRC)}: module {own} has no layer")
            bad += 1
            continue
        text = strip(path.read_text())
        for m in re.finditer(r"\buse crate::\*;", text):
            print(f"{path.relative_to(SRC)}:{text.count(chr(10), 0, m.start()) + 1}: glob import of the crate root hides layer edges")
            bad += 1
        for m in re.finditer(r"\$?\bcrate::", text):
            for head in heads(text, m.end()):
                to = resolve(head, names)
                if to is None:
                    if head[0].isupper() or head[0].islower():
                        print(f"{path.relative_to(SRC)}: crate::{head} is not a module or root re-export")
                        bad += 1
                    continue
                if RANK[to] > RANK[own]:
                    line = text.count("\n", 0, m.start()) + 1
                    print(f"{path.relative_to(SRC)}:{line}: {own} (layer {RANK[own] + 1}) uses {to} (layer {RANK[to] + 1}) via crate::{head}")
                    bad += 1
    print(f"layers: {bad} violation(s)")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
