# /// script
# requires-python = ">=3.11"
# ///
"""Draw a CGI_OBSERVE_DIR's plan nodes and VM call graph.

uv run callgraph.py OBSERVE_DIR OUT.svg [--min-share 0.002] [--title TEXT]

OUT.svg has one row per group (engine family): a block per plan node from
plan.tsv, its width the summed partition time from ran.tsv (across workers,
so it can pass the wall time). OUT.dot, written next to it, is the function
call graph from calls.tsv (profile builds): an edge per caller and callee
with its call count and summed inclusive time, a node per function with its
summed self time from counters.tsv. Edges and nodes under --min-share of the
summed self time are dropped.
"""
import argparse
import csv
import html
from collections import defaultdict
from pathlib import Path

ROW, WIDTH = 22.0, 1600.0


def rows(root: Path, stream: str):
    path = root / f"{stream}.tsv"
    if not path.exists():
        return
    with open(path, newline="") as f:
        yield from csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)


def secs(ns: float) -> str:
    return f"{ns / 1e9:.2f}s" if ns >= 1e8 else f"{ns / 1e6:.1f}ms"


def icicle(root: Path, out: Path, min_share: float, title: str) -> None:
    names = {(r["group"], r["at"]): r["name"] for r in rows(root, "plan")}
    elapsed, calls = defaultdict(float), defaultdict(int)
    for r in rows(root, "ran"):
        key = (r["group"], r["at"])
        elapsed[key] += float(r["ns"])
        calls[key] += 1
    groups = sorted({g for g, _ in elapsed})
    total = max((sum(v for (g, _), v in elapsed.items() if g == grp) for grp in groups), default=1.0) or 1.0
    scale, blocks = WIDTH / total, []
    for i, grp in enumerate(groups):
        y, x = 30 + i * ROW, 0.0
        for key in sorted((k for k in elapsed if k[0] == grp), key=lambda k: int(k[1])):
            w = elapsed[key] * scale
            if elapsed[key] / total >= min_share:
                label = f"{grp} #{key[1]} {names.get(key, '?')} {secs(elapsed[key])}"
                tip = f"{label} over {calls[key]} partition calls"
                blocks.append(
                    f'<g><title>{html.escape(tip)}</title>'
                    f'<rect x="{x:.1f}" y="{y:.1f}" width="{max(w - 0.5, 0.5):.1f}" height="{ROW - 1}" fill="rgb(255,200,120)" stroke="#999" stroke-width="0.3"/>'
                    + (f'<text x="{x + 3:.1f}" y="{y + 15:.1f}" font-size="11">{html.escape(label[: int(w / 6.2)])}</text>' if w > 30 else "")
                    + "</g>"
                )
            x += w
    height = 30 + (len(groups) + 1) * ROW
    title = title or f"plan nodes, widest group {secs(total)} summed over workers"
    out.write_text(
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{height}" font-family="monospace">'
        f'<rect width="100%" height="100%" fill="white"/>'
        f'<text x="4" y="18" font-size="14">{html.escape(title)}</text>' + "".join(blocks) + "</svg>\n"
    )


def calls(root: Path, out: Path, min_share: float) -> bool:
    own = {r["definition"]: float(r["self_ns"]) for r in rows(root, "counters") if "self_ns" in r}
    edges = list(rows(root, "calls"))
    if not edges:
        return False
    total = sum(own.values()) or 1.0
    keep = lambda ns: ns / total >= min_share
    lines = ["digraph calls {", "  node [shape=box, fontname=monospace];"]
    for name, ns in own.items():
        if keep(ns):
            lines.append(f'  "{name}" [label="{name}\\nself {secs(ns)}"];')
    for e in edges:
        if keep(float(e["ns"])):
            lines.append(f'  "{e["caller"]}" -> "{e["callee"]}" [label="{e["calls"]}x {secs(float(e["ns"]))}"];')
    out.write_text("\n".join(lines) + "\n}\n")
    return True


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("observe_dir", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--min-share", type=float, default=0.002)
    p.add_argument("--title", default="")
    a = p.parse_args()
    icicle(a.observe_dir, a.out, a.min_share, a.title)
    if not calls(a.observe_dir, a.out.with_suffix(".dot"), a.min_share):
        print("no calls.tsv: the run was not a profile build")


if __name__ == "__main__":
    main()
