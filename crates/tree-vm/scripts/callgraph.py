# /// script
# requires-python = ">=3.11"
# ///
"""Draw the plan tree in a CGI_OBSERVE_DIR's streams as an icicle weighted by elapsed time.

uv run callgraph.py OBSERVE_DIR OUT.svg [--min-share 0.002] [--title TEXT]

One column per group (engine family), side by side. A block's width is the
summed elapsed of its plan node from nodes.tsv; its children are the plan
children from plan.tsv that ran. A scan block also lists its tasks from
tasks.tsv: count, summed task time (across workers, so it can pass the wall
time) and the slowest tree. Color is the share of the block not covered by
its children.
"""
import argparse
import csv
import html
from collections import defaultdict
from pathlib import Path

ROW, WIDTH = 22.0, 1600.0


def rows(root: Path, stream: str):
    with open(root / f"{stream}.tsv", newline="") as f:
        yield from csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)


def load(root: Path):
    names, children, roots = {}, defaultdict(list), defaultdict(list)
    for r in rows(root, "plan"):
        key = (r["group"], int(r["at"]))
        names[key] = f"#{r['at']} {r['name']}"
        if r["parent"]:
            children[(r["group"], int(r["parent"]))].append(key)
        else:
            roots[r["group"]].append(key)
    elapsed, calls = defaultdict(float), defaultdict(int)
    for r in rows(root, "nodes"):
        key = (r["group"], int(r["at"]))
        elapsed[key] += float(r["elapsed_us"])
        calls[key] += 1
    tasks = defaultdict(lambda: [0, 0.0, "", 0.0])
    for r in rows(root, "tasks"):
        t = tasks[(r["group"], int(r["at"]))]
        us = float(r["elapsed_us"])
        t[0] += 1
        t[1] += us
        if us > t[3]:
            t[2], t[3] = r["tree"], us
    return names, children, roots, elapsed, calls, tasks


def heat(t: float) -> str:
    t = max(0.0, min(1.0, t))
    return f"rgb(255,{int(235 - 150 * t)},{int(200 - 170 * t)})"


def secs(us: float) -> str:
    return f"{us / 1e6:.2f}s" if us >= 1e5 else f"{us / 1e3:.1f}ms"


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("observe_dir", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--min-share", type=float, default=0.002)
    p.add_argument("--title", default="")
    a = p.parse_args()
    names, children, roots, elapsed, calls, tasks = load(a.observe_dir)
    ran = lambda k: elapsed.get(k, 0.0) > 0
    groups = {g: [k for k in ks if ran(k)] for g, ks in roots.items()}
    total = sum(elapsed[k] for ks in groups.values() for k in ks) or 1.0
    scale = WIDTH / total
    out, depth = [], 0

    def block(key, x, y, label_extra=""):
        nonlocal depth
        w = elapsed[key] * scale
        if elapsed[key] / total < a.min_share:
            return
        depth = max(depth, int(y / ROW))
        kids = sorted((k for k in children[key] if ran(k)), key=lambda k: -elapsed[k])
        covered = sum(elapsed[k] for k in kids)
        own = 1 - covered / elapsed[key] if kids else 1.0
        n, cpu, slow, slow_us = tasks.get(key, (0, 0.0, "", 0.0))
        task = f" | {n} tasks {secs(cpu)}, slowest {slow} {secs(slow_us)}" if n else ""
        tip = f"{key[0]} {names[key]}: {secs(elapsed[key])} over {calls[key]} calls{task}"
        label = f"{label_extra}{names[key]} {secs(elapsed[key])}"
        out.append(
            f'<g><title>{html.escape(tip)}</title>'
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{max(w - 0.5, 0.5):.1f}" height="{ROW - 1}" fill="{heat(own)}" stroke="#999" stroke-width="0.3"/>'
            + (f'<text x="{x + 3:.1f}" y="{y + 15:.1f}" font-size="11">{html.escape(label[: int(w / 6.2)])}</text>' if w > 30 else "")
            + "</g>"
        )
        cx = x
        for k in kids:
            block(k, cx, y + ROW)
            cx += elapsed[k] * scale

    x = 0.0
    for g, ks in sorted(groups.items()):
        for k in ks:
            block(k, x, 30.0, f"{g} ")
            x += elapsed[k] * scale
    height = 30 + (depth + 2) * ROW
    title = a.title or f"plan icicle, {secs(total)} summed over groups"
    a.out.write_text(
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{height}" font-family="monospace">'
        f'<rect width="100%" height="100%" fill="white"/>'
        f'<text x="4" y="18" font-size="14">{html.escape(title)}</text>' + "".join(out) + "</svg>\n"
    )


if __name__ == "__main__":
    main()
