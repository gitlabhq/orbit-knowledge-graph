# /// script
# requires-python = ">=3.11"
# dependencies = ["networkx>=3.2", "duckdb>=1.1"]
# ///
"""Draw the hot part of the weighted call graph in a CGI_OBSERVE_DIR's streams.

uv run callgraph.py OBSERVE_DIR OUT.svg [--style icicle|graph] [--png OUT.png]
    [--min-share 0.003] [--max-nodes 400] [--secondary 0.03] [--title TEXT]

Python picks the hot part: the maximum-weight spanning arborescence rooted at
the phases (each node keeps its heaviest caller), pruned to nodes above
--min-share of the total inclusive time.

icicle: each block's width is its inclusive time and its callees sit under it.
graph:  nodes and caller edges laid out by ELK ($VIZ_TOOL/layout.mjs, elkjs); other
        callers above --secondary of the total are drawn dashed.

In both, a block's color is the share of its time spent in its own code; each
block lists time, cache and memo counters, and its SVG tooltip has them all.
Tables under the picture rank the select patterns and the memo waste.
$VIZ_TOOL/raster.mjs (@resvg/resvg-js) turns the SVG into a PNG.
"""

import os
import argparse
import html
import json
import math
import subprocess
import tempfile
from pathlib import Path

import duckdb
import networkx as nx

TOOL = Path(os.environ.get("VIZ_TOOL", "viz-tool-not-set"))
ROOT = "(run)"
SANS = "'Inter', 'Helvetica Neue', Helvetica, Arial, sans-serif"
MONO = "'JetBrains Mono', 'SF Mono', Menlo, monospace"
INK, MUTED, FAINT, PAPER, NIGHT, RULE = "#1b2430", "#6b7480", "#8a929b", "#fbfaf7", "#1b2430", "#e6e3dc"
HEAT = [(0.0, (238, 235, 227)), (0.35, (246, 205, 151)), (0.7, (240, 140, 90)), (1.0, (204, 64, 52))]
EDGE = (120, 130, 142)
TABLE_ROWS = 10
e = html.escape


def heat(t: float) -> str:
    t = min(max(t, 0.0), 1.0)
    for (a, ca), (b, cb) in zip(HEAT, HEAT[1:]):
        if t <= b:
            f = (t - a) / (b - a)
            return "#%02x%02x%02x" % tuple(round(x + (y - x) * f) for x, y in zip(ca, cb))
    return "#%02x%02x%02x" % HEAT[-1][1]


def kind(name: str) -> str:
    if name.startswith("["):
        return "phase"
    if name.startswith("rule "):
        return "rule"
    if "." in name.split(" ")[0] and not name.startswith("$"):
        return "module"
    return "definition"


def title_of(name: str) -> str:
    name = name.removeprefix("rule ").split(" (language file")[0]
    return name[1:-1] if name.startswith("[") and name.endswith("]") else name


def load(root: Path) -> tuple[dict, dict]:
    """The streams summed over trees: per-name counters, call edges, select patterns, and the stack tree."""
    db = duckdb.connect()

    def rows(sql: str, stream: str) -> list[dict]:
        rel = db.sql(sql.format(src=f"read_csv('{root / stream}.tsv', delim='\\t', header=true)"))
        return [dict(zip(rel.columns, row)) for row in rel.fetchall()]

    incl = {r["callee"]: r["incl_ns"] for r in rows(
        "SELECT callee, sum(incl_ms) * 1e6 AS incl_ns FROM {src} GROUP BY callee", "calls")}
    profile = {"functions": {}, "rules": {}, "phases": {}, "edges": {}, "selects": {}}
    for r in rows("""SELECT definition, sum(calls) AS calls, sum(hits) AS hits, sum(misses) AS misses,
                         sum(cycles) AS cycles, sum(stored) AS stored, sum(never_reused) AS never_reused,
                         sum(bytes) AS bytes, sum(self_ms) * 1e6 AS self_ns
                     FROM {src} GROUP BY definition""", "counters"):
        name = r.pop("definition")
        r["total_ns"] = incl.get(name, 0)
        if name.startswith("rule "):
            profile["rules"][name[5:]] = r
        else:
            profile["functions"][name] = r
    for r in rows("""SELECT caller, callee, sum(calls) AS calls, sum(incl_ms) * 1e6 AS incl_ns,
                         sum(self_ms) * 1e6 AS self_ns, sum(cycle_hits) AS cycle_hits
                     FROM {src} GROUP BY caller, callee""", "calls"):
        profile["edges"][f"{r.pop('caller')} -> {r.pop('callee')}"] = r
    for r in rows("""SELECT pattern, sum(calls) AS calls, sum(scanned) AS scanned, sum(matched) AS matched
                     FROM {src} GROUP BY pattern""", "selects"):
        profile["selects"][r.pop("pattern")] = r
    stacks = rows("SELECT stack, sum(self_ms) * 1e6 AS ns FROM {src} GROUP BY stack", "stacks")
    return profile, folded(stacks)


def stat_of(profile: dict, name: str) -> dict:
    if name.startswith("rule "):
        return profile["rules"].get(name[5:], {})
    if name.startswith("[") and name.endswith("]"):
        return profile["phases"].get(name[1:-1], {})
    return profile["functions"].get(name, {})


def secs(ns: float) -> str:
    s = ns / 1e9
    return f"{s:.1f} s" if s >= 0.1 else f"{s * 1000:.0f} ms"


def count(n: float) -> str:
    for unit, size in (("B", 1e9), ("M", 1e6), ("k", 1e3)):
        if n >= size:
            return f"{n / size:.1f}{unit}"
    return f"{n:.0f}"


def size_of(n: float) -> str:
    for unit, size in (("GB", 1 << 30), ("MB", 1 << 20), ("KB", 1 << 10)):
        if n >= size:
            return f"{n / size:.1f} {unit}"
    return f"{n:.0f} B"


def share(part: float, whole: float) -> str:
    return f"{part / whole:.0%}" if whole else "–"


def clip(text: str, chars: int) -> str:
    return text if len(text) <= chars else text[: max(chars - 1, 1)] + "…"


def hot_graph(profile: dict, min_share: float, max_nodes: int, secondary: float):
    graph = nx.DiGraph()
    for key, stat in profile["edges"].items():
        caller, callee = key.split(" -> ", 1)
        if caller != callee and stat["incl_ns"] > 0:
            graph.add_edge(caller, callee, **stat)
    rooted = graph.copy()
    for phase in [n for n in graph if n.startswith("[")]:
        weight = sum(d["incl_ns"] for _, _, d in graph.out_edges(phase, data=True))
        rooted.add_edge(ROOT, phase, incl_ns=weight, self_ns=0, calls=1, cycle_hits=0)
    rooted = rooted.subgraph(nx.descendants(rooted, ROOT) | {ROOT}).copy()
    rooted.remove_edges_from([(u, ROOT) for u in list(rooted.predecessors(ROOT))])
    tree = nx.maximum_spanning_arborescence(rooted, attr="incl_ns", preserve_attrs=True)
    total = sum(d["incl_ns"] for _, _, d in tree.out_edges(ROOT, data=True)) or 1

    kept, frontier, primary = {ROOT}, [ROOT], []
    while frontier and len(kept) <= max_nodes:
        nxt = []
        for node in frontier:
            for child in sorted(tree.successors(node), key=lambda c: -tree.edges[node, c]["incl_ns"]):
                d = tree.edges[node, child]
                if d["incl_ns"] >= min_share * total and len(kept) <= max_nodes:
                    kept.add(child)
                    nxt.append(child)
                    if node != ROOT:
                        primary.append((node, child, d))
        frontier = nxt
    kept.discard(ROOT)
    in_tree = {(u, v) for u, v, _ in primary}
    extra = [(u, v, d) for u, v, d in graph.edges(data=True)
             if u in kept and v in kept and (u, v) not in in_tree and d["incl_ns"] >= secondary * total]
    incl = {v: d["incl_ns"] for _, v, d in tree.edges(data=True) if v in kept}
    return kept, primary, extra, incl, total


def circuits(profile: dict, limit: int = 12) -> list[dict]:
    """Strongly connected parts of the whole call graph: rules and definitions that call back into each other."""
    graph = nx.DiGraph()
    for key, stat in profile["edges"].items():
        caller, callee = key.split(" -> ", 1)
        graph.add_edge(caller, callee, **stat)
    found = []
    for members in nx.strongly_connected_components(graph):
        if len(members) == 1:
            (only,) = members
            if not graph.has_edge(only, only):
                continue
        inside = graph.subgraph(members)
        stats = {n: stat_of(profile, n) for n in members}
        entries = [(u, v, d) for v in members for u, _, d in graph.in_edges(v, data=True) if u not in members]
        entry = max(entries, key=lambda t: t[2]["incl_ns"], default=None)
        traffic = {n: (sum(d["incl_ns"] for _, _, d in inside.in_edges(n, data=True)),
                       sum(d["incl_ns"] for _, _, d in inside.out_edges(n, data=True))) for n in members}
        hubs = sorted(members, key=lambda n: -math.sqrt(traffic[n][0] * traffic[n][1]))
        found.append({
            "members": members,
            "self_ns": sum(st.get("self_ns", 0) for st in stats.values()),
            "entry_ns": sum(d["incl_ns"] for *_, d in entries),
            "entry": f"{title_of(entry[0])} → {title_of(entry[1])}" if entry else "",
            "cycles": sum(st.get("cycles", 0) for st in stats.values()),
            "edges": inside.number_of_edges(),
            "hubs": [title_of(h) for h in hubs[:3] if traffic[h][0] and traffic[h][1]],
            "heaviest": [title_of(n) for n in sorted(members, key=lambda n: -stats[n].get("self_ns", 0))[:3]],
        })
    found.sort(key=lambda c: -c["self_ns"])
    for i, c in enumerate(found[:limit], 1):
        c["id"] = f"C{i}"
    return found[:limit]


def badges(found: list[dict]) -> dict[str, str]:
    return {n: c["id"] for c in found for n in c["members"]}


def lines(stat: dict, node_incl: float, phase: bool, path_self: float | None = None) -> tuple[str, str, str]:
    """The time line, the cache line and the full tooltip for one node."""
    calls, hits = stat.get("calls", 0), stat.get("hits", 0)
    if phase:
        return secs(node_incl), "", f"{secs(node_incl)} wall time"
    own = stat.get("self_ns", 0) if path_self is None else path_self
    time = f"{secs(node_incl)} incl · {secs(own)} self"
    if calls:
        time += f" · {share(hits, calls)} cached"
    memo = []
    if calls:
        memo.append(f"{count(calls)} calls")
    if stat.get("cycles"):
        memo.append(f"{count(stat['cycles'])} cycles")
    if stat.get("stored"):
        memo.append(f"{share(stat.get('never_reused', 0), stat['stored'])} never reused")
    if stat.get("bytes"):
        memo.append(size_of(stat["bytes"]))
    scope = "on this path" if path_self is not None else "overall"
    tip = (f"{scope}: inclusive {secs(node_incl)}, self {secs(own)}\n"
           f"overall: inclusive {secs(stat.get('total_ns', 0))}, self {secs(stat.get('self_ns', 0))}\n"
           f"calls {calls}, cache hits {hits} ({share(hits, calls)}), computed {stat.get('misses', 0)}\n"
           f"cycles {stat.get('cycles', 0)}\n"
           f"memo: stored {stat.get('stored', 0)}, never reused {stat.get('never_reused', 0)}, "
           f"{size_of(stat.get('bytes', 0))}")
    return time, " · ".join(memo), tip


def block(profile: dict, node: str, incl: dict, x: float, y: float, w: float, h: float,
          badge: str = "", path_self: float | None = None) -> list[str]:
    """One node as a filled rounded block with as many of its counters as fit."""
    stat = stat_of(profile, node)
    node_incl = incl.get(node, 0) or stat.get("total_ns", 0) or 1
    phase = kind(node) == "phase"
    own_ns = stat.get("self_ns", 0) if path_self is None else path_self
    own = 0 if phase else min(own_ns / node_incl, 1)
    fill = NIGHT if phase else heat(own)
    dark = phase or own > 0.78
    ink, sub = ("#ffffff", "#cfd6de") if dark else (INK, "#5d6670")
    font = MONO if kind(node) == "rule" else SANS
    time, memo, tip = lines(stat, node_incl, phase, path_self)
    out = [f'<g><title>{e(title_of(node))}\n{e(tip)}</title>'
           f'<rect x="{x:.1f}" y="{y:.1f}" width="{max(w, 0.5):.1f}" height="{h:.1f}" rx="6" fill="{fill}"/>']
    room = w - 18
    if badge and w >= 40:
        room -= 30
        out.append(f'<rect x="{x + w - 34:.1f}" y="{y + 6:.1f}" width="28" height="16" rx="8" fill="#3d5a80"/>'
                   f'<text x="{x + w - 20:.1f}" y="{y + 18:.1f}" font-size="10" font-weight="700" fill="#ffffff" '
                   f'text-anchor="middle">{e(badge)}</text>')
    fits = int(room / (7.7 if font == MONO else 7.3))
    if fits >= 4:
        out.append(f'<text x="{x + 10:.1f}" y="{y + 19:.1f}" font-size="13" font-weight="600" fill="{ink}" '
                   f'font-family="{font}">{e(clip(title_of(node), fits))}</text>')
        dfit = int((w - 18) / 6.3)
        if dfit >= 6 and h >= 34:
            out.append(f'<text x="{x + 10:.1f}" y="{y + 35:.1f}" font-size="11" fill="{sub}">{e(clip(time, dfit))}</text>')
        if memo and dfit >= 10 and h >= 50:
            out.append(f'<text x="{x + 10:.1f}" y="{y + 50:.1f}" font-size="11" fill="{sub}">{e(clip(memo, dfit))}</text>')
    out.append("</g>")
    return out


def table(x: float, y: float, title: str, header: list[str], rows: list[list[str]], widths: list[float]) -> tuple[list[str], float]:
    out = [f'<text x="{x}" y="{y}" font-size="15" font-weight="700" fill="{INK}">{e(title)}</text>']
    y += 26
    cx = x
    for text, w in zip(header, widths):
        text_col = text == header[0] or len(header) > 6 and header.index(text) >= 5
        anchor, tx = ("start", cx + (12 if text != header[0] else 0)) if text_col else ("end", cx + w)
        out.append(f'<text x="{tx:.1f}" y="{y}" font-size="11" font-weight="600" fill="{FAINT}" '
                   f'text-anchor="{anchor}">{e(text)}</text>')
        cx += w
    y += 8
    out.append(f'<line x1="{x}" y1="{y}" x2="{x + sum(widths)}" y2="{y}" stroke="{RULE}"/>')
    for row in rows:
        y += 22
        cx = x
        for i, (text, w) in enumerate(zip(row, widths)):
            text_col = i == 0 or len(header) > 6 and i >= 5
            font = MONO if i == 0 else SANS
            anchor, tx = ("start", cx + (12 if text_col and i else 0)) if text_col else ("end", cx + w)
            chars = int((w - 14) / 7.0) if text_col else 99
            out.append(f'<text x="{tx:.1f}" y="{y}" font-size="12" fill="{INK if i == 0 else MUTED}" '
                       f'font-family="{font}" text-anchor="{anchor}">{e(clip(text, chars))}</text>')
            cx += w
    return out, y


def tables(profile: dict, top: float, width: float, found: list[dict]) -> tuple[list[str], float]:
    """Select patterns, memo waste and circuits: what the hot-path picture cannot show."""
    sel = sorted(profile["selects"].items(), key=lambda kv: -kv[1]["scanned"])[:TABLE_ROWS]
    select_rows = [[name, count(s["calls"]), count(s["scanned"]), count(s["matched"]),
                    share(s["matched"], s["scanned"])] for name, s in sel]
    waste = sorted(((n, s) for n, s in profile["functions"].items() if s.get("stored")),
                   key=lambda kv: -kv[1].get("bytes", 0))[:TABLE_ROWS]
    memo_rows = [[title_of(n), count(s["stored"]), share(s.get("never_reused", 0), s["stored"]),
                  count(s.get("hits", 0)), size_of(s.get("bytes", 0))]
                 for n, s in waste]
    half = (width - 120) / 2
    left, ly = table(40, top, "Select patterns by entries scanned", ["pattern", "calls", "scanned", "matched", "kept"],
                     select_rows, [half - 330, 80, 90, 90, 70])
    right, ry = table(80 + half, top, "Memo by bytes stored",
                      ["definition", "stored", "never reused", "hits", "bytes"],
                      memo_rows, [half - 370, 80, 110, 80, 100])
    circuit_rows = [[f'{c["id"]} · {len(c["members"])} nodes', secs(c["self_ns"]), secs(c["entry_ns"]),
                     count(c["cycles"]), ", ".join(c["hubs"]) or "–",
                     ", ".join(c["heaviest"]), c["entry"]] for c in found]
    rest = width - 80 - 140 - 90 - 110 - 90
    low, cy = table(40, max(ly, ry) + 60, "Circuits: definitions that call back into each other (whole graph)",
                    ["circuit", "member self", "entered", "cycle hits",
                     "hubs (break the loop here)", "heaviest members", "main entry"],
                    circuit_rows, [140, 90, 110, 90, rest * 0.34, rest * 0.33, rest * 0.33])
    return left + right + low, cy


def frame(width: float, height: float, title: str, subtitle: str, extra_legend: str) -> list[str]:
    stops = "".join(f'<stop offset="{t}" stop-color="{heat(t)}"/>' for t in (0, 0.35, 0.7, 1))
    lx = width - 40 - 560
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width:.0f}" height="{height:.0f}" '
        f'viewBox="0 0 {width:.0f} {height:.0f}" font-family="{SANS}">',
        f'<defs><linearGradient id="heat" x1="0" x2="1">{stops}</linearGradient>'
        f'<marker id="tip" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="8" markerHeight="8" '
        f'markerUnits="userSpaceOnUse" orient="auto"><path d="M0,1.5 L10,5 L0,8.5 z" fill="rgb{EDGE}"/></marker></defs>',
        f'<rect width="100%" height="100%" fill="{PAPER}"/>',
        f'<text x="40" y="58" font-size="30" font-weight="700" fill="{INK}" letter-spacing="-0.4">{e(title)}</text>',
        f'<text x="40" y="88" font-size="15" fill="{MUTED}">{e(subtitle)}</text>',
        f'<g transform="translate({lx},40)">'
        f'<text x="0" y="0" font-size="12" font-weight="600" fill="#3a4552">Color = share of a block\'s time spent in its own code</text>'
        f'<rect x="0" y="12" width="560" height="10" rx="5" fill="url(#heat)"/>'
        f'<text x="0" y="40" font-size="11" fill="{FAINT}">delegates to callees</text>'
        f'<text x="560" y="40" font-size="11" fill="{FAINT}" text-anchor="end">does the work itself</text>'
        f'{extra_legend}</g>',
    ]


def finish(out: list[str], profile: dict, body_bottom: float, width: float, found: list[dict]) -> str:
    rows, bottom = tables(profile, body_bottom + 60, width, found)
    out += rows
    out[0] = out[0].replace('height="0"', f'height="{bottom + 40:.0f}"')
    out[0] = out[0].replace('0 0 {w} 0'.format(w=f"{width:.0f}"), f'0 0 {width:.0f} {bottom + 40:.0f}')
    out.append("</svg>")
    return "\n".join(out)


def folded(stacks: list[dict]) -> dict:
    """The stack tree from folded stacks: each path's own ns, and its children."""
    root = {"name": ROOT, "self": 0, "kids": {}}
    for row in stacks:
        node = root
        for frame in row["stack"].split(";"):
            node = node["kids"].setdefault(frame, {"name": frame, "self": 0, "kids": {}})
        node["self"] += row["ns"]

    def total(node: dict) -> int:
        node["incl"] = node["self"] + sum(total(k) for k in node["kids"].values())
        return node["incl"]

    total(root)
    return root


def icicle(profile: dict, stacks: dict, min_share: float, title: str, found: list[dict]) -> str:
    """One block per call path: width is that path's inclusive time, callees sit under it."""
    badge = badges(found)
    total = stacks["incl"] or 1
    width, row, gap, top, left = 3000.0, 60.0, 3.0, 160.0, 40.0
    blocks = []

    def place(node: dict, x: float, w: float, depth: int) -> None:
        blocks.append((node, x, w, depth))
        cx = x
        for kid in sorted(node["kids"].values(), key=lambda k: -k["incl"]):
            kw = w * kid["incl"] / (node["incl"] or 1)
            if kid["incl"] >= min_share * total and kw >= 2:
                place(kid, cx, kw, depth + 1)
            cx += kw

    x = left
    for phase in sorted(stacks["kids"].values(), key=lambda k: -k["incl"]):
        w = (width - 2 * left) * phase["incl"] / total
        if w >= 2:
            place(phase, x, w, 0)
        x += w
    bottom = top + (max(d for *_, d in blocks) + 1) * row
    subtitle = (f"Every call path, {total / 1e9:.1f} s of measured time. Width = that path's inclusive time; "
                f"paths under {min_share:.1%} of the total are hidden.")
    legend = f'<text x="0" y="62" font-size="11" fill="{FAINT}">Width = inclusive time of that call path; callees sit under their caller; C1… = circuit; hover for all counters</text>'
    out = frame(width, 0, title, subtitle, legend)
    for node, x, w, d in blocks:
        name = node["name"]
        out += block(profile, name, {name: node["incl"]}, x + gap / 2, top + d * row, w - gap, row - gap,
                     badge.get(name, ""), path_self=node["self"])
    return finish(out, profile, bottom, width, found)


def elk_input(profile: dict, kept: set, primary: list, extra: list, incl: dict, total: float) -> dict:
    def size(node: str) -> tuple[int, int]:
        stat = stat_of(profile, node)
        time, memo, _ = lines(stat, incl.get(node, 0) or 1, kind(node) == "phase")
        mono = kind(node) == "rule"
        name = clip(title_of(node), 44)
        width = max(len(name) * (7.7 if mono else 7.3), min(len(time), 52) * 6.3, min(len(memo), 52) * 6.3, 90)
        return round(width + 56), (60 if memo else 46)

    nodes = []
    for n in sorted(kept, key=lambda n: -incl.get(n, 0)):
        w, h = size(n)
        node = {"id": n, "width": w, "height": h}
        if kind(n) == "phase":
            node["layoutOptions"] = {"elk.layered.layering.layerConstraint": "FIRST"}
        nodes.append(node)
    edges = []
    for i, (u, v, d) in enumerate(primary):
        part = d["incl_ns"] / total
        edge = {"id": f"p{i}", "sources": [u], "targets": [v],
                "layoutOptions": {"elk.layered.priority.straightness": str(max(1, round(part * 100)))}}
        if part >= 0.04:
            text = f"{secs(d['incl_ns'])} · {count(d['calls'])} calls"
            edge["labels"] = [{"text": text, "width": len(text) * 6.4 + 6, "height": 14}]
        edges.append(edge)
    for i, (u, v, _) in enumerate(extra):
        edges.append({"id": f"x{i}", "sources": [u], "targets": [v]})
    return {
        "id": "root",
        "layoutOptions": {
            "elk.algorithm": "layered",
            "elk.direction": "DOWN",
            "elk.edgeRouting": "SPLINES",
            "elk.layered.edgeRouting.splines.mode": "CONSERVATIVE",
            "elk.layered.spacing.nodeNodeBetweenLayers": "58",
            "elk.spacing.nodeNode": "22",
            "elk.spacing.edgeNode": "16",
            "elk.spacing.edgeEdge": "8",
            "elk.layered.nodePlacement.strategy": "NETWORK_SIMPLEX",
            "elk.layered.crossingMinimization.strategy": "LAYER_SWEEP",
            "elk.layered.considerModelOrder.strategy": "NODES_AND_EDGES",
            "elk.edgeLabels.placement": "CENTER",
        },
        "children": nodes,
        "edges": edges,
    }


def spline(section: dict) -> str:
    start, end = section["startPoint"], section["endPoint"]
    ctrl = [(b["x"], b["y"]) for b in section.get("bendPoints", [])]
    d = f"M{start['x']:.1f},{start['y']:.1f}"
    pts = ctrl + [(end["x"], end["y"])]
    if ctrl and len(pts) % 3 == 0:
        for i in range(0, len(pts), 3):
            (a, b), (c, f), (g, h) = pts[i:i + 3]
            d += f" C{a:.1f},{b:.1f} {c:.1f},{f:.1f} {g:.1f},{h:.1f}"
        return d
    return d + "".join(f" L{x:.1f},{y:.1f}" for x, y in pts)


def graph_svg(profile: dict, laid: dict, incl: dict, weights: dict, title: str, subtitle: str,
              found: list[dict]) -> str:
    badge = badges(found)
    gx, gy = 40, 160
    width = max(laid["width"] + 2 * gx, 1800)
    heaviest = max((w for w, primary, _ in weights.values() if primary), default=1)
    legend = (f'<text x="0" y="62" font-size="11" fill="{FAINT}">Edges run caller to callee, thicker = more inclusive time, '
              f'dashed = another heavy caller; C1… = circuit; hover for all counters</text>')
    out = frame(width, 0, title, subtitle, legend)
    out.append(f'<g transform="translate({gx},{gy})">')
    for edge in sorted(laid.get("edges", []), key=lambda ed: weights[ed["id"]][0]):
        weight, primary, stat = weights[edge["id"]]
        part = math.sqrt(weight / heaviest)
        tip = (f"{secs(weight)} inclusive, {secs(stat.get('self_ns', 0))} self, {stat.get('calls', 0)} calls, "
               f"{stat.get('cycle_hits', 0)} cycle hits")
        for section in edge.get("sections", []):
            style = (f'stroke-opacity="{0.35 + 0.5 * part:.2f}" stroke-width="{1 + 4 * part:.1f}" stroke-linecap="round"'
                     if primary else 'stroke-opacity="0.4" stroke-width="1" stroke-dasharray="4 4"')
            out.append(f'<path d="{spline(section)}" fill="none" stroke="rgb{EDGE}" {style} marker-end="url(#tip)">'
                       f'<title>{e(tip)}</title></path>')
        for lab in edge.get("labels", []):
            out.append(f'<text x="{lab["x"] + lab["width"] / 2:.1f}" y="{lab["y"] + 11:.1f}" font-size="11" '
                       f'text-anchor="middle" fill="{MUTED}" paint-order="stroke" stroke="{PAPER}" '
                       f'stroke-width="4">{e(lab["text"])}</text>')
    for node in laid["children"]:
        out += block(profile, node["id"], incl, node["x"], node["y"], node["width"], node["height"],
                     badge.get(node["id"], ""))
    out.append("</g>")
    return finish(out, profile, gy + laid["height"], width, found)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("observe_dir")
    ap.add_argument("out")
    ap.add_argument("--style", choices=["icicle", "graph"], default="icicle")
    ap.add_argument("--min-share", type=float, default=None)
    ap.add_argument("--max-nodes", type=int, default=None)
    ap.add_argument("--secondary", type=float, default=0.03)
    ap.add_argument("--title", default="")
    ap.add_argument("--png", default="")
    args = ap.parse_args()
    icicle_style = args.style == "icicle"
    min_share = args.min_share if args.min_share is not None else (0.003 if icicle_style else 0.01)
    max_nodes = args.max_nodes if args.max_nodes is not None else (400 if icicle_style else 60)

    profile, stacks = load(Path(args.observe_dir))
    kept, primary, extra, incl, total = hot_graph(profile, min_share, max_nodes, args.secondary)
    title = args.title or Path(args.observe_dir).name
    found = circuits(profile)
    subtitle = (f"Hot call paths, {total / 1e9:.1f} s inclusive. Each node keeps its heaviest caller; "
                f"nodes under {min_share:.1%} of the total are hidden.")
    if icicle_style:
        document = icicle(profile, stacks, min_share, title, found)
    else:
        with tempfile.TemporaryDirectory() as tmp:
            src, dst = Path(tmp) / "in.json", Path(tmp) / "out.json"
            src.write_text(json.dumps(elk_input(profile, kept, primary, extra, incl, total)))
            subprocess.run(["node", str(TOOL / "layout.mjs"), str(src), str(dst)], check=True)
            laid = json.loads(dst.read_text())
        weights = {f"p{i}": (d["incl_ns"], True, d) for i, (_, _, d) in enumerate(primary)}
        weights.update({f"x{i}": (d["incl_ns"], False, d) for i, (_, _, d) in enumerate(extra)})
        document = graph_svg(profile, laid, incl, weights, title, subtitle, found)
    Path(args.out).write_text(document)
    if args.png:
        subprocess.run(["node", str(TOOL / "raster.mjs"), args.out, args.png, "3200"], check=True)
    print(f"wrote {args.out}" + (f" and {args.png}" if args.png else "") + f": {len(kept)} nodes ({args.style})")


if __name__ == "__main__":
    main()
