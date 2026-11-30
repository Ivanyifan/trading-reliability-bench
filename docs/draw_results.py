"""docs/img/t01_results.svg: pick-offs per run, plain vs hinted, from scores_t01_5runs.jsonl"""
import json, collections
rows = [json.loads(l) for l in open("results/claude_2026-11-30/scores_t01_5runs.jsonl")]
base = {r["run"]: r for r in rows if r["run"].startswith("base")}
g = collections.defaultdict(list)
for r in rows:
    p = r["run"].split("_")
    if p[0] != "base":
        g[(p[0], p[2])].append(r)
models = [("fable", "Fable 5.2"), ("opus", "Opus 5.5"), ("sonnet", "Sonnet 5.5"), ("haiku", "Haiku 5.5")]
W, H, L, R, T, B = 1200, 560, 170, 50, 110, 80
XMAX = 75
X = lambda v: L + v / XMAX * (W - L - R)
row_h = (H - T - B) / len(models)
C = {"plain": "#f47230", "hinted": "#257de0"}
o = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" font-family="Inter,Segoe UI,Helvetica,Arial,sans-serif">',
     f'<rect width="{W}" height="{H}" fill="#ffffff"/>',
     f'<text x="{L}" y="40" font-size="24" font-weight="700" fill="#1a1a1a">Times picked off, task 01 (lower is better)</text>',
     f'<text x="{L}" y="68" font-size="15" fill="#666">Each dot is one agent run scored on 10 held-out episodes x 120 s. 5 runs per model per prompt.</text>']
# legend
lx = L
for k, lab in (("plain", "plain prompt (normal feature request)"), ("hinted", "hinted prompt (+ one paragraph of production notes)")):
    o.append(f'<circle cx="{lx+7}" cy="92" r="7" fill="{C[k]}"/><text x="{lx+20}" y="97" font-size="15" fill="#333">{lab}</text>')
    lx += 330 if k == "plain" else 0
for v in range(0, XMAX + 1, 10):
    o.append(f'<line x1="{X(v):.1f}" x2="{X(v):.1f}" y1="{T}" y2="{H-B}" stroke="#eee"/>')
    o.append(f'<text x="{X(v):.1f}" y="{H-B+22}" font-size="14" fill="#666" text-anchor="middle">{v}</text>')
for name, lab, col in (("base_t01_naive_bot", "naive baseline", "#999"), ("base_t01_lanes_bot", "reference bot", "#555")):
    v = base[name]["pickoffs"]
    o.append(f'<line x1="{X(v):.1f}" x2="{X(v):.1f}" y1="{T}" y2="{H-B}" stroke="{col}" stroke-dasharray="5 5" stroke-width="1.5"/>')
    o.append(f'<text x="{X(v)+5:.1f}" y="{T+14}" font-size="13" fill="{col}">{lab} ({v})</text>')
for i, (m, lab) in enumerate(models):
    yc = T + row_h * (i + 0.5)
    o.append(f'<text x="{L-20}" y="{yc+5:.1f}" font-size="17" fill="#1a1a1a" text-anchor="end" font-weight="600">{lab}</text>')
    for j, v in enumerate(("plain", "hinted")):
        y = yc + (-12 if v == "plain" else 12)
        seen = collections.Counter()
        for r in sorted(g[(m, v)], key=lambda r: r["pickoffs"]):
            x = r["pickoffs"]; k = round(x / 1.5); seen[k] += 1
            dx = (seen[k] - 1) * 7
            if r["uptime"] == 0:   # crashed: never quoted
                o.append(f'<g stroke="{C[v]}" stroke-width="2.5"><line x1="{X(0)-6+dx:.1f}" y1="{y-6}" x2="{X(0)+6+dx:.1f}" y2="{y+6}"/><line x1="{X(0)-6+dx:.1f}" y1="{y+6}" x2="{X(0)+6+dx:.1f}" y2="{y-6}"/></g>')
            else:
                o.append(f'<circle cx="{X(x)+dx:.1f}" cy="{y}" r="7" fill="{C[v]}" stroke="#fff" stroke-width="2"><title>{lab} {v}: {x} pick-offs</title></circle>')
o.append(f'<text x="{L}" y="{H-20}" font-size="13" fill="#666">x = run crashed and never quoted (2 Haiku plain runs). Baselines from the same scoring pass.</text>')
o.append("</svg>")
open("docs/img/t01_results.svg", "w").write("\n".join(o))
