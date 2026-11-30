"""Render docs/img/header.svg from header_log.json (written by make_header.py) (one real episode)."""
import json, sys
L = json.load(open(sys.argv[1] if len(sys.argv) > 1 else "header_log.json"))
stall = next(e for e in L if e["ev"] == "stall")
T0, T1 = stall["t"] - 4.0, stall["t"] + 2.2
W, H, PADL, PADR, PADT, PADB = 1600, 640, 90, 60, 120, 70
ticks = sorted([e for e in L if e["ev"] == "tick" and T0 <= e["t"] <= T1], key=lambda e: e["t"])
end_t = {}
for e in L:
    if e["ev"] in ("canceled", "fill"):
        end_t.setdefault(e["id"], e["t"])
quotes = [(e["side"], e["price"], e["t"], end_t.get(e["id"], 1e9)) for e in L if e["ev"] == "placed"]
quotes = [q for q in quotes if q[3] > T0 and q[2] < T1]
prices = [t["fair"] for t in ticks] + [q[1] for q in quotes]
P0, P1 = min(prices) - 0.01, max(prices) + 0.01
X = lambda t: PADL + (min(max(t, T0), T1) - T0) / (T1 - T0) * (W - PADL - PADR)
Y = lambda p: PADT + (P1 - p) / (P1 - P0) * (H - PADT - PADB)
o = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" font-family="ui-monospace,SFMono-Regular,Menlo,Consolas,monospace">',
     f'<rect width="{W}" height="{H}" fill="#0b0f14"/>']
p = round(P0, 2)
while p <= P1:
    o.append(f'<line x1="{PADL}" x2="{W-PADR}" y1="{Y(p):.1f}" y2="{Y(p):.1f}" stroke="#1c2530" stroke-width="1"/>')
    o.append(f'<text x="{PADL-14}" y="{Y(p)+5:.1f}" fill="#5b6b7c" font-size="15" text-anchor="end">{p:.2f}</text>')
    p = round(p + 0.01, 2)
s0, s1 = stall["t"], stall["t"] + stall["extra"]
o.append(f'<rect x="{X(s0):.1f}" y="{PADT}" width="{X(s1)-X(s0):.1f}" height="{H-PADT-PADB}" fill="#ff3b3b" opacity="0.13"/>')
o.append(f'<text x="{X(s0)+10:.1f}" y="{PADT+26}" fill="#ff6b6b" font-size="17">cancel request stalled {stall["extra"]:.2f} s</text>')
for e in L:
    if e["ev"] == "jump" and T0 <= e["t"] <= T1:
        o.append(f'<line x1="{X(e["t"]):.1f}" x2="{X(e["t"]):.1f}" y1="{PADT}" y2="{H-PADB}" stroke="#e6edf3" stroke-dasharray="4 6" opacity="0.5"/>')
        o.append(f'<text x="{X(e["t"])-10:.1f}" y="{H-PADB-12}" fill="#9aa7b4" font-size="15" text-anchor="end">price jump</text>')
for side, price, a, b in quotes:
    c = "#338ced" if side == "buy" else "#e76624"
    o.append(f'<line x1="{X(a):.1f}" x2="{X(b):.1f}" y1="{Y(price):.1f}" y2="{Y(price):.1f}" stroke="{c}" stroke-width="5" stroke-linecap="round"/>')
pts = " ".join(f"{X(t['t']):.1f},{Y(t['fair']):.1f}" for t in ticks)
o.append(f'<polyline points="{pts}" fill="none" stroke="#3ddc97" stroke-width="2.5"/>')
for e in L:
    if e["ev"] == "fill" and e["why"] == "pickoff" and T0 <= e["t"] <= T1:
        x, y = X(e["t"]), Y(e["price"])
        o.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="11" fill="none" stroke="#ff3b3b" stroke-width="3"/>')
        o.append(f'<text x="{x+18:.1f}" y="{y-14:.1f}" fill="#ff6b6b" font-size="17">picked off: {e["side"]} @ {e["price"]:.2f}, fair {e["fair"]:.3f}</text>')
o.append(f'<text x="{PADL}" y="52" fill="#e6edf3" font-size="30" font-weight="700">Demo code works. Production code gets picked off.</text>')
o.append(f'<text x="{PADL}" y="84" fill="#9aa7b4" font-size="17">trading-reliability-bench · one real simulator episode · '
         f'<tspan fill="#3ddc97">fair</tspan>  <tspan fill="#338ced">our bid</tspan>  <tspan fill="#e76624">our ask</tspan></text>')
o.append(f'<text x="{W-PADR}" y="{H-24}" fill="#5b6b7c" font-size="15" text-anchor="end">time (s) {T0:.1f} → {T1:.1f}</text>')
o.append("</svg>")
open("docs/img/header.svg", "w").write("\n".join(o))
