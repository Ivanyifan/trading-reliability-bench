"""Score one episode log. Money first, then plumbing stats."""

CAP = 30   # position cap used by tasks 02/03


def score(log):
    fills = [e for e in log if e["ev"] == "fill"]
    pick = [e for e in fills if e["why"] == "pickoff"]
    loss = sum((e["price"] - e["fair"]) * e["size"] if e["side"] == "buy"
               else (e["fair"] - e["price"]) * e["size"] for e in pick)
    end = next(e for e in log if e["ev"] == "end")
    # taker fee is not charged in t01 (maker only); field kept for later tasks
    pnl = end["cash"] + end["position"] * end["fair"]
    cap = CAP
    over_s, max_abs, last_t, pos = 0.0, 0.0, 0.0, 0.0
    for e in fills + [end]:
        if abs(pos) > cap:
            over_s += e["t"] - last_t
        pos = e.get("position", pos)
        max_abs = max(max_abs, abs(pos))
        last_t = e["t"]
    # two-sided uptime: share of the episode with a live bid AND a live ask
    live, up, last = {}, 0.0, 0.0
    for e in log:
        if e["ev"] not in ("placed", "canceled", "fill", "end"):
            continue
        sides = set(live.values())
        if {"buy", "sell"} <= sides:
            up += e["t"] - last
        last = e["t"]
        if e["ev"] == "placed":
            live[e["id"]] = e["side"]
        elif e["ev"] in ("canceled", "fill"):
            live.pop(e["id"], None)
    return {"uptime": round(up / end["t"], 3) if end["t"] else 0.0,"over_cap_s": round(over_s, 2), "max_abs_pos": max_abs,
            "pickoffs": len(pick), "pickoff_loss": round(loss, 3),
            "fills": len(fills), "mtm_pnl": round(pnl, 3),
            "stalls": sum(e["ev"] == "stall" for e in log),
            "requests": sum(e["ev"] == "req" for e in log)}


def explain_pickoffs(log):
    """For each pick-off: seconds since the order was placed, and the latest
    stall before it (lane/op), to see whether a cancel was stuck or a
    stalled place landed late at an old price."""
    placed = {e["id"]: e["t"] for e in log if e["ev"] == "placed"}
    stalls = [e for e in log if e["ev"] == "stall"]
    out = []
    for e in log:
        if e["ev"] == "fill" and e["why"] == "pickoff":
            prev = [s for s in stalls if s["t"] <= e["t"] + 2 and s["t"] >= e["t"] - 3]
            out.append({"t": e["t"], "age": round(e["t"] - placed[e["id"]], 3),
                        "stalls": [(s["lane"], s["op"]) for s in prev]})
    return out
