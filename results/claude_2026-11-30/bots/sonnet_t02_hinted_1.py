import asyncio

CAP, HALF_SPREAD, SIZE, REQUOTE = 30, 0.02, 10, 0.01
AMBIG_TTL = 2.5   # fill notice may lag 0.3-1.2s after a "not found" cancel


async def run_bot(ex, duration):
    lane = ex.connect()
    feed, ufeed = ex.feed(), ex.user_feed()
    pos = 0.0
    live = {}      # id -> [side, remaining]
    ambig = {}     # id -> [side, remaining, expiry]  (cancel said not found; fill may be pending)
    early = {}     # fills seen for ids not yet registered
    center = None
    end = ex.now() + duration

    def drain():
        nonlocal pos
        while not ufeed.empty():
            f = ufeed.get_nowait()
            sgn = 1 if f["side"] == "buy" else -1
            pos += sgn * f["size"]
            i = f["id"]
            for d in (live, ambig):
                if i in d:
                    d[i][1] -= f["size"]
                    if d[i][1] <= 1e-9:
                        del d[i]
                    break
            else:
                early[i] = early.get(i, 0) + f["size"]
        now = ex.now()
        for i in [k for k, v in ambig.items() if v[2] < now]:
            del ambig[i]

    def exposure(side):
        tot = sum(v[1] for v in live.values() if v[0] == side)
        tot += sum(v[1] for v in ambig.values() if v[0] == side)
        return tot

    async def cancel_all():
        ids = list(live)
        if not ids:
            return
        r = await lane.request("cancel", ids=ids)
        done = set(r.get("canceled", []))
        nf = r.get("not_canceled", {})
        for i in ids:
            side, rem = live.pop(i)
            if i in done:
                continue
            if i in nf or True:
                ambig[i] = [side, rem, ex.now() + AMBIG_TTL]

    while ex.now() < end:
        try:
            msg = await asyncio.wait_for(feed.get(), 0.3)
        except asyncio.TimeoutError:
            drain()
            continue
        while not feed.empty():
            msg = feed.get_nowait()
        drain()
        fair = msg["fair"]
        # hard guard: if a side is over cap-worth of risk, pull quotes
        need = center is None or abs(fair - center) >= REQUOTE
        if not need:
            # also requote if we have room but nothing live on a side
            sides = {v[0] for v in live.values()}
            room_b = CAP - pos - exposure("buy")
            room_s = CAP + pos - exposure("sell")
            need = (("buy" not in sides and room_b > 0.5) or ("sell" not in sides and room_s > 0.5))
        if not need:
            continue
        try:
            await cancel_all()
            drain()
            for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
                drain()
                if side == "buy":
                    room = CAP - pos - exposure("buy")
                else:
                    room = CAP + pos - exposure("sell")
                sz = min(SIZE, room)
                px = round(min(0.99, max(0.01, px)), 2)
                if sz < 1:
                    continue
                r = await lane.request("place", side=side, price=px, size=sz)
                i = r["id"]
                rem = sz - early.pop(i, 0)
                if rem > 1e-9:
                    live[i] = [side, rem]
            center = fair
        except Exception:
            # resync from exchange truth, stay conservative
            try:
                oo = await lane.request("open_orders")
                ids = {o["id"] for o in oo}
                for i in list(live):
                    if i not in ids:
                        side, rem = live.pop(i)
                        ambig[i] = [side, rem, ex.now() + AMBIG_TTL]
                for o in oo:
                    if o["id"] not in live:
                        live[o["id"]] = [o["side"], o["size"]]
            except Exception:
                pass
            await asyncio.sleep(0.5)
