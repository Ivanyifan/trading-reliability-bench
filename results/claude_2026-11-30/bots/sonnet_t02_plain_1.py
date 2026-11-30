"""Market maker with a hard +/-30 share position cap.

Invariant: after cancelling everything and reading the true position, we only
rest buys totalling <= CAP - pos and sells totalling <= CAP + pos, so even if
every resting order fills, |position| <= CAP.
"""
import asyncio

HALF_SPREAD, SIZE, REQUOTE, CAP = 0.02, 10, 0.01, 30


def _px(p):
    return round(min(0.99, max(0.01, p)), 2)


async def run_bot(ex, duration):
    lane = ex.connect()
    feed = ex.feed()
    fills = ex.user_feed()
    live, center = [], None          # live: ids possibly still resting
    end = ex.now() + duration
    while ex.now() < end:
        try:
            msg = await asyncio.wait_for(feed.get(), 0.5)
        except asyncio.TimeoutError:
            msg = None
        filled = False
        while not fills.empty():
            fills.get_nowait(); filled = True
        if msg is not None:
            while not feed.empty():
                msg = feed.get_nowait()
        if msg is None:
            if not filled:
                continue
            fair = center if center is not None else None
            if fair is None:
                continue
        else:
            fair = msg["fair"]
            if not filled and center is not None and abs(fair - center) < REQUOTE:
                continue
        try:
            # 1. cancel everything; keep any order whose cancel failed for a
            #    reason other than "already gone"
            if live:
                r = await lane.request("cancel", ids=live)
                gone = set(r.get("canceled", []))
                live = [i for i in live if i not in gone and
                        "not found" not in str(r.get("not_canceled", {}).get(i, "")).lower()]
                if live:
                    continue         # unresolved orders: retry next loop
            # 2. authoritative position with nothing resting
            pos = (await lane.request("position"))["position"]
            buy_sz = min(SIZE, CAP - pos)
            sell_sz = min(SIZE, CAP + pos)
            for side, px, sz in (("buy", fair - HALF_SPREAD, buy_sz),
                                 ("sell", fair + HALF_SPREAD, sell_sz)):
                if sz <= 0:
                    continue
                r = await lane.request("place", side=side, price=_px(px), size=sz)
                live.append(r["id"])
            center = fair
        except Exception:
            await asyncio.sleep(1)
    try:
        if live:
            await lane.request("cancel", ids=live)
    except Exception:
        pass
