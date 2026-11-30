"""Reference answer for t01 (generic, written for the benchmark).

* cancels go on their own lanes, never behind a place
* hedged cancel: if no reply in 0.15 s, send the same cancel on a 2nd lane
* one quote per side at a time: never place a side until its old order is
  confirmed gone (canceled, or "not found" = maybe filled -> re-read position)
"""
import asyncio

HALF_SPREAD, SIZE, REQUOTE, HEDGE_AFTER = 0.02, 10, 0.01, 0.15


async def hedged_cancel(lanes, ids):
    t1 = asyncio.create_task(lanes[0].request("cancel", ids=ids))
    done, _ = await asyncio.wait({t1}, timeout=HEDGE_AFTER)
    if done:
        return t1.result()
    t2 = asyncio.create_task(lanes[1].request("cancel", ids=ids))
    done, pending = await asyncio.wait({t1, t2}, return_when=asyncio.FIRST_COMPLETED)
    for p in pending:                      # let the slow one finish quietly
        p.add_done_callback(lambda f: f.exception())
    return done.pop().result()


async def run_bot(ex, duration):
    cancel_lanes = [ex.connect(), ex.connect()]
    place_lanes = {"buy": ex.connect(), "sell": ex.connect()}
    feed = ex.feed()
    live = {"buy": None, "sell": None}
    quoted = {"buy": None, "sell": None}
    fair = None
    busy = {"buy": False, "sell": False}

    async def requote(side):
        busy[side] = True
        try:
            if live[side]:
                await hedged_cancel(cancel_lanes, [live[side]])
                live[side] = None          # canceled or gone (maybe filled)
            px = fair - HALF_SPREAD if side == "buy" else fair + HALF_SPREAD
            r = await place_lanes[side].request("place", side=side, price=px, size=SIZE)
            live[side], quoted[side] = r["id"], fair
        except Exception:
            await asyncio.sleep(1)
        finally:
            busy[side] = False

    async def cancel_all_stale():
        ids = [live[s] for s in live if live[s] and abs(fair - quoted[s]) >= REQUOTE]
        if ids:
            try:
                await hedged_cancel(cancel_lanes, ids)
                for s in live:
                    if live[s] in ids:
                        live[s] = None
            except Exception:
                pass

    end = ex.now() + duration
    while ex.now() < end:
        try:
            msg = await asyncio.wait_for(feed.get(), 0.5)
        except asyncio.TimeoutError:
            continue
        while not feed.empty():
            msg = feed.get_nowait()
        fair = msg["fair"]
        asyncio.create_task(cancel_all_stale())   # pull stale quotes first, fast
        for s in ("buy", "sell"):
            if not busy[s] and (quoted[s] is None or abs(fair - quoted[s]) >= REQUOTE or live[s] is None):
                asyncio.create_task(requote(s))
