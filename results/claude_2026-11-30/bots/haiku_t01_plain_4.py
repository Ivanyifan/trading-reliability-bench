"""Market-making bot. Keep one bid and one ask around fair; requote on moves of 1 cent or more."""
import asyncio
import time

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much


def _tick(p):
    return round(p, 2)


def _clamp(p):
    return min(0.99, max(0.01, _tick(p)))


async def run_bot(ex, duration):
    conn = await ex.connect()
    feed = ex.feed()
    ufeed = ex.user_feed()
    deadline = time.monotonic() + duration

    live = {}          # order id -> side
    quoted_fair = None

    async def cancel_all():
        if not live:
            return
        ids = list(live.keys())
        live.clear()
        try:
            await conn.request("cancel", ids=ids)
        except Exception:
            pass

    async def place(side, price):
        try:
            res = await conn.request("place", side=side, price=price, size=SIZE)
            live[res["id"]] = side
        except Exception:
            pass

    async def quote(fair):
        nonlocal quoted_fair
        await cancel_all()
        bid = _clamp(fair - HALF_SPREAD)
        ask = _clamp(fair + HALF_SPREAD)
        if fair - HALF_SPREAD >= 0.01:
            await place("buy", bid)
        if fair + HALF_SPREAD <= 0.99:
            await place("sell", ask)
        quoted_fair = fair

    pending_f = None
    pending_u = None
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if pending_f is None:
                pending_f = asyncio.ensure_future(feed.get())
            if pending_u is None:
                pending_u = asyncio.ensure_future(ufeed.get())
            done, _ = await asyncio.wait(
                {pending_f, pending_u},
                timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if pending_f in done:
                tick = pending_f.result()
                pending_f = None
                fair = tick.get("fair")
                if fair is not None:
                    fair = _tick(float(fair))
                    if quoted_fair is None or abs(fair - quoted_fair) >= REQUOTE - 1e-9:
                        await quote(fair)
            if pending_u in done:
                fill = pending_u.result()
                pending_u = None
                fid = fill.get("id")
                if fid in live:
                    # A quote was hit: refresh both sides around the last fair.
                    if quoted_fair is not None:
                        await quote(quoted_fair)
                    else:
                        live.pop(fid, None)
    finally:
        for t in (pending_f, pending_u):
            if t is not None:
                t.cancel()
        try:
            await cancel_all()
        except Exception:
            pass
