"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
MIN_PX, MAX_PX = 0.01, 0.99


def _clamp(p):
    return round(min(MAX_PX, max(MIN_PX, p)), 2)


async def run_bot(ex, duration):
    conn = ex.connect()
    feed = ex.feed()
    ufeed = ex.user_feed()

    quotes = {"buy": None, "sell": None}   # side -> resting order id
    fair = None      # latest reference price seen
    last_q = None    # fair value the current quotes were centred on

    async def cancel_all():
        ids = [i for i in quotes.values() if i]
        for s in quotes:
            quotes[s] = None
        if ids:
            try:
                await conn.request("cancel", ids=ids)
            except Exception:
                pass

    async def requote():
        nonlocal last_q
        await cancel_all()
        for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
            try:
                r = await conn.request("place", side=side, price=_clamp(px), size=SIZE)
                quotes[side] = r["id"]
            except Exception:
                quotes[side] = None
        last_q = fair

    while ex.now() < duration:
        # Fills on our own quotes: the filled side is gone, so requote both.
        filled = False
        while not ufeed.empty():
            f = ufeed.get_nowait()
            for s, oid in quotes.items():
                if oid is not None and oid == f.get("id"):
                    quotes[s] = None
                    filled = True

        # Latest reference price (wait briefly so we don't spin).
        try:
            tick = await asyncio.wait_for(feed.get(), timeout=0.05)
            fair = tick["fair"]
            while not feed.empty():
                fair = feed.get_nowait()["fair"]
        except asyncio.TimeoutError:
            pass

        if fair is None:
            continue

        moved = last_q is None or abs(fair - last_q) >= REQUOTE - 1e-9
        if filled or moved:
            await requote()

    await cancel_all()
