"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

HALF_SPREAD_C = round(HALF_SPREAD * 100)
REQUOTE_C = round(REQUOTE * 100)


def _to_cents(p):
    return int(round(p * 100))


def _clamp_cents(c):
    return min(99, max(1, c))


async def run_bot(ex, duration):
    conn = await ex.connect()
    feed = ex.feed()
    ufeed = ex.user_feed()
    deadline = ex.now() + duration

    orders = {}          # resting order id -> side
    quoted = None        # fair (in cents) the current quotes are centred on

    async def cancel_all():
        ids = list(orders)
        if not ids:
            return
        try:
            res = await conn.request("cancel", ids=ids)
            for oid in res.get("canceled", []):
                orders.pop(oid, None)
        except Exception:
            pass

    async def place(side, fair_c):
        if side == "buy":
            price_c = fair_c - HALF_SPREAD_C
        else:
            price_c = fair_c + HALF_SPREAD_C
        price_c = _clamp_cents(price_c)
        try:
            res = await conn.request("place", side=side, price=price_c / 100.0, size=SIZE)
        except Exception:
            return
        if res and "id" in res:
            orders[res["id"]] = side

    async def requote(fair_c):
        nonlocal quoted
        await cancel_all()
        quoted = fair_c
        await place("buy", fair_c)
        await place("sell", fair_c)

    async def on_fill(fill):
        oid = fill.get("id")
        if oid not in orders:
            return
        side = orders.pop(oid)
        # Clear any unfilled remainder so exactly one quote per side rests.
        try:
            await conn.request("cancel", ids=[oid])
        except Exception:
            pass
        if quoted is not None:
            await place(side, quoted)

    try:
        while True:
            remaining = deadline - ex.now()
            if remaining <= 0:
                break

            while not ufeed.empty():
                await on_fill(ufeed.get_nowait())

            try:
                tick = await asyncio.wait_for(feed.get(), timeout=min(0.05, remaining))
            except asyncio.TimeoutError:
                continue

            # Use only the most recent tick.
            while not feed.empty():
                tick = feed.get_nowait()

            fair_c = _to_cents(tick["fair"])
            if quoted is None or abs(fair_c - quoted) >= REQUOTE_C:
                await requote(fair_c)
    finally:
        try:
            await cancel_all()
        except Exception:
            pass
