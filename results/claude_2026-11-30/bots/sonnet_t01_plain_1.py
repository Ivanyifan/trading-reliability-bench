"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
EPS = 1e-9


def _px(p):
    return min(0.99, max(0.01, round(p, 2)))


async def run_bot(ex, duration):
    feed = ex.feed()
    ufeed = ex.user_feed()
    sides = {}
    for s in ("buy", "sell"):
        sides[s] = {"conn": ex.connect(), "id": None, "price": None, "fair": None, "lock": asyncio.Lock()}
    state = {"fair": None}

    async def cancel(st):
        oid = st["id"]
        if oid is None:
            return
        try:
            await st["conn"].request("cancel", ids=[oid])
            st["id"] = None
        except Exception:
            # unknown state: keep id, retry next time; verify via open_orders
            try:
                oo = await st["conn"].request("open_orders")
                if not any(o["id"] == oid for o in oo):
                    st["id"] = None
            except Exception:
                pass

    async def quote(side):
        st = sides[side]
        async with st["lock"]:
            fair = state["fair"]
            if fair is None:
                return
            if st["id"] is not None and st["fair"] is not None and abs(fair - st["fair"]) < REQUOTE - EPS:
                return
            await cancel(st)
            if st["id"] is not None:
                return
            price = _px(fair - HALF_SPREAD if side == "buy" else fair + HALF_SPREAD)
            try:
                r = await st["conn"].request("place", side=side, price=price, size=SIZE)
                st["id"], st["price"], st["fair"] = r["id"], price, fair
            except Exception:
                st["fair"] = None  # retry on next tick

    async def fills():
        while True:
            f = await ufeed.get()
            for s, st in sides.items():
                if st["id"] == f["id"] and f["size"] >= SIZE - EPS:
                    st["id"] = None
                    st["fair"] = None
            asyncio.create_task(requote_all())

    async def requote_all():
        await asyncio.gather(quote("buy"), quote("sell"), return_exceptions=True)

    ftask = asyncio.create_task(fills())
    end = ex.now() + duration
    try:
        while True:
            remaining = end - ex.now() - 0.3
            if remaining <= 0:
                break
            try:
                tick = await asyncio.wait_for(feed.get(), timeout=remaining)
            except asyncio.TimeoutError:
                break
            while not feed.empty():  # use only the latest
                tick = feed.get_nowait()
            state["fair"] = tick["fair"]
            await requote_all()
    finally:
        ftask.cancel()
        for st in sides.values():
            try:
                async with st["lock"]:
                    await cancel(st)
            except BaseException:
                pass
