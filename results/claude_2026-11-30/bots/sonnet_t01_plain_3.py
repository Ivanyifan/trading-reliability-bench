"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02
SIZE = 10
REQUOTE = 0.01


def _px(x):
    return min(0.99, max(0.01, round(x, 2)))


async def run_bot(ex, duration):
    feed, ufeed = ex.feed(), ex.user_feed()
    state = {"fair": None}
    sides = {}  # side -> dict(conn, id, price, wake)
    for s in ("buy", "sell"):
        sides[s] = dict(conn=ex.connect(), id=None, price=None, wake=asyncio.Event())

    def target(s):
        f = state["fair"]
        return _px(f - HALF_SPREAD) if s == "buy" else _px(f + HALF_SPREAD)

    async def worker(s):
        st = sides[s]
        while True:
            await st["wake"].wait()
            st["wake"].clear()
            if state["fair"] is None:
                continue
            tp = target(s)
            if st["id"] is not None and abs(st["price"] - tp) < REQUOTE - 1e-9:
                continue
            try:
                if st["id"] is not None:
                    oid = st["id"]
                    st["id"] = None
                    await st["conn"].request("cancel", ids=[oid])
                tp = target(s)  # fair may have moved during the cancel
                r = await st["conn"].request("place", side=s, price=tp, size=SIZE)
                st["id"], st["price"] = r["id"], tp
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.1)
            st["wake"].set()  # re-check against latest fair

    async def fills():
        while True:
            f = await ufeed.get()
            for st in sides.values():
                if st["id"] == f["id"]:
                    st["id"] = None
                    st["wake"].set()

    async def prices():
        last = None
        while True:
            t = await feed.get()
            state["fair"] = t["fair"]
            if last is None or abs(t["fair"] - last) >= REQUOTE - 1e-9:
                last = t["fair"]
                for st in sides.values():
                    st["wake"].set()
            else:
                # still ensure a missing side is replaced
                for st in sides.values():
                    if st["id"] is None:
                        st["wake"].set()

    tasks = [asyncio.create_task(c) for c in (worker("buy"), worker("sell"), fills(), prices())]
    try:
        await asyncio.sleep(duration)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            c = ex.connect()
            ids = [o["id"] for o in await c.request("open_orders")]
            if ids:
                await c.request("cancel", ids=ids)
        except Exception:
            pass
