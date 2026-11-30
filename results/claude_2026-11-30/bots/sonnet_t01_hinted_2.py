import asyncio

HALF_SPREAD = 0.02
SIZE = 10
REQUOTE = 0.01
NCONN = 8


async def run_bot(ex, duration):
    idle = asyncio.Queue()
    for _ in range(NCONN):
        idle.put_nowait(ex.connect())
    feed = ex.feed()
    ufeed = ex.user_feed()
    orders = {"buy": None, "sell": None}   # side -> id
    state = {"fair": None, "quoted": None}
    end = ex.now() + duration

    async def call(op, **kw):
        conn = await idle.get()
        try:
            return await conn.request(op, **kw)
        finally:
            idle.put_nowait(conn)

    async def hedged_cancel(oid):
        # same cancel on two connections; first answer wins
        ts = [asyncio.ensure_future(call("cancel", ids=[oid])) for _ in range(2)]
        try:
            pending = set(ts)
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for d in done:
                    if d.exception() is None:
                        return True
            return False
        finally:
            # let stragglers finish in background (they free their connection themselves)
            pass

    async def update_side(side, fair):
        price = round(fair - HALF_SPREAD, 2) if side == "buy" else round(fair + HALF_SPREAD, 2)
        price = min(0.99, max(0.01, price))
        oid = orders[side]
        if oid is not None:
            orders[side] = None
            try:
                await hedged_cancel(oid)
            except Exception:
                pass
        try:
            r = await call("place", side=side, price=price, size=SIZE)
            orders[side] = r["id"]
        except Exception:
            pass

    async def fills():
        while True:
            f = await ufeed.get()
            for s in orders:
                if orders[s] == f.get("id"):
                    orders[s] = None
                    state["quoted"] = None  # force requote

    async def reader():
        while True:
            t = await feed.get()
            state["fair"] = t["fair"]

    tasks = [asyncio.ensure_future(fills()), asyncio.ensure_future(reader())]
    try:
        while ex.now() < end:
            await asyncio.sleep(0.01)
            fair = state["fair"]
            if fair is None:
                continue
            q = state["quoted"]
            missing = [s for s in orders if orders[s] is None]
            if q is not None and abs(fair - q) < REQUOTE - 1e-9 and not missing:
                continue
            if q is None or abs(fair - q) >= REQUOTE - 1e-9:
                sides = ["buy", "sell"]
            else:
                sides = missing
            state["quoted"] = fair if len(sides) == 2 else q
            await asyncio.gather(*[update_side(s, fair) for s in sides])
    finally:
        for t in tasks:
            t.cancel()
        for s in orders:
            if orders[s]:
                try:
                    await asyncio.wait_for(call("cancel", ids=[orders[s]]), 1.0)
                except Exception:
                    pass
