"""Market-making bot. One bid and one ask around fair."""
import asyncio

HALF_SPREAD = 0.02
SIZE = 10
REQUOTE = 0.01


def _px(x):
    return min(0.99, max(0.01, round(x, 2)))


async def run_bot(ex, duration):
    state = {"fair": None}
    sides = {s: {"id": None, "price": None, "qf": None} for s in ("buy", "sell")}
    conns = {s: ex.connect() for s in sides}
    feed, ufeed = ex.feed(), ex.user_feed()
    end = ex.now() + duration

    async def feed_task():
        while True:
            state["fair"] = (await feed.get())["fair"]

    async def fill_task():
        while True:
            f = await ufeed.get()
            for st in sides.values():
                if st["id"] == f["id"]:
                    st["id"] = None  # filled (treat partial as gone; resync below)

    async def side_task(side):
        st, conn = sides[side], conns[side]
        sign = -1 if side == "buy" else 1
        while True:
            fair = state["fair"]
            if fair is not None:
                need = st["id"] is None or abs(fair - st["qf"]) >= REQUOTE - 1e-9
                if need:
                    target = _px(fair + sign * HALF_SPREAD)
                    try:
                        if st["id"] is not None:
                            oid = st["id"]
                            try:
                                await conn.request("cancel", ids=[oid])
                            except Exception:
                                pass
                            if st["id"] == oid:
                                st["id"] = None
                        if st["id"] is None:
                            r = await conn.request("place", side=side, price=target, size=SIZE)
                            st["id"], st["price"], st["qf"] = r["id"], target, fair
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        await asyncio.sleep(0.2)
                    continue
            await asyncio.sleep(0.02)

    tasks = [asyncio.ensure_future(c) for c in
             (feed_task(), fill_task(), side_task("buy"), side_task("sell"))]
    try:
        await asyncio.sleep(max(0, end - ex.now()))
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        ids = [s["id"] for s in sides.values() if s["id"]]
        if ids:
            try:
                await asyncio.shield(ex.connect().request("cancel", ids=ids))
            except BaseException:
                pass
