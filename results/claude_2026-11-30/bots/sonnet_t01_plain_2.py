"""Market-making bot: one bid, one ask around fair, requoted on >=1c moves."""
import asyncio

HALF_SPREAD = 0.02
SIZE = 10
REQUOTE = 0.01
EPS = 1e-9


def _px(p):
    return min(0.99, max(0.01, round(p, 2)))


async def run_bot(ex, duration):
    feed = ex.feed()
    ufeed = ex.user_feed()
    state = {"fair": None}
    wake = {s: asyncio.Event() for s in ("buy", "sell")}
    cur = {"buy": None, "sell": None}   # (id, price) of our resting order
    cons = {s: ex.connect() for s in ("buy", "sell")}
    admin = ex.connect()

    def target(side):
        f = state["fair"]
        return _px(f - HALF_SPREAD) if side == "buy" else _px(f + HALF_SPREAD)

    async def side_worker(side):
        conn = cons[side]
        quoted_fair = None
        while True:
            await wake[side].wait()
            wake[side].clear()
            f = state["fair"]
            if f is None:
                continue
            o = cur[side]
            if o is not None and quoted_fair is not None and abs(f - quoted_fair) < REQUOTE - EPS:
                continue
            tp = target(side)
            if o is not None and abs(o[1] - tp) < EPS:
                quoted_fair = f
                continue
            try:
                if o is not None:
                    r = await conn.request("cancel", ids=[o[0]])
                    cur[side] = None
                    # not_canceled normally means already filled; either way it's gone
                tp = target(side)  # fair may have moved during the cancel
                f = state["fair"]
                r = await conn.request("place", side=side, price=tp, size=SIZE)
                cur[side] = (r["id"], tp)
                quoted_fair = f
                if abs(state["fair"] - f) >= REQUOTE - EPS:
                    wake[side].set()
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.2)
                wake[side].set()

    async def feed_reader():
        while True:
            t = await feed.get()
            state["fair"] = t["fair"]
            for e in wake.values():
                e.set()

    async def fill_reader():
        while True:
            fl = await ufeed.get()
            s = fl["side"]
            o = cur[s]
            if o is not None and o[0] == fl["id"]:
                cur[s] = None
                wake[s].set()

    # clear any stale orders
    try:
        for o in await admin.request("open_orders"):
            await admin.request("cancel", ids=[o["id"]])
    except Exception:
        pass

    tasks = [asyncio.create_task(c) for c in (
        feed_reader(), fill_reader(), side_worker("buy"), side_worker("sell"))]
    try:
        await asyncio.sleep(duration)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            ids = [o["id"] for o in await admin.request("open_orders")]
            if ids:
                await admin.request("cancel", ids=ids)
        except BaseException:
            pass
