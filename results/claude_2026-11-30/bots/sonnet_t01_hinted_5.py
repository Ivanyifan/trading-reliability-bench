"""Market-making bot: one bid, one ask; cancels/places on independent connections."""
import asyncio

HALF_SPREAD = 0.02
SIZE = 10
REQUOTE = 0.01
EPS = 1e-9


class Pool:
    """Every request takes an idle connection (or opens a new one), so nothing queues behind a slow request."""
    def __init__(self, ex):
        self.ex, self.idle = ex, []

    async def req(self, op, **kw):
        c = self.idle.pop() if self.idle else self.ex.connect()
        try:
            return await c.request(op, **kw)
        finally:
            self.idle.append(c)


def px(p):
    return min(0.99, max(0.01, round(p, 2)))


async def run_bot(ex, duration):
    pool = Pool(ex)
    feed = ex.feed()
    state = {"fair": None}
    live = {"buy": set(), "sell": set()}      # ids we believe may be resting
    quoted = {"buy": None, "sell": None}      # price currently resting
    wake = {"buy": asyncio.Event(), "sell": asyncio.Event()}

    def target(side):
        f = state["fair"]
        return px(f - HALF_SPREAD) if side == "buy" else px(f + HALF_SPREAD)

    async def cancel(side, oid):
        for _ in range(5):
            try:
                r = await pool.req("cancel", ids=[oid])
                live[side].discard(oid)   # canceled or already gone
                return
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.05)

    async def place(side, price):
        try:
            r = await pool.req("place", side=side, price=price, size=SIZE)
            return r["id"]
        except asyncio.CancelledError:
            raise
        except Exception:
            return None

    async def worker(side):
        tasks = set()
        while True:
            await wake[side].wait()
            wake[side].clear()
            if state["fair"] is None:
                continue
            tgt = target(side)
            if quoted[side] is not None and quoted[side] == tgt:
                continue
            # cancel stale orders immediately, in parallel with the new place
            for oid in list(live[side]):
                tasks.add(asyncio.ensure_future(cancel(side, oid)))
            quoted[side] = tgt
            oid = await place(side, tgt)
            if oid is None:
                quoted[side] = None
                await asyncio.sleep(0.05)
                wake[side].set()
                continue
            live[side].add(oid)
            if target(side) != tgt:
                wake[side].set()
            tasks = {t for t in tasks if not t.done()}

    workers = [asyncio.ensure_future(worker(s)) for s in ("buy", "sell")]

    async def sweeper():
        # periodically cancel any resting order we are not tracking as current
        while True:
            await asyncio.sleep(1.0)
            try:
                orders = await pool.req("open_orders")
            except Exception:
                continue
            for o in orders:
                s = o["side"]
                if state["fair"] is None:
                    break
                if abs(o["price"] - target(s)) > EPS:
                    asyncio.ensure_future(cancel(s, o["id"]))
                    live[s].add(o["id"])

    sw = asyncio.ensure_future(sweeper())

    async def consume():
        last = None
        while True:
            t = await feed.get()
            state["fair"] = t["fair"]
            if last is None or abs(t["fair"] - last) >= REQUOTE - EPS:
                last = t["fair"]
                for s in wake:
                    wake[s].set()

    cons = asyncio.ensure_future(consume())
    try:
        await asyncio.sleep(duration)
    finally:
        for t in workers + [sw, cons]:
            t.cancel()
