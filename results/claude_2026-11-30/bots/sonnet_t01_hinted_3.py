"""Market-making bot with a connection pool and hedged cancels."""
import asyncio

HALF_SPREAD = 0.02
SIZE = 10
REQUOTE = 0.01


class Pool:
    def __init__(self, ex):
        self.ex, self.free = ex, []

    async def _run(self, op, kw):
        conn = self.free.pop() if self.free else self.ex.connect()
        try:
            return await conn.request(op, **kw)
        finally:
            self.free.append(conn)

    async def req(self, op, **kw):
        return await self._run(op, kw)

    async def hedged(self, op, **kw):
        """Send the same idempotent request on two connections; first success wins."""
        tasks = [asyncio.ensure_future(self._run(op, kw)) for _ in range(2)]
        try:
            pending = set(tasks)
            err = None
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                for d in done:
                    if d.exception() is None:
                        return d.result()
                    err = d.exception()
            raise err
        finally:
            for t in tasks:
                if not t.done():
                    # let the slower one finish in the background (releases its conn)
                    t.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)


def price(x):
    return round(min(0.99, max(0.01, x)), 2)


async def run_bot(ex, duration):
    pool = Pool(ex)
    feed, ufeed = ex.feed(), ex.user_feed()
    st = {"fair": None}
    wake = asyncio.Event()
    quotes = {"buy": None, "sell": None}  # side -> dict(id, fair)
    offs = {"buy": -HALF_SPREAD, "sell": HALF_SPREAD}

    async def feed_loop():
        while True:
            m = await feed.get()
            while not feed.empty():
                m = feed.get_nowait()
            st["fair"] = m["fair"]
            wake.set()

    async def fill_loop():
        while True:
            f = await ufeed.get()
            q = quotes.get(f["side"])
            if q and q["id"] == f["id"] and f["size"] >= SIZE:
                quotes[f["side"]] = None
                wake.set()

    async def side_loop(side):
        while True:
            await wake.wait()
            fair = st["fair"]
            if fair is None:
                wake.clear(); continue
            q = quotes[side]
            if q is not None and abs(fair - q["fair"]) < REQUOTE - 1e-9:
                await asyncio.sleep(0.005)
                if side == "sell":
                    pass
                wake.clear() if all(
                    quotes[s] is not None and abs(st["fair"] - quotes[s]["fair"]) < REQUOTE - 1e-9
                    for s in quotes) else None
                await asyncio.sleep(0.01)
                continue
            if q is not None:
                quotes[side] = None
                try:
                    await pool.hedged("cancel", ids=[q["id"]])
                except Exception:
                    quotes[side] = q
                    await asyncio.sleep(0.05)
                    continue
                fair = st["fair"]
            try:
                r = await pool.req("place", side=side, price=price(fair + offs[side]), size=SIZE)
                quotes[side] = {"id": r["id"], "fair": fair}
            except Exception:
                await asyncio.sleep(0.05)

    tasks = [asyncio.ensure_future(c) for c in
             (feed_loop(), fill_loop(), side_loop("buy"), side_loop("sell"))]
    try:
        await asyncio.sleep(duration)
    finally:
        for t in tasks:
            t.cancel()
        try:
            ids = [q["id"] for q in quotes.values() if q]
            if ids:
                await asyncio.wait_for(pool.hedged("cancel", ids=ids), 2)
        except BaseException:
            pass
