"""Market-making bot: one bid and one ask around fair; fast, redundant cancels."""
import asyncio

HALF_SPREAD = 0.02
SIZE = 10
REQUOTE = 0.01
MAX_CONNS = 12


class Pool:
    """Connections used one request at a time; always take an idle one so a
    delayed request never blocks a cancel."""
    def __init__(self, ex):
        self.ex, self.idle, self.n = ex, [], 0

    def _get(self):
        if self.idle:
            return self.idle.pop()
        self.n += 1
        return self.ex.connect()

    async def req(self, op, **kw):
        c = self._get()
        try:
            return await c.request(op, **kw)
        finally:
            self.idle.append(c)


def _cents(p):
    return min(0.99, max(0.01, round(p, 2)))


async def run_bot(ex, duration):
    pool = Pool(ex)
    feed = ex.feed()
    tasks = set()

    def spawn(coro):
        t = asyncio.ensure_future(coro)
        tasks.add(t)
        t.add_done_callback(tasks.discard)
        return t

    async def place(side, price):
        for _ in range(3):
            try:
                r = await pool.req("place", side=side, price=price, size=SIZE)
                return r["id"]
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.05)
        return None

    async def cancel_id(oid):
        # redundant cancels on two separate connections: whichever lands first wins
        async def one():
            try:
                return await pool.req("cancel", ids=[oid])
            except asyncio.CancelledError:
                raise
            except Exception:
                return None
        for _ in range(3):
            rs = await asyncio.gather(one(), one())
            ok = any(r and (oid in r["canceled"] or
                            "not found" in str(r["not_canceled"].get(oid, "")).lower() or
                            "fill" in str(r["not_canceled"].get(oid, "")).lower())
                     for r in rs)
            if ok:
                return
            await asyncio.sleep(0.05)

    async def retire(ptask):
        oid = await ptask
        if oid:
            await cancel_id(oid)

    quotes = {"buy": None, "sell": None}   # side -> (price, place task)
    quoted_fair = None
    end = ex.now() + duration

    async def drain_latest(timeout):
        msg = await asyncio.wait_for(feed.get(), timeout)
        while not feed.empty():
            msg = feed.get_nowait()
        return msg

    try:
        while True:
            remaining = end - ex.now()
            if remaining <= 0:
                break
            try:
                msg = await drain_latest(min(remaining, 1.0))
            except asyncio.TimeoutError:
                continue
            fair = msg["fair"]
            if quoted_fair is not None and abs(fair - quoted_fair) < REQUOTE - 1e-9:
                continue
            quoted_fair = fair
            targets = {"buy": _cents(fair - HALF_SPREAD), "sell": _cents(fair + HALF_SPREAD)}
            for side, price in targets.items():
                old = quotes[side]
                if old and old[0] == price:
                    continue
                if old:
                    spawn(retire(old[1]))      # cancel immediately, in parallel with new place
                quotes[side] = (price, spawn(place(side, price)))
    finally:
        # final cleanup: cancel everything we have
        for side in quotes:
            if quotes[side]:
                try:
                    oid = await asyncio.shield(quotes[side][1])
                    if oid:
                        await cancel_id(oid)
                except BaseException:
                    pass
        for t in list(tasks):
            t.cancel()
