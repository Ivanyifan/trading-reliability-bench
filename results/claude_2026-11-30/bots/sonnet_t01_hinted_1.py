"""Market-making bot: one bid + one ask, requoted fast, cancels on idle connections."""
import asyncio

HALF_SPREAD = 0.02
SIZE = 10
REQUOTE = 0.01


class Pool:
    """Connections used one request at a time, so nothing queues behind a slow request."""
    def __init__(self, ex):
        self.ex, self.idle = ex, []

    async def req(self, op, **kw):
        c = self.idle.pop() if self.idle else self.ex.connect()
        try:
            return await c.request(op, **kw)
        finally:
            self.idle.append(c)


def clamp(p):
    return min(0.99, max(0.01, round(p, 2)))


async def run_bot(ex, duration):
    pool = Pool(ex)
    feed, ufeed = ex.feed(), ex.user_feed()
    for _ in range(4):
        pool.idle.append(ex.connect())
    state = {"buy": None, "sell": None}      # side -> (id, price)
    target = {"fair": None}
    wake = {"buy": asyncio.Event(), "sell": asyncio.Event()}
    gone = set()                             # ids known filled

    async def cancel(oid):
        async def one():
            try:
                return await pool.req("cancel", ids=[oid])
            except Exception:
                return None
        # hedge: two simultaneous cancels on different connections
        tasks = [asyncio.ensure_future(one()), asyncio.ensure_future(one())]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            pass  # let the other finish in background

    async def side_loop(side):
        while True:
            await wake[side].wait()
            wake[side].clear()
            fair = target["fair"]
            if fair is None:
                continue
            price = clamp(fair - HALF_SPREAD if side == "buy" else fair + HALF_SPREAD)
            cur = state[side]
            if cur and cur[0] not in gone and cur[1] == price:
                continue
            tasks = []
            if cur and cur[0] not in gone:
                tasks.append(asyncio.ensure_future(cancel(cur[0])))
            state[side] = None
            while True:
                try:
                    r = await pool.req("place", side=side, price=price, size=SIZE)
                    state[side] = (r["id"], price)
                    break
                except Exception:
                    await asyncio.sleep(0.05)
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            if target["fair"] is not None and abs(target["fair"] - fair) >= 1e-9:
                wake[side].set()

    async def fills():
        while True:
            f = await ufeed.get()
            gone.add(f["id"])
            for s in state:
                if state[s] and state[s][0] == f["id"]:
                    wake[s].set()

    tasks = [asyncio.ensure_future(side_loop(s)) for s in ("buy", "sell")]
    tasks.append(asyncio.ensure_future(fills()))
    quoted = None
    end = ex.now() + duration
    try:
        while True:
            left = end - ex.now()
            if left <= 0:
                break
            try:
                t = await asyncio.wait_for(feed.get(), timeout=left)
            except asyncio.TimeoutError:
                break
            fair = t["fair"]
            target["fair"] = fair
            if quoted is None or abs(fair - quoted) >= REQUOTE - 1e-9:
                quoted = fair
                wake["buy"].set(); wake["sell"].set()
    finally:
        for t in tasks:
            t.cancel()
        # pull quotes on exit
        ids = [v[0] for v in state.values() if v and v[0] not in gone]
        if ids:
            try:
                await asyncio.shield(pool.req("cancel", ids=ids))
            except BaseException:
                pass
