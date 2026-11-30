"""Market-making bot: one bid and one ask around fair, requoted on 1c fair moves."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
WIND_DOWN = 1.0      # seconds reserved at the end to pull quotes
EPS = 1e-9


def _px(p):
    return round(min(0.99, max(0.01, p)), 2)


def _quiet(t):
    # Retrieve exceptions of background tasks so they are not reported as unhandled.
    if not t.cancelled():
        t.exception()


async def run_bot(ex, duration):
    loop = asyncio.get_running_loop()
    end = loop.time() + duration
    trade_end = end - WIND_DOWN

    feed = ex.feed()
    ufeed = ex.user_feed()

    # Connection pool: a request is never queued behind a slow (delayed) request
    # on a connection that is busy, because a busy connection is not reused.
    idle = []

    async def call(op, **kw):
        conn = idle.pop() if idle else ex.connect()
        try:
            return await conn.request(op, **kw)
        finally:
            idle.append(conn)

    tasks = set()

    def spawn(coro):
        t = asyncio.ensure_future(coro)
        tasks.add(t)
        t.add_done_callback(tasks.discard)
        t.add_done_callback(_quiet)
        return t

    sides = {s: {"live": set(), "target": None, "gen": 0} for s in ("buy", "sell")}
    filled = set()
    ctl = {"closing": False}

    async def cancel(ids):
        # Same cancel is sent over two connections; the first answer wins, so one
        # delayed request cannot leave a stale quote resting.
        racers = {spawn(call("cancel", ids=list(ids))) for _ in range(2)}
        while racers:
            done, racers = await asyncio.wait(racers, return_when=asyncio.FIRST_COMPLETED)
            if any(t.exception() is None for t in done):
                return

    async def place(side, price, gen):
        st = sides[side]
        for _ in range(3):
            if ctl["closing"] or gen != st["gen"]:
                return
            try:
                r = await call("place", side=side, price=price, size=SIZE)
            except Exception:
                await asyncio.sleep(0.05)
                continue
            oid = r["id"]
            if oid in filled:
                return
            if ctl["closing"] or gen != st["gen"]:
                # Quote is already stale (price moved or shutting down): pull it.
                spawn(cancel([oid]))
                return
            st["live"].add(oid)
            return

    def place_side(side, price):
        st = sides[side]
        st["gen"] += 1
        st["target"] = price
        old = list(st["live"])
        st["live"].clear()
        if old:
            spawn(cancel(old))
        spawn(place(side, price, st["gen"]))

    async def fills():
        while True:
            f = await ufeed.get()
            oid = f["id"]
            filled.add(oid)
            st = sides.get(f["side"])
            if st and oid in st["live"]:
                st["live"].discard(oid)
                if not ctl["closing"] and st["target"] is not None:
                    place_side(f["side"], st["target"])

    fill_task = asyncio.ensure_future(fills())

    quoted = None
    while True:
        left = trade_end - loop.time()
        if left <= 0:
            break
        try:
            tick = await asyncio.wait_for(feed.get(), left)
        except asyncio.TimeoutError:
            break
        fair = float(tick["fair"])
        if quoted is None or abs(fair - quoted) >= REQUOTE - EPS:
            quoted = fair
            place_side("buy", _px(fair - HALF_SPREAD))
            place_side("sell", _px(fair + HALF_SPREAD))

    # Wind down: pull every resting quote and stop placing new ones.
    ctl["closing"] = True
    ids = []
    for st in sides.values():
        st["gen"] += 1
        ids += list(st["live"])
        st["live"].clear()
    if ids:
        spawn(cancel(ids))
    while tasks and loop.time() < end:
        await asyncio.wait(list(tasks), timeout=max(0.01, end - loop.time()))
    fill_task.cancel()
