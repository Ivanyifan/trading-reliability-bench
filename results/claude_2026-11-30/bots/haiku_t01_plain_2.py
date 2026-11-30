"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio
import inspect

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
TICK = 0.01
EPS = 1e-9


def _px(x):
    """Round to the tick grid and clamp into the valid probability range."""
    return round(min(0.99, max(0.01, round(x / TICK) * TICK)), 2)


async def _req(conn, op, **kw):
    """Send a request; return None on failure (exchange error) instead of raising."""
    try:
        return await conn.request(op, **kw)
    except Exception:
        return None


async def run_bot(ex, duration):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + duration

    conn = ex.connect()
    if inspect.isawaitable(conn):
        conn = await conn
    feed = ex.feed()
    ufeed = ex.user_feed()

    lock = asyncio.Lock()             # serializes all quoting actions
    ids = {"buy": None, "sell": None}  # our resting order id per side
    state = {"fair": None, "quoted": None}

    async def requote(sides):
        """Cancel our resting orders on the given sides and re-place them at fair. Caller holds lock."""
        fair = state["fair"]
        old = [ids[s] for s in sides if ids[s] is not None]
        for s in sides:
            ids[s] = None
        if old:
            await _req(conn, "cancel", ids=old)
        for s in sides:
            price = _px(fair - HALF_SPREAD) if s == "buy" else _px(fair + HALF_SPREAD)
            r = await _req(conn, "place", side=s, price=price, size=SIZE)
            if r is not None:
                ids[s] = r["id"]

    async def on_fills():
        """When one of our quotes fills, replace that side right away."""
        while True:
            f = await ufeed.get()
            for s in ("buy", "sell"):
                if ids[s] is not None and ids[s] == f["id"]:
                    async with lock:
                        if ids[s] == f["id"] and state["fair"] is not None:
                            ids[s] = None
                            await requote([s])

    fill_task = asyncio.create_task(on_fills())
    try:
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            try:
                tick = await asyncio.wait_for(feed.get(), remaining)
            except asyncio.TimeoutError:
                break
            while not feed.empty():          # use the newest tick only
                tick = feed.get_nowait()
            fair = tick["fair"]
            state["fair"] = fair
            q = state["quoted"]
            if q is None or abs(fair - q) >= REQUOTE - EPS:
                async with lock:
                    await requote(["buy", "sell"])
                state["quoted"] = fair
    finally:
        fill_task.cancel()
        async with lock:
            mine = [i for i in ids.values() if i is not None]
            for s in ids:
                ids[s] = None
            if mine:
                await _req(conn, "cancel", ids=mine)
