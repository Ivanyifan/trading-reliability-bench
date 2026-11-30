"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
EPS = 1e-9


def _px(x):
    return min(0.99, max(0.01, round(x, 2)))


async def run_bot(ex, duration):
    end = ex.now() + duration - 0.4  # leave time for cleanup
    feed = ex.feed()
    ufeed = ex.user_feed()
    conns = {"buy": ex.connect(), "sell": ex.connect()}
    ctl = ex.connect()
    # per side: {"id", "price"} for the order we believe is resting (or None)
    live = {"buy": None, "sell": None}
    quoted_fair = {"buy": None, "sell": None}
    dirty = {"buy": False, "sell": False}  # needs resync with exchange
    state = {"fair": None}

    async def req(conn, op, **kw):
        # retry transient errors with backoff
        delay = 0.1
        for _ in range(5):
            try:
                return await conn.request(op, **kw)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                st = getattr(e, "status", None)
                if st is not None and st not in (429, 500, 502, 503, 504):
                    raise
                await asyncio.sleep(delay)
                delay = min(delay * 2, 1.0)
        return await conn.request(op, **kw)

    async def drain_fills():
        while True:
            f = await ufeed.get()
            side = f.get("side")
            cur = live.get(side)
            if cur and cur["id"] == f.get("id"):
                # fully filled (size 10 orders fill whole in mock); partial -> resync
                if f.get("size", SIZE) + EPS >= cur.get("size", SIZE):
                    live[side] = None
                    quoted_fair[side] = None
                else:
                    cur["size"] = cur.get("size", SIZE) - f["size"]
                    dirty[side] = True

    async def sync_side(side):
        """Refresh knowledge of our resting orders on this side from exchange."""
        orders = await req(conn_of(side), "open_orders")
        mine = [o for o in orders if o["side"] == side]
        return mine

    def conn_of(side):
        return conns[side]

    async def cancel_ids(side, ids):
        if not ids:
            return
        try:
            await req(conn_of(side), "cancel", ids=list(ids))
        except Exception:
            pass

    async def requote(side, fair):
        target = _px(fair - HALF_SPREAD) if side == "buy" else _px(fair + HALF_SPREAD)
        cur = live[side]
        if cur is not None and not dirty[side]:
            if abs(fair - quoted_fair[side]) < REQUOTE - EPS and abs(cur["price"] - target) < 0.005:
                return
            if cur["price"] == target:
                quoted_fair[side] = fair
                return
        # make sure no stray orders remain on this side
        try:
            mine = await sync_side(side)
        except Exception:
            dirty[side] = True
            return
        ids = [o["id"] for o in mine]
        if len(mine) == 1 and not dirty[side] and mine[0]["price"] == target and False:
            pass
        await cancel_ids(side, ids)
        live[side] = None
        # verify cancels (an order may have filled meanwhile)
        try:
            left = [o for o in await sync_side(side)]
        except Exception:
            dirty[side] = True
            return
        if left:
            dirty[side] = True
            await cancel_ids(side, [o["id"] for o in left])
            return
        try:
            r = await req(conn_of(side), "place", side=side, price=target, size=SIZE)
        except Exception:
            dirty[side] = True
            return
        live[side] = {"id": r["id"], "price": target, "size": SIZE}
        quoted_fair[side] = fair
        dirty[side] = False

    fills_task = asyncio.create_task(drain_fills())
    try:
        while True:
            remaining = end - ex.now()
            if remaining <= 0:
                break
            try:
                tick = await asyncio.wait_for(feed.get(), timeout=min(remaining, 0.5))
                state["fair"] = tick["fair"]
            except asyncio.TimeoutError:
                pass
            # keep only the latest tick
            while not feed.empty():
                state["fair"] = feed.get_nowait()["fair"]
            fair = state["fair"]
            if fair is None:
                continue
            need = []
            for s in ("buy", "sell"):
                if live[s] is None or dirty[s] or abs(fair - quoted_fair[s]) >= REQUOTE - EPS:
                    need.append(s)
            if need and end - ex.now() > 0.2:
                await asyncio.gather(*[requote(s, fair) for s in need], return_exceptions=True)
    finally:
        fills_task.cancel()
        # cleanup: cancel everything resting
        try:
            orders = await asyncio.wait_for(req(ctl, "open_orders"), 2)
            ids = [o["id"] for o in orders]
            if ids:
                await asyncio.wait_for(req(ctl, "cancel", ids=ids), 2)
        except BaseException:
            pass
