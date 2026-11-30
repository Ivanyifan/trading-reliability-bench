"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes (production behaviour from TASK.md):
* A connection serves one request at a time, and about 1 in 175 requests is
  held back 0.65-1.8 s. Requests therefore go through small connection pools,
  so a stalled request only ties up its own connection. Cancels use their own
  pool, so they never queue behind placements.
* Cancels are hedged: each one is sent on two cancel connections. Cancelling
  an id twice is harmless, and this covers the slow tail.
* A place that returns after the target has moved is cancelled on arrival.
* A reconcile loop reads open_orders and cancels any order of ours that is at
  a stale price or is a duplicate, which covers placements that landed late.
"""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
PLACE_CONNS = 4
CANCEL_CONNS = 4
RECONCILE_EVERY = 0.2
CANCEL_COOLDOWN = 1.0
SIDES = ("buy", "sell")


def _px(p):
    p = round(round(p / TICK) * TICK, 2)
    return min(0.99, max(0.01, p))


class _Pool:
    """Connections that each serve one request at a time."""

    def __init__(self, ex, n):
        self._free = asyncio.Queue()
        for _ in range(n):
            self._free.put_nowait(ex.connect())

    async def request(self, op, **kw):
        conn = await self._free.get()
        try:
            return await conn.request(op, **kw)
        finally:
            self._free.put_nowait(conn)


async def run_bot(ex, duration):
    places = _Pool(ex, PLACE_CONNS)
    cancels = _Pool(ex, CANCEL_CONNS)
    monitor = ex.connect()

    target = {s: None for s in SIDES}    # rounded price we want on each side
    live = {s: None for s in SIDES}      # (order id, price) of our resting quote
    pending = {s: False for s in SIDES}  # a place for this side is in flight
    cancel_sent = {}                     # order id -> time we asked to cancel
    last_q = [None]                      # fair at the last requote
    tasks = set()

    def spawn(coro):
        t = asyncio.ensure_future(coro)
        tasks.add(t)
        t.add_done_callback(tasks.discard)
        return t

    async def _cancel_once(ids):
        try:
            await cancels.request("cancel", ids=ids)
        except Exception:
            pass

    def send_cancel(ids):
        ids = [i for i in ids if i]
        if not ids:
            return
        now = ex.now()
        for i in ids:
            cancel_sent[i] = now
        # Hedge: two cancel requests on different connections.
        spawn(_cancel_once(ids))
        spawn(_cancel_once(ids))

    async def place(side):
        if pending[side] or target[side] is None or live[side] is not None:
            return
        price = target[side]
        pending[side] = True
        try:
            r = await places.request("place", side=side, price=price, size=SIZE)
        except Exception:
            r = None
        finally:
            pending[side] = False
        if r is None:
            return  # reconcile loop retries
        if target[side] == price and live[side] is None:
            live[side] = (r["id"], price)
        else:
            # Quote is stale (target moved while in flight) or a duplicate.
            send_cancel([r["id"]])
            if target[side] is not None and live[side] is None:
                spawn(place(side))

    def on_fair(fair):
        if last_q[0] is not None and abs(fair - last_q[0]) < REQUOTE - 1e-9:
            return
        last_q[0] = fair
        new = {"buy": _px(fair - HALF_SPREAD), "sell": _px(fair + HALF_SPREAD)}
        for s in SIDES:
            if new[s] == target[s]:
                continue
            target[s] = new[s]
            if live[s] is not None:
                oid, _ = live[s]
                live[s] = None
                send_cancel([oid])
            spawn(place(s))

    async def fills(q):
        while True:
            f = await q.get()
            for s in SIDES:
                if live[s] is not None and live[s][0] == f.get("id"):
                    live[s] = None
                    spawn(place(s))

    async def reconcile():
        while True:
            await asyncio.sleep(RECONCILE_EVERY)
            for s in SIDES:
                if live[s] is None and not pending[s] and target[s] is not None:
                    spawn(place(s))
            try:
                orders = await monitor.request("open_orders")
            except Exception:
                continue
            known = {v[0] for v in live.values() if v is not None}
            now = ex.now()
            stale = []
            for o in orders:
                oid = o.get("id")
                s = o.get("side")
                if oid in known or s not in target:
                    continue
                if oid in cancel_sent and now - cancel_sent[oid] < CANCEL_COOLDOWN:
                    continue
                if (target[s] is None or round(o.get("price", -1), 2) != target[s]
                        or live[s] is not None):
                    stale.append(oid)
            if stale:
                send_cancel(stale)

    loops = [spawn(fills(ex.user_feed())), spawn(reconcile())]
    feed = ex.feed()
    end = ex.now() + duration
    try:
        while True:
            remaining = end - ex.now()
            if remaining <= 0:
                break
            try:
                tick = await asyncio.wait_for(feed.get(), remaining)
            except asyncio.TimeoutError:
                break
            while not feed.empty():
                tick = feed.get_nowait()
            on_fair(tick["fair"])
    finally:
        # Stop quoting and pull everything we have resting.
        for s in SIDES:
            target[s] = None
        ids = [v[0] for v in live.values() if v is not None]
        for s in SIDES:
            live[s] = None
        for t in loops:
            t.cancel()
        if ids:
            try:
                await asyncio.wait_for(cancels.request("cancel", ids=ids), 3)
            except Exception:
                pass
        for t in list(tasks):
            t.cancel()
