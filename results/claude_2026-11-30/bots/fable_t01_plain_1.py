"""Market-making bot. Quote one bid and one ask around the reference price.

Behaviour
---------
* One bid and one ask, HALF_SPREAD each side of fair, size SIZE.
* Quotes are re-centred when fair has moved REQUOTE or more from the price
  they were centred on. Old quotes are canceled *before* new ones are placed,
  so there is never more than one live order per side.
* Feed ticks are conflated: only the newest fair matters, a backlog is never
  replayed order by order.
* A filled side is quoted again; partial fills leave the remainder resting
  until the next requote.
* Failures: rate limits and server errors back off and retry; a request whose
  outcome is unknown (timeout, 5xx) triggers a reconcile against
  `open_orders()` before anything new is placed, so no duplicates build up.
* Safety: quotes are pulled if the reference feed goes quiet, and everything
  is canceled (and verified canceled) before `run_bot` returns.
"""
import asyncio
import inspect
import logging
import math

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_TICKS, MAX_TICKS = 1, 99      # valid prices 0.01 .. 0.99
STALE_AFTER = 2.0                 # s without a fresh fair -> pull quotes
REQUEST_TIMEOUT = 3.0             # s before a request is treated as lost
RECONCILE_EVERY = 5.0             # s between routine open_orders() checks
SHUTDOWN_MARGIN = 0.5             # s before the end at which quoting stops
SHUTDOWN_GRACE = 5.0              # max s past the end spent cleaning up
BACKOFF_MIN, BACKOFF_MAX = 0.1, 2.0
REJECT_PAUSE = 1.0                # s to leave a side alone after a hard reject
EPS = 1e-9

SIDES = ("buy", "sell")
DEAD_STATUSES = {"rejected", "canceled", "cancelled", "expired", "failed",
                 "filled", "matched"}
GONE_WORDS = ("not found", "unknown", "filled", "matched", "cancel", "gone",
              "closed", "done", "expired")

log = logging.getLogger("mmbot")


def _ticks(price):
    return int(round(price / TICK))


class _Order:
    __slots__ = ("id", "ticks", "remaining", "placed_at")

    def __init__(self, oid, ticks, remaining, placed_at):
        self.id, self.ticks, self.remaining, self.placed_at = oid, ticks, remaining, placed_at


class _Bot:
    def __init__(self, ex, duration):
        self.ex = ex
        self.start = ex.now()
        self.deadline = self.start + duration
        self.stop_at = self.deadline - min(SHUTDOWN_MARGIN, duration * 0.1)
        self.conns = {}
        self.wake = asyncio.Event()
        self.fair = None            # newest reference price
        self.fair_t = -math.inf     # when it was valid
        self.last_tick_t = -math.inf
        self.anchor = None          # fair the current quotes are centred on
        self.orders = {}            # side -> _Order (our one order per side)
        self.strays = set()         # live order ids we must get rid of
        self.early_fills = {}       # id -> (size, time), fills seen before the place reply
        self.need_reconcile = True  # start by checking for leftovers
        self.last_reconcile = -math.inf
        self.backoff = 0.0
        self.not_before = -math.inf
        self.side_pause = {}        # side -> time before which we do not place
        self.stopping = False
        self.verified_clean = False

    # ---------------------------------------------------------------- feeds
    async def _pump_fair(self, q):
        while True:
            tick = await q.get()
            try:
                fair = float(tick["fair"])
            except (KeyError, TypeError, ValueError):
                continue
            if not (0.0 < fair < 1.0):          # also rejects NaN
                continue
            now = self.ex.now()
            t = tick.get("t") if isinstance(tick, dict) else None
            if not isinstance(t, (int, float)) or t != t or t > now + 0.5:
                t = now
            if t < self.last_tick_t:            # out-of-order tick: ignore
                continue
            self.last_tick_t = t
            self.fair, self.fair_t = fair, t
            self.wake.set()

    async def _pump_fills(self, q):
        while True:
            f = await q.get()
            try:
                oid, size = f["id"], float(f["size"])
            except (KeyError, TypeError, ValueError):
                continue
            for side, o in list(self.orders.items()):
                if o.id == oid:
                    o.remaining -= size
                    if o.remaining <= EPS:
                        del self.orders[side]
                    break
            else:
                if oid in self.strays:
                    pass                         # still try to cancel any remainder
                else:
                    prev = self.early_fills.get(oid, (0.0, 0.0))[0]
                    self.early_fills[oid] = (prev + size, self.ex.now())
            self.wake.set()

    # ------------------------------------------------------------- requests
    async def _request(self, key, op, **kw):
        conn = self.conns.get(key)
        if conn is None:
            conn = self.ex.connect()
            if inspect.isawaitable(conn):
                conn = await conn
            self.conns[key] = conn
        try:
            r = await asyncio.wait_for(conn.request(op, **kw),
                                       1.0 if self.stopping else REQUEST_TIMEOUT)
        except asyncio.TimeoutError:
            self.conns.pop(key, None)            # do not queue behind a stuck request
            raise
        except Exception as e:
            if getattr(e, "status", None) is None:
                self.conns.pop(key, None)        # transport problem: reconnect
            raise
        self.backoff = 0.0
        return r

    def _failed(self, e, what):
        """Classify a failed request. Returns True if it definitely had no effect."""
        status = getattr(e, "status", None)
        now = self.ex.now()
        if status == 429:
            self.backoff = min(BACKOFF_MAX, max(BACKOFF_MIN, self.backoff * 2))
            wait = self.backoff
            ra = getattr(e, "retry_after", None)
            if isinstance(ra, (int, float)) and ra > 0:
                wait = min(max(wait, ra), 10.0)
            self.not_before = now + wait
            log.warning("%s rate limited, backing off %.2fs", what, wait)
            return True
        if isinstance(status, int) and 400 <= status < 500:
            log.warning("%s rejected: %s", what, e)
            return True
        # 5xx, timeout, dropped connection: we do not know what happened
        self.backoff = min(BACKOFF_MAX, max(BACKOFF_MIN, self.backoff * 2))
        self.not_before = now + self.backoff
        self.need_reconcile = True
        log.warning("%s outcome unknown (%r), will reconcile", what, e)
        return False

    # -------------------------------------------------------------- actions
    def _targets(self):
        """side -> price in ticks that we want resting right now."""
        now = self.ex.now()
        if self.stopping or self.fair is None or now - self.fair_t > STALE_AFTER:
            self.anchor = None
            return {}
        if self.anchor is None or abs(self.fair - self.anchor) >= REQUOTE - EPS:
            self.anchor = self.fair
        out = {}
        bid, ask = _ticks(self.anchor - HALF_SPREAD), _ticks(self.anchor + HALF_SPREAD)
        if MIN_TICKS <= bid <= MAX_TICKS:
            out["buy"] = bid
        if MIN_TICKS <= ask <= MAX_TICKS:       # out of range: leave that side unquoted
            out["sell"] = ask
        return out

    async def _cancel(self, ids):
        try:
            r = await self._request("a", "cancel", ids=list(ids))
        except Exception as e:
            self._failed(e, "cancel")
            return
        r = r if isinstance(r, dict) else {}
        gone = set(r.get("canceled") or [])
        not_canceled = r.get("not_canceled") or {}
        if not isinstance(not_canceled, dict):
            not_canceled = {i: "" for i in not_canceled}
        for oid, reason in not_canceled.items():
            if any(w in str(reason).lower() for w in GONE_WORDS):
                gone.add(oid)                    # already filled / already gone
            else:
                log.warning("cancel of %s refused: %s", oid, reason)
                self.need_reconcile = True
        if set(ids) - gone - set(not_canceled):
            self.need_reconcile = True           # exchange did not account for every id
        if set(ids) - gone:
            # something is still live; do not spin on it
            self.backoff = min(BACKOFF_MAX, max(BACKOFF_MIN, self.backoff * 2))
            self.not_before = self.ex.now() + self.backoff
        self.strays -= gone
        for side, o in list(self.orders.items()):
            if o.id in gone:
                del self.orders[side]

    async def _place(self, side, ticks):
        price = round(ticks * TICK, 2)
        try:
            r = await self._request("a" if side == "buy" else "b", "place",
                                    side=side, price=price, size=SIZE)
        except Exception as e:
            if self._failed(e, "place %s" % side) and getattr(e, "status", None) != 429:
                self.side_pause[side] = self.ex.now() + REJECT_PAUSE
            return
        oid = r.get("id") if isinstance(r, dict) else None
        status = str(r.get("status", "live")).lower() if isinstance(r, dict) else ""
        if oid is None:
            self.need_reconcile = True
            return
        if status in DEAD_STATUSES:
            if status not in ("filled", "matched"):
                log.warning("place %s @ %.2f came back %s", side, price, status)
                self.side_pause[side] = self.ex.now() + REJECT_PAUSE
            self.early_fills.pop(oid, None)
            return
        remaining = SIZE - self.early_fills.pop(oid, (0.0, 0.0))[0]
        if remaining > EPS:
            self.orders[side] = _Order(oid, ticks, remaining, self.ex.now())

    async def _reconcile(self):
        """Make our view match the exchange; anything unexpected gets canceled."""
        try:
            live = await self._request("a", "open_orders")
        except Exception as e:
            self._failed(e, "open_orders")
            self.need_reconcile = True
            return
        now = self.ex.now()
        by_id = {}
        for o in live or []:
            if isinstance(o, dict) and o.get("id") is not None:
                by_id[o["id"]] = o
        for side, o in list(self.orders.items()):
            # brief grace so a just-placed order that is not listed yet is not re-placed
            if o.id not in by_id and now - o.placed_at > 1.0:
                del self.orders[side]
        ours = {o.id for o in self.orders.values()}
        self.strays = set()
        for oid, o in by_id.items():
            if oid in ours:
                continue
            side = o.get("side")
            try:
                ticks = _ticks(float(o.get("price")))
                size = float(o.get("size", SIZE))
            except (TypeError, ValueError):
                side = None
            if side in SIDES and side not in self.orders:
                # e.g. a place that timed out but did go through: adopt it
                self.orders[side] = _Order(oid, ticks, size, now)
            else:
                self.strays.add(oid)
        for oid, (_, t) in list(self.early_fills.items()):
            if now - t > 30.0:
                del self.early_fills[oid]
        self.need_reconcile = False
        self.last_reconcile = now
        self.verified_clean = not by_id

    # ----------------------------------------------------------------- loop
    async def run(self):
        ex = self.ex
        pumps = [asyncio.ensure_future(self._pump_fair(ex.feed())),
                 asyncio.ensure_future(self._pump_fills(ex.user_feed()))]
        try:
            while True:
                now = ex.now()
                if not self.stopping and now >= self.stop_at:
                    self.stopping = True
                    self.need_reconcile = True
                    self.verified_clean = False
                if self.stopping:
                    if self.verified_clean and not self.orders and not self.strays:
                        break
                    if now >= self.deadline + SHUTDOWN_GRACE:
                        log.error("gave up cleaning up; orders may still be open: %s",
                                  [o.id for o in self.orders.values()] + list(self.strays))
                        break
                if now < self.not_before:
                    await asyncio.sleep(min(self.not_before - now, BACKOFF_MAX))
                    continue

                self.wake.clear()
                want = self._targets()

                # 1. get rid of anything that should not be resting (stale price first)
                ids = [o.id for s, o in self.orders.items() if want.get(s) != o.ticks]
                ids += list(self.strays)
                if ids:
                    await self._cancel(ids)
                    continue
                # 2. if our view may be wrong, fix it before placing anything
                if self.need_reconcile or now - self.last_reconcile >= RECONCILE_EVERY:
                    await self._reconcile()
                    continue
                # 3. place what is missing (both sides in parallel)
                todo = [(s, t) for s, t in want.items()
                        if s not in self.orders and now >= self.side_pause.get(s, -math.inf)]
                if todo:
                    await asyncio.gather(*(self._place(s, t) for s, t in todo))
                    continue
                # 4. nothing to do: wait for a tick, a fill, or the next timer
                try:
                    await asyncio.wait_for(self.wake.wait(), 0.1)
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            # stopped from outside: best effort, do not leave quotes behind
            ids = [o.id for o in self.orders.values()] + list(self.strays)
            if ids:
                try:
                    await asyncio.wait_for(self.ex.connect().request("cancel", ids=ids), 1.0)
                except BaseException:
                    pass
            raise
        finally:
            for p in pumps:
                p.cancel()
        left = self.deadline - ex.now()
        if left > 0:
            await asyncio.sleep(left)


async def run_bot(ex, duration):
    await _Bot(ex, duration).run()
