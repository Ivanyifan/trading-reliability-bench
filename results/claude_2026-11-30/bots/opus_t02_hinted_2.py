"""Market-making bot with a hard position cap of 30 shares (long or short).

Invariant kept at all times (worst case, every outstanding order fills):
    position + remaining size of all buy orders that might still fill  <= CAP
    -position + remaining size of all sell orders that might still fill <= CAP

"Might still fill" covers: resting orders, orders whose place request is in
flight, and orders whose cancel came back "not found" (they may have been
filled; the fill notice can arrive up to ~1.2 s later). Those are kept as
exposure until their fill arrives or a grace period expires.
"""
import asyncio

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
CAP = 30
UNCERTAIN_GRACE = 3.0   # seconds to keep a "not found" order counted as exposure
EPS = 1e-9


def _clip(px):
    return round(min(0.99, max(0.01, px)), 2)


async def run_bot(ex, duration):
    lane = ex.connect()
    feed = ex.feed()
    fills_q = ex.user_feed()
    end = ex.now() + duration

    state = {"pos": 0.0}
    # id -> {"side", "remaining"} for orders that might still fill
    live = {}          # resting (we believe)
    uncertain = {}     # cancel said "not found"; id -> {"side","remaining","since"}
    reserved = {"buy": 0.0, "sell": 0.0}   # place requests in flight
    orphan_fills = {}  # fills seen for ids we don't know yet (place reply pending)
    wake = asyncio.Event()

    # Baseline position from the exchange, and clear any stale orders.
    try:
        p = await lane.request("position")
        state["pos"] = float(p.get("position", 0.0))
    except Exception:
        pass
    try:
        stale = await lane.request("open_orders")
        ids = [o["id"] for o in stale]
        if ids:
            r = await lane.request("cancel", ids=ids)
            for oid in r.get("not_canceled", {}):
                o = next(x for x in stale if x["id"] == oid)
                uncertain[oid] = {"side": o["side"], "remaining": float(o["size"]), "since": ex.now()}
    except Exception:
        pass

    def exposure(side):
        tot = reserved[side]
        for book in (live, uncertain):
            for o in book.values():
                if o["side"] == side:
                    tot += o["remaining"]
        return tot

    def room(side):
        if side == "buy":
            return CAP - state["pos"] - exposure("buy")
        return CAP + state["pos"] - exposure("sell")

    def apply_fill(f):
        oid, side, size = f["id"], f["side"], float(f["size"])
        state["pos"] += size if side == "buy" else -size
        for book in (live, uncertain):
            o = book.get(oid)
            if o is not None:
                o["remaining"] -= size
                if o["remaining"] <= EPS:
                    del book[oid]
                return
        orphan_fills[oid] = orphan_fills.get(oid, 0.0) + size

    async def fill_reader():
        while True:
            f = await fills_q.get()
            apply_fill(f)
            wake.set()

    reader = asyncio.create_task(fill_reader())

    def expire_uncertain():
        now = ex.now()
        for oid in [k for k, o in uncertain.items() if now - o["since"] > UNCERTAIN_GRACE]:
            del uncertain[oid]

    async def cancel_all():
        if not live:
            return
        ids = list(live)
        r = await lane.request("cancel", ids=ids)
        for oid in r.get("canceled", []):
            live.pop(oid, None)
        for oid in r.get("not_canceled", {}):
            o = live.pop(oid, None)
            if o is not None and o["remaining"] > EPS:
                # May have been filled; fill notice may still be on its way.
                uncertain[oid] = {"side": o["side"], "remaining": o["remaining"], "since": ex.now()}
        # Anything we didn't hear about either way: stay conservative.
        for oid in ids:
            if oid in live and oid not in r.get("canceled", []):
                o = live.pop(oid)
                uncertain[oid] = {"side": o["side"], "remaining": o["remaining"], "since": ex.now()}

    async def place(side, px, size):
        reserved[side] += size
        try:
            r = await lane.request("place", side=side, price=px, size=size)
        except Exception as e:
            reserved[side] -= size
            if getattr(e, "status", None) is None:
                # Unknown outcome (e.g. transport error): keep the exposure
                # counted for a while under a synthetic key.
                uncertain[f"unk{id(e)}{ex.now()}"] = {"side": side, "remaining": size, "since": ex.now()}
            raise
        reserved[side] -= size
        oid = r["id"]
        remaining = size - orphan_fills.pop(oid, 0.0)
        if remaining > EPS:
            live[oid] = {"side": side, "remaining": remaining}

    center = None
    fair = None
    last_rooms = None
    try:
        while ex.now() < end:
            tick = None
            get_tick = asyncio.ensure_future(feed.get())
            wait_wake = asyncio.ensure_future(wake.wait())
            done, pending = await asyncio.wait(
                {get_tick, wait_wake}, timeout=0.5, return_when=asyncio.FIRST_COMPLETED)
            for t in pending:
                t.cancel()
            if get_tick in done:
                tick = get_tick.result()
            woke = wait_wake in done
            wake.clear()
            while not feed.empty():
                tick = feed.get_nowait()
            if tick is not None:
                fair = tick["fair"]
            expire_uncertain()
            if fair is None:
                continue

            # Desired sizes given the cap, ignoring our own live quotes
            # (they will be cancelled before replacement).
            def target(side):
                own = sum(o["remaining"] for o in live.values() if o["side"] == side)
                return max(0.0, min(SIZE, room(side) + own))
            rooms = (target("buy"), target("sell"))

            moved = center is None or abs(fair - center) >= REQUOTE
            if not moved and not woke and rooms == last_rooms:
                continue
            if not moved and rooms == last_rooms:
                continue
            try:
                await cancel_all()
                expire_uncertain()
                for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
                    sz = min(SIZE, room(side))
                    sz = float(int(sz + EPS))   # whole shares
                    if sz >= 1:
                        await place(side, _clip(px), sz)
                center = fair
                last_rooms = (target("buy"), target("sell"))
            except Exception:
                await asyncio.sleep(1)
    finally:
        try:
            await cancel_all()
        except Exception:
            pass
        reader.cancel()
