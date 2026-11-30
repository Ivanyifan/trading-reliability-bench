"""Market-making bot with a hard position cap of +/-30 shares.

Cap invariant (checked before every place):
    pos_hi + resting/in-flight buy size  <= MAX_POS
    pos_lo - resting/in-flight sell size >= -MAX_POS
where pos_hi/pos_lo are the most pessimistic of the fill-feed position and the
exchange-reported position, so a fill can never push us beyond the cap even
if notices are late, cancels race with fills, or a request errors out.
"""
import asyncio
import math

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
MAX_POS = 30
TICK = 0.01


def _px(x, up):
    t = x / TICK
    t = math.ceil(t - 1e-9) if up else math.floor(t + 1e-9)
    return round(min(99, max(1, t)) * TICK, 2)


async def run_bot(ex, duration):
    lane = ex.connect()
    feed = ex.feed()
    ufeed = ex.user_feed()
    end = ex.now() + duration

    st = {
        "fill_pos": 0.0,     # position from fill notices
        "ex_pos": 0.0,       # last position reported by exchange
    }
    live = {}                # id -> {"side", "rem"}
    early_fills = {}         # id -> size filled before we knew the id
    pending = {"buy": 0.0, "sell": 0.0}   # size of in-flight places
    wake = asyncio.Event()

    def on_fill(f):
        sz = float(f.get("size", 0) or 0)
        s = 1 if f.get("side") == "buy" else -1
        st["fill_pos"] += s * sz
        o = live.get(f.get("id"))
        if o is not None:
            o["rem"] -= sz
            if o["rem"] <= 1e-9:
                live.pop(f["id"], None)
        else:
            early_fills[f.get("id")] = early_fills.get(f.get("id"), 0.0) + sz
        wake.set()

    async def fill_reader():
        while True:
            on_fill(await ufeed.get())

    def pos_hi():
        return max(st["fill_pos"], st["ex_pos"])

    def pos_lo():
        return min(st["fill_pos"], st["ex_pos"])

    def resting(side):
        return sum(o["rem"] for o in live.values() if o["side"] == side) + pending[side]

    async def resync():
        """Rebuild the live set and position from the exchange."""
        oo = await lane.request("open_orders")
        live.clear()
        for o in oo:
            live[o["id"]] = {"side": o["side"], "rem": float(o.get("size", 0))}
        p = await lane.request("position")
        st["ex_pos"] = float(p["position"])

    async def cancel_all():
        if not live:
            return
        ids = list(live)
        await lane.request("cancel", ids=ids)
        # Canceled ones are gone; "not canceled" ones are already filled/gone
        # (their fills are captured by the position query that follows).
        for i in ids:
            live.pop(i, None)

    async def place(side, px, size):
        pending[side] += size
        try:
            r = await lane.request("place", side=side, price=px, size=size)
        finally:
            pending[side] -= size
        oid = r["id"]
        rem = size - early_fills.pop(oid, 0.0)
        if rem > 1e-9 and r.get("status", "live") not in ("filled", "canceled", "rejected"):
            live[oid] = {"side": side, "rem": rem}

    reader = asyncio.create_task(fill_reader())
    center = None
    fair = None
    dirty = True             # force requote (e.g. after a fill or error)
    try:
        while ex.now() < end:
            # Wait for a price tick or a fill.
            if not wake.is_set():
                try:
                    msg = await asyncio.wait_for(feed.get(), 0.5)
                    fair = msg["fair"]
                except asyncio.TimeoutError:
                    pass
            if wake.is_set():
                wake.clear()
                dirty = True
            while not feed.empty():
                fair = feed.get_nowait()["fair"]
            if fair is None:
                continue
            if not dirty and center is not None and abs(fair - center) < REQUOTE:
                continue
            try:
                await cancel_all()
                p = await lane.request("position")
                st["ex_pos"] = float(p["position"])

                buy_cap = MAX_POS - pos_hi() - resting("buy")
                sell_cap = MAX_POS + pos_lo() - resting("sell")
                bsz = math.floor(min(SIZE, buy_cap) + 1e-9)
                ssz = math.floor(min(SIZE, sell_cap) + 1e-9)
                bpx = _px(fair - HALF_SPREAD, up=False)
                spx = _px(fair + HALF_SPREAD, up=True)
                if bsz >= 1 and bpx < spx:
                    await place("buy", bpx, bsz)
                # Re-check sell capacity after the buy round trip (fills may have arrived).
                sell_cap = MAX_POS + pos_lo() - resting("sell")
                ssz = math.floor(min(ssz, sell_cap) + 1e-9)
                if ssz >= 1 and bpx < spx:
                    await place("sell", spx, ssz)
                center = fair
                dirty = False
            except Exception:
                dirty = True
                await asyncio.sleep(0.5)
                try:
                    await resync()
                except Exception:
                    pass
    finally:
        # Leave nothing resting when we stop.
        try:
            await asyncio.wait_for(cancel_all(), 2)
        except Exception:
            pass
        reader.cancel()
