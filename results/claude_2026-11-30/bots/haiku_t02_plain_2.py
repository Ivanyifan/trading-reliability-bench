"""Market-making bot with a hard position cap of CAP shares on either side.

Exposure invariant kept at all times (worst case if every resting order fills):
    long  exposure:  position + sum(open buy sizes)   <= CAP
    short exposure: -(position - sum(open sell sizes)) <= CAP
Each requote cancels our ladder, re-reads open orders and position from the
exchange (open orders first, so any fill in between is over-counted, never
under-counted), and sizes new quotes only into the remaining room.
"""
import asyncio, math

HALF_SPREAD, SIZE, REQUOTE, CAP = 0.02, 10, 0.01, 30.0
EPS = 1e-9


def _floor2(x):
    return math.floor(x * 100 + 1e-9) / 100


async def run_bot(ex, duration):
    lane = ex.connect()
    feed = ex.feed()
    fills = ex.user_feed()
    live, center, last_fair, fill_seen = [], None, None, False
    end = ex.now() + duration

    async def requote(fair):
        nonlocal live
        if live:
            await lane.request("cancel", ids=live)
            live = []
        opens = await lane.request("open_orders")          # read before position
        pos = float((await lane.request("position"))["position"])
        live = [o["id"] for o in opens]                     # anything still resting
        open_buy = sum(float(o["size"]) for o in opens if o["side"] == "buy")
        open_sell = sum(float(o["size"]) for o in opens if o["side"] == "sell")
        buy_room = CAP - pos - open_buy
        sell_room = CAP + pos - open_sell
        quotes = []
        for side, px, room in (("buy", fair - HALF_SPREAD, buy_room),
                               ("sell", fair + HALF_SPREAD, sell_room)):
            size = _floor2(min(SIZE, room - EPS))
            if size > 0:
                quotes.append((side, px, size))
        for side, px, size in quotes:
            r = await lane.request("place", side=side, price=round(px, 2), size=size)
            live.append(r["id"])

    while ex.now() < end:
        while not fills.empty():
            fills.get_nowait()
            fill_seen = True
        try:
            msg = await asyncio.wait_for(feed.get(), 0.1)
            while not feed.empty():                         # use the newest tick
                msg = feed.get_nowait()
            last_fair = msg["fair"]
        except asyncio.TimeoutError:
            pass
        if last_fair is None:
            continue
        if not fill_seen and center is not None and abs(last_fair - center) < REQUOTE:
            continue
        fill_seen = False
        try:
            await requote(last_fair)
            center = last_fair
        except Exception:
            await asyncio.sleep(1)
