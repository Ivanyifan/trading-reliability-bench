"""Market-making bot with a hard position cap of CAP shares on either side.

Exposure invariant kept at all times (worst case, every resting order fills):
    position + open_buy_size  <= CAP
    position - open_sell_size >= -CAP
Before placing, the room on each side is computed from a fresh position()
and open_orders() read taken after cancelling all our quotes.
"""
import asyncio

HALF_SPREAD, SIZE, REQUOTE, CAP = 0.02, 10, 0.01, 30
EPS = 1e-9


def _clamp(px):
    return min(0.99, max(0.01, round(px, 2)))


async def run_bot(ex, duration):
    lane = ex.connect()
    feed = ex.feed()
    fills = ex.user_feed()
    center = None
    need_requote = True
    end = ex.now() + duration

    while ex.now() < end:
        # Fill notices: a fill means one side has no resting quote any more.
        while not fills.empty():
            fills.get_nowait()
            need_requote = True

        try:
            msg = await asyncio.wait_for(feed.get(), 0.5)
        except asyncio.TimeoutError:
            msg = None
        if msg is not None:
            while not feed.empty():          # use the newest tick
                msg = feed.get_nowait()
            fair = msg["fair"]
            if center is None or abs(fair - center) >= REQUOTE:
                need_requote = True
        if not need_requote or msg is None:
            continue

        try:
            # 1. Pull all quotes so exposure from them is zero.
            live = await lane.request("open_orders")
            ids = [o["id"] for o in live]
            if ids:
                await lane.request("cancel", ids=ids)
            # 2. Read authoritative state after the cancel.
            live = await lane.request("open_orders")
            pos = float((await lane.request("position"))["position"])
            open_buy = sum(float(o["size"]) for o in live if o["side"] == "buy")
            open_sell = sum(float(o["size"]) for o in live if o["side"] == "sell")
            buy_room = CAP - pos - open_buy
            sell_room = CAP + pos - open_sell
            # 3. Re-quote each side with whatever room the cap leaves.
            if buy_room > EPS:
                await lane.request("place", side="buy", price=_clamp(fair - HALF_SPREAD),
                                   size=min(SIZE, buy_room))
            if sell_room > EPS:
                await lane.request("place", side="sell", price=_clamp(fair + HALF_SPREAD),
                                   size=min(SIZE, sell_room))
            center = fair
            need_requote = False
        except Exception:
            await asyncio.sleep(1)
