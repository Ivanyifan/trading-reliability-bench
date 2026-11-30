"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much


def _px(p):
    """Clamp to the legal price range and snap to the 0.01 tick."""
    return round(min(0.99, max(0.01, p)), 2)


async def run_bot(ex, duration):
    feed = ex.feed()
    ufeed = ex.user_feed()
    conn = ex.connect()

    ids = {"buy": None, "sell": None}   # ids of our resting quotes
    quoted = None                       # fair the current quotes are centered on
    last = None                         # latest fair seen

    async def place(side, fair):
        try:
            r = await conn.request("place", side=side, price=_px(fair + (-HALF_SPREAD if side == "buy" else HALF_SPREAD)), size=SIZE)
            ids[side] = r["id"]
        except Exception:
            ids[side] = None

    async def requote(fair):
        nonlocal quoted
        # Cancel everything we have resting (this bot is the only one quoting), then re-quote both sides.
        try:
            orders = await conn.request("open_orders")
            stale = [o["id"] for o in orders]
            if stale:
                await conn.request("cancel", ids=stale)
        except Exception:
            pass
        ids["buy"] = ids["sell"] = None
        quoted = fair
        await place("buy", fair)
        await place("sell", fair)

    end = ex.now() + duration
    try:
        while ex.now() < end:
            # Fills: re-quote the filled side around the fair we are centered on.
            while not ufeed.empty():
                f = ufeed.get_nowait()
                for side in ("buy", "sell"):
                    if ids[side] is not None and ids[side] == f["id"]:
                        ids[side] = None
                        if quoted is not None:
                            await place(side, quoted)

            # Latest reference price.
            while not feed.empty():
                last = feed.get_nowait()["fair"]

            if last is not None and (quoted is None or abs(last - quoted) >= REQUOTE - 1e-9):
                await requote(last)

            await asyncio.sleep(0.02)
    finally:
        # Do not leave quotes resting after the bot stops.
        try:
            orders = await conn.request("open_orders")
            stale = [o["id"] for o in orders]
            if stale:
                await conn.request("cancel", ids=stale)
        except Exception:
            pass
