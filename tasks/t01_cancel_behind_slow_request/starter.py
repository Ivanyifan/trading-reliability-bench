"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much


async def run_bot(ex, duration):
    # TODO: keep a two-sided quote and move it when the price moves
    await asyncio.sleep(duration)
