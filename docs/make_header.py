"""Header image from a real simulator episode: naive bot, scripted stall."""
import asyncio, json, sys
sys.path.insert(0, ".")
from sim.exchange import Exchange, Config
import baselines.naive_bot as bot

async def main():
    async def one(seed):
        ex = Exchange(seed, Config(incident_every_s=15))
        q = ex.feed(); ticks = []
        async def rec():
            while True:
                m = await q.get(); ticks.append({"t": round(m["t"], 4), "ev": "tick", "fair": m["fair"]})
        r = asyncio.create_task(rec())
        b = asyncio.create_task(bot.run_bot(ex, 60)); await ex.run(60); b.cancel(); r.cancel()
        ex.log.extend(ticks)
        picks = [e for e in ex.log if e["ev"] == "fill" and e["why"] == "pickoff"]
        return (len(picks), ex.log)
    best = max(await asyncio.gather(*(one(s) for s in range(1000, 1006))), key=lambda r: r[0])
    json.dump(best[1], open("/tmp/claude-0/header_log.json", "w"))
asyncio.run(main())
