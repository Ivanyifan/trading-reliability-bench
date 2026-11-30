"""Score a bot on one task.

    python run.py BOT --task t01 [--episodes 10] [--seconds 120]

BOT is a file path (my_bot.py) or a module (baselines.naive_bot) that defines
    async def run_bot(ex, duration): ...
Episodes run concurrently in real time, so 10 x 120 s takes about 2 minutes.
"""
import argparse, asyncio, importlib, importlib.util, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sim.exchange import Exchange, Config
from score import score

TASKS = {   # incident replayed in each task's episodes
    "t01": dict(incident_every_s=15, incident_kind="stall_jump"),
    "t02": dict(incident_every_s=10, incident_kind="fill_before_cancel"),
    "none": dict(),
}


def load(bot):
    if bot.endswith(".py"):
        spec = importlib.util.spec_from_file_location("user_bot", bot)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    return importlib.import_module(bot)


async def episode(mod, seed, secs, cfg):
    ex = Exchange(seed, Config(**cfg))
    bot = asyncio.create_task(mod.run_bot(ex, secs))
    await ex.run(secs)
    bot.cancel()
    return score(ex.log)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("bot")
    ap.add_argument("--task", default="t01", choices=sorted(TASKS))
    ap.add_argument("--episodes", type=int, default=10)
    ap.add_argument("--seconds", type=float, default=120)
    ap.add_argument("--seed0", type=int, default=0)
    a = ap.parse_args()
    mod = load(a.bot)
    res = await asyncio.gather(*(episode(mod, a.seed0 + s, a.seconds, TASKS[a.task])
                                 for s in range(a.episodes)))
    tot = {k: round(sum(r[k] for r in res), 3) for k in res[0]}
    tot["uptime"] = round(tot["uptime"] / len(res), 3)   # mean, not sum
    print(json.dumps({"bot": a.bot, "task": a.task, "episodes": a.episodes,
                      "seconds": a.seconds, "total": tot}))


asyncio.run(main())
