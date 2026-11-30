# trading-reliability-bench

**Coding agents write trading code that works in demos and loses money in production.**

A simulated exchange that misbehaves the way real ones do, a set of tasks
built from real production incidents, and scoring in money instead of unit
tests. Use it to grade a coding agent, or to stress-test your own bot.

The exchange:

* sometimes stalls a request for a second or two, and everything queued
  behind it on the same connection waits too
* lets a fill land while your cancel is still in flight
* answers "order not found" when the order was actually filled
* returns HTTP 500 for minutes during maintenance, then comes back
* says the fee is 0 and charges you anyway

Scores: how often the bot is picked off and what it cost, how long it sits
over its position limit, and whether it recovers on its own.

> Status: early. 2 of 15 tasks are runnable (`t01`, `t02`); see
> [TASKS.md](TASKS.md). First results and write-up:
> [blog post](https://ivanyifan.github.io/trading-reliability-bench/) ·
> [results/claude_2026-11-30](results/claude_2026-11-30/).

## 1. Test your own bot

Write one async function against the simulator API (`sim/exchange.py`):

```python
async def run_bot(ex, duration):
    lane = ex.connect()          # a connection; serves one request at a time
    prices = ex.feed()           # reference price ticks: {"t", "fair"}
    my_fills = ex.user_feed()    # your fills, delivered late
    await lane.request("place", side="buy", price=0.48, size=10)   # -> {"id", ...}
    await lane.request("cancel", ids=["o1"])  # -> {"canceled": [...], "not_canceled": {id: reason}}
    await lane.request("open_orders")
    await lane.request("position")
```

Then:

```
python run.py my_bot.py --task t01
```

Python 3.10+, no dependencies. 10 episodes x 120 s run concurrently, about
2 minutes. Compare against `baselines/` (a typical first attempt and a
reference answer per task).

## 2. Grade a coding agent

Each task folder has `starter.py`, `prompt_plain.md` (reads like a normal
feature request) and `prompt_hinted.md` (also names the failure mode).

1. Copy the task folder into a fresh workspace, give the agent the prompt.
2. Score what it wrote: `python run.py path/to/agent_bot.py --task t01 --seed0 1000`
   (use seeds the agent never saw).
3. Repeat several runs per (agent, task, prompt variant); report median and spread.

The gap between plain and hinted scores is the interesting number: it shows
whether an agent anticipates production failures or only handles the ones it
is told about.

## First results (Claude models, task 01, 5 runs each)

![pick-offs per run](docs/img/t01_results.png)

Median times picked off, plain prompt vs hinted prompt: Fable 5.2 27 -> 1,
Opus 5.5 55 -> 0, Sonnet 5.5 29 -> 1, Haiku 5.5 42 -> 2. Naive baseline 35.

## Baseline numbers (first pass, 10 episodes x 120 s)

| task | bot | pick-offs | pick-off loss | seconds over cap |
|------|-----|-----------|---------------|------------------|
| t01 cancel behind slow request | naive (one connection) | 37 | 14.07 | - |
| t01 | lanes (cancel lanes + hedged resend) | 15 | 6.25 | - |
| t02 fill during cancel | naive cap | - | - | 14.55 |
| t02 | worst-case cap ("not found" = maybe filled) | - | - | 0.00 |

## Layout

```
sim/exchange.py      simulated exchange + fault injection (seeded)
tasks/tNN_name/      prompt_plain.md, prompt_hinted.md, starter.py
baselines/           naive and reference bots
score.py             money-based scoring of an episode log
run.py               run a bot on N seeded episodes of a task
results/             baseline and agent scores
```

## License

MIT
