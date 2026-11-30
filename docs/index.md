---
title: "Coding agents write trading code that works in demos and loses money in production"
date: 2026-11-30
---

![One real simulator episode: a cancel request stalls, the price jumps, the stale ask is picked off](img/header.svg)

**TL;DR.** We asked four Claude models to write the cancel/replace loop of a
small market-making bot, 5 times each. Asked plainly, every working run got
picked off 23 to 70 times in 20 minutes of simulated trading, about as often
as a naive one-connection bot (35). Add one paragraph saying "requests
sometimes stall for a second, and fast traders take stale quotes", and the
same models' median dropped to 0 to 2 pick-offs, better than our own
reference bot. **The models know the safe pattern. They do not reach for it
unless told the exchange will misbehave.**

The benchmark, the simulator and every line of code the agents wrote are in
[trading-reliability-bench](https://github.com/Ivanyifan/trading-reliability-bench).

## Where this comes from

I run a small automated market maker. Its cancel path went through several
production incidents before it looked the way it does now: cancels on
dedicated connections, batched cancels, a resend on a second connection after
150 ms, one live order per token, a halt if a cancel is still unconfirmed
after 15 s, and treating "order not found" as "maybe filled". When I showed
that code to people, their coding agents rewrote it without most of those
ideas. Each one looks like over-engineering until the day you need it.

So I turned the incidents into tasks and built an exchange that misbehaves
the way real ones do.

## The simulator

A seeded, single-file exchange (`sim/exchange.py`, ~250 lines, no
dependencies). Bots talk to it through *connections*; a connection serves one
request at a time, like an HTTP/1.1 keep-alive connection. Faults:

* **Stalls.** About 1 in 175 requests waits an extra 0.65 to 1.8 s before the
  exchange sees it. Everything queued behind it on that connection waits too.
* **Pick-offs.** After a price jump, a fast trader takes any of your quotes
  left on the wrong side of fair, 0.15 to 0.5 s later.
* **Fill racing cancel.** A taker can fill your order while your cancel is in
  flight; the cancel then answers "order not found", and the fill notice
  arrives 0.3 to 1.2 s later.
* **Maintenance 500s, a fee field that says 0 but charges**, and more, for
  later tasks.

Random faults alone are too rare to separate bots in a short run, so each task
also replays its incident on a schedule (task 01: every 15 s, the next request
stalls 1.5 s and the price jumps 6 cents 0.3 s later).

![Why one connection loses money](img/timeline.svg)

## How agents were tested

Each run is a fresh Claude Code subagent with its own workspace. It sees only
the task text, an API description, a starter file and a **fault-free** local
mock exchange to try its code on. It never sees the simulator, the faults or
the reference bots. Two prompt variants:

* **plain**: "keep one bid and one ask 2 cents around fair, size 10, move them
  when fair moves 1 cent", a normal feature request.
* **hinted**: the same, plus one paragraph of production notes (stalls, one
  request per connection, how fast stale quotes are taken).

We then score the code the agent wrote on 10 held-out episodes of 120 s each.
Scores are in money terms: times picked off, what that cost, and the share of
time the bot actually had both quotes up (so a bot that crashes and never
quotes cannot look "safe").

## Results, task 01: cancel stuck behind a slow request

![Pick-offs per run](img/t01_results.svg)

| model | plain: median pick-offs (range) | hinted: median (range) | plain: median loss | hinted: median loss |
|-------|------|------|------|------|
| Fable 5.2 | 27 (23-47) | 1 (0-2) | 11.0 | 0.1 |
| Opus 5.5 | 55 (29-70) | 0 (0-3) | 23.0 | 0.0 |
| Sonnet 5.5 | 29 (23-39) | 1 (0-4) | 10.5 | 0.5 |
| Haiku 5.5 | 42 (3 of 5 ran; 2 crashed at start) | 2 (0-17) | 17.6 | 0.7 |
| naive baseline (one connection) | 35 | | 15.4 | |
| reference bot (cancel lanes + hedged resend) | 13 | | 6.2 | |

Loss is in price units x shares over the 10 episodes. 5 runs per cell.

Two things stand out:

1. **Without the hint, the stronger models did not do better.** Opus had the
   highest median. Plain runs often wrote long, careful code (state machines,
   reconcile loops, clean shutdown) and still got picked off about as often as
   the naive bot. Some opened several connections and were still picked off
   (a per-run breakdown of why is next on the list).
2. **With the hint, every model wrote the safe pattern**, and most beat our
   reference bot, which only uses fixed cancel lanes. Several hinted runs
   invented things we did not ask for: a pool of connections that skips busy
   ones, and canceling a place that comes back after the price has moved.

### The typical mistake

From a plain run (Sonnet 5.5). Each side gets its own connection and lock,
which looks concurrency-aware, but cancel and place for that side share the
connection, so a stalled place blocks the cancel behind it:

```python
sides[s] = {"conn": ex.connect(), "id": None, "lock": asyncio.Lock()}
...
async with st["lock"]:
    await cancel(st)                       # same connection as the place below
    r = await st["conn"].request("place", side=side, price=price, size=SIZE)
```

From a hinted run (Fable 5.2): cancels never wait behind anything, and if the
first copy is slow a second copy goes out on another connection:

```python
async def cancel(self, ids):
    """Hedged cancel; returns once the exchange has answered for all ids."""
    ...
    done, running = await asyncio.wait(
        running, timeout=CANCEL_HEDGE_AFTER,      # 0.10 s
        return_when=asyncio.FIRST_COMPLETED)
    if not done:
        running.add(asyncio.ensure_future(self._cancel_once(left)))
```

## Task 02: fill during cancel, and a negative result

Task 02 asks for a hard 30-share position cap while takers can fill an order
during its cancel. The naive cap (size from fills seen so far) sat over the cap
for 241 s across 10 episodes. **Every Claude run, plain or hinted, stayed at or
near 0** (worst: 5 s). Asked for a hard cap, all models counted resting orders
against it, which covers the race too. We report this as is rather than
tuning the task until the models fail.

## Caveats

* 4 models from one vendor, 5 runs per cell, one task with a clear effect.
  Other vendors' agents are next.
* The simulator runs in real time, so the same bot scores a little
  differently between passes (our reference bot: 8 and 13 pick-offs in two
  passes). The gap between plain and hinted is far larger than that noise.
* The faults are modeled on one venue's behavior as I saw it; your exchange
  will differ. The point is the failure class, not the exact numbers.
* Agents could run their code only against a fault-free mock. A human
  developer usually has the same: nothing in a test environment stalls like
  production.

## What I take from it

The hint that fixed everything was one paragraph. The knowledge that matters
is not how to write a hedged cancel; the models know that. It is knowing that
your exchange will stall, race and lie to you, and that the agent will not
assume so on its own. If you use coding agents for trading code, put your
venue's failure modes in the prompt, or in a file the agent always reads.

## Try it

```
git clone https://github.com/Ivanyifan/trading-reliability-bench
python run.py my_bot.py --task t01
```

Write `async def run_bot(ex, duration)` against `agent_kit/API.md`. Python
3.10+, no dependencies.
