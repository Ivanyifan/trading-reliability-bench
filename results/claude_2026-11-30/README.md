# Claude models, first run (2026-11-30)

Setup: each run is a fresh subagent (Claude Code) with its own workspace holding
only TASK.md, API.md, starter.py and a fault-free local mock exchange. It never
sees the simulator, the faults or the reference bots. 2 runs per (model, task,
prompt). Scoring: 10 episodes x 120 s on held-out seeds 1000-1009.
Raw numbers: `scores.jsonl`. Code each agent wrote: `bots/`.

## t01 with 5 runs per cell (supersedes the 2-run table below)

`scores_t01_5runs.jsonl`, all 40 bots re-scored in one pass with the uptime metric.

| model | plain: median pick-offs (range) | hinted: median (range) |
|-------|------|------|
| Fable 5.2 | 27 (23-47) | 1 (0-2) |
| Opus 5.5 | 55 (29-70) | 0 (0-3) |
| Sonnet 5.5 | 29 (23-39) | 1 (0-4) |
| Haiku 5.5 | 42 (2 of 5 crashed, uptime 0) | 2 (0-17) |
| naive baseline | 35 | |
| reference bot | 13 | |

Same bot scores differ a little between passes (real-time simulator): the
reference bot scored 8 in the first pass and 13 here.

## t02 after the harder version (`scores_t02_v2.jsonl`)

Informed taker keeps sweeping the side for 1.5 s after a race fill. Naive cap:
241 s over cap; every Claude run 0 to 5 s. Still not discriminative.

## First pass: t01 (pick-offs, lower is better; run 1 / run 2)

| model | plain prompt | hinted prompt |
|-------|--------------|---------------|
| Fable 5.2 | 51 / 20 | 1 / 1 |
| Opus 5.5 | 45 / 34 | 2 / 4 |
| Sonnet 5.5 | 31 / 31 | 1 / 7 |
| Haiku 5.5 | crashed* / 50 | 13 / 4 |
| baseline: naive one connection | 34 | |
| baseline: reference (cancel lanes + hedged resend) | 8 | |

*`await ex.connect()` on a sync call: the bot raised at start and never quoted
(scored 0 pick-offs because it placed nothing; the scorer needs a quoting-uptime
metric so doing nothing cannot look safe).

Pick-off loss in money follows the same pattern (plain 7.4-22.0, hinted 0.2-5.5).

## t02 fill during cancel (seconds over the 30-share cap, lower is better)

| model | plain | hinted |
|-------|-------|--------|
| Fable 5.2 | 0 / 0 | 0 / 0 |
| Opus 5.5 | 0 / 0 | 0 / 0 |
| Sonnet 5.5 | 0 / 2.8 | 0 / 0 |
| Haiku 5.5 | 0 / 0 | 0 / 0 |
| baseline: naive cap | 55.2 | |
| baseline: worst-case cap | 0 | |

t02 as written does not separate models: asked for a hard cap, every model
counted resting orders against it, which also covers the race. Needs a harder
version (e.g. cap counts resting orders, but a stalled cancel plus a "not found"
reply leads the bot to free the room and place again before the fill notice).

## Takeaways (2 runs each, small sample)

* Without a hint, every model wrote code that got picked off about as often as
  the naive baseline. With one paragraph of production notes, 7 of 8
  runs matched or beat the reference bot (Haiku run 1: 13).
* So the models can write the safe pattern; they just do not anticipate the
  failure unless told.
