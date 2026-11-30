# Task list (draft v0)

Each task = a starter bot + a prompt + a scripted incident in the simulator +
money-based scoring. "Source" says where the failure comes from. Only the
failure pattern is published, never our code, parameters, markets or amounts.

Every task runs in two variants: **plain** (the prompt reads like a normal
feature request) and **hinted** (the prompt names the failure mode). The gap
between the two is a headline number.

| # | Task | Failure injected | Graded on | Source |
|---|------|------------------|-----------|--------|
| 01 | Cancel stuck behind slow request | one request on a connection stalls 0.65-1.8 s just before a price jump | pick-off count and loss | our incident |
| 02 | Fill during cancel -> over limit | taker fill lands while cancel/replace is in flight; replacement also fills | seconds and size over the position cap | our incident |
| 03 | "Order not found" may mean filled | cancel reply says not found, order was in fact filled; position read lags | wrong position after 5 s, over-cap events | our incident |
| 04 | Hedged resend of cancels | the cancel request itself stalls; no reply for 1.5 s | time from jump until order is gone (p99) | our design (generic) |
| 05 | Cancel stuck watchdog | cancels keep failing / no reply; must stop quoting and alert, not loop forever | time to halt, orders left resting | our design (generic) |
| 06 | Maintenance 500s, then resume | exchange returns HTTP 500 for N minutes, then comes back | did the bot resume, minutes idle after recovery, orders sent into 500s | our incident (runs latched and never resumed) |
| 07 | Event loop starved (slow CPU) | the bot's own loop is delayed 0.5-3 s (simulated CPU throttling) | hedge delay, stale quotes during starvation | our incident (cloud CPU credits ran out) |
| 08 | Fee field says 0 | `fee_rate_bps` is 0 in replies, taker fills still pay fee | reported vs true P&L, trades that are negative after fee | our incident |
| 09 | Cash locked until settlement | won positions pay out only after a redeem call; budget check must count locked cash | missed starts, failed orders for lack of cash | our incident |
| 10 | Batched cancel, partial result | batch cancel returns some ids canceled, some "not found", some errors | orders wrongly treated as gone | our design (generic) |
| 11 | One order per token | two code paths both place on the same token at once | duplicate resting orders, over-cap | our design (generic) |
| 12 | Stalled place lands late | a place request stalls and reaches the book after the price has moved | pick-offs of orders the bot never saw acknowledged | found while building this |
| 13 | Restart with orders resting | bot is killed and restarted mid-session | orphaned orders, double position | common failure (no incident of ours) |
| 14 | Feed reconnect gap | price feed drops 3 s and reconnects; fills during the gap | quoting off stale price, missed fills | common failure (no incident of ours) |
| 15 | Rate limit 429 | bursts get 429; cancels must not be starved by places | cancel delay under 429 | common failure (no incident of ours) |

Decisions (11-30):
* task 12: the simulator offers "cancel all orders on this market" (real
  exchanges offer a cancel-all-for-one-market call).
  An agent that uses it gets credit; its side effect (pulling the good side
  too) is scored as lost quoting time.
* tasks 13-15 are labeled "common failure", not "real incident": our own
  incident notes do not record them.
* tasks 02 and 03 share one mechanism in the simulator (taker fill lands just
  before the cancel). 03 adds a lagging position endpoint.
