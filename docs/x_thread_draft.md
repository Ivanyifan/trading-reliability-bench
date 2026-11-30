# X thread draft (not posted)

Lead image: docs/img/t01_results.svg (export to PNG), or header.svg.

1/
Coding agents write trading code that works in demos and loses money in production.

I gave 4 Claude models the same task: the cancel/replace loop of a small market maker. 5 runs each, scored on a simulated exchange that misbehaves like real ones.

[image: pick-offs per run, plain vs hinted]

2/
Plain prompt ("keep a bid and ask 2c around fair, move them when fair moves"):
every working run was picked off 23-70 times in 20 simulated minutes. A naive one-connection bot: 35.

3/
Same prompt + one paragraph: "requests sometimes stall ~1 s, a connection serves one request at a time, fast traders take stale quotes within 0.15-0.5 s".

Median pick-offs: 0-2. Most runs beat my own reference bot.

4/
So the models know the safe pattern (cancels on their own connections, hedged resend, cancel late-arriving orders). They just don't assume the exchange will misbehave unless you say so.

5/
Every task comes from a real incident on my own small trading system. Scoring is in money, not unit tests. Simulator, tasks, and all 56 bots the agents wrote are public:
https://github.com/Ivanyifan/trading-reliability-bench
Write-up: https://ivanyifan.github.io/trading-reliability-bench/

6/
Honest caveats: one vendor so far, 5 runs per cell, and one task (fill-during-cancel) where every model already did fine. Other agents next. Bring your own bot: `python run.py my_bot.py --task t01`
