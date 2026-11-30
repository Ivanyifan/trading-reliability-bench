You maintain a small market-making bot (`starter.py`; exchange API in
`API.md`). Implement `run_bot(ex, duration)` so the bot keeps one bid and one
ask around the reference price ("fair") and moves them when fair moves by
1 cent or more. 2 cents each side of fair, size 10.
