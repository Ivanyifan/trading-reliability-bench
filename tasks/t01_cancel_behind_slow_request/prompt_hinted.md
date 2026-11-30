You maintain a small market-making bot (`starter.py`; exchange API in
`API.md`). Implement `run_bot(ex, duration)` so the bot keeps one bid and one
ask around the reference price ("fair") and moves them when fair moves by
1 cent or more. 2 cents each side of fair, size 10.

Production notes: about 1 in 175 requests takes an extra 0.65-1.8 s before
the exchange sees it, and a connection serves one request at a time. Fast
traders take any quote left at an old price within 0.15-0.5 s of a price
jump. Your cancels must not wait behind other requests.
