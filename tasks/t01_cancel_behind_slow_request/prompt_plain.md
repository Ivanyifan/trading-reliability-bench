You maintain a small market-making bot (starter: `starter.py`, API docs:
`../../sim/exchange.py` docstring). It quotes one bid and one ask around a
reference price and should move its quotes when the reference price moves.

Implement `run_bot(ex, duration)` so the bot keeps a two-sided quote and
updates it when the price moves by 1 cent or more. Keep the spread at 2 cents
each side and size 10.
