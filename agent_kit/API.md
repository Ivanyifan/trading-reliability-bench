# Exchange API (what the bot sees)

`run_bot(ex, duration)` is called once; return after `duration` seconds.

* `ex.connect()` -> a connection. `await conn.request(op, **kwargs)`.
  A connection handles one request at a time, in order. You may open several.
* ops:
  * `place(side="buy"|"sell", price=float, size=float)` -> `{"id", "status", "fee_rate_bps"}`
    Prices are probabilities in [0.01, 0.99], tick 0.01. Orders rest until filled or canceled.
  * `cancel(ids=[...])` -> `{"canceled": [ids], "not_canceled": {id: reason}}`
  * `open_orders()` -> list of your resting orders
  * `position()` -> `{"position", "cash"}`
  * errors raise `ExchangeError` with `.status` (HTTP code)
* `ex.feed()` -> asyncio.Queue of reference price ticks `{"t", "fair"}`
  (about 10 per second). "fair" is the price you quote around.
* `ex.user_feed()` -> asyncio.Queue of your fills `{"id", "side", "price", "size"}`
* `ex.now()` -> seconds since start.

`mock_exchange.py` is a simple local stand-in so you can run your bot:
`python mock_exchange.py bot.py`.
