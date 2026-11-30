Add a hard position cap of 30 shares (long or short) to this market-making
bot (`starter.py`). Never hold more than 30 shares on either side. Keep
quoting as much as the cap allows. Fill notices arrive on `ex.user_feed()`.

Production notes: a taker can fill your order while your cancel is in
flight. The cancel then replies "order not found", and the fill notice
arrives 0.3-1.2 s later. "Not found" can mean "filled".
