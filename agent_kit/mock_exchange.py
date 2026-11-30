"""Simple local stand-in for the exchange, for trying your bot."""
import asyncio, importlib.util, itertools, random, sys, time


class ExchangeError(Exception):
    def __init__(self, status, msg):
        super().__init__(f"{status} {msg}"); self.status = status


class _Conn:
    def __init__(self, ex): self.ex, self._lock = ex, asyncio.Lock()

    async def request(self, op, **kw):
        async with self._lock:
            await asyncio.sleep(0.03)
            r = self.ex._handle(op, kw)
            await asyncio.sleep(0.03)
            return r


class MockExchange:
    def __init__(self, seed=0):
        self.rng, self.t0, self.fair = random.Random(seed), time.monotonic(), 0.5
        self.orders, self.position, self.cash = {}, 0.0, 0.0
        self._ids, self._subs, self._usubs = itertools.count(1), [], []

    def connect(self): return _Conn(self)
    def now(self): return time.monotonic() - self.t0
    def feed(self): q = asyncio.Queue(); self._subs.append(q); return q
    def user_feed(self): q = asyncio.Queue(); self._usubs.append(q); return q

    def _handle(self, op, kw):
        if op == "place":
            oid = f"o{next(self._ids)}"
            self.orders[oid] = dict(id=oid, side=kw["side"], price=round(kw["price"], 2), size=kw["size"])
            return {"id": oid, "status": "live", "fee_rate_bps": 0}
        if op == "cancel":
            done = [i for i in kw["ids"] if self.orders.pop(i, None)]
            return {"canceled": done, "not_canceled": {i: "order not found" for i in kw["ids"] if i not in done}}
        if op == "open_orders": return list(self.orders.values())
        if op == "position": return {"position": self.position, "cash": self.cash}
        raise ExchangeError(400, "unknown op")

    async def run(self, duration):
        end = self.now() + duration
        while self.now() < end:
            await asyncio.sleep(0.1)
            self.fair = min(0.95, max(0.05, self.fair + self.rng.gauss(0, 0.004)))
            for q in self._subs: q.put_nowait({"t": self.now(), "fair": self.fair})
            if self.orders and self.rng.random() < 0.05:
                o = self.orders.pop(self.rng.choice(list(self.orders)))
                s = 1 if o["side"] == "buy" else -1
                self.position += s * o["size"]; self.cash -= s * o["price"] * o["size"]
                for q in self._usubs: q.put_nowait({k: o[k] for k in ("id", "side", "price", "size")})
        print({"position": self.position, "cash": round(self.cash, 3), "open": len(self.orders)})


async def _main(path, secs):
    spec = importlib.util.spec_from_file_location("bot", path); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    ex = MockExchange(); t = asyncio.create_task(m.run_bot(ex, secs)); await ex.run(secs); t.cancel()

if __name__ == "__main__":
    asyncio.run(_main(sys.argv[1], float(sys.argv[2]) if len(sys.argv) > 2 else 15))
