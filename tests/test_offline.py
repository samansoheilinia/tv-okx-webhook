"""Offline regression tests. Credentials, positions and HTTP responses are fictional.

No network request is permitted: integration tests inject httpx.MockTransport.
Run: python -m unittest discover -s tests -v
"""
import asyncio
import json
import os
import tempfile
import time
import unittest
from datetime import datetime, timezone
from decimal import Decimal as D
from pathlib import Path
from unittest.mock import patch

import httpx
import main as m

S = "ZEC-USD_UM_XPERP-310530"


class Clock:
    def __init__(self):
        self.t = 100.0

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


def cache(fetch, clock):
    return m.AccountConfigCache(fetch, clock=clock, jitter=lambda: 0.0)


class FakeExchange:
    """Minimal synthetic exchange for state-machine tests."""
    def __init__(self, pos=0, cfg=None, mode="ok"):
        self.symbol = S
        self.step = self.minimum = D(1)
        self.maximum = D(1000)
        self.pos, self.account_config, self.mode = D(pos), cfg, mode
        self.sent, self.orders, self.pending_rows = [], {}, []
        self.settle_ccy = "USD"

    async def initialize(self):
        if self.account_config:
            await self.account_config.ensure_net()

    async def pending(self):
        return self.pending_rows

    async def position(self):
        return self.pos

    async def submit(self, order):
        self.sent.append(dict(order))
        if self.mode == "timeout":
            raise TimeoutError("synthetic")
        sz = D(order["size"])
        self.pos += sz if order["side"] == "buy" else -sz
        oid = str(len(self.sent) + 10)
        self.orders[order["cid"]] = {
            "ordId": oid, "clOrdId": order["cid"], "instId": S,
            "state": "filled", "accFillSz": str(sz), "sz": str(sz),
            "side": order["side"], "pnl": "0", "fee": "0",
            "feeCcy": "USD", "tdMode": "isolated", "posSide": "net",
            "ordType": "market", "reduceOnly": order["reduce"],
            "cTime": str(int(order["created"] * 1000)),
        }
        return {"code": "0", "data": [{"sCode": "0", "ordId": oid}]}

    async def order(self, cid):
        if cid not in self.orders:
            raise m.MissingOrder("51603")
        return self.orders[cid]

    async def resolve_missing(self, order):
        raise m.ExchangeError("synthetic missing")

    async def cancel(self, cid):
        raise AssertionError("Unexpected cancel")


def signal(target, prev, *, stamp=None, identifier="test", **extra):
    target, prev = D(target), D(prev)
    side = lambda n: "long" if n > 0 else "short" if n < 0 else "flat"
    return dict(id=identifier, action="buy" if target > prev else "sell",
                marketPosition=side(target), prevMarketPosition=side(prev),
                amount=str(abs(target - prev)),
                targetPositionSize=str(abs(target)), prevPositionSize=str(abs(prev)),
                instId=S, time=datetime.fromtimestamp(
                    stamp if stamp is not None else time.time(), timezone.utc
                ).isoformat(), **extra)


class OfflineTests(unittest.IsolatedAsyncioTestCase):
    async def test_ten_initializations_and_probe_share_one_read(self):
        count = 0

        async def fetch():
            nonlocal count
            count += 1
            await asyncio.sleep(.01)
            return [{"posMode": "net_mode"}]

        def handler(request):
            self.assertEqual(request.method, "GET")
            self.assertEqual(request.url.path, "/api/v5/public/instruments")
            rows = [{"instId": f"FAKE-{i}", "lotSz": "1", "minSz": "1",
                     "maxMktSz": "100", "settleCcy": "USD"} for i in range(10)]
            return httpx.Response(200, json={"code": "0", "data": rows})

        cfg = cache(fetch, Clock())
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            engines = [m.OKX(client, "fake", "fake", "fake", "1",
                             "https://my.okx.com", f"FAKE-{i}", "FUTURES", cfg)
                       for i in range(10)]
            await asyncio.gather(*(x.initialize() for x in engines))
            probe = m.OKX(client, "fake", "fake", "fake", "1",
                          "https://my.okx.com", "FAKE-0", "FUTURES", cfg)
            await probe.initialize()
        self.assertEqual(count, 1)
        self.assertTrue(all(x.step == D(1) for x in engines))
        await cfg.close()

    async def test_proactive_refresh_at_eight_minutes_without_new_signal(self):
        clk = Clock()
        count = 0

        async def fetch():
            nonlocal count
            count += 1
            return [{"posMode": "net_mode"}]

        cfg = cache(fetch, clk)
        await cfg.ensure_net()
        clk.advance(480)
        runner = asyncio.create_task(cfg.run())
        try:
            for _ in range(10):
                await asyncio.sleep(0)
                if count == 2:
                    break
            self.assertEqual(count, 2)
            self.assertEqual(cfg.expires_at, clk() + 600)
        finally:
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)
            await cfg.close()

    async def test_429_uses_valid_cache_and_hard_expiry_blocks_no_stampede(self):
        clk, count = Clock(), 0
        faulty = False

        async def fetch():
            nonlocal count
            count += 1
            if faulty:
                req = httpx.Request("GET", "https://example.invalid/config")
                resp = httpx.Response(429, request=req, headers={"Retry-After": "130"})
                raise httpx.HTTPStatusError("429", request=req, response=resp)
            return [{"posMode": "net_mode"}]

        cfg = cache(fetch, clk)
        await cfg.ensure_net()
        original_expiry = cfg.expires_at
        faulty = True
        clk.advance(480)
        await asyncio.gather(*(cfg.ensure_net() for _ in range(10)))
        await asyncio.shield(cfg.task)
        self.assertEqual(count, 2)
        self.assertEqual(cfg.expires_at, original_expiry)
        self.assertEqual(cfg.next_attempt, clk() + 130)
        clk.advance(121)
        result = await asyncio.gather(*(cfg.ensure_net() for _ in range(10)),
                                      return_exceptions=True)
        self.assertTrue(all(isinstance(x, m.ExchangeError) for x in result))
        self.assertEqual(count, 2)
        faulty = False
        clk.advance(9)
        await asyncio.gather(*(cfg.ensure_net() for _ in range(10)))
        self.assertEqual(count, 3)
        await cfg.close()

    async def test_cancellation_of_one_waiter_does_not_cancel_refresh(self):
        start, release = asyncio.Event(), asyncio.Event()
        count = 0

        async def fetch():
            nonlocal count
            count += 1
            start.set()
            await release.wait()
            return [{"posMode": "net_mode"}]

        cfg = cache(fetch, Clock())
        a = asyncio.create_task(cfg.ensure_net())
        b = asyncio.create_task(cfg.ensure_net())
        await start.wait()
        a.cancel()
        await asyncio.gather(a, return_exceptions=True)
        self.assertFalse(cfg.task.cancelled())
        release.set()
        await b
        self.assertEqual(count, 1)
        await cfg.close()

    async def test_mode_change_blocks_ready_worker_even_before_metadata_refresh(self):
        clk = Clock()
        mode = "net_mode"

        async def fetch():
            return [{"posMode": mode}]

        cfg = cache(fetch, clk)
        await cfg.ensure_net()
        x = FakeExchange(84, cfg)
        s = m.Store(":memory:", "test")
        e = m.Engine(s, x)
        e.ready, e.initialized_at = True, time.monotonic()
        mode = "long_short_mode"
        clk.advance(480)
        await cfg.ensure_net()  # Returns still-valid old response; refresh starts.
        await cfg.task
        s.accept(m.normalize(signal(0, 42), ""))
        with self.assertRaises(m.ExchangeError):
            await e.tick()
        self.assertFalse(x.sent)
        self.assertNotEqual(s.state["done"], s.state["version"])
        s.db.close()
        await cfg.close()

    async def test_soft_refresh_does_not_delay_full_exit(self):
        clk = Clock()
        started, release = asyncio.Event(), asyncio.Event()
        count = 0

        async def fetch():
            nonlocal count
            count += 1
            if count > 1:
                started.set()
                await release.wait()
            return [{"posMode": "net_mode"}]

        cfg = cache(fetch, clk)
        await cfg.ensure_net()
        s = m.Store(":memory:", "test")
        x = FakeExchange(84, cfg)
        e = m.Engine(s, x)
        e.ready, e.initialized_at = True, time.monotonic()
        clk.advance(480)
        s.accept(m.normalize(signal(0, 42), ""))
        try:
            await asyncio.wait_for(e.tick(), timeout=.2)
            await asyncio.wait_for(started.wait(), timeout=.2)
            self.assertFalse(cfg.task.done())
            self.assertEqual(len(x.sent), 1)
            self.assertEqual(x.sent[0]["size"], "84")
            self.assertTrue(x.sent[0]["reduce"])
        finally:
            release.set()
            await cfg.task
            s.db.close()
            await cfg.close()

    async def test_independent_account_caches_never_share_mode(self):
        async def net():
            return [{"posMode": "net_mode"}]

        async def hedge():
            return [{"posMode": "long_short_mode"}]

        a, b = cache(net, Clock()), cache(hedge, Clock())
        await a.ensure_net()
        with self.assertRaises(m.ExchangeError):
            await b.ensure_net()
        self.assertEqual(a.mode, "net_mode")
        self.assertEqual(b.mode, "long_short_mode")
        await a.close()
        await b.close()

    async def test_invalid_refresh_does_not_extend_validity(self):
        clk, rows = Clock(), [{"posMode": "net_mode"}]

        async def fetch():
            return rows

        cfg = cache(fetch, clk)
        await cfg.ensure_net()
        until = cfg.expires_at
        rows = [{"mode": "bad"}]
        clk.advance(480)
        await cfg.ensure_net()
        await cfg.task
        self.assertEqual(cfg.expires_at, until)
        self.assertEqual(cfg.mode, "net_mode")
        await cfg.close()

    async def test_exit_retained_after_expiry_then_recovered_and_full_size(self):
        clk, failed = Clock(), False

        async def fetch():
            if failed:
                raise TimeoutError("synthetic")
            return [{"posMode": "net_mode"}]

        cfg = cache(fetch, clk)
        await cfg.ensure_net()
        s = m.Store(":memory:", "test")
        x, e = FakeExchange(84, cfg), None
        e = m.Engine(s, x)
        e.ready, e.initialized_at = True, time.monotonic()
        s.accept(m.normalize(signal(0, 42, stamp=time.time() - 70), ""))
        failed = True
        clk.advance(601)
        with self.assertRaises(m.ExchangeError):
            await e.tick()
        self.assertFalse(x.sent)
        self.assertTrue(s.state["close_required"])
        self.assertNotEqual(s.state["done"], s.state["version"])
        failed = False
        clk.advance(1)
        await e.tick()
        self.assertEqual(len(x.sent), 1)
        self.assertEqual(x.sent[0]["size"], "84")
        self.assertTrue(x.sent[0]["reduce"])
        await e.tick()
        await e.tick()
        self.assertEqual(x.pos, 0)
        self.assertEqual(s.state["version"], s.state["done"])
        s.db.close()
        await cfg.close()

    async def test_existing_inflight_order_reconciles_without_fresh_config(self):
        clk, failed = Clock(), False

        async def fetch():
            if failed:
                raise TimeoutError("synthetic")
            return [{"posMode": "net_mode"}]

        cfg = cache(fetch, clk)
        s = m.Store(":memory:", "test")
        x = FakeExchange(84, cfg)
        e = m.Engine(s, x)
        s.accept(m.normalize(signal(0, 42), ""))
        await e.tick()
        self.assertTrue(s.state["active"])
        failed = True
        clk.advance(601)
        await e.tick()
        self.assertIsNone(s.state["active"])
        self.assertEqual(len(x.sent), 1)
        s.db.close()
        await cfg.close()

    async def test_reverse_closes_before_entry_with_shared_cache(self):
        async def fetch():
            return [{"posMode": "net_mode"}]

        cfg = cache(fetch, Clock())
        s = m.Store(":memory:", "test")
        x = FakeExchange(84, cfg)
        e = m.Engine(s, x)
        s.accept(m.normalize(signal(-20, 42), ""))
        await e.tick()
        self.assertTrue(x.sent[0]["reduce"])
        self.assertEqual(x.sent[0]["size"], "84")
        await e.tick()
        self.assertEqual(len(x.sent), 1)
        await e.tick()
        self.assertFalse(x.sent[1]["reduce"])
        self.assertEqual(x.pos, -20)
        s.db.close()
        await cfg.close()

    async def test_restart_reopens_sqlite_active_order_does_not_resend(self):
        async def fetch():
            return [{"posMode": "net_mode"}]

        cfg = cache(fetch, Clock())
        with tempfile.TemporaryDirectory() as d:
            path = str(Path(d) / "state.db")
            s = m.Store(path, "test")
            x = FakeExchange(84, cfg, mode="timeout")
            e = m.Engine(s, x)
            normalized = m.normalize(signal(0, 42), "")
            s.accept(normalized)
            with self.assertRaises(TimeoutError):
                await e.tick()
            cid = s.state["active"]["cid"]
            s.db.close()
            s2 = m.Store(path, "test")
            e2 = m.Engine(s2, x)
            with self.assertRaises(m.ExchangeError):
                await e2.tick()
            self.assertEqual(s2.state["active"]["cid"], cid)
            self.assertEqual(s2.accept(normalized), "duplicate")
            self.assertEqual(len(x.sent), 1)
            s2.db.close()
        await cfg.close()

    async def test_strategy_metadata_is_observability_only(self):
        stamp = time.time()
        base = signal(42, 0, stamp=stamp)
        a = m.normalize(base, "")
        b = m.normalize(dict(base, strategyId="zec-1m", strategyRevision="v05",
                             interval="1", configHash="A" * 64), "")
        bad = m.normalize(dict(base, strategyId={"secret": "not accepted"},
                               strategyRevision="bad label", interval="x" * 100,
                               configHash="not-a-hash"), "")
        self.assertEqual(a["event"], b["event"])
        self.assertEqual(a["target"], b["target"])
        self.assertEqual(a["event"], bad["event"])
        self.assertEqual(b["configHash"], "a" * 64)
        self.assertEqual([bad[k] for k in ("strategyId", "strategyRevision", "interval", "configHash")],
                         [None, None, None, None])
        s = m.Store(":memory:", "test")
        self.assertEqual(s.accept(a), "queued")
        self.assertEqual(s.accept(b), "duplicate")
        self.assertEqual(s.state["signal"]["strategyId"], None)
        s.db.close()

    async def test_metadata_labels_do_not_change_same_symbol_latest_target(self):
        s = m.Store(":memory:", "test")
        x = FakeExchange()
        e = m.Engine(s, x)
        old = m.normalize(signal(20, 0, identifier="2h", stamp=time.time() - .02,
                                 interval="120", strategyId="zec-2h"), "")
        new = m.normalize(signal(-10, 0, identifier="1m", strategyId="zec-1m", interval="1"), "")
        s.accept(old)
        s.accept(new)
        await e.tick()
        self.assertEqual(s.state["signal"]["target"], "-10")
        self.assertEqual(x.sent[0]["strategyId"], "zec-1m")
        self.assertEqual(x.sent[0]["size"], "10")
        self.assertEqual(x.sent[0]["side"], "sell")
        s.db.close()

    async def test_active_order_metadata_survives_new_signal_and_journal(self):
        s = m.Store(":memory:", "test")
        x = FakeExchange()
        e = m.Engine(s, x)
        old = m.normalize(signal(20, 0, identifier="old", stamp=time.time() - .02,
                                 strategyId="zec-2h", strategyRevision="r1",
                                 interval="120", configHash="1" * 64), "")
        new = m.normalize(signal(0, 20, identifier="new", strategyId="zec-1m"), "")
        s.accept(old)
        with self.assertLogs(m.log, level="INFO") as logs:
            await e.tick()
            s.accept(new)
            await e.tick()
        rows = [json.loads(row.split("OKX_JOURNAL_V1 ", 1)[1]) for row in logs.output
                if "OKX_JOURNAL_V1 " in row]
        self.assertEqual([row["strategyId"] for row in rows], ["zec-2h", "zec-2h"])
        self.assertEqual([row["strategyRevision"] for row in rows], ["r1", "r1"])
        self.assertEqual([row["interval"] for row in rows], ["120", "120"])
        self.assertTrue(all(row["event"] == old["event"] for row in rows))
        s.db.close()

    async def test_real_webhook_entrypoint_and_check_mock_transport(self):
        """Actual FastAPI lifecycle, webhook, workers, /check, all HTTP mocked."""
        sent, orders, count = [], {}, {"config": 0}
        pos = D(84)

        def handler(req):
            nonlocal pos
            path = req.url.path
            if path == "/api/v5/account/config":
                count["config"] += 1
                rows = [{"posMode": "net_mode"}]
            elif path == "/api/v5/public/instruments":
                rows = [{"instId": S, "lotSz": "1", "minSz": "1",
                         "maxMktSz": "1000", "settleCcy": "USD"}]
            elif path == "/api/v5/account/positions":
                rows = [{"instId": S, "pos": str(pos), "posSide": "net", "mgnMode": "isolated"}]
            elif path == "/api/v5/trade/orders-pending":
                rows = []
            elif path == "/api/v5/trade/order" and req.method == "POST":
                body = json.loads(req.content)
                sent.append(body)
                self.assertTrue(body["reduceOnly"])
                self.assertEqual(body["sz"], "84")
                pos = D(0)
                cid = body["clOrdId"]
                orders[cid] = {"ordId": "123", "clOrdId": cid, "instId": S,
                               "state": "filled", "accFillSz": "84", "avgPx": "10",
                               "fee": "0", "pnl": "0", "sz": "84", "side": "sell",
                               "reduceOnly": True}
                rows = [{"sCode": "0", "ordId": "123", "clOrdId": cid}]
            elif path == "/api/v5/trade/order":
                rows = [orders[req.url.params["clOrdId"]]]
            else:
                raise AssertionError(f"Unexpected synthetic HTTP call: {req.method} {path}")
            return httpx.Response(200, json={"code": "0", "data": rows})

        original_client = httpx.AsyncClient

        def fake_client(*args, **kwargs):
            kwargs["transport"] = httpx.MockTransport(handler)
            return original_client(*args, **kwargs)

        with tempfile.TemporaryDirectory() as d:
            env = {"OKX_API_KEY": "fictional-test-key", "OKX_SECRET_KEY": "fictional",
                   "OKX_PASSPHRASE": "fictional", "OKX_FLAG": "1", "OKX_INST_ID": S,
                   "OKX_INST_TYPE": "FUTURES", "STATE_DB": str(Path(d) / "state.db"),
                   "WEBHOOK_SECRET": "fictional-" + "x" * 32}
            with patch.dict(os.environ, env, clear=True), patch.object(m.httpx, "AsyncClient", fake_client):
                async with m.lifespan(m.app):
                    async with original_client(transport=httpx.ASGITransport(app=m.app),
                                               base_url="http://testserver") as client:
                        result = await client.post("/webhook", json=dict(signal(0, 42),
                                                   secret=env["WEBHOOK_SECRET"]))
                        self.assertEqual(result.status_code, 202)
                        check = await client.get("/check", params={"instId": S},
                                                 headers={"x-webhook-secret": env["WEBHOOK_SECRET"]})
                        self.assertEqual(check.status_code, 200)
                        for _ in range(100):
                            if m.app.state.engines[S].store.state["status"] == "target_reached":
                                break
                            await asyncio.sleep(.02)
                        self.assertEqual(m.app.state.engines[S].store.state["status"], "target_reached")
                        self.assertEqual(count["config"], 1)
                        self.assertEqual(pos, 0)
                        self.assertEqual(len(sent), 1)


if __name__ == "__main__":
    unittest.main()
