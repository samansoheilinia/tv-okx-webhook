"""TradingView -> OKX target-position bridge, multiple symbols / isolated / net.

Read README_FA.md BEFORE deployment. This service submits real orders when
OKX_FLAG=0 (same default as the original). Never run two copies for one account.
"""
import asyncio
import base64
import contextlib
import fcntl
import hashlib
import hmac
import json
import logging
import os
import sqlite3
import tempfile
import re
import random
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN, localcontext
from pathlib import Path
from urllib.parse import urlencode

import httpx
from fastapi import FastAPI, Header, HTTPException, Request

log = logging.getLogger("okx_bridge")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
D = Decimal


def number(value):
    try:
        text = str(value)
        if len(text) > 80:
            raise ValueError()
        result = D(text)
        if (not result.is_finite() or result < 0 or result > D("1e12")
                or result.as_tuple().exponent < -18):
            raise ValueError()
        return result
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError("Expected a finite, non-negative quantity") from None


def floor_size(value, step):
    with localcontext() as ctx:
        ctx.prec = 80
        return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def direction(value):
    return (value > 0) - (value < 0)


def valid_symbol(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", value):
        raise ValueError("Invalid instId")
    return value


def reference_price(value):
    """Optional analytics only. No rejection, order sizing or ID changes."""
    if type(value) not in (int, float, str):
        return None
    try:
        text = str(value)
        if not re.fullmatch(r"[0-9]{1,14}(?:[.][0-9]{1,18})?(?:[eE][+-]?[0-9]{1,2})?", text):
            return None
        px = number(text)
        return format(px, "f") if px > 0 else None
    except (ValueError, ArithmeticError):
        return None


def strategy_metadata(data):
    """Optional sanitized observability only; NEVER used for event identity,
    routing, sizing, ordering, risk limits or deciding which strategy wins.
    """
    fields = {
        "strategyId": r"[A-Za-z0-9._:-]{1,64}",
        "strategyRevision": r"[A-Za-z0-9._:-]{1,64}",
        "interval": r"[A-Za-z0-9]{1,12}",
        "configHash": r"[0-9A-Fa-f]{64}",
    }
    result = {}
    for key, pattern in fields.items():
        value = data.get(key)
        # Existing TradingView templates may send interval as an integer.
        if key == "interval" and type(value) is int:
            value = str(value)
        if isinstance(value, str) and re.fullmatch(pattern, value):
            result[key] = value.lower() if key == "configHash" else value
        else:
            result[key] = None
    return result


def normalize(data, symbol):
    """Require target semantics; never fall back to amount=1 or amount=0.01."""
    if not isinstance(data, dict):
        raise ValueError("JSON object required")
    required = ("id", "action", "marketPosition", "prevMarketPosition", "amount",
                "targetPositionSize", "prevPositionSize", "instId", "time")
    if any(key not in data for key in required):
        raise ValueError("Missing fields: use the supplied alert.json")
    valid_symbol(data["instId"])
    if symbol and data["instId"] != symbol:
        raise ValueError("instId does not match OKX_INST_ID")
    sides = {"long": 1, "short": -1, "flat": 0}
    side, prev = data["marketPosition"], data["prevMarketPosition"]
    if side not in sides or prev not in sides or data["action"] not in ("buy", "sell"):
        raise ValueError("Invalid direction/action")
    size, previous = number(data["targetPositionSize"]), number(data["prevPositionSize"])
    amount = number(data["amount"])
    if (side == "flat") != (size == 0) or (prev == "flat") != (previous == 0):
        raise ValueError("Position direction and size disagree")
    if amount <= 0 or not isinstance(data["id"], str) or not data["id"]:
        raise ValueError("Invalid order id/amount")
    stamp = datetime.fromisoformat(str(data["time"]).replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("Timestamp must include timezone")
    ts = stamp.timestamp()
    if ts > time.time() + 10:
        raise ValueError("Signal timestamp is in the future; check clocks")
    target = size * sides[side]
    before = previous * sides[prev]
    delta = target - before
    if not delta or (delta > 0) != (data["action"] == "buy"):
        raise ValueError("Action contradicts the target position transition")
    # amount is audit information, NOT the requested new position size.
    result = {key: data[key] for key in required}
    for key, value in (("amount", amount), ("targetPositionSize", size),
                       ("prevPositionSize", previous)):
        result[key] = format(value, "f")
    result["ts"] = ts
    result["target"] = format(target, "f")
    # Keep the historical event key for unit scaling, including old retries.
    try:
        multiplier = number(data.get("qtyMultiplier", 1))
        if multiplier <= 0:
            raise ValueError()
    except ValueError:
        raise ValueError("qtyMultiplier must be a finite positive decimal") from None
    if multiplier != 1:
        # Preserve raw TradingView fields for audit. Only the target drives orders.
        with localcontext() as ctx:
            ctx.prec = 64
            scaled = size * multiplier if size else D(0)
            if scaled > D("1e12"):
                raise ValueError("Scaled target exceeds the supported quantity range")
            result["target"] = format(scaled * sides[side], "f")
            result["qtyMultiplier"] = format(multiplier.normalize(), "f")
    canonical = json.dumps(result, sort_keys=True, separators=(",", ":"))
    result["event"] = hashlib.sha256(canonical.encode()).hexdigest()
    # Attach only after hashing. Do not copy alert bodies or credentials.
    result["tvClose"] = reference_price(data.get("price"))
    result["tvOrderPx"] = reference_price(data.get("strategyPrice"))
    result.update(strategy_metadata(data))
    return result


class Store:
    """All access occurs in one event loop, transactions contain no awaits."""
    def __init__(self, path, identity):
        self.db = sqlite3.connect(path, timeout=0.2)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY, value TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, ts REAL, payload TEXT)")
        row = self.db.execute("SELECT value FROM state WHERE id=1").fetchone()
        self.state = json.loads(row[0]) if row else {
            "identity": identity, "version": 0, "done": 0, "signal": None,
            "close_required": False, "active": None, "status": "idle", "error": None,
        }
        if self.state["identity"] != identity:
            raise RuntimeError("Database belongs to different credentials/mode/symbol; do not reuse it")
        self.save()

    def save(self):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO state VALUES (1, ?)",
                            (json.dumps(self.state),))

    def accept(self, signal):
        if self.db.execute("SELECT 1 FROM events WHERE id=?", (signal["event"],)).fetchone():
            return "duplicate"
        old = self.state["signal"]
        if old and old["instId"] != signal["instId"]:
            raise ValueError("This service handles one symbol; another symbol is already selected")
        if old and signal["ts"] < old["ts"]:
            return "ignored_older_signal"
        # Only the latest target owns future work. Never discard an in-flight order.
        new = dict(self.state)
        new["version"] += 1
        new["signal"] = signal
        new["status"] = "queued"
        new["close_required"] = signal["marketPosition"] == "flat"
        new["error"] = None
        new.pop("partial_guard", None)
        new["partial_retries"] = 0
        new["exit_retries"] = 0
        with self.db:
            self.db.execute("INSERT INTO events VALUES (?, ?, ?)",
                            (signal["event"], signal["ts"], json.dumps(signal)))
            self.db.execute("INSERT OR REPLACE INTO state VALUES (1, ?)", (json.dumps(new),))
        self.state.clear()
        self.state.update(new)
        return "queued"


class ExchangeError(Exception):
    pass


class MissingOrder(ExchangeError):
    pass


class AccountConfigCache:
    """One cache per credential/environment/endpoint lifespan.

    The caller binds a read-only account-config fetcher for exactly that account.
    Only a structurally valid response is cached. Refresh at 8m, hard expiry at
    10m. A single shared task prevents per-engine retries from amplifying 429s.
    Order and position data must NEVER be put in this cache.
    """
    def __init__(self, fetch, *, clock=time.monotonic, jitter=random.random):
        self.fetch = fetch
        self.clock = clock
        self.jitter = jitter
        self.mode = None
        self.expires_at = 0.0
        self.next_attempt = clock()
        self.failures = 0
        self.task = None
        self._expired_reported = False

    def _valid(self):
        return self.mode is not None and self.clock() < self.expires_at

    def _start(self):
        if self.task is None or self.task.done():
            self.task = asyncio.create_task(self._refresh(), name="okx-account-config-refresh")
        return self.task

    async def _refresh(self):
        try:
            rows = await self.fetch()
            if (not isinstance(rows, list) or len(rows) != 1
                    or not isinstance(rows[0], dict)
                    or rows[0].get("posMode") not in ("net_mode", "long_short_mode")):
                raise ExchangeError("Malformed account config")
            mode = rows[0]["posMode"]
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.failures += 1
            status = exc.response.status_code if isinstance(exc, httpx.HTTPStatusError) else None
            delay = min(30.0, 2 ** min(self.failures - 1, 5)) + self.jitter()
            if status == 429:
                try:
                    retry_after = float(exc.response.headers.get("Retry-After", "0"))
                    if 0 < retry_after < float("inf"):
                        delay = max(delay, retry_after)
                except (TypeError, ValueError):
                    pass
            self.next_attempt = self.clock() + delay
            # Log sanitized metadata only; never credentials or config content.
            log.warning("ACCOUNT_CONFIG_REFRESH_FAILED type=%s status=%s retry_s=%.1f valid=%s",
                        type(exc).__name__, status, delay, self._valid())
            self._report_expired_if_needed()
            return
        now = self.clock()
        self.mode = mode
        self.expires_at = now + 600.0
        self.next_attempt = now + 480.0
        self.failures = 0
        self._expired_reported = False
        log.info("ACCOUNT_CONFIG_REFRESHED mode=%s", mode)

    def _report_expired_if_needed(self):
        if not self._valid() and not self._expired_reported:
            log.error("ACCOUNT_CONFIG_EXPIRED new submissions blocked; queued exit retained")
            self._expired_reported = True

    def require_net_now(self):
        """Synchronous final gate immediately before recording a new order."""
        if not self._valid():
            self._report_expired_if_needed()
            raise ExchangeError("Account config unavailable or expired; retry without a new order")
        if self.mode != "net_mode":
            raise ExchangeError("Only One-way/net_mode is supported; no account settings were changed")

    async def ensure_net(self):
        # A caller cancellation cannot cancel the refresh for other engines.
        if self.clock() >= self.next_attempt:
            self._start()
        if not self._valid() and self.task is not None and not self.task.done():
            await asyncio.shield(self.task)
        self.require_net_now()

    async def run(self):
        # Refresh before a trade reaches the hard-expiry boundary.
        # On shutdown, lifespan cancels this runner and the shared task.
        while True:
            if self.clock() >= self.next_attempt:
                await asyncio.shield(self._start())
            # Report expiry even with no trading signal and during Retry-After.
            self._report_expired_if_needed()
            # Bounded idle poll also handles an early refresh triggered by an
            # engine observing an unexpected account/position mode.
            await asyncio.sleep(max(0.1, min(5.0, self.next_attempt - self.clock())))

    def request_refresh(self):
        # If healthy, a changed-position observation can request a new read.
        # Do not bypass an active failure/backoff window.
        if self.failures == 0:
            self.next_attempt = min(self.next_attempt, self.clock())

    async def close(self):
        if self.task and not self.task.done():
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)


class OKX:
    def __init__(self, client, key, secret, passphrase, flag, base, symbol, inst_type, account_config=None):
        self.client, self.key, self.secret = client, key, secret
        self.passphrase, self.flag, self.base = passphrase, flag, base
        self.symbol, self.inst_type = symbol, inst_type
        self.step = self.minimum = self.maximum = None
        self.account_config = account_config

    async def call(self, method, path, payload=None, params=None):
        if params:
            path += "?" + urlencode(params)
        body = json.dumps(payload, separators=(",", ":")) if payload is not None else ""
        stamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        signature = base64.b64encode(hmac.new(
            self.secret.encode(), (stamp + method + path + body).encode(), hashlib.sha256
        ).digest()).decode()
        headers = {"OK-ACCESS-KEY": self.key, "OK-ACCESS-SIGN": signature,
                   "OK-ACCESS-TIMESTAMP": stamp, "OK-ACCESS-PASSPHRASE": self.passphrase,
                   "Content-Type": "application/json"}
        if self.flag == "1":
            headers["x-simulated-trading"] = "1"
        if method == "POST" and path == "/api/v5/trade/order":
            headers["expTime"] = str(int((time.time() + 5) * 1000))
        start = time.monotonic()
        # No automatic POST retries: a lost response does not mean a lost order.
        response = await self.client.request(method, self.base + path, headers=headers, content=body)
        log.info("OKX_HTTP method=%s endpoint=%s status=%s elapsed_ms=%.0f", method,
                 path.split("?")[0], response.status_code, (time.monotonic() - start) * 1000)
        response.raise_for_status()
        data = response.json()
        if not isinstance(data, dict):
            raise ExchangeError("Invalid OKX response")
        return data

    async def get(self, path, **params):
        data = await self.call("GET", path, params=params)
        if path == "/api/v5/trade/order" and data.get("code") == "51603":
            raise MissingOrder("51603")
        if data.get("code") != "0" or not isinstance(data.get("data"), list):
            raise ExchangeError(f"OKX read rejected: {data.get('code')} {data.get('msg')}")
        return data["data"]

    async def ensure_net_mode(self):
        if self.account_config is not None:
            await self.account_config.ensure_net()
            return
        config = await self.get("/api/v5/account/config")
        if not config or config[0].get("posMode") != "net_mode":
            raise ExchangeError("Only One-way/net_mode is supported; no account settings were changed")

    async def initialize_instruments(self):
        async def find_instruments():
            kinds = [self.inst_type] if self.inst_type else ["FUTURES", "SWAP"]
            async def read_kind(kind):
                data = await self.call("GET", "/api/v5/public/instruments",
                                       params={"instType": kind})
                if data.get("code") == "51001":
                    return []  # Exact symbol absent in this product category.
                if data.get("code") != "0" or not isinstance(data.get("data"), list):
                    raise ExchangeError(f"Instrument lookup failed: {data.get('code')} {data.get('msg')}")
                return [dict(row, instType=kind) for row in data["data"]
                        if row.get("instId") == self.symbol]
            batches = await asyncio.gather(*(read_kind(kind) for kind in kinds))
            return [row for batch in batches for row in batch]
        instruments = await find_instruments()
        rows = [x for x in instruments if x.get("instId") == self.symbol]
        if len(rows) != 1:
            raise ExchangeError("Instrument was not found; check OKX_INST_ID and OKX_INST_TYPE")
        instrument = rows[0]
        self.inst_type = instrument["instType"]
        self.settle_ccy = instrument.get("settleCcy")
        self.step, self.minimum = number(instrument["lotSz"]), number(instrument["minSz"])
        self.maximum = number(instrument["maxMktSz"])
        if min(self.step, self.minimum, self.maximum) <= 0:
            raise ExchangeError("Invalid instrument sizing rules")
        log.info("CONFIG_VERIFIED symbol=%s lotSz=%s minSz=%s maxMktSz=%s",
                 self.symbol, self.step, self.minimum, self.maximum)

    async def initialize(self):
        await asyncio.gather(self.ensure_net_mode(), self.initialize_instruments())

    async def position(self):
        rows = await self.get("/api/v5/account/positions", instId=self.symbol)
        total = D("0")
        for row in rows:
            if row.get("instId") != self.symbol:
                continue
            size = D(row["pos"])
            if not size.is_finite():
                raise ExchangeError("Non-finite position")
            if size and (row.get("posSide") != "net" or row.get("mgnMode") != "isolated"):
                if self.account_config is not None:
                    self.account_config.request_refresh()
                raise ExchangeError("Unexpected position mode: requires isolated/net")
            total += size
        return total

    async def pending(self):
        return await self.get("/api/v5/trade/orders-pending", instId=self.symbol)

    async def order(self, cid):
        rows = await self.get("/api/v5/trade/order", instId=self.symbol, clOrdId=cid)
        if not rows:
            raise MissingOrder("Empty order lookup")
        if len(rows) != 1:
            raise ExchangeError("Order not found; acceptance remains unknown")
        return rows[0]

    async def resolve_missing(self, active):
        """Read-only fallback. Absence and position alone never prove execution."""
        cid = active["cid"]
        oid = active.get("ordId")
        if oid:
            try:
                rows = await self.get("/api/v5/trade/order", instId=self.symbol, ordId=oid)
            except MissingOrder:
                rows = []
            if rows:
                if len(rows) != 1:
                    raise ExchangeError("Ambiguous exchange ID response")
                return rows[0], "ordId"
        pending = await self.pending()
        if pending:
            if len(pending) == 1 and pending[0].get("clOrdId") == cid:
                return pending[0], "pending"
            raise ExchangeError("Other pending orders; review required")
        if not self.inst_type:
            # Read-only recovery must not depend on fresh account config.
            await self.initialize_instruments()
        age = time.time() - active["created"]
        endpoint = "orders-history-archive" if age >= 6 * 86400 else "orders-history"
        # expTime limits acceptance to five seconds. Allow for clock skew.
        params = dict(instType=self.inst_type, instId=self.symbol, limit="100",
                      begin=str(int((active["created"] - 60) * 1000)),
                      end=str(int(min(time.time(), active["created"] + 60) * 1000)))
        matches = []
        for _ in range(3):
            rows = await self.get("/api/v5/trade/" + endpoint, **params)
            matches.extend(r for r in rows if r.get("clOrdId") == cid or
                           (oid and r.get("ordId") == oid))
            if len(rows) < 100:
                break
            params["after"] = rows[-1]["ordId"]
        else:
            raise ExchangeError("History window incomplete; review required")
        if len(matches) != 1:
            raise ExchangeError("Missing or ambiguous history; review required")
        return matches[0], endpoint

    async def cancel(self, cid):
        data = await self.call("POST", "/api/v5/trade/cancel-order",
                               {"instId": self.symbol, "clOrdId": cid})
        log.warning("CANCEL_REQUEST clOrdId=%s code=%s", cid, data.get("code"))
        rows = data.get("data") or []
        if (data.get("code") != "0" or len(rows) != 1 or rows[0].get("sCode") != "0"
                or rows[0].get("clOrdId") != cid):
            raise ExchangeError("Cancel not acknowledged; order still tracked")
        # Cancellation acknowledgment is not proof of cancellation. Poll the order.

    async def submit(self, active):
        return await self.call("POST", "/api/v5/trade/order", {
            "instId": self.symbol, "tdMode": "isolated", "posSide": "net",
            "side": active["side"], "ordType": "market", "sz": active["size"],
            "reduceOnly": active["reduce"], "clOrdId": active["cid"],
        })


def journal(kind, symbol, event, version, active=None, order=None, currency=None, metadata=None):
    """Report only allow-listed fields. Missing values must not become zeros."""
    try:
        row = dict(kind=kind, symbol=symbol, event=event, version=version)
        # Keep V1 schema backward-compatible; new optional fields are null
        # for pre-change/legacy alerts and orders.
        row.update(strategy_metadata(active if active is not None else (metadata or {})))
        if active:
            row.update(clOrdId=active["cid"], side=active["side"],
                       reduceOnly=active["reduce"], tvClose=active.get("tvClose"),
                       tvOrderPx=active.get("tvOrderPx"))
        if order is not None:
            row["settleCcy"] = currency or None
            for key in ("ordId", "state", "accFillSz", "avgPx", "pnl", "fee",
                        "feeCcy", "rebate", "rebateCcy", "uTime", "fillTime"):
                value = order.get(key)
                row[key] = str(value)[:80] if isinstance(value, (str, int, float)) and value != "" else None
        log.info("OKX_JOURNAL_V1 %s", json.dumps(row, separators=(",", ":"), allow_nan=False))
    except Exception:
        # Reporting must never affect order processing.
        return


class Engine:
    def __init__(self, store, exchange, max_entry_age=60):
        self.store, self.exchange = store, exchange
        self.max_entry_age = max_entry_age
        self.wake = asyncio.Event()
        self.ready = False
        self.last_tick = time.time()
        self.initialized_at = 0.0

    def status(self, name, error=None):
        state = self.store.state
        if state["status"] != name or state["error"] != error:
            state.update(status=name, error=error)
            self.store.save()
            log.log(logging.ERROR if error else logging.INFO, "%s %s", name.upper(), error or "")

    async def settle(self):
        state = self.store.state
        active = state["active"]
        source = "direct"
        try:
            order = await self.exchange.order(active["cid"])
        except MissingOrder:
            if "missing_since" not in active:
                active["missing_since"] = time.time()
                self.store.save()
                log.warning("RECOVERY_STARTED code=51603_or_empty symbol=%s clOrdId=%s",
                            self.exchange.symbol, active["cid"])
            try:
                order, source = await self.exchange.resolve_missing(active)
            except Exception:
                # The worker backs off, but a new target never clears the hold.
                if time.time() - active["missing_since"] >= 30 and not active.get("review"):
                    active["review"] = True
                    self.store.save()
                    log.error("RECOVERY_REVIEW symbol=%s clOrdId=%s verify exchange before any action",
                              self.exchange.symbol, active["cid"])
                raise ExchangeError(f"RECOVERY_BLOCKED symbol={self.exchange.symbol} "
                                    f"clOrdId={active['cid']} unresolved order") from None
        recovering = "missing_since" in active
        if recovering:
            try:
                verified = (
                    order["instId"] == self.exchange.symbol and
                    order["clOrdId"] == active["cid"] and
                    re.fullmatch(r"[1-9][0-9]*", order["ordId"]) and
                    (not active.get("ordId") or active["ordId"] == order["ordId"]) and
                    order["side"] == active["side"] and
                    order["tdMode"] == "isolated" and order["posSide"] == "net" and
                    order["ordType"] == "market" and
                    str(order["reduceOnly"]).lower() == str(active["reduce"]).lower() and
                    number(order["sz"]) == D(active["size"]) and
                    abs(int(order["cTime"]) / 1000 - active["created"]) <= 60 and
                    number(order["accFillSz"]) <= D(active["size"]) and
                    (order["state"] != "filled" or number(order["accFillSz"]) == D(active["size"]))
                )
            except (KeyError, ValueError, TypeError, OverflowError):
                verified = False
            if not verified:
                raise ExchangeError(f"RECOVERY_CONFLICT symbol={self.exchange.symbol} clOrdId={active['cid']}")
            if source == "pending" and order["state"] not in ("live", "partially_filled"):
                raise ExchangeError("RECOVERY_CONFLICT unexpected pending status")
            if source.startswith("orders-history") and order["state"] not in ("filled", "canceled", "mmp_canceled"):
                raise ExchangeError("RECOVERY_CONFLICT unexpected historical status")
        status = order.get("state")
        if status not in ("filled", "canceled", "mmp_canceled"):
            if status not in ("live", "partially_filled"):
                raise ExchangeError("Unknown order state; reconciliation required")
            # A market order should complete promptly. Cancel lingering orders and
            # obsolete entries, then verify terminal status before any new order.
            obsolete = active["version"] != state["version"]
            if obsolete or time.time() - active["created"] > 5:
                if time.time() - active.get("cancel_at", 0) >= 1:
                    active["cancel_at"] = time.time()
                    self.store.save()
                    await self.exchange.cancel(active["cid"])
                    # Require an acknowledged bot cancellation for partial completion.
                    active["cancel_ack"] = True
                    self.store.save()
            self.status("waiting_order_terminal")
            return
        fill = number(order.get("accFillSz"))
        if (fill > D(active["size"]) or (status == "filled" and fill != D(active["size"]))
                or (order.get("clOrdId") and order["clOrdId"] != active["cid"])
                or (active.get("ordId") and order.get("ordId") != active["ordId"])):
            raise ExchangeError("RECOVERY_CONFLICT inconsistent order or fill")
        expected = D(active["before"]) + fill * (1 if active["side"] == "buy" else -1)
        actual = await self.exchange.position()
        if actual != expected:
            # Never blindly resend an entry on a stale position snapshot.
            self.status("waiting_position_confirmation",
                        f"Expected {expected}; observed {actual}; verify account if this persists")
            return
        if recovering:
            if await self.exchange.pending():
                raise ExchangeError("RECOVERY_BLOCKED pending order still visible")
            log.info("RECOVERY_VERIFIED source=%s symbol=%s clOrdId=%s state=%s",
                     source, self.exchange.symbol, active["cid"], status)
        hold = False
        if status != "filled" and active["version"] == state["version"]:
            # Acknowledged, terminal bot cancellations only. An exit never opens risk.
            counter = "exit_retries" if active["reduce"] else "partial_retries"
            retries = state.get(counter, 0)
            limit = 3 if active["reduce"] else 1
            can_finish = (status == "canceled" and active.get("cancel_ack")
                          and (fill > 0 or active["reduce"])
                          and fill < D(active["size"]) and retries < limit
                          and order.get("clOrdId") == active["cid"]
                          and order.get("instId") == self.exchange.symbol
                          and order.get("side") == active["side"]
                          and number(order.get("sz")) == D(active["size"]))
            if can_finish:
                state[counter] = retries + 1
                state["partial_guard"] = dict(position=str(actual), side=active["side"],
                                              remainder=str(D(active["size"]) - fill), reduce=active["reduce"])
            else:
                hold = True
                state["done"] = active["version"]
                state["close_required"] = False
        log.info("ORDER_CONFIRMED clOrdId=%s state=%s filled=%s position=%s",
                 active["cid"], status, fill, actual)
        state["active"] = None
        state["error"] = None
        self.store.save()
        if hold:
            self.status("exit_review" if active["reduce"] else "partial_review", f"symbol={self.exchange.symbol} clOrdId={active['cid']} no automatic retry")
        else:
            self.status("order_confirmed")
        journal("terminal", self.exchange.symbol, active.get("journal_event"), active["version"],
                active, order, getattr(self.exchange, "settle_ccy", None))

    async def submit(self, actual, size, side, reduce):
        state = self.store.state
        active = {"cid": "tv" + uuid.uuid4().hex[:30], "version": state["version"],
                  "before": str(actual), "size": str(size), "side": side,
                  "reduce": reduce, "created": time.time()}
        reference = state.get("signal") or {}
        active["journal_event"] = reference.get("event")
        active["tvClose"] = reference.get("tvClose")
        active["tvOrderPx"] = reference.get("tvOrderPx")
        active.update(strategy_metadata(reference))
        # Record BEFORE network I/O. Restart recovery requires optional persistent storage.
        active["is_remainder"] = state.pop("partial_guard", None) is not None
        state["active"] = active
        state["status"] = "submitting_close" if reduce else "submitting_entry"
        state["error"] = None
        self.store.save()
        log.info("ORDER_SUBMIT symbol=%s version=%s reduceOnly=%s side=%s size=%s clOrdId=%s",
                 self.exchange.symbol, active["version"], reduce, side, size, active["cid"])
        journal("submit", self.exchange.symbol, active.get("journal_event"), active["version"], active)
        result = await self.exchange.submit(active)
        rows = result.get("data")
        row = rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], dict) else {}
        if result.get("code") == "0" and row.get("sCode") == "0" and row.get("ordId"):
            active["ordId"] = str(row["ordId"])
            self.status("order_accepted")
            return
        # Only explicit validation / trading-rule rejection is treated as definite.
        # Timeout/server errors and malformed replies stay UNKNOWN, never resubmitted.
        code = str(row.get("sCode") or result.get("code") or "")
        if len(code) == 5 and code.startswith(("510", "511")):
            state["active"] = None
            # A definite rejection is not a timeout. Do not retry a rejected
            # order indefinitely. Keep a newer queued target intact.
            if active["version"] == state["version"]:
                state["done"] = active["version"]
                state["close_required"] = False
                if reduce:
                    log.error("EXIT_REVIEW symbol=%s clOrdId=%s rejected=%s",
                              self.exchange.symbol, active["cid"], code)
            self.initialized_at = 0.0
            self.store.save()
            raise ExchangeError(f"Order rejected {code}: {row.get('sMsg') or result.get('msg')}")
        raise ExchangeError(f"Order acceptance unknown (code={code}); checking clOrdId, NOT resending")

    async def tick(self):
        self.last_tick = time.time()
        state = self.store.state
        if not state["signal"] and not state["active"]:
            return
        if not self.exchange.symbol and state["signal"]:
            self.exchange.symbol = state["signal"]["instId"]
        if not self.exchange.symbol:
            return  # No new environment variable required: symbol comes from JSON.
        # Resolve in-flight requests BEFORE refreshing metadata.
        if state["active"]:
            active = state["active"]
            latest = state.get("signal") or {}
            wants_exit = (latest.get("marketPosition") == "flat" or
                          (latest.get("prevMarketPosition") in ("long", "short") and
                           (latest.get("marketPosition") != latest["prevMarketPosition"] or
                            D(latest["targetPositionSize"]) < D(latest["prevPositionSize"]))))
            if (wants_exit and time.time() - active["created"] >= 5
                    and active.get("exit_warned") != state["version"]):
                log.error("EXIT_WAITING symbol=%s version=%s clOrdId=%s",
                          self.exchange.symbol, state["version"], active["cid"])
                active["exit_warned"] = state["version"]
                self.store.save()
            await self.settle()
            return
        if not self.ready or time.monotonic() - self.initialized_at > 600:
            await self.exchange.initialize()
            self.ready = True
            self.initialized_at = time.monotonic()
        if state["version"] == state["done"]:
            if state["close_required"]:
                state["close_required"] = False
                self.store.save()
            return
        version = state["version"]
        config = getattr(self.exchange, "account_config", None)
        if config is not None:
            await config.ensure_net()
        actual, pending = await asyncio.gather(self.exchange.position(), self.exchange.pending())
        if version != self.store.state["version"]:
            return  # Re-read position and pending orders for the replacement target.
        if pending:
            raise ExchangeError("Untracked pending order exists on this symbol; resolve it first")
        # Reload after awaits: a new signal may have arrived while reading OKX.
        state = self.store.state
        signal = state["signal"]
        if signal is None:
            return
        raw = D(signal["target"])
        target = floor_size(raw.copy_abs(), self.exchange.step) * direction(raw)
        # Never act on a legacy sticky close flag without a current target.
        state["close_required"] = False
        guard = state.get("partial_guard")
        def stop(reason, detail):
            state["done"] = state["version"]
            state.pop("partial_guard", None)
            self.status(reason, f"symbol={self.exchange.symbol} version={state['version']} {detail}")
            self.store.save()
        if guard and actual != D(guard["position"]):
            stop("partial_review", "position changed before remainder")
            return
        reversing = bool(actual and raw and direction(actual) != direction(raw))
        reducing = bool(actual and (not raw or reversing or abs(target) < abs(actual)))
        age = time.time() - signal["ts"]
        # A strategy reduction cannot add exposure if the account is already smaller.
        source_cut = (signal.get("marketPosition") in ("long", "short")
                      and signal.get("marketPosition") == signal.get("prevMarketPosition")
                      and D(signal["targetPositionSize"]) < D(signal["prevPositionSize"]))
        if source_cut and (reversing or abs(actual) < abs(target)):
            stop("exit_review", "reduction would add or reverse exposure")
            return
        # A stale entry is not authority to reduce an unexpectedly larger position.
        exit_intent = (not raw or source_cut or
                       (signal.get("prevMarketPosition") in ("long", "short")
                        and signal.get("marketPosition") != signal["prevMarketPosition"]))
        if reducing and not exit_intent and age > self.max_entry_age:
            stop("exit_review", "expired non-exit signal would reduce exposure")
            return
        if reducing and age > self.max_entry_age:
            log.warning("DELAYED_EXIT symbol=%s version=%s age_s=%.1f", self.exchange.symbol,
                        state["version"], age)
        if not reducing and target != actual and age > self.max_entry_age:
            stop("entry_expired", f"age_s={age:.1f} actual={actual} target={target} no new exposure")
            return
        if raw and not reversing and abs(target) < self.exchange.minimum:
            state["done"] = state["version"]
            self.status("entry_blocked_below_minimum", "Target is below minSz; no minimum-size substitution")
            self.store.save()
            return
        # A reversal closes first. Opening requires a fresh subsequent tick at zero.
        delta = -actual if reversing else target - actual
        if not delta:
            state["done"] = state["version"]
            self.status("target_reached")
            journal("target", self.exchange.symbol, signal["event"], state["version"], metadata=signal)
            self.store.save()
            return
        reduce = bool(actual and direction(delta) != direction(actual))
        cap = min(abs(delta), self.exchange.maximum)
        if guard:
            if guard["reduce"] != reduce or guard["side"] != ("buy" if delta > 0 else "sell"):
                stop("partial_review", "direction changed before remainder")
                return
            cap = min(cap, D(guard["remainder"]))
        size = floor_size(cap, self.exchange.step)
        if size <= 0 or (not reduce and size < self.exchange.minimum):
            state["done"] = state["version"]
            self.status("untradeable_difference", "Difference below lotSz/minSz; no oversizing")
            self.store.save()
            return
        # No await between the final account-mode check and recording an order.
        if config is not None:
            config.require_net_now()
        await self.submit(actual, size, "buy" if delta > 0 else "sell", reduce)

    async def run(self):
        failures = 0
        while True:
            self.wake.clear()
            try:
                await self.tick()
                failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                failures += 1
                # No credentials/payload are logged. Keep close intention and order ID.
                self.status("retrying_or_reconciling", f"{type(exc).__name__}: {exc}")
            state = self.store.state
            busy = state["active"] or state["close_required"] or state["version"] != state["done"]
            fast_next = busy and state["status"] in ("order_accepted", "order_confirmed")
            delay = (min(4, 0.5 * 2 ** min(failures - 1, 3)) if failures
                     else (0 if fast_next else (0.25 if busy else 1)))
            # Error backoff is not bypassed by repeated incoming webhooks.
            if failures:
                await asyncio.sleep(delay)
            else:
                try:
                    await asyncio.wait_for(self.wake.wait(), delay)
                except asyncio.TimeoutError:
                    pass


@asynccontextmanager
async def lifespan(app):
    required = ("OKX_API_KEY", "OKX_SECRET_KEY", "OKX_PASSPHRASE")
    missing = [x for x in required if not os.getenv(x)]
    if missing:
        raise RuntimeError("Missing environment variables: " + ", ".join(missing))
    webhook_secret = os.getenv("WEBHOOK_SECRET", "")
    if webhook_secret and len(webhook_secret) < 32:
        raise RuntimeError("Use a separate random WEBHOOK_SECRET of at least 32 characters")
    flag = os.getenv("OKX_FLAG", "0")
    kind = os.getenv("OKX_INST_TYPE", "")
    if flag not in ("0", "1") or kind not in ("", "FUTURES", "SWAP"):
        raise RuntimeError("Invalid OKX_FLAG / OKX_INST_TYPE")
    max_age = float(os.getenv("MAX_ENTRY_AGE_SECONDS", "60"))
    if not 1 <= max_age <= 3600:
        raise RuntimeError("MAX_ENTRY_AGE_SECONDS must be between 1 and 3600")
    base = os.getenv("OKX_BASE_URL", "https://my.okx.com").rstrip("/")
    if base not in ("https://my.okx.com", "https://www.okx.com", "https://app.okx.com"):
        raise RuntimeError("Unapproved OKX_BASE_URL")
    symbol = os.getenv("OKX_INST_ID", "")
    if symbol:
        valid_symbol(symbol)
    state_path = os.getenv("STATE_DB", "").strip()
    persistent = bool(state_path and state_path != ":memory:")
    if persistent:
        path = Path(state_path)
        if not path.is_absolute() or not path.parent.is_dir():
            raise RuntimeError("Optional STATE_DB is invalid: correct it or remove it for memory mode")
    identity = hashlib.sha256((os.environ["OKX_API_KEY"] + flag + base + symbol).encode()).hexdigest()
    # The default is RAM only. This lock file is NOT a database or a paid disk.
    lock_path = (state_path + ".lock" if persistent else
                 str(Path(tempfile.gettempdir()) / ("okx_bridge_" + identity[:24] + ".lock")))
    lock = open(lock_path, "a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        raise RuntimeError("Another worker is running; use exactly one process") from None
    store = Store(state_path if persistent else ":memory:", identity)
    app.state.secret = webhook_secret
    app.state.symbol = symbol
    app.state.storage = "file" if persistent else "memory"
    if not persistent:
        log.warning("MEMORY_MODE: restart clears queued signals and order tracking")
    if not webhook_secret:
        log.warning("WEBHOOK_AUTH_DISABLED: original behavior retained; keep webhook URL private")
    # Reuse TCP/TLS connections. Separate connect/read timeouts from webhook ACK.
    async with httpx.AsyncClient(timeout=httpx.Timeout(4, connect=2, pool=1),
                                 limits=httpx.Limits(max_connections=4, max_keepalive_connections=4,
                                                    keepalive_expiry=60)) as client:
        app.state.client = client
        # Explicit set of requested products; arbitrary alert text cannot create workers.
        supported = {
            "SOXL-USD_UM_XPERP-310627", "UNI-USD_UM_XPERP-310718",
            "ETH-USD_UM_XPERP-310404", "SOL-USD_UM_XPERP-310404",
            "OKB-USD_UM_XPERP-311003", "PEPE-USD_UM_XPERP-310404",
            "NEAR-USD_UM_XPERP-310613", "DOGE-USD_UM_XPERP-310404",
            "HYPE-USD_UM_XPERP-310523", "ZEC-USD_UM_XPERP-310530",
        }
        legacy = store.state["signal"]
        primary = legacy["instId"] if legacy else (symbol or "SOXL-USD_UM_XPERP-310627")
        supported.add(valid_symbol(primary))
        if symbol:
            supported.add(symbol)
        engines, tasks = {}, {}
        app.state.engines, app.state.tasks = engines, tasks
        # Construct only one account cache for all engines and /check. The
        # binding cannot cross account credentials, demo/live mode, or base URL.
        account_reader = OKX(client, os.environ["OKX_API_KEY"], os.environ["OKX_SECRET_KEY"],
                             os.environ["OKX_PASSPHRASE"], flag, base, primary, kind)
        config = AccountConfigCache(lambda: account_reader.get("/api/v5/account/config"))
        config_task = asyncio.create_task(config.run(), name="okx-account-config")
        app.state.account_config = config
        try:
            for instrument in sorted(supported):
                if instrument == primary:
                    ledger = store  # Resume the original single-symbol database.
                else:
                    ledger = Store(state_path + "." + instrument if persistent else ":memory:",
                                   identity + ":" + instrument)
                exchange = OKX(client, os.environ["OKX_API_KEY"], os.environ["OKX_SECRET_KEY"],
                               os.environ["OKX_PASSPHRASE"], flag, base, instrument, kind, config)
                engine = Engine(ledger, exchange, max_age)
                engines[instrument] = engine
                tasks[instrument] = asyncio.create_task(engine.run(), name=instrument)
            app.state.engine = engines[primary]
            log.info("MULTI_SYMBOL_READY symbols=%d storage=%s", len(engines), app.state.storage)
            yield
        finally:
            for task in tasks.values():
                task.cancel()
            config_task.cancel()
            await asyncio.gather(*tasks.values(), config_task, return_exceptions=True)
            await config.close()
            for engine in engines.values():
                if engine.store is not store:
                    engine.store.db.close()
            store.db.close()
            lock.close()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def home():
    # Liveness only: an OKX outage must not cause a restart loop.
    if any(task.done() for task in app.state.tasks.values()):
        raise HTTPException(503, "Worker stopped")
    return {"status": "running", "worker": "alive", "mode": "multi_symbol", "storage": app.state.storage}


@app.get("/status")
async def status(x_webhook_secret: str = Header(default=""), instId: str = ""):
    if not app.state.secret or not hmac.compare_digest(x_webhook_secret.encode(), app.state.secret.encode()):
        raise HTTPException(401, "Unauthorized")
    engine = app.state.engines.get(instId) if instId else app.state.engine
    if engine is None:
        raise HTTPException(422, "Unknown instId")
    return {"ready": engine.ready, "last_tick": engine.last_tick, **engine.store.state}


@app.post("/webhook", status_code=202, openapi_extra={
    "requestBody": {"required": True, "content": {"application/json": {
        "schema": {"type": "object"}, "example": {"test": True}
    }}}
})
async def webhook(request: Request):
    # No exchange I/O: acknowledge after recording (RAM by default, disk optional).
    start = time.monotonic()
    body = await request.body()
    if len(body) > 16384:
        raise HTTPException(413, "Payload too large")
    try:
        data = json.loads(body)
        if isinstance(data, dict) and isinstance(data.get("qtyMultiplier"), float):
            # Preserve the exact JSON decimal without changing legacy event hashes.
            data["qtyMultiplier"] = json.loads(body, parse_float=str)["qtyMultiplier"]
    except (ValueError, UnicodeDecodeError):
        raise HTTPException(400, "Invalid JSON") from None
    if not isinstance(data, dict):
        raise HTTPException(400, "JSON object required")
    if app.state.secret:
        supplied = data.get("secret", "")
        if not isinstance(supplied, str) or not hmac.compare_digest(
                supplied.encode(), app.state.secret.encode()):
            raise HTTPException(401, "Invalid webhook secret")
    if data.get("test") is True:
        log.info("TEST_SIGNAL_RECEIVED: no order was queued or submitted")
        return {"status": "test_received", "order_sent": False}
    try:
        signal = normalize(data, "")
        if signal["instId"] not in app.state.engines:
            raise ValueError("instId is not in the configured symbol list")
    except (ValueError, TypeError, KeyError, OverflowError) as exc:
        log.warning("VALIDATION_FAILED reason=%s", exc)
        raise HTTPException(422, str(exc)) from None
    engine = app.state.engines[signal["instId"]]
    if app.state.tasks[signal["instId"]].done():
        raise HTTPException(503, "Worker stopped")
    try:
        result = engine.store.accept(signal)
    except ValueError as exc:
        log.warning("VALIDATION_FAILED reason=%s", exc)
        raise HTTPException(422, str(exc)) from None
    except sqlite3.Error:
        raise HTTPException(503, "Signal was NOT recorded; state storage unavailable") from None
    engine.wake.set()
    journal(result, signal["instId"], signal["event"],
            engine.store.state["version"] if result == "queued" else None, metadata=signal)
    log.info("SIGNAL_%s event=%s target=%s ack_ms=%.1f signal_age_ms=%.0f",
             result.upper(), signal["event"][:12], signal["target"],
             (time.monotonic() - start) * 1000, (time.time() - signal["ts"]) * 1000)
    return {"status": result, "event": signal["event"], "execution": "asynchronous"}


@app.get("/check")
async def check(instId: str = "", x_webhook_secret: str = Header(default="")):
    """Read-only connection check. NEVER submits or queues an order."""
    if app.state.secret and not hmac.compare_digest(
            x_webhook_secret.encode(), app.state.secret.encode()):
        raise HTTPException(401, "Invalid webhook secret")
    try:
        symbol = valid_symbol(instId or app.state.symbol)
    except ValueError as exc:
        log.warning("VALIDATION_FAILED reason=%s", exc)
        raise HTTPException(422, str(exc)) from None
    source = app.state.engine.exchange
    probe = OKX(app.state.client, source.key, source.secret, source.passphrase,
                source.flag, source.base, symbol, os.getenv("OKX_INST_TYPE", ""),
                app.state.account_config)
    try:
        await probe.initialize()
        # Verify private position-read permission too; never expose account sizes.
        await probe.position()
    except (ExchangeError, httpx.HTTPError, ValueError, KeyError) as exc:
        log.error("CONNECTION_CHECK_FAILED %s", exc)
        raise HTTPException(502, "Read-only OKX check failed; inspect Render logs") from None
    return {"status": "ok", "order_sent": False, "instId": symbol,
            "instType": probe.inst_type, "positionMode": "net_mode",
            "lotSz": str(probe.step), "minSz": str(probe.minimum)}
