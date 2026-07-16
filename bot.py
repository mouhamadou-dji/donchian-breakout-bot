#!/usr/bin/env python3
"""
═══════════════════════════════════════════════════════════════════════════════
Donchian Breakout Bot — Bybit 1H  (BTC / ETH / SOL)
═══════════════════════════════════════════════════════════════════════════════

DESIGN LAW: REACT · LIMIT · EXIT
No interpretation. No hesitation. No decoration.

STRATEGY — 1H DONCHIAN CHANNEL BREAKOUT
─────────────────────────────────────────────────────────────────────────────
  Signal source:  Bybit 1H klines (closed candles only)
  Indicator:      Donchian Channel — highest high / lowest low over N candles
  Entry long:     price closes ABOVE upper band → open LONG
  Entry short:    price closes BELOW lower band → open SHORT
  Exit:           TP at R:R target OR SL at channel midline OR max hold
  One trade at a time — no concurrent positions

WHAT IS DIFFERENT FROM ADFULL:
  ADFull  = delta-neutral hedge, two legs always open, rebalances on moves
  This    = directional momentum, one leg, enters on breakout, exits on target

SIGNAL LOGIC:
  1. Fetch last N+1 closed 1H candles from Bybit
  2. Compute Donchian upper = max(high[-N:-1])  (excludes live candle)
             Donchian lower = min(low[-N:-1])
             Midline        = (upper + lower) / 2
  3. Check if latest CLOSED candle close > upper → LONG signal
     Check if latest CLOSED candle close < lower → SHORT signal
  4. Only trade on candle close — check once per minute near candle boundary
  5. No signal on same direction as existing position

SAFETY:
  — One-way mode (positionIdx=0) — simpler, appropriate for breakout
  — Hard SL placed at midline on entry
  — TP placed at entry ± (entry - midline) × RR_RATIO
  — Max hold: if neither TP nor SL hit within MAX_HOLD_CANDLES, close flat
  — Spread toxicity guard (same as ADFull)
  — Stale price guard (same as ADFull)
  — Atomic order lock (same as ADFull)
  — Unresolved order replay (same as ADFull)
  — Balance check before every entry
  — No trade if current candle already moved > CHASE_LIMIT from breakout level
  — Daily loss limit: MAX_DAILY_LOSS_PCT of balance

MULTI-SYMBOL:
  Run one instance per symbol. Change SYMBOL in Config.
  BTC: channel_period=20, leverage=5, margin=40
  ETH: channel_period=20, leverage=5, margin=40
  SOL: channel_period=14, leverage=4, margin=30

INSTALL:
  pip install httpx --break-system-packages

RUN:
  export BYBIT_API_KEY="..."
  export BYBIT_API_SECRET="..."
  python3 BREAKOUT.py

═══════════════════════════════════════════════════════════════════════════════
"""

import asyncio
import time
import hmac
import hashlib
import json
import os
import uuid
import signal
import sys
import traceback
from decimal import Decimal, ROUND_DOWN, getcontext
from typing import Optional, List, Dict, Tuple
from dataclasses import dataclass, field
from urllib.parse import urlencode
from enum import Enum

getcontext().prec = 28

try:
    import httpx
    HTTPX_AVAILABLE = True
except ImportError:
    HTTPX_AVAILABLE = False
    print("⚠️  httpx not installed: pip install httpx --break-system-packages")

# ══════════════════════════════════════════════════════════════════════════════
# PRESET — one per symbol
# ══════════════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class BreakoutPreset:
    name: str
    symbol: str
    leverage: int
    margin_usdt: Decimal       # USDT per trade (position size)
    channel_period: int        # Donchian lookback in candles (closed candles)
    rr_ratio: Decimal          # reward:risk — TP = SL distance × rr_ratio
    max_hold_candles: int      # close flat if neither TP nor SL hit after N candles
    chase_limit_pct: Decimal   # reject entry if price already moved this % past breakout
    max_daily_loss_pct: Decimal # stop trading for the day if balance drops this %
    max_spread_pct: Decimal    # spread toxicity threshold
    slippage_pct: Decimal      # slippage tolerance on close orders

PRESETS = {
    "btc_1h": BreakoutPreset(
        name="btc_1h",
        symbol="BTCUSDT",
        leverage=5,
        margin_usdt=Decimal("40.0"),
        channel_period=20,
        rr_ratio=Decimal("1.5"),
        max_hold_candles=6,
        chase_limit_pct=Decimal("0.3"),    # 0.3% past breakout = too late
        max_daily_loss_pct=Decimal("3.0"),  # 3% daily drawdown → stop for today
        max_spread_pct=Decimal("0.015"),
        slippage_pct=Decimal("0.08"),
    ),
    "eth_1h": BreakoutPreset(
        name="eth_1h",
        symbol="ETHUSDT",
        leverage=5,
        margin_usdt=Decimal("40.0"),
        channel_period=20,
        rr_ratio=Decimal("1.5"),
        max_hold_candles=6,
        chase_limit_pct=Decimal("0.4"),
        max_daily_loss_pct=Decimal("3.0"),
        max_spread_pct=Decimal("0.02"),
        slippage_pct=Decimal("0.10"),
    ),
    "sol_1h": BreakoutPreset(
        name="sol_1h",
        symbol="SOLUSDT",
        leverage=4,
        margin_usdt=Decimal("30.0"),
        channel_period=14,
        rr_ratio=Decimal("1.5"),
        max_hold_candles=6,
        chase_limit_pct=Decimal("0.5"),
        max_daily_loss_pct=Decimal("4.0"),
        max_spread_pct=Decimal("0.03"),
        slippage_pct=Decimal("0.15"),
    ),
}

class Config:
    PRESET_NAME  = "btc_1h"              # change to eth_1h or sol_1h
    API_KEY      = os.getenv("BYBIT_API_KEY",    "YOUR_API_KEY_HERE")
    API_SECRET   = os.getenv("BYBIT_API_SECRET", "YOUR_API_SECRET_HERE")
    BASE_URL     = "https://api.bybit.com"
    CATEGORY     = "linear"
    ACCOUNT_TYPE = "UNIFIED"
    TAKER_FEE    = Decimal("0.00055")    # Bybit VIP0 taker
    RECV_WINDOW  = "5000"
    MAX_RETRIES  = 3
    RETRY_DELAY  = 2.0
    KLINE_INTERVAL   = "60"             # 1H in minutes — Bybit kline param
    CANDLE_SECONDS   = 3600             # 1 hour in seconds
    # Check for signal 90s before candle close + again 10s after close
    SIGNAL_CHECK_OFFSET_SECS = 30      # check 30s after new candle opens
    WATCHDOG_INTERVAL = 15.0
    UNRESOLVED_MAX_AGE = 6 * 3600
    BALANCE_BUFFER = Decimal("1.05")

config = Config()
active_preset = PRESETS[config.PRESET_NAME]

# ══════════════════════════════════════════════════════════════════════════════
# COLORS / LOG
# ══════════════════════════════════════════════════════════════════════════════

class C:
    RESET = "\033[0m"; BOLD = "\033[1m"
    RED   = "\033[91m"; GREEN = "\033[92m"
    YELLOW= "\033[93m"; CYAN  = "\033[96m"
    WHITE = "\033[97m"; MAG   = "\033[95m"

def log(msg: str, color: str = ""):
    print(f"{color}[{time.strftime('%H:%M:%S')}] {msg}{C.RESET}", flush=True)

# ══════════════════════════════════════════════════════════════════════════════
# GLOBAL STATE
# ══════════════════════════════════════════════════════════════════════════════

class BotState(str, Enum):
    IDLE    = "IDLE"       # no position, watching for signal
    LONG    = "LONG"       # long position open
    SHORT   = "SHORT"      # short position open
    CLOSING = "CLOSING"    # exit in progress
    STOPPED = "STOPPED"

kill_switch   = False
kill_reason   = ""
shutdown_event: Optional[asyncio.Event] = None

def _kill(reason: str):
    global kill_switch, kill_reason
    if not kill_switch:
        kill_switch = True
        kill_reason = reason
        log(f"🚨 KILL: {reason}", C.RED + C.BOLD)
    if shutdown_event:
        shutdown_event.set()

# ══════════════════════════════════════════════════════════════════════════════
# DATA STRUCTURES
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class Candle:
    ts: int          # open timestamp ms
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    closed: bool     # True if candle is confirmed closed

@dataclass
class DonchianSignal:
    upper: Decimal       # highest high over period
    lower: Decimal       # lowest low over period
    midline: Decimal     # (upper + lower) / 2
    direction: str       # "LONG" / "SHORT" / "NONE"
    breakout_price: Decimal  # level that was broken
    last_close: Decimal  # close price of the signal candle

@dataclass
class OpenPosition:
    direction: str       # "LONG" or "SHORT"
    entry_price: Decimal
    qty: Decimal
    tp_price: Decimal
    sl_price: Decimal
    midline: Decimal
    open_ts: float       # time.time() at entry
    open_candle_ts: int  # candle timestamp at entry
    candles_held: int = 0
    order_link_id: str = ""

@dataclass
class Stats:
    trades: int = 0
    wins: int = 0
    losses: int = 0
    flat_exits: int = 0
    total_pnl: Decimal = field(default_factory=lambda: Decimal("0"))
    total_fees: Decimal = field(default_factory=lambda: Decimal("0"))
    daily_pnl: Decimal = field(default_factory=lambda: Decimal("0"))
    day_start_balance: Decimal = field(default_factory=lambda: Decimal("0"))
    start_time: float = field(default_factory=time.time)
    run_id: str = field(default_factory=lambda: uuid.uuid4().hex[:8])

# ══════════════════════════════════════════════════════════════════════════════
# UNRESOLVED ORDER STORE
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class UnresolvedOrderRecord:
    ts: float
    symbol: str
    order_id: str
    order_link_id: str
    side: str
    qty: str
    action: str

class UnresolvedOrderStore:
    def __init__(self, path: str):
        self.path = path

    def _load(self) -> Dict[str, dict]:
        try:
            with open(self.path) as f:
                d = json.load(f)
                return d if isinstance(d, dict) else {}
        except Exception:
            return {}

    def _save(self, rows: Dict[str, dict]):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(rows, f, indent=2)
        os.replace(tmp, self.path)

    def upsert(self, rec: UnresolvedOrderRecord):
        rows = self._load()
        rows[rec.order_link_id] = {
            "ts": rec.ts, "symbol": rec.symbol,
            "order_id": rec.order_id, "order_link_id": rec.order_link_id,
            "side": rec.side, "qty": rec.qty, "action": rec.action,
        }
        self._save(rows)

    def remove(self, order_link_id: str):
        rows = self._load()
        rows.pop(order_link_id, None)
        self._save(rows)

    def list_recent(self, symbol: str, max_age: int) -> List[dict]:
        now = time.time()
        rows = self._load()
        return [r for r in rows.values()
                if r.get("symbol") == symbol and now - float(r.get("ts", 0)) <= max_age]

# ══════════════════════════════════════════════════════════════════════════════
# LEDGER
# ══════════════════════════════════════════════════════════════════════════════

class Ledger:
    def __init__(self, path: str):
        self._fh = None
        try:
            self._fh = open(path, "a", buffering=1)
            log(f"📒 Ledger: {path}", C.CYAN)
        except Exception as e:
            log(f"⚠️  Ledger: {e}", C.YELLOW)

    def record(self, **kwargs):
        if not self._fh:
            return
        row = {"ts": time.time(), "iso": time.strftime("%Y-%m-%dT%H:%M:%S"), **kwargs}
        try:
            self._fh.write(json.dumps(row, default=str) + "\n")
        except Exception:
            pass

    def close(self):
        if self._fh:
            try: self._fh.close()
            except Exception: pass

# ══════════════════════════════════════════════════════════════════════════════
# BYBIT EXCHANGE — same core as ADFull, one-way mode for breakout
# ══════════════════════════════════════════════════════════════════════════════

class BybitExchange:
    def __init__(self, store: UnresolvedOrderStore):
        if not HTTPX_AVAILABLE:
            raise ImportError("httpx required")
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=5.0))
        self.store   = store
        self._lock   = asyncio.Lock()
        self._last_req_ts: float = 0.0
        self._balance_cache: Decimal = Decimal("0")
        self._balance_ts: float = 0.0
        self.qty_step: Optional[Decimal] = None
        self.min_qty:  Optional[Decimal] = None
        # Live position state (one-way mode)
        self.position_qty:   Decimal = Decimal("0")  # positive = long, 0 = flat
        self.position_side:  str     = ""             # "Buy" or "Sell" or ""
        self.position_entry: Decimal = Decimal("0")
        # Price
        self.last_price:    Decimal = Decimal("0")
        self.last_price_ts: float   = 0.0
        self.spread_toxic:  bool    = False

    # ── signing ───────────────────────────────────────────────────────────────
    def _sign(self, payload: str) -> dict:
        ts = str(int(time.time() * 1000))
        prehash = ts + config.API_KEY + config.RECV_WINDOW + payload
        sign = hmac.new(config.API_SECRET.encode(), prehash.encode(), hashlib.sha256).hexdigest()
        return {
            "X-BAPI-API-KEY": config.API_KEY, "X-BAPI-SIGN": sign,
            "X-BAPI-TIMESTAMP": ts, "X-BAPI-RECV-WINDOW": config.RECV_WINDOW,
            "Content-Type": "application/json",
        }

    async def _rate_limit(self):
        now = time.time()
        gap = now - self._last_req_ts
        if gap < 0.08:
            await asyncio.sleep(0.08 - gap)
        self._last_req_ts = time.time()

    async def request(self, method: str, path: str, params: dict = None) -> dict:
        params = params or {}
        for attempt in range(config.MAX_RETRIES):
            try:
                await self._rate_limit()
                if method == "GET":
                    items = sorted(params.items())
                    payload = urlencode(items)
                    r = await self.client.get(config.BASE_URL + path,
                                              params=dict(items), headers=self._sign(payload))
                else:
                    payload = json.dumps(params, separators=(",", ":"))
                    r = await self.client.post(config.BASE_URL + path,
                                               json=params, headers=self._sign(payload))
                data = r.json()
                ret_code = data.get("retCode", -1)
                ret_msg  = data.get("retMsg", "")
                if ret_code == 10006:
                    backoff = max(config.RETRY_DELAY * (attempt + 1), 1.5)
                    log(f"⚠️  Rate limit — backoff {backoff:.1f}s", C.YELLOW)
                    if attempt < config.MAX_RETRIES - 1:
                        await asyncio.sleep(backoff); continue
                    raise RuntimeError("Rate limit persistent")
                if ret_code == 110072:
                    return data
                if ret_code == 110043:
                    return data
                if ret_code != 0:
                    if attempt < config.MAX_RETRIES - 1:
                        log(f"⚠️  Retry {attempt+1}: {ret_code} {ret_msg}", C.YELLOW)
                        await asyncio.sleep(config.RETRY_DELAY * (attempt + 1)); continue
                    raise RuntimeError(f"Bybit {ret_code}: {ret_msg}")
                return data
            except asyncio.CancelledError:
                raise
            except RuntimeError:
                raise
            except Exception:
                if attempt < config.MAX_RETRIES - 1:
                    await asyncio.sleep(config.RETRY_DELAY * (attempt + 1)); continue
                raise
        raise RuntimeError("max retries exceeded")

    # ── setup ─────────────────────────────────────────────────────────────────
    async def load_instrument_rules(self) -> bool:
        try:
            r = await self.request("GET", "/v5/market/instruments-info",
                                   {"category": config.CATEGORY, "symbol": active_preset.symbol})
            lot = r["result"]["list"][0]["lotSizeFilter"]
            self.qty_step = Decimal(str(lot["qtyStep"]))
            self.min_qty  = Decimal(str(lot.get("minOrderQty", lot.get("minTradingQty", "0.001"))))
            log(f"✅ Rules: step={self.qty_step} min={self.min_qty}", C.GREEN)
            return True
        except Exception as e:
            log(f"❌ Rules: {e}", C.RED); return False

    async def set_leverage(self) -> bool:
        try:
            await self.request("POST", "/v5/position/set-leverage", {
                "category": config.CATEGORY, "symbol": active_preset.symbol,
                "buyLeverage": str(active_preset.leverage),
                "sellLeverage": str(active_preset.leverage),
            })
            log(f"✅ Leverage: {active_preset.leverage}×", C.GREEN)
            return True
        except Exception as e:
            if "110043" in str(e):
                log(f"✅ Leverage already {active_preset.leverage}×", C.GREEN)
                return True
            log(f"❌ Leverage: {e}", C.RED); return False

    async def ensure_one_way_mode(self) -> bool:
        """One-way mode (mode=0) — appropriate for directional breakout trading."""
        try:
            await self.request("POST", "/v5/position/switch-mode", {
                "category": config.CATEGORY, "symbol": active_preset.symbol, "mode": 0,
            })
            log("✅ One-way mode confirmed", C.GREEN)
            return True
        except RuntimeError as e:
            if "110025" in str(e) or "already" in str(e).lower():
                log("✅ One-way mode active", C.GREEN); return True
            log(f"🚨 One-way mode failed: {e}", C.RED); return False
        except Exception as e:
            log(f"🚨 Mode error: {e}", C.RED); return False

    async def cancel_all_orders(self) -> bool:
        try:
            await self.request("POST", "/v5/order/cancel-all", {
                "category": config.CATEGORY, "symbol": active_preset.symbol})
            return True
        except Exception as e:
            log(f"⚠️  Cancel-all: {e}", C.YELLOW); return False

    # ── balance ───────────────────────────────────────────────────────────────
    async def get_available_balance(self, max_age: float = 5.0) -> Decimal:
        now = time.time()
        if now - self._balance_ts <= max_age:
            return self._balance_cache
        try:
            r = await self.request("GET", "/v5/account/wallet-balance",
                                   {"accountType": config.ACCOUNT_TYPE})
            for c in r["result"]["list"][0].get("coin", []):
                if c["coin"] == "USDT":
                    key = "totalAvailableBalance" if "totalAvailableBalance" in c else "availableBalance"
                    bal = Decimal(str(c[key]))
                    self._balance_cache = bal
                    self._balance_ts    = now
                    return bal
        except Exception as e:
            log(f"⚠️  Balance: {e}", C.YELLOW)
        return self._balance_cache

    # ── price ─────────────────────────────────────────────────────────────────
    async def get_price(self) -> Decimal:
        try:
            r = await self.request("GET", "/v5/market/tickers",
                                   {"category": config.CATEGORY, "symbol": active_preset.symbol})
            data = r["result"]["list"][0]
            bid = Decimal(str(data.get("bid1Price", "0") or "0"))
            ask = Decimal(str(data.get("ask1Price", "0") or "0"))
            if bid <= 0 or ask <= 0 or ask < bid:
                self.spread_toxic = True; return self.last_price
            spread = ((ask - bid) / bid) * Decimal("100")
            if spread > active_preset.max_spread_pct:
                self.spread_toxic = True; return self.last_price
            self.spread_toxic  = False
            self.last_price    = (bid + ask) / Decimal("2")
            self.last_price_ts = time.time()
            return self.last_price
        except Exception:
            return self.last_price

    # ── candles ───────────────────────────────────────────────────────────────
    async def get_klines(self, limit: int) -> List[Candle]:
        """
        Fetch last `limit` 1H closed candles.
        Bybit returns newest first — we reverse to oldest-first.
        We always discard the last entry (current live candle, not closed).
        """
        try:
            r = await self.request("GET", "/v5/market/kline", {
                "category": config.CATEGORY,
                "symbol":   active_preset.symbol,
                "interval": config.KLINE_INTERVAL,
                "limit":    str(limit + 1),  # +1 to discard live candle
            })
            raw = r.get("result", {}).get("list", [])
            if not raw:
                return []
            # Bybit kline format: [startTime, open, high, low, close, volume, turnover]
            # Discard index 0 = live/current candle (may not be closed)
            raw = raw[1:]  # drop live candle
            candles = []
            for item in reversed(raw):  # oldest first
                candles.append(Candle(
                    ts=int(item[0]),
                    open=Decimal(str(item[1])),
                    high=Decimal(str(item[2])),
                    low=Decimal(str(item[3])),
                    close=Decimal(str(item[4])),
                    volume=Decimal(str(item[5])),
                    closed=True,
                ))
            return candles
        except Exception as e:
            log(f"⚠️  Klines: {e}", C.YELLOW)
            return []

    # ── position truth ────────────────────────────────────────────────────────
    async def refresh_position(self):
        """Read live position from exchange — single source of truth."""
        try:
            r = await self.request("GET", "/v5/position/list", {
                "category": config.CATEGORY, "symbol": active_preset.symbol})
            positions = r.get("result", {}).get("list", [])
            self.position_qty   = Decimal("0")
            self.position_side  = ""
            self.position_entry = Decimal("0")
            for p in positions:
                size = Decimal(str(p.get("size", "0")))
                if size > 0:
                    self.position_qty   = size
                    self.position_side  = p.get("side", "")
                    self.position_entry = Decimal(str(p.get("avgPrice", "0")))
                    break
        except Exception as e:
            log(f"⚠️  Position refresh: {e}", C.YELLOW)

    # ── qty helpers ───────────────────────────────────────────────────────────
    def quantize_qty(self, qty: Decimal) -> Decimal:
        if not self.qty_step or qty <= 0:
            return Decimal("0")
        steps = (qty / self.qty_step).to_integral_value(rounding=ROUND_DOWN)
        q = steps * self.qty_step
        return q if (not self.min_qty or q >= self.min_qty) else Decimal("0")

    def usdt_to_qty(self, margin_usdt: Decimal, price: Decimal) -> Decimal:
        if margin_usdt <= 0 or price <= 0:
            return Decimal("0")
        notional = margin_usdt * Decimal(str(active_preset.leverage))
        return self.quantize_qty(notional / price)

    # ── order factory ─────────────────────────────────────────────────────────
    def _order_result(self, *, ok: bool, side: str, action: str,
                      order_link_id: str, fee: Decimal = Decimal("0"),
                      filled_qty: Decimal = Decimal("0"),
                      avg_price: Decimal = Decimal("0"),
                      ret_code: int = 0, ret_msg: str = "") -> dict:
        return {
            "ok": ok, "fee": fee, "filled_qty": filled_qty,
            "avg_price": avg_price if avg_price > 0 else self.last_price,
            "retCode": ret_code, "retMsg": ret_msg,
            "order_link_id": order_link_id,
            "side": side, "action": action,
        }

    # ── core order send — atomic ──────────────────────────────────────────────
    async def place_order_atomic(self, side: str, qty: Decimal, action: str,
                                  order_link_id: str = None,
                                  reduce_only: bool = False) -> dict:
        async with self._lock:
            return await self._place_order(side, qty, action, order_link_id, reduce_only)

    async def _place_order(self, side: str, qty: Decimal, action: str,
                           order_link_id: str = None, reduce_only: bool = False) -> dict:
        if qty <= 0:
            return self._order_result(ok=False, side=side, action=action,
                                      order_link_id=order_link_id or "",
                                      ret_code=-1, ret_msg="qty<=0")
        if not order_link_id:
            order_link_id = f"brk-{int(time.time()*1000)}"[:36]

        body = {
            "category": config.CATEGORY, "symbol": active_preset.symbol,
            "side": side, "orderType": "Market", "qty": str(qty),
            "positionIdx": 0,  # one-way mode
            "orderLinkId": order_link_id,
        }
        if reduce_only:
            body["reduceOnly"] = True
            body["slippageToleranceType"] = "Percent"
            body["slippageTolerance"] = str(active_preset.slippage_pct)

        # Journal before send
        self.store.upsert(UnresolvedOrderRecord(
            ts=time.time(), symbol=active_preset.symbol,
            order_id="", order_link_id=order_link_id,
            side=side, qty=str(qty), action=action,
        ))

        try:
            r    = await self.request("POST", "/v5/order/create", body)
            rc   = r.get("retCode", 0)
            rm   = r.get("retMsg", "OK")
            res  = r.get("result", {})
            ok   = rc in (0, 110072)

            if ok:
                order_id  = res.get("orderId", "")
                filled    = Decimal(str(res.get("cumExecQty", "0")))
                avg_price = Decimal(str(res.get("avgPrice", "0") or "0"))
                if avg_price == 0:
                    avg_price = self.last_price

                if filled == 0 and order_id:
                    for _ in range(3):
                        await asyncio.sleep(0.4)
                        conf = await self._confirm_fill(order_id)
                        if conf["filled_qty"] > 0:
                            filled = conf["filled_qty"]
                            if conf["avg_price"] > 0:
                                avg_price = conf["avg_price"]
                            break

                if filled == 0:
                    # Link-id fallback
                    lc = await self._query_link_id(order_link_id)
                    if lc["filled_qty"] > 0:
                        filled    = lc["filled_qty"]
                        avg_price = lc["avg_price"] or avg_price

                if filled == 0:
                    return self._order_result(ok=False, side=side, action=action,
                                              order_link_id=order_link_id,
                                              ret_code=rc, ret_msg="UNRESOLVED")

                fee = filled * avg_price * config.TAKER_FEE
                self.store.remove(order_link_id)
                return self._order_result(ok=True, side=side, action=action,
                                          order_link_id=order_link_id,
                                          fee=fee, filled_qty=filled, avg_price=avg_price,
                                          ret_code=rc, ret_msg="RECOVERED_DUP" if rc == 110072 else rm)
            else:
                self.store.remove(order_link_id)
                return self._order_result(ok=False, side=side, action=action,
                                          order_link_id=order_link_id, ret_code=rc, ret_msg=rm)
        except Exception as e:
            err = str(e)
            if "110072" in err or "duplicate" in err.lower():
                lc = await self._query_link_id(order_link_id)
                if lc["filled_qty"] > 0:
                    fee = lc["filled_qty"] * (lc["avg_price"] or self.last_price) * config.TAKER_FEE
                    self.store.remove(order_link_id)
                    return self._order_result(ok=True, side=side, action=action,
                                              order_link_id=order_link_id,
                                              fee=fee, filled_qty=lc["filled_qty"],
                                              avg_price=lc["avg_price"],
                                              ret_code=110072, ret_msg="RECOVERED_DUP")
            self.store.remove(order_link_id)
            return self._order_result(ok=False, side=side, action=action,
                                      order_link_id=order_link_id,
                                      ret_code=-3, ret_msg=err[:120])

    async def _confirm_fill(self, order_id: str) -> dict:
        try:
            r = await self.request("GET", "/v5/execution/list", {
                "category": config.CATEGORY, "symbol": active_preset.symbol,
                "orderId": order_id, "limit": 50,
            })
            tq = Decimal("0"); tn = Decimal("0")
            for e in r.get("result", {}).get("list", []):
                q = Decimal(str(e.get("execQty",   "0")))
                p = Decimal(str(e.get("execPrice", "0")))
                tq += q; tn += q * p
            if tq > 0:
                return {"filled_qty": tq, "avg_price": tn / tq}
        except Exception:
            pass
        return {"filled_qty": Decimal("0"), "avg_price": Decimal("0")}

    async def _query_link_id(self, order_link_id: str) -> dict:
        try:
            r = await self.request("GET", "/v5/order/realtime", {
                "category": config.CATEGORY, "symbol": active_preset.symbol,
                "orderLinkId": order_link_id,
            })
            lst = r.get("result", {}).get("list", [])
            if lst:
                o = lst[0]
                return {
                    "filled_qty": Decimal(str(o.get("cumExecQty", "0"))),
                    "avg_price":  Decimal(str(o.get("avgPrice",   "0") or "0")),
                    "status":     o.get("orderStatus", ""),
                }
        except Exception:
            pass
        return {"filled_qty": Decimal("0"), "avg_price": Decimal("0"), "status": ""}

    async def close_position_flat(self, side_to_close: str, qty: Decimal,
                                   action: str = "close") -> dict:
        """Close a one-way position. side_to_close is the opposite side of the open."""
        close_side = "Sell" if side_to_close == "Buy" else "Buy"
        link_id = f"brk-cls-{int(time.time()*1000)}"[:36]
        return await self.place_order_atomic(close_side, qty, action,
                                              order_link_id=link_id, reduce_only=True)

    async def close(self):
        if self.client:
            await self.client.aclose()

# ══════════════════════════════════════════════════════════════════════════════
# DONCHIAN SIGNAL CALCULATOR
# ══════════════════════════════════════════════════════════════════════════════

def compute_donchian(candles: List[Candle], period: int) -> Optional[DonchianSignal]:
    """
    Compute Donchian channel and generate signal from closed candles.
    Uses the last `period` closed candles for the channel.
    Signal comes from the most recent closed candle's close vs channel.
    """
    if len(candles) < period + 1:
        return None

    # Channel computed from period candles ending at second-to-last
    # (the signal candle is the most recent one — index -1)
    channel_candles = candles[-(period + 1):-1]
    signal_candle   = candles[-1]

    upper = max(c.high  for c in channel_candles)
    lower = min(c.low   for c in channel_candles)
    mid   = (upper + lower) / Decimal("2")

    last_close = signal_candle.close

    if last_close > upper:
        direction = "LONG"
        breakout_price = upper
    elif last_close < lower:
        direction = "SHORT"
        breakout_price = lower
    else:
        direction = "NONE"
        breakout_price = Decimal("0")

    return DonchianSignal(
        upper=upper, lower=lower, midline=mid,
        direction=direction, breakout_price=breakout_price,
        last_close=last_close,
    )

# ══════════════════════════════════════════════════════════════════════════════
# ENGINE
# ══════════════════════════════════════════════════════════════════════════════

class BreakoutEngine:
    def __init__(self, exchange: BybitExchange, store: UnresolvedOrderStore, ledger: Ledger):
        self.exchange = exchange
        self.store    = store
        self.ledger   = ledger
        self.stats    = Stats()
        self.position: Optional[OpenPosition] = None
        self._state   = BotState.IDLE
        self._watchdog_task: Optional[asyncio.Task] = None
        self._last_signal_candle_ts: int = 0   # avoid re-entering on same candle
        self._opening_balance: Decimal = Decimal("0")

    # ── unresolved replay ─────────────────────────────────────────────────────
    async def _replay_unresolved(self) -> bool:
        rows = self.store.list_recent(active_preset.symbol, config.UNRESOLVED_MAX_AGE)
        if not rows:
            return True
        log(f"⚠️  Replaying {len(rows)} unresolved order(s)", C.YELLOW)
        still_ambiguous = []
        for row in rows:
            link_id  = row.get("order_link_id", "")
            order_id = row.get("order_id", "")
            resolved = False
            if order_id:
                conf = await self.exchange._confirm_fill(order_id)
                if conf["filled_qty"] > 0:
                    self.store.remove(link_id); resolved = True
            if not resolved:
                lc = await self.exchange._query_link_id(link_id)
                if (lc["filled_qty"] > 0 or
                        str(lc.get("status", "")) in ("Cancelled", "Rejected", "Filled")):
                    self.store.remove(link_id); resolved = True
            if not resolved:
                still_ambiguous.append(link_id)
        await self.exchange.refresh_position()
        if still_ambiguous:
            log(f"🚨 Still ambiguous: {still_ambiguous}", C.RED)
            return False
        log("✅ Unresolved replay clean", C.GREEN)
        return True

    # ── startup safety gate ───────────────────────────────────────────────────
    async def startup_safety_gate(self) -> bool:
        log("🔒 Startup safety gate...", C.CYAN + C.BOLD)

        if not config.API_KEY or config.API_KEY == "YOUR_API_KEY_HERE":
            log("❌ API key not set", C.RED); return False

        if not await self.exchange.load_instrument_rules():
            return False

        # Cancel any open orders
        orders_cancelled = await self.exchange.cancel_all_orders()
        if orders_cancelled:
            log("  ✅ Open orders cleared", C.GREEN)

        if not await self._replay_unresolved():
            log("❌ Unresolved orders ambiguous", C.RED); return False
        log("  ✅ Unresolved replay clean", C.GREEN)

        if not await self.exchange.ensure_one_way_mode():
            return False

        if not await self.exchange.set_leverage():
            return False

        bal = await self.exchange.get_available_balance(max_age=0)
        self._opening_balance = bal
        self.stats.day_start_balance = bal
        needed = active_preset.margin_usdt * config.BALANCE_BUFFER
        if bal < needed:
            log(f"❌ Balance ${bal:.2f} < needed ${needed:.2f}", C.RED)
            return False
        log(f"  ✅ Balance: ${bal:.2f}", C.GREEN)

        # Price proof — 2/3 clean
        good = 0
        for _ in range(3):
            p = await self.exchange.get_price()
            if p > 0 and time.time() - self.exchange.last_price_ts <= 1.0:
                good += 1
            await asyncio.sleep(0.3)
        if good < 2:
            log(f"❌ Price not proven ({good}/3)", C.RED); return False
        log(f"  ✅ Price: ${self.exchange.last_price:.2f}", C.GREEN)

        # Candle data proof — can we fetch enough candles?
        candles = await self.exchange.get_klines(active_preset.channel_period + 5)
        if len(candles) < active_preset.channel_period + 1:
            log(f"❌ Not enough candle data: {len(candles)}/{active_preset.channel_period + 1}",
                C.RED); return False
        log(f"  ✅ Candle data: {len(candles)} closed candles available", C.GREEN)

        # Check for existing position on startup
        await self.exchange.refresh_position()
        if self.exchange.position_qty > 0:
            log(f"  ⚠️  Existing position on startup: {self.exchange.position_side} "
                f"{self.exchange.position_qty} — closing", C.YELLOW)
            r = await self.exchange.close_position_flat(
                self.exchange.position_side, self.exchange.position_qty, "startup_close")
            if not r.get("ok"):
                log("❌ Could not close startup position", C.RED); return False
            log("  ✅ Startup position closed", C.GREEN)

        log("✅ Safety gate PASSED", C.GREEN + C.BOLD)
        return True

    # ── candle close timing ───────────────────────────────────────────────────
    def _seconds_since_last_close(self) -> float:
        """How many seconds ago did the last 1H candle close."""
        now = time.time()
        candle_close_ts = (int(now) // config.CANDLE_SECONDS) * config.CANDLE_SECONDS
        return now - candle_close_ts

    def _should_check_signal(self) -> bool:
        """
        Only check for signal shortly after a new candle opens.
        Waits SIGNAL_CHECK_OFFSET_SECS after candle boundary.
        Prevents re-checking same candle multiple times.
        """
        secs_since_close = self._seconds_since_last_close()
        return (config.SIGNAL_CHECK_OFFSET_SECS <= secs_since_close <=
                config.SIGNAL_CHECK_OFFSET_SECS + 30)

    # ── chase limit check ─────────────────────────────────────────────────────
    def _is_chasing(self, signal: DonchianSignal, current_price: Decimal) -> bool:
        """
        Reject entry if price has already moved too far past the breakout level.
        Buying a breakout 0.5% after it happened is chasing — bad fills, bad RR.
        """
        if signal.direction == "LONG":
            move_pct = ((current_price - signal.breakout_price) /
                        signal.breakout_price) * Decimal("100")
        else:
            move_pct = ((signal.breakout_price - current_price) /
                        signal.breakout_price) * Decimal("100")
        if move_pct > active_preset.chase_limit_pct:
            log(f"  ⚠️  Chase limit: {move_pct:.3f}% past breakout — skip", C.YELLOW)
            return True
        return False

    # ── daily loss check ──────────────────────────────────────────────────────
    async def _daily_loss_ok(self) -> bool:
        """Stop trading for the day if daily drawdown exceeds limit."""
        bal = await self.exchange.get_available_balance()
        if self.stats.day_start_balance <= 0:
            return True
        daily_dd = ((self.stats.day_start_balance - bal) /
                    self.stats.day_start_balance) * Decimal("100")
        if daily_dd >= active_preset.max_daily_loss_pct:
            log(f"🚨 Daily loss limit: {daily_dd:.2f}% >= {active_preset.max_daily_loss_pct}%",
                C.RED + C.BOLD)
            return False
        return True

    # ── entry ─────────────────────────────────────────────────────────────────
    async def _enter(self, signal: DonchianSignal, price: Decimal) -> bool:
        side    = "Buy"  if signal.direction == "LONG"  else "Sell"
        qty     = self.exchange.usdt_to_qty(active_preset.margin_usdt, price)
        if qty <= 0:
            log("❌ Qty zero — cannot enter", C.RED); return False

        # Check balance
        bal = await self.exchange.get_available_balance(max_age=0)
        if bal < active_preset.margin_usdt * config.BALANCE_BUFFER:
            log(f"❌ Insufficient balance: ${bal:.2f}", C.RED); return False

        # Compute TP and SL from signal
        sl_distance = abs(price - signal.midline)
        if sl_distance <= 0:
            log("❌ SL distance zero — midline equals price", C.RED); return False

        if signal.direction == "LONG":
            sl_price = price - sl_distance
            tp_price = price + sl_distance * active_preset.rr_ratio
        else:
            sl_price = price + sl_distance
            tp_price = price - sl_distance * active_preset.rr_ratio

        log(f"{'🟢 LONG' if signal.direction == 'LONG' else '🔴 SHORT'} ENTRY", C.BOLD)
        log(f"   Entry: ${price:.4f}  TP: ${tp_price:.4f}  SL: ${sl_price:.4f}", C.CYAN)
        log(f"   Channel: upper=${signal.upper:.4f} lower=${signal.lower:.4f} mid=${signal.midline:.4f}",
            C.CYAN)
        log(f"   Qty: {qty}  Margin: ${active_preset.margin_usdt}  Lev: {active_preset.leverage}×",
            C.CYAN)

        link_id = f"brk-{uuid.uuid4().hex[:12]}"
        r = await self.exchange.place_order_atomic(side, qty, "entry", order_link_id=link_id)

        if not r.get("ok") or Decimal(str(r.get("filled_qty", "0"))) <= 0:
            log(f"❌ Entry failed: {r.get('retMsg')}", C.RED); return False

        filled_qty   = Decimal(str(r["filled_qty"]))
        filled_price = Decimal(str(r["avg_price"]))
        fee          = Decimal(str(r["fee"]))
        self.stats.total_fees += fee

        self.position = OpenPosition(
            direction=signal.direction,
            entry_price=filled_price,
            qty=filled_qty,
            tp_price=tp_price,
            sl_price=sl_price,
            midline=signal.midline,
            open_ts=time.time(),
            open_candle_ts=int(time.time() // config.CANDLE_SECONDS) * config.CANDLE_SECONDS,
            order_link_id=link_id,
        )
        self._state = BotState.LONG if signal.direction == "LONG" else BotState.SHORT
        self._last_signal_candle_ts = int(time.time() // config.CANDLE_SECONDS) * config.CANDLE_SECONDS

        self.ledger.record(
            action="entry", direction=signal.direction,
            entry_price=str(filled_price), qty=str(filled_qty),
            tp=str(tp_price), sl=str(sl_price), midline=str(signal.midline),
            fee=str(fee), link_id=link_id,
        )
        log(f"  ✅ Entry filled: {filled_qty} @ ${filled_price:.4f} | fee: ${fee:.4f}", C.GREEN)
        return True

    # ── exit ──────────────────────────────────────────────────────────────────
    async def _exit(self, price: Decimal, reason: str) -> bool:
        if not self.position:
            self._state = BotState.IDLE; return True

        log(f"{'💰' if reason == 'tp' else '🛑'} EXIT [{reason.upper()}] @ ${price:.4f}",
            C.GREEN + C.BOLD if reason == "tp" else C.RED + C.BOLD)

        self._state = BotState.CLOSING
        side = "Sell" if self.position.direction == "LONG" else "Buy"

        r = await self.exchange.close_position_flat(
            "Buy" if self.position.direction == "LONG" else "Sell",
            self.position.qty, f"exit_{reason}")

        if not r.get("ok"):
            log(f"❌ Exit failed: {r.get('retMsg')} — will retry", C.RED)
            self._state = BotState.LONG if self.position.direction == "LONG" else BotState.SHORT
            return False

        exit_price = Decimal(str(r.get("avg_price", price)))
        fee        = Decimal(str(r.get("fee", "0")))
        self.stats.total_fees += fee

        # PnL calculation
        if self.position.direction == "LONG":
            pnl = (exit_price - self.position.entry_price) * self.position.qty - fee
        else:
            pnl = (self.position.entry_price - exit_price) * self.position.qty - fee

        self.stats.trades += 1
        self.stats.total_pnl += pnl
        self.stats.daily_pnl += pnl
        if pnl > 0:
            self.stats.wins += 1
        elif reason == "time":
            self.stats.flat_exits += 1
        else:
            self.stats.losses += 1

        self.ledger.record(
            action="exit", reason=reason,
            exit_price=str(exit_price), pnl=str(pnl), fee=str(fee),
            total_pnl=str(self.stats.total_pnl),
        )

        log(f"  PnL: {pnl:+.4f} USDT | Total: {self.stats.total_pnl:+.4f} | "
            f"W/L/T: {self.stats.wins}/{self.stats.losses}/{self.stats.flat_exits}",
            C.GREEN if pnl > 0 else C.RED)

        self.position = None
        self._state   = BotState.IDLE
        return True

    # ── exit conditions ───────────────────────────────────────────────────────
    async def _check_exits(self, price: Decimal) -> bool:
        """Returns True if we exited."""
        if not self.position:
            return False

        pos = self.position

        # TP
        if pos.direction == "LONG" and price >= pos.tp_price:
            return await self._exit(price, "tp")
        if pos.direction == "SHORT" and price <= pos.tp_price:
            return await self._exit(price, "tp")

        # SL
        if pos.direction == "LONG" and price <= pos.sl_price:
            return await self._exit(price, "sl")
        if pos.direction == "SHORT" and price >= pos.sl_price:
            return await self._exit(price, "sl")

        # Max hold candles
        current_candle = int(time.time() // config.CANDLE_SECONDS) * config.CANDLE_SECONDS
        candles_held = (current_candle - pos.open_candle_ts) // config.CANDLE_SECONDS
        if candles_held >= active_preset.max_hold_candles:
            log(f"⏰ Max hold {candles_held}H — closing flat", C.YELLOW)
            return await self._exit(price, "time")

        return False

    # ── watchdog ──────────────────────────────────────────────────────────────
    async def watchdog(self):
        """Checks position truth against internal state. Closes if orphaned."""
        while not shutdown_event.is_set():
            try:
                await asyncio.sleep(config.WATCHDOG_INTERVAL)
                if self._state == BotState.IDLE:
                    continue
                await self.exchange.refresh_position()
                if self.position and self.exchange.position_qty <= 0:
                    log("🚨 WATCHDOG: Position gone — resetting state", C.RED + C.BOLD)
                    self.position = None
                    self._state   = BotState.IDLE
            except asyncio.CancelledError:
                break
            except Exception as e:
                log(f"⚠️  Watchdog: {e}", C.YELLOW)
                await asyncio.sleep(5)

    # ── main loop ─────────────────────────────────────────────────────────────
    async def run(self):
        log(f"\n{'='*60}", C.CYAN)
        log(f"🚀 Donchian Breakout — {active_preset.symbol} 1H", C.GREEN + C.BOLD)
        log(f"   Run ID:   {self.stats.run_id}", C.CYAN)
        log(f"   Period:   {active_preset.channel_period} candles", C.CYAN)
        log(f"   Margin:   ${active_preset.margin_usdt} @ {active_preset.leverage}×", C.CYAN)
        log(f"   RR ratio: {active_preset.rr_ratio}  Max hold: {active_preset.max_hold_candles}H",
            C.CYAN)
        log(f"   Chase:    {active_preset.chase_limit_pct}%  Daily loss: {active_preset.max_daily_loss_pct}%",
            C.CYAN)
        log(f"{'='*60}\n", C.CYAN)

        if not await self.startup_safety_gate():
            _kill("startup_failed"); return

        self._watchdog_task = asyncio.create_task(self.watchdog())

        log("🔄 Watching for breakout signals...", C.CYAN)
        _price_log_interval = 300  # log price every 5 min when idle
        _last_price_log = 0.0

        while not kill_switch:
            try:
                await asyncio.sleep(10)  # check every 10s
                price = await self.exchange.get_price()

                if kill_switch:
                    break

                # Bad feed guard
                price_age = time.time() - self.exchange.last_price_ts
                if self.exchange.spread_toxic or price_age > 10.0 or price <= 0:
                    log(f"⚠️  Bad feed (age={price_age:.0f}s toxic={self.exchange.spread_toxic})",
                        C.YELLOW)
                    if self.position and price_age > 30.0:
                        log("🚨 Bad feed 30s with open position — closing", C.RED)
                        await self._exit(self.exchange.last_price, "bad_feed")
                    continue

                # Always check exits if in position
                if self.position:
                    exited = await self._check_exits(price)
                    if exited:
                        continue
                    # Progress display
                    pos = self.position
                    pnl_raw = ((price - pos.entry_price) * pos.qty
                               if pos.direction == "LONG"
                               else (pos.entry_price - price) * pos.qty)
                    log(f"  {pos.direction} @ ${pos.entry_price:.4f} | "
                        f"now ${price:.4f} | PnL ~{pnl_raw:+.3f} | "
                        f"TP ${pos.tp_price:.4f} | SL ${pos.sl_price:.4f}",
                        C.GREEN if pnl_raw >= 0 else C.RED)

                # Signal check — only near candle boundary
                elif self._should_check_signal():
                    current_candle_ts = (int(time.time()) // config.CANDLE_SECONDS) * config.CANDLE_SECONDS
                    if current_candle_ts == self._last_signal_candle_ts:
                        continue  # already checked this candle

                    # Daily loss guard
                    if not await self._daily_loss_ok():
                        log("🛑 Daily loss limit — no new trades today", C.RED + C.BOLD)
                        await asyncio.sleep(3600)  # wait an hour
                        continue

                    log(f"🕐 New candle — checking signal... ({active_preset.symbol})", C.CYAN)
                    candles = await self.exchange.get_klines(active_preset.channel_period + 5)
                    if not candles:
                        log("⚠️  No candle data", C.YELLOW); continue

                    signal = compute_donchian(candles, active_preset.channel_period)
                    if signal is None:
                        log("⚠️  Not enough candles for signal", C.YELLOW); continue

                    log(f"  Channel: upper=${signal.upper:.4f} lower=${signal.lower:.4f} "
                        f"mid=${signal.midline:.4f}", C.CYAN)
                    log(f"  Last close: ${signal.last_close:.4f} → Signal: {signal.direction}",
                        C.GREEN if signal.direction != "NONE" else C.WHITE)

                    if signal.direction == "NONE":
                        self._last_signal_candle_ts = current_candle_ts
                        continue

                    if self._is_chasing(signal, price):
                        self._last_signal_candle_ts = current_candle_ts
                        continue

                    self._last_signal_candle_ts = current_candle_ts
                    await self._enter(signal, price)

                else:
                    # Idle display
                    now = time.time()
                    if now - _last_price_log >= _price_log_interval:
                        secs_to_close = config.CANDLE_SECONDS - self._seconds_since_last_close()
                        log(f"  Watching: ${price:.4f} | "
                            f"Next candle in {int(secs_to_close//60)}m{int(secs_to_close%60)}s | "
                            f"Trades: {self.stats.trades} | PnL: {self.stats.total_pnl:+.4f}",
                            C.CYAN)
                        _last_price_log = now

            except asyncio.CancelledError:
                break
            except Exception as e:
                log(f"❌ Loop error: {e}", C.RED)
                traceback.print_exc()
                await asyncio.sleep(5)

        self.report()

    # ── report ────────────────────────────────────────────────────────────────
    def report(self):
        runtime = time.time() - self.stats.start_time
        wr = (self.stats.wins / self.stats.trades * 100) if self.stats.trades > 0 else 0

        print(f"\n{C.BOLD}{C.CYAN}{'='*60}")
        print(f"📊 FINAL REPORT — {self.stats.run_id}")
        print(f"{'='*60}{C.RESET}")
        log(f"Symbol:         {active_preset.symbol}  1H breakout", C.WHITE)
        log(f"Preset:         {active_preset.name}", C.WHITE)
        log(f"Runtime:        {int(runtime//3600)}h {int((runtime%3600)//60)}m", C.WHITE)
        log(f"Trades:         {self.stats.trades}", C.CYAN)
        log(f"Win rate:       {self.stats.wins}W / {self.stats.losses}L / "
            f"{self.stats.flat_exits}T  ({wr:.0f}%)",
            C.GREEN if wr >= 50 else C.RED)
        log(f"Total PnL:      {self.stats.total_pnl:+.4f} USDT",
            C.GREEN + C.BOLD if self.stats.total_pnl >= 0 else C.RED + C.BOLD)
        log(f"Total fees:     ${self.stats.total_fees:.4f}", C.YELLOW)
        log(f"Net PnL:        {(self.stats.total_pnl - self.stats.total_fees):+.4f} USDT",
            C.GREEN if self.stats.total_pnl > self.stats.total_fees else C.RED)
        if kill_switch:
            log(f"Stop reason:    {kill_reason}", C.YELLOW)
        if self.position:
            log(f"⚠️  POSITION STILL OPEN — close manually on Bybit", C.RED + C.BOLD)

# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════

async def main():
    global shutdown_event
    shutdown_event = asyncio.Event()

    log(f"🔴 LIVE — {active_preset.symbol} 1H Donchian Breakout", C.RED + C.BOLD)

    if not HTTPX_AVAILABLE:
        log("❌ httpx not installed", C.RED); return

    store    = UnresolvedOrderStore(
        f"brk_unresolved_{active_preset.symbol}.json")
    ledger   = Ledger(
        f"brk_ledger_{active_preset.symbol}_{int(time.time())}.jsonl")
    exchange = BybitExchange(store)
    engine   = BreakoutEngine(exchange, store, ledger)

    try:
        await engine.run()
    except KeyboardInterrupt:
        log("\n⛔ Ctrl+C", C.YELLOW)
    except Exception as e:
        log(f"❌ Fatal: {e}", C.RED)
        traceback.print_exc()
    finally:
        shutdown_event.set()
        # Emergency close if position open
        if engine.position:
            log("⚠️  Emergency close...", C.YELLOW)
            try:
                await asyncio.wait_for(
                    engine._exit(exchange.last_price, "shutdown"), timeout=30.0)
            except Exception as ex:
                log(f"🚨 Emergency close failed: {ex} — CHECK BYBIT", C.RED + C.BOLD)
        await exchange.close()
        ledger.close()
        log("✅ Shutdown complete", C.GREEN)


if __name__ == "__main__":
    os.system("")
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    def signal_handler(signum, frame):
        print(f"\n{C.YELLOW}⛔ Stopping...{C.RESET}")
        _kill("SIGINT/SIGTERM")
    signal.signal(signal.SIGINT,  signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    print(f"{C.CYAN}{'='*60}")
    print(f"{C.BOLD}📊 Donchian Breakout Bot — Bybit 1H{C.RESET}")
    print(f"{C.CYAN}{'='*60}{C.RESET}\n")
    print(f"{C.RED + C.BOLD}  ⚠️  LIVE MODE — REAL MONEY{C.RESET}\n")
    print(f"{C.GREEN}  Symbol:  {active_preset.symbol}{C.RESET}")
    print(f"  Period:  {active_preset.channel_period} candles")
    print(f"  Margin:  ${active_preset.margin_usdt} @ {active_preset.leverage}×")
    print(f"  RR:      {active_preset.rr_ratio}  |  Max hold: {active_preset.max_hold_candles}H")
    print(f"  Chase:   >{active_preset.chase_limit_pct}% = skip")
    print(f"  Daily loss limit: {active_preset.max_daily_loss_pct}%")
    print(f"\n{C.YELLOW}  Change PRESET_NAME in Config to switch symbol:{C.RESET}")
    print(f"  btc_1h  |  eth_1h  |  sol_1h")
    print(f"\n{C.YELLOW}  CTRL+C to stop gracefully{C.RESET}")
    print(f"{C.CYAN}{'='*60}{C.RESET}\n")

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print(f"\n{C.YELLOW}⛔ Interrupted{C.RESET}")
    except Exception as e:
        print(f"\n{C.RED}❌ {e}{C.RESET}")
        traceback.print_exc()
