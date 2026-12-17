from __future__ import annotations

import asyncio
import aiohttp
import socket
import time
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from email.utils import parsedate_to_datetime
from types import MethodType
from typing import Any

import httpx
import hashlib
import hmac
import json
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

BASE_URLS = {
    "india": "https://api.india.delta.exchange",
    "global": "https://api.delta.exchange",
    "testnet-india": "https://cdn-ind.testnet.deltaex.org",
    "testnet-global": "https://testnet-api.delta.exchange",
}
RESOLUTIONS = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "1d", "1w"}
credentials: dict[str, str] | None = None
trade_client: DeltaRESTClient | None = None
trade_lock = threading.Lock()
order_submission_lock = asyncio.Lock()

class MarginPreflightError(RuntimeError):
    pass


class UnverifiedOrderError(RuntimeError):
    def __init__(self, symbol: str, order_id: str | None, detail: str):
        super().__init__(detail)
        self.symbol = symbol
        self.order_id = order_id
        self.detail = detail


activity_logs: list[dict[str, str]] = []
order_events: list[dict[str, Any]] = []
scan_task: asyncio.Task | None = None
scan_config: dict[str, Any] = {}
auto_execution: dict[str, Any] = {"armed": False, "quantity": 1, "margin_budget_inr": 25.0, "leverage": 10, "stop_loss_pct": 1.0, "target_pct": 2.0, "symbol_settings": {}}
last_auto_candle: dict[str, int] = {}
auto_inflight_symbols: set[str] = set()
auto_retry_after: dict[str, float] = {}
auto_retry_candle: dict[str, int] = {}
# A submitted order with unverified protection blocks only that symbol until
# Delta confirms the position is flat and the entry order is no longer pending.
auto_blocked_symbols: dict[str, dict[str, Any]] = {}
# Track each accepted entry until Delta's live position endpoint confirms it is
# visible; this guards against a temporarily stale flat-position response.
auto_entry_orders: dict[str, str] = {}
auto_tasks: set[asyncio.Task] = set()
scan_error_state: dict[str, str] = {}
latest: dict[str, Any] = {"running": False, "rows": [], "timestamp": None, "error": None}


class Credentials(BaseModel):
    key: str = Field(min_length=1, max_length=256)
    secret: str = Field(min_length=1, max_length=512)
    environment: str = "india"


class Settings(BaseModel):
    symbols: list[str] = Field(min_length=1, max_length=40)
    ema_period: int = Field(default=21, ge=2, le=200)
    supertrend_atr_period: int = Field(default=50, ge=2, le=200)
    supertrend_multiplier: float = Field(default=3.0, gt=0, le=20)
    timeframe: str = "5m"


class ScanRequest(Settings):
    pass


class AutoExecutionRequest(BaseModel):
    # quantity is retained for backward compatibility; order size is now
    # calculated per symbol from margin_budget_inr and live contract specs.
    quantity: int = Field(default=1, ge=1, le=1_000_000)
    margin_budget_inr: float = Field(default=25.0, gt=0, le=1_000_000_000)
    stop_loss_pct: float = Field(gt=0, le=99.99)
    target_pct: float = Field(gt=0, le=99.99)
    leverage: int = Field(ge=1, le=100)
    symbol_settings: dict[str, dict[str, Any]] | None = None
    confirmed: bool = False


class MarketSettingsUpdateRequest(BaseModel):
    symbol_settings: dict[str, dict[str, Any]]


class ConfirmAction(BaseModel):
    confirmed: bool = False


class PositionAction(BaseModel):
    symbol: str = Field(min_length=1, max_length=40)
    confirmed: bool = False


def add_log(message: str, level: str = "info") -> None:
    activity_logs.insert(0, {"time": datetime.now(timezone.utc).isoformat(), "message": message, "level": level})
    del activity_logs[100:]


def add_order_event(symbol: str, side: str, status: str, reason: str = "", order_id: Any = None) -> None:
    order_events.insert(0, {
        "time": datetime.now(timezone.utc).isoformat(), "symbol": symbol, "side": side.upper(),
        "status": status, "reason": reason, "order_id": str(order_id) if order_id is not None else None,
    })
    del order_events[50:]


async def delta_server_clock_offset(base_url: str) -> float:
    """Get Delta's current HTTP Date over verified TLS for accurate signed requests."""
    async with httpx.AsyncClient(transport=delta_http_transport(), timeout=8) as client:
        response = await client.get(f"{base_url}/v2/products/ETHUSD")
        response.raise_for_status()
        date_header = response.headers.get("date")
    if not date_header:
        raise RuntimeError("Delta did not return a server Date header; check Windows date and time synchronization.")
    server_epoch = parsedate_to_datetime(date_header).timestamp()
    offset = server_epoch - time.time()
    if abs(offset) > 7 * 24 * 60 * 60:
        raise RuntimeError("The time reported by Delta differs by over seven days; check the computer clock.")
    return offset


class DeltaRESTClient:
    """Direct Delta REST client. This initial version supports read-only calls."""

    def __init__(self, api_key: str, api_secret: str, base_url: str,
                 server_clock_offset: float = 0.0):
        self.api_key = api_key
        self.api_secret = api_secret
        self.base_url = base_url.rstrip("/")
        self.server_clock_offset = server_clock_offset
        transport = httpx.HTTPTransport(local_address="0.0.0.0", retries=1)
        self.session = httpx.Client(
            transport=transport,
            timeout=12.0,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": "JadavCharts-DeltaScanner/1.0",
            },
        )

    def _refresh_server_clock_offset(self):
        started = time.time()
        response = self.session.get(
            self.base_url + "/v2/products/ETHUSD",
            headers={"Cache-Control": "no-cache"},
        )
        response.raise_for_status()
        finished = time.time()

        date_header = response.headers.get("date")
        if not date_header:
            raise RuntimeError("Delta server did not provide a Date header.")

        server_epoch = parsedate_to_datetime(date_header).timestamp()
        offset = server_epoch - ((started + finished) / 2)

        if abs(offset) > 86400:
            raise RuntimeError("Delta server clock differs by more than 24 hours.")

        self.server_clock_offset = offset

    def _private_request(self, method: str, path: str,
                         payload: dict | None = None,
                         params: dict | None = None):
        self._refresh_server_clock_offset()
        method = method.upper()
        query_string = ""
        if params:
            from urllib.parse import urlencode
            query_string = "?" + urlencode(params, doseq=True)

        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False) if payload is not None else ""
        timestamp = str(int(time.time() + self.server_clock_offset))
        sign_text = method + timestamp + path + query_string + body
        signature = hmac.new(
            self.api_secret.encode("utf-8"),
            sign_text.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

        headers = {
            "api-key": self.api_key,
            "signature": signature,
            "timestamp": timestamp,
            "User-Agent": "python-rest-client",
        }
        response = self.session.request(
            method,
            self.base_url + path + query_string,
            content=body if body else None,
            headers=headers,
        )
        if not response.is_success:
            try:
                error_details = response.json()
            except Exception:
                error_details = response.text
            raise RuntimeError(
                f"Delta HTTP {response.status_code}: {str(error_details)[:500]}"
            )
        data = response.json()
        if isinstance(data, dict) and data.get("success") is False:
            error = data.get("error") or data.get("message") or "Delta API request failed"
            raise RuntimeError(str(error)[:300])
        return data

    def get_open_positions(self):
        data = self._private_request("GET", "/v2/positions/margined")
        result = data.get("result", []) if isinstance(data, dict) else []
        if isinstance(result, dict):
            result = result.get("positions", [])
        return result if isinstance(result, list) else []

    def get_position(self, product_id: int):
        # Delta documents /v2/positions as the real-time position endpoint;
        # /positions/margined can lag a fill by up to 10 seconds.
        data = self._private_request("GET", "/v2/positions", params={"product_id": product_id})
        result = data.get("result") if isinstance(data, dict) else None
        return result if isinstance(result, dict) else {}

    def get_wallet_balance(self):
        data = self._private_request("GET", "/v2/wallet/balances")
        result = data.get("result", []) if isinstance(data, dict) else []
        if isinstance(result, dict):
            result = result.get("balances", [])
        return {"balances": result if isinstance(result, list) else []}

    def get_order(self, order_id: str | int):
        """Fetch the latest exchange-side order state, including attached brackets."""
        data = self._private_request("GET", f"/v2/orders/{order_id}")
        result = data.get("result") if isinstance(data, dict) else None
        if not isinstance(result, dict):
            raise RuntimeError(f"Delta returned no order details for order {order_id}.")
        return result

    def get_open_orders(self, product_id: int):
        """Fetch active and pending orders for one product, including protective stops."""
        orders: list[dict[str, Any]] = []
        for state in ("open", "pending"):
            data = self._private_request(
                "GET", "/v2/orders", params={"product_id": product_id, "state": state}
            )
            result = data.get("result", []) if isinstance(data, dict) else []
            if isinstance(result, dict):
                result = result.get("orders", [])
            if not isinstance(result, list):
                raise RuntimeError(f"Delta returned an invalid {state} orders response.")
            orders.extend(item for item in result if isinstance(item, dict))
        return orders

    def close(self):
        self.session.close()


def delta_http_transport() -> httpx.AsyncHTTPTransport:
    """Bind HTTPX requests to IPv4 for networks that cannot route IPv6."""
    return httpx.AsyncHTTPTransport(local_address="0.0.0.0", retries=1)


async def run_trade_call(function, *args, **kwargs):
    def invoke():
        with trade_lock:
            return function(*args, **kwargs)
    return await asyncio.to_thread(invoke)


def _ema_series(values: list[float], period: int) -> list[float]:
    alpha = 2 / (period + 1)
    result = values[0]
    series = [result]
    for value in values[1:]:
        result = alpha * value + (1 - alpha) * result
        series.append(result)
    return series


def _supertrend(candles: list[dict[str, Any]], period: int, multiplier: float) -> tuple[float, str]:
    """Return the latest completed-candle Supertrend using Wilder ATR and standard band flips."""
    if period < 1 or len(candles) < period + 1:
        raise ValueError("Not enough candle history for Supertrend")

    true_ranges: list[float] = []
    for index, candle in enumerate(candles):
        high = float(candle["high"])
        low = float(candle["low"])
        if index == 0:
            true_ranges.append(high - low)
        else:
            previous_close = float(candles[index - 1]["close"])
            true_ranges.append(max(high - low, abs(high - previous_close), abs(low - previous_close)))

    # Wilder ATR starts from the SMA of the first period true ranges.
    atr = sum(true_ranges[:period]) / period
    first_index = period - 1
    first_mid = (float(candles[first_index]["high"]) + float(candles[first_index]["low"])) / 2
    final_upper = first_mid + multiplier * atr
    final_lower = first_mid - multiplier * atr

    # Standard Supertrend starts in the upper-band (downtrend) state until price flips it.
    direction = 1  # 1 = bearish/upper band, -1 = bullish/lower band
    for index in range(first_index + 1, len(candles)):
        atr = (atr * (period - 1) + true_ranges[index]) / period
        candle = candles[index]
        previous = candles[index - 1]
        high, low = float(candle["high"]), float(candle["low"])
        previous_close = float(previous["close"])
        close = float(candle["close"])
        midpoint = (high + low) / 2
        basic_upper = midpoint + multiplier * atr
        basic_lower = midpoint - multiplier * atr
        next_upper = basic_upper if basic_upper < final_upper or previous_close > final_upper else final_upper
        next_lower = basic_lower if basic_lower > final_lower or previous_close < final_lower else final_lower

        if direction == 1:
            direction = -1 if close > next_upper else 1
        else:
            direction = 1 if close < next_lower else -1

        final_upper, final_lower = next_upper, next_lower

    line = final_lower if direction == -1 else final_upper
    return line, "Bullish" if direction == -1 else "Bearish"


def classify(symbol: str, candles: list[dict[str, Any]], settings: Settings, volume_candles: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    candles.sort(key=lambda candle: int(candle["time"]))
    closes = [float(candle["close"]) for candle in candles]
    current = candles[-1]
    previous = candles[-2]
    open_price, close = float(current["open"]), closes[-1]

    ema200 = _ema_series(closes, 200)[-1]
    selected_ema = _ema_series(closes, settings.ema_period)[-1]
    supertrend_value, supertrend_signal = _supertrend(
        candles, settings.supertrend_atr_period, settings.supertrend_multiplier
    )

    # VWAP retains the existing traded-price OHLC + traded-volume calculation.
    volume_candles = sorted(volume_candles or candles, key=lambda item: int(item["time"]))
    session_date = datetime.fromtimestamp(int(current["time"]), timezone.utc).date()
    session_candles = [item for item in volume_candles if datetime.fromtimestamp(int(item["time"]), timezone.utc).date() == session_date]
    weighted_volume = sum(((float(item["high"]) + float(item["low"]) + float(item["close"])) / 3) * float(item.get("volume") or 0) for item in session_candles)
    total_volume = sum(float(item.get("volume") or 0) for item in session_candles)
    vwap = weighted_volume / total_volume if total_volume else close
    previous_date = datetime.fromtimestamp(int(previous["time"]), timezone.utc).date()
    previous_session = [item for item in volume_candles if int(item["time"]) < int(current["time"]) and datetime.fromtimestamp(int(item["time"]), timezone.utc).date() == previous_date]
    prev_volume = sum(float(item.get("volume") or 0) for item in previous_session)
    prev_vwap = (sum(((float(item["high"]) + float(item["low"]) + float(item["close"])) / 3) * float(item.get("volume") or 0) for item in previous_session) / prev_volume) if prev_volume else float(previous["close"])
    vwap_cross = "Above" if float(previous["close"]) <= prev_vwap and close > vwap else "Below" if float(previous["close"]) >= prev_vwap and close < vwap else "None"
    vwap_position = "Above" if close > vwap else "Below" if close < vwap else "At"

    # All conditions use the latest completed candle (the forming candle is removed in fetch_candles).
    if close > vwap and close > ema200 and close > selected_ema and supertrend_signal == "Bullish" and close > supertrend_value:
        signal = "Buy"
    elif close < vwap and close < ema200 and close < selected_ema and supertrend_signal == "Bearish" and close < supertrend_value:
        signal = "Sell"
    else:
        signal = "Neutral"

    return {
        "symbol": symbol,
        "candle_time": int(current["time"]),
        "close": close,
        "open": open_price,
        "vwap": round(vwap, 8),
        "vwap_cross": vwap_cross,
        "vwap_position": vwap_position,
        "ema200": round(ema200, 8),
        "selected_ema": round(selected_ema, 8),
        "selected_ema_period": settings.ema_period,
        "supertrend": round(supertrend_value, 8),
        "supertrend_signal": supertrend_signal,
        "supertrend_atr_period": settings.supertrend_atr_period,
        "supertrend_multiplier": settings.supertrend_multiplier,
        "volume": float(next((item.get("volume") or 0 for item in volume_candles if int(item["time"]) == int(current["time"])), 0)),
        "candle": "Green" if close > open_price else "Red" if close < open_price else "Flat",
        "signal": signal,
    }


async def fetch_candles(client: httpx.AsyncClient, base_url: str, symbol: str, settings: Settings) -> dict[str, Any]:
    now = int(time.time())
    seconds = {"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600,
               "2h": 7200, "4h": 14400, "6h": 21600, "1d": 86400, "1w": 604800}[settings.timeframe]
    # Fetch ample history to warm up the 200 EMA and the 50-period Supertrend ATR.
    count = max(600, settings.ema_period * 3, settings.supertrend_atr_period * 5) + 20
    common_params = {"resolution": settings.timeframe,
                     "start": now - count * seconds, "end": now}
    mark_params = {**common_params, "symbol": f"MARK:{symbol}"}
    traded_params = {**common_params, "symbol": symbol}

    mark_response, traded_response = await asyncio.gather(
        client.get(f"{base_url}/v2/history/candles", params=mark_params, timeout=12),
        client.get(f"{base_url}/v2/history/candles", params=traded_params, timeout=12),
    )
    mark_response.raise_for_status()
    traded_response.raise_for_status()

    mark_payload = mark_response.json()
    traded_payload = traded_response.json()
    mark_raw = mark_payload.get("result", [])
    traded_raw = traded_payload.get("result", [])

    # Keep completed candles and attach traded volume only to matching timestamps.
    mark_by_time = {
        int(candle["time"]): candle for candle in mark_raw
        if int(candle["time"]) + seconds <= now
    }
    traded_by_time = {
        int(candle["time"]): candle for candle in traded_raw
        if int(candle["time"]) + seconds <= now
    }
    common_times = sorted(set(mark_by_time) & set(traded_by_time))
    candles = [mark_by_time[t] for t in common_times]
    volume_candles = [traded_by_time[t] for t in common_times]

    if len(candles) < max(200, settings.ema_period, settings.supertrend_atr_period + 2) + 2:
        raise ValueError("Not enough matching MARK and traded candle history for EMA 200 and Supertrend")

    return classify(symbol, candles, settings, volume_candles)


async def validate_futures_market(client: httpx.AsyncClient, base_url: str, symbol: str) -> tuple[bool, str]:
    """Verify a Watchlist symbol against Delta's public live futures product endpoint."""
    try:
        response = await client.get(f"{base_url}/v2/products/{symbol}", timeout=10)
        if response.status_code == 404:
            return False, "Delta Exchange does not list this market (product not found)."
        response.raise_for_status()
        payload = response.json()
        product = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(product, dict) or not product.get("id"):
            return False, "Delta did not return a valid product for this symbol."
        product_type = product.get("product_type") or product.get("contract_type")
        if product_type not in {"futures", "perpetual_futures"}:
            return False, f"Delta product type is {product_type or 'unknown'}, not a futures/perpetual market."
        if product.get("state") != "live":
            return False, f"Delta market state is {product.get('state') or 'unknown'}, not live."
        if product.get("trading_status", "operational") != "operational":
            return False, f"Delta trading status is {product.get('trading_status') or 'unknown'}, not operational."
        return True, ""
    except httpx.HTTPStatusError as exc:
        return False, f"Delta product lookup returned HTTP {exc.response.status_code}."
    except (httpx.HTTPError, ValueError, KeyError) as exc:
        return False, f"Could not verify this market with Delta: {str(exc)[:120]}"


async def scan_loop() -> None:
    global latest
    env = scan_config.get("environment", "india")
    base_url = BASE_URLS.get(env, BASE_URLS["india"])
    async with httpx.AsyncClient(transport=delta_http_transport(), limits=httpx.Limits(max_connections=50, max_keepalive_connections=20)) as client:
        while True:
            started = time.monotonic()
            settings = Settings(**scan_config["settings"])
            monitored_symbols = list(scan_config.get("valid_symbols") or [])
            results = await asyncio.gather(*(fetch_candles(client, base_url, symbol, settings) for symbol in monitored_symbols), return_exceptions=True)
            rows = []
            errors = []
            for symbol, result in zip(monitored_symbols, results):
                if isinstance(result, Exception):
                    reason = str(result)[:160]
                    errors.append(f"{symbol}: {reason[:120]}")
                    if scan_error_state.get(symbol) != reason:
                        add_log(
                            f"Monitoring unavailable for {symbol}: Delta candle data could not be fetched, so this market is not being monitored. Reason: {reason}",
                            "warning",
                        )
                        scan_error_state[symbol] = reason
                else:
                    rows.append(result)
                    if symbol in scan_error_state:
                        scan_error_state.pop(symbol, None)
                        add_log(f"Monitoring resumed for {symbol}: Delta candle data is available again.", "success")
            latest = {"running": True, "rows": rows, "timestamp": datetime.now(timezone.utc).isoformat(), "error": "; ".join(errors) or None}
            if rows and auto_execution["armed"]:
                task = asyncio.create_task(process_auto_signals(rows))
                auto_tasks.add(task)
                task.add_done_callback(auto_tasks.discard)
            # Immediate next pass after this batch completes; no user-facing polling interval.
            await asyncio.sleep(max(0.05, 0.35 - (time.monotonic() - started)))


@asynccontextmanager
async def lifespan(_: FastAPI):
    yield
    global scan_task
    auto_execution["armed"] = False
    if scan_task:
        scan_task.cancel()
    for task in tuple(auto_tasks):
        task.cancel()


app = FastAPI(title="Delta Signal Scanner", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=[], allow_origin_regex=r"https?://(localhost|127\.0\.0\.1)(:\d+)?", allow_methods=["*"], allow_headers=["*"])



@app.get("/api/status")
async def status():
    environment = (credentials or {}).get("environment")
    account_connected = trade_client is not None and environment in BASE_URLS
    return {
        **latest,
        "connected": trade_client is not None,
        "execution": dict(auto_execution),
        "trading_ready": bool(account_connected and latest.get("running")),
        "logs": activity_logs,
        "order_events": order_events,
        "scan_settings": dict(scan_config.get("settings") or {}),
        "scan_timeframe": (scan_config.get("settings") or {}).get("timeframe"),
        "position_tools_ready": bool(account_connected),
        "position_close_ready": False,
    }


@app.post("/api/execution/arm")
async def arm_auto_execution(body: AutoExecutionRequest):
    if not body.confirmed:
        raise HTTPException(400, "Acknowledge and confirm automated order execution first.")
    configured_symbols = list(dict.fromkeys(scan_config.get("valid_symbols") or []))
    if not configured_symbols:
        raise HTTPException(409, "Add at least one market to Watchlist and restart the scanner before arming.")
    supplied = body.symbol_settings or {}
    normalized_settings: dict[str, dict[str, Any]] = {}
    for symbol in configured_symbols:
        raw = supplied.get(symbol)
        if raw is None:
            raw = {"margin_budget_inr": body.margin_budget_inr, "leverage": body.leverage, "stop_loss_pct": body.stop_loss_pct, "target_pct": body.target_pct}
        try:
            config = {"margin_budget_inr": float(raw["margin_budget_inr"]), "leverage": int(raw["leverage"]), "stop_loss_pct": float(raw["stop_loss_pct"]), "target_pct": float(raw["target_pct"])}
        except (KeyError, TypeError, ValueError):
            raise HTTPException(422, f"Missing or invalid futures settings for {symbol}.")
        if not (0 < config["margin_budget_inr"] <= 1_000_000_000 and 1 <= config["leverage"] <= 100 and 0 < config["stop_loss_pct"] <= 99.99 and 0 < config["target_pct"] <= 99.99):
            raise HTTPException(422, f"Futures settings are outside allowed limits for {symbol}.")
        normalized_settings[symbol] = config
    if trade_client is None:
        raise HTTPException(401, "Connect a Delta account first.")
    environment = (credentials or {}).get("environment", "")
    if environment != "india":
        raise HTTPException(
            403,
            "Auto execution is restricted to Delta Exchange India Production. Connect your India Production account and restart the scanner.",
        )
    if scan_config.get("environment") != environment:
        raise HTTPException(409, "Restart the scanner after connecting to Delta India Production.")
    if not latest["running"]:
        raise HTTPException(409, "Start the market scanner before arming auto execution.")
    auto_execution.update({
        "armed": True,
        "quantity": 1,
        "margin_budget_inr": body.margin_budget_inr,
        "leverage": body.leverage,
        "stop_loss_pct": body.stop_loss_pct,
        "target_pct": body.target_pct,
        "symbol_settings": normalized_settings,
    })
    # Do not trade signals that were already visible before the explicit arm action.
    for row in latest.get("rows", []):
        if row.get("symbol") and row.get("candle_time"):
            last_auto_candle[row["symbol"]] = int(row["candle_time"])
    summary = " · ".join(f"{symbol}: ₹{cfg['margin_budget_inr']:g}, {cfg['leverage']}x, SL {cfg['stop_loss_pct']:g}%, TG {cfg['target_pct']:g}%" for symbol, cfg in normalized_settings.items())
    add_log(f"Auto execution armed for new candle signals only · {summary}.", "warning")
    return {"armed": True, "execution": dict(auto_execution)}


@app.post("/api/execution/settings")
async def update_auto_execution_settings(body: MarketSettingsUpdateRequest):
    if not auto_execution["armed"]:
        raise HTTPException(409, "Arm auto execution before updating active market settings.")
    configured_symbols = list(dict.fromkeys(scan_config.get("valid_symbols") or []))
    if not set(configured_symbols).issubset(set(body.symbol_settings)):
        raise HTTPException(409, "Restart the scanner after changing Watchlist markets.")
    normalized: dict[str, dict[str, Any]] = {}
    for symbol in configured_symbols:
        raw = body.symbol_settings[symbol]
        try:
            config = {"margin_budget_inr": float(raw["margin_budget_inr"]), "leverage": int(raw["leverage"]), "stop_loss_pct": float(raw["stop_loss_pct"]), "target_pct": float(raw["target_pct"])}
        except (KeyError, TypeError, ValueError):
            raise HTTPException(422, f"Missing or invalid futures settings for {symbol}.")
        if not (0 < config["margin_budget_inr"] <= 1_000_000_000 and 1 <= config["leverage"] <= 100 and 0 < config["stop_loss_pct"] <= 99.99 and 0 < config["target_pct"] <= 99.99):
            raise HTTPException(422, f"Futures settings are outside allowed limits for {symbol}.")
        normalized[symbol] = config
    # Updating the config only affects subsequent entries. Existing Delta positions and brackets are untouched.
    auto_execution["symbol_settings"] = normalized
    summary = " · ".join(f"{symbol}: ₹{cfg['margin_budget_inr']:g}, {cfg['leverage']}x, SL {cfg['stop_loss_pct']:g}%, TG {cfg['target_pct']:g}%" for symbol, cfg in normalized.items())
    add_log(f"Per-market execution settings updated for future entries only · {summary}.", "info")
    return {"armed": True, "execution": dict(auto_execution)}


@app.post("/api/execution/disarm")
async def disarm_auto_execution():
    auto_execution["armed"] = False
    add_log("Auto execution disarmed.")
    return {"armed": False}


@app.post("/api/connect")
async def connect(body: Credentials):
    global credentials, trade_client

    if body.environment not in BASE_URLS:
        raise HTTPException(400, "Unknown Delta environment")

    api_key = body.key.strip()
    api_secret = body.secret.strip()
    if not api_key or not api_secret:
        raise HTTPException(400, "Enter both API key and API secret.")

    client = None
    try:
        base_url = BASE_URLS[body.environment]
        server_clock_offset = await delta_server_clock_offset(base_url)
        client = DeltaRESTClient(
            api_key=api_key,
            api_secret=api_secret,
            base_url=base_url,
            server_clock_offset=server_clock_offset,
        )
        # Read-only authentication test: fetch account positions.
        positions = await asyncio.to_thread(client.get_open_positions)
    except Exception as exc:
        if client:
            await asyncio.to_thread(client.close)
        raise HTTPException(400, f"Could not connect to Delta: {str(exc)[:240]}") from exc

    previous = trade_client
    trade_client = client
    credentials = {"environment": body.environment}
    auto_execution["armed"] = False
    last_auto_candle.clear()
    auto_retry_after.clear()
    auto_retry_candle.clear()
    activity_logs.clear()

    if previous:
        await asyncio.to_thread(previous.close)

    add_log(
        f"Connected to Delta {body.environment} using read-only verification; "
        f"{len(positions)} position(s) returned."
    )
    return {
        "connected": True,
        "environment": body.environment,
        "open_positions": len(positions),
        "trading_enabled": False,
    }


@app.post("/api/disconnect")
async def disconnect():
    global credentials, trade_client
    auto_execution["armed"] = False
    client = trade_client
    trade_client = None
    credentials = None
    if client:
        await asyncio.to_thread(client.close)
    add_log("Delta session disconnected.")
    return {"connected": False}


DELTA_INDIA_USD_INR_RATE = Decimal("85")

def _estimated_margin_for_quantity(quantity: int, reference_price: float, leverage: int, product: dict[str, Any]) -> Decimal:
    """Estimate one-way position margin plus round-trip fees and safety buffers.

    Uses the same contract-value and margin inputs as the account preflight.
    Returned amount is in the product settlement asset.
    """
    contract_value = Decimal(str(product.get("contract_value") or "0"))
    price = Decimal(str(reference_price))
    if contract_value <= 0 or price <= 0 or leverage <= 0:
        raise MarginPreflightError("Cannot calculate lot margin: contract value, price, or leverage is invalid.")
    settlement_asset = (product.get("settling_asset") or product.get("quoting_asset") or {}).get("symbol")
    if not settlement_asset:
        raise MarginPreflightError("Cannot calculate lot margin: Delta product has no settlement asset.")
    contract_unit = str(product.get("contract_unit_currency") or "").upper()
    if contract_unit and contract_unit == str(settlement_asset).upper():
        notional = Decimal(quantity) * contract_value
    else:
        notional = Decimal(quantity) * contract_value * price
    notional *= Decimal("1.02")
    leverage_margin_rate = Decimal("1") / Decimal(leverage)
    base_margin_rate = Decimal(str(product.get("initial_margin") or "0")) / Decimal("100")
    scaling_factor = Decimal(str(product.get("initial_margin_scaling_factor") or "0"))
    margin_rate = max(leverage_margin_rate, base_margin_rate) + scaling_factor * notional
    taker_fee_rate = Decimal(str(product.get("taker_commission_rate") or "0"))
    estimated_fees = notional * taker_fee_rate * 2
    return (notional * margin_rate + estimated_fees) * Decimal("1.10")


def _settlement_to_inr_rate(product: dict[str, Any]) -> Decimal:
    settlement_asset = str(((product.get("settling_asset") or product.get("quoting_asset") or {}).get("symbol")) or "").upper()
    if settlement_asset == "INR":
        return Decimal("1")
    if settlement_asset in {"USD", "USDT"}:
        # Delta Exchange India publishes a fixed platform USD-INR conversion.
        return DELTA_INDIA_USD_INR_RATE
    raise MarginPreflightError(
        f"Automatic INR sizing does not support {settlement_asset or 'unknown'} settlement currency for this contract; order not sent."
    )


def _quantity_from_inr_budget(margin_budget_inr: float, reference_price: float, leverage: int, product: dict[str, Any]) -> tuple[int, Decimal]:
    """Choose whole contracts under the INR margin budget, with a 1-lot minimum."""
    budget = Decimal(str(margin_budget_inr))
    if budget <= 0:
        raise MarginPreflightError("Enter a positive INR margin budget.")
    inr_rate = _settlement_to_inr_rate(product)
    max_size = int(product.get("position_size_limit") or 1_000_000)
    max_size = max(1, min(max_size, 1_000_000))

    def cost_inr(qty: int) -> Decimal:
        return _estimated_margin_for_quantity(qty, reference_price, leverage, product) * inr_rate

    one_lot_cost = cost_inr(1)
    if one_lot_cost > budget:
        # User explicitly requested a one-contract minimum. The separate wallet
        # preflight still prevents submission when the account cannot cover it.
        return 1, one_lot_cost

    # Lot count is based on the estimated margin of one contract, matching the
    # requested rule: floor(INR budget / margin per lot). Product-level margin
    # scaling can make the final multi-lot estimate slightly non-linear; the
    # account wallet preflight below checks the complete requested quantity.
    quantity = max(1, min(max_size, int(budget // one_lot_cost)))
    return quantity, cost_inr(quantity)


async def _preflight_order_margin(symbol: str, quantity: int, reference_price: float, leverage: int, product: dict[str, Any]) -> None:
    """Conservatively block an order when the settlement wallet cannot cover estimated margin and fees."""
    if trade_client is None:
        raise RuntimeError("Delta account disconnected before the margin check.")
    wallet = await run_trade_call(trade_client.get_wallet_balance)
    balances = wallet.get("balances", []) if isinstance(wallet, dict) else []
    settlement_asset = (product.get("settling_asset") or product.get("quoting_asset") or {}).get("symbol")
    if not settlement_asset:
        raise MarginPreflightError(f"Pre-trade margin check could not identify {symbol}'s settlement asset; order not sent.")
    balance_row = next((row for row in balances if str(row.get("asset_symbol", "")).upper() == str(settlement_asset).upper()), None)
    if not balance_row or balance_row.get("available_balance") is None:
        raise MarginPreflightError(f"Pre-trade margin check could not read available {settlement_asset} balance; order not sent.")

    available = Decimal(str(balance_row["available_balance"]))
    contract_value = Decimal(str(product.get("contract_value") or "0"))
    price = Decimal(str(reference_price))
    if contract_value <= 0 or price <= 0 or leverage <= 0:
        raise MarginPreflightError(f"Pre-trade margin check could not estimate {symbol}'s order value; order not sent.")
    contract_unit = str(product.get("contract_unit_currency") or "").upper()
    if contract_unit and contract_unit == str(settlement_asset).upper():
        notional = Decimal(quantity) * contract_value
    else:
        notional = Decimal(quantity) * contract_value * price
    # Account for a small market-price move, margin scaling, and both entry/exit taker fees.
    notional *= Decimal("1.02")
    leverage_margin_rate = Decimal("1") / Decimal(leverage)
    base_margin_rate = Decimal(str(product.get("initial_margin") or "0")) / Decimal("100")
    scaling_factor = Decimal(str(product.get("initial_margin_scaling_factor") or "0"))
    margin_rate = max(leverage_margin_rate, base_margin_rate) + scaling_factor * notional
    taker_fee_rate = Decimal(str(product.get("taker_commission_rate") or "0"))
    estimated_fees = notional * taker_fee_rate * 2
    estimated_required = (notional * margin_rate + estimated_fees) * Decimal("1.10")
    if available < estimated_required:
        raise MarginPreflightError(
            f"Pre-trade margin check blocked {symbol}: available {available:.4f} {settlement_asset}, estimated requirement {estimated_required:.4f} {settlement_asset} including fees and safety buffer. Order not sent."
        )

def _parse_delta_order_response(response: Any) -> tuple[str, str, dict[str, Any]]:
    """Validate an order response, including IOC cancellation after a partial fill."""
    if not isinstance(response, dict) or response.get("success") is not True:
        raise RuntimeError("Delta returned an unsuccessful or invalid order response.")
    order = response.get("result")
    if not isinstance(order, dict):
        raise RuntimeError("Delta order response has no result object; order status is uncertain.")
    order_id = order.get("id")
    state = str(order.get("state") or "").lower()
    if order_id is None:
        raise RuntimeError("Delta response has no order ID; inspect Delta order history before retrying.")
    if state not in {"open", "pending", "closed", "cancelled", "canceled"}:
        raise RuntimeError(
            f"Delta returned order {order_id} with unexpected state '{state or 'missing'}'. "
            "Inspect Delta order history before retrying."
        )
    return str(order_id), state, order


def _ioc_retry_wait_seconds(attempt_index: int, first_attempt_started: float, now: float) -> float:
    """Keep zero-fill retries on a 0, 5, 10-second schedule from attempt one."""
    target_offset = (attempt_index - 1) * 5.0
    return max(0.0, target_offset - (now - first_attempt_started))


async def _submit_signal_order(symbol: str, side: str, reference_price: float, config: dict[str, Any]) -> dict[str, Any]:
    """Submit up to three capped IOC entries, then protect the actual filled position."""
    if trade_client is None:
        raise RuntimeError("Delta account disconnected before order placement.")
    environment = (credentials or {}).get("environment", "india")
    if environment != "india":
        raise RuntimeError("Automated orders are restricted to Delta Exchange India Production.")
    if side not in {"buy", "sell"}:
        raise ValueError("Unsupported entry side.")

    stop_loss_pct = Decimal(str(config["stop_loss_pct"]))
    target_pct = Decimal(str(config["target_pct"]))
    leverage = int(config["leverage"])
    margin_budget_inr = float(config.get("margin_budget_inr", 25.0))

    async with httpx.AsyncClient(transport=delta_http_transport(), timeout=10) as market:
        product_response = await market.get(f"{BASE_URLS[environment]}/v2/products/{symbol}")
        product_response.raise_for_status()
        product = product_response.json().get("result", {})

    product_type = product.get("product_type") or product.get("contract_type")
    if product_type not in {"futures", "perpetual_futures"}:
        raise ValueError(f"{symbol} is not a futures contract.")
    if product.get("state") != "live" or product.get("trading_status", "operational") != "operational":
        raise ValueError(f"{symbol} is not live and operational.")
    product_id = product.get("id") or product.get("product_id")
    if product_id is None:
        raise ValueError(f"Delta returned no product ID for {symbol}.")

    async def live_market_snapshot() -> tuple[Decimal, Decimal, Decimal]:
        """Return fresh LTP, best ask and best bid from Delta public REST endpoints."""
        async with httpx.AsyncClient(transport=delta_http_transport(), timeout=8) as market:
            ticker_resp, book_resp = await asyncio.gather(
                market.get(f"{BASE_URLS[environment]}/v2/tickers/{symbol}"),
                market.get(f"{BASE_URLS[environment]}/v2/l2orderbook/{symbol}"),
            )
            ticker_resp.raise_for_status()
            book_resp.raise_for_status()
            ticker = ticker_resp.json().get("result", {})
            book = book_resp.json().get("result", {})
        ltp = Decimal(str(ticker.get("close") or "0"))
        asks = book.get("sell") or []
        bids = book.get("buy") or []
        if ltp <= 0 or not asks or not bids:
            raise RuntimeError(f"Delta returned incomplete live ticker/orderbook data for {symbol}; entry skipped.")
        best_ask = Decimal(str(asks[0].get("price") or "0"))
        best_bid = Decimal(str(bids[0].get("price") or "0"))
        if best_ask <= 0 or best_bid <= 0:
            raise RuntimeError(f"Delta returned invalid best ask/bid for {symbol}; entry skipped.")
        return ltp, best_ask, best_bid

    ltp, _, _ = await live_market_snapshot()
    quantity, estimated_margin_inr = _quantity_from_inr_budget(
        margin_budget_inr, float(ltp), leverage, product
    )
    one_lot_margin_inr = _estimated_margin_for_quantity(
        1, float(ltp), leverage, product
    ) * _settlement_to_inr_rate(product)
    await _preflight_order_margin(symbol, quantity, float(ltp), leverage, product)

    tick_size = Decimal(str(product.get("tick_size") or "0"))
    if tick_size <= 0:
        raise RuntimeError(f"Delta returned an invalid tick size for {symbol}; order not sent.")

    if not auto_execution["armed"] or trade_client is None:
        raise RuntimeError("Auto execution was stopped before the order could be submitted.")
    await run_trade_call(
        trade_client._private_request,
        "POST",
        f"/v2/products/{product_id}/orders/leverage",
        {"leverage": leverage},
    )

    accepted_order_id = None
    accepted_order = None
    filled_size = 0
    average_fill = Decimal("0")
    attempts = (Decimal("0.0005"), Decimal("0.0010"), Decimal("0.0020"))
    first_attempt_started: float | None = None

    for attempt_index, cap_fraction in enumerate(attempts, start=1):
        if attempt_index > 1 and first_attempt_started is not None:
            wait_seconds = _ioc_retry_wait_seconds(
                attempt_index, first_attempt_started, time.monotonic()
            )
            if wait_seconds > 0:
                await asyncio.sleep(wait_seconds)
        if not auto_execution["armed"] or trade_client is None:
            raise RuntimeError("Auto execution was stopped before the order could be submitted.")
        current_ltp, best_ask, best_bid = await live_market_snapshot()
        if side == "buy":
            max_price = current_ltp * (Decimal("1") + cap_fraction)
            raw_limit = min(best_ask, max_price)
            limit_price = (raw_limit / tick_size).to_integral_value(rounding=ROUND_DOWN) * tick_size
            if limit_price <= 0 or limit_price > max_price:
                raise RuntimeError("BUY limit price could not be kept within the configured LTP cap.")
        else:
            min_price = current_ltp * (Decimal("1") - cap_fraction)
            raw_limit = max(best_bid, min_price)
            limit_price = (raw_limit / tick_size).to_integral_value(rounding=ROUND_UP) * tick_size
            if limit_price < min_price:
                raise RuntimeError("SELL limit price could not be kept within the configured LTP floor.")

        payload = {
            "product_id": int(product_id),
            "product_symbol": symbol,
            "size": quantity,
            "side": side,
            "order_type": "limit_order",
            "limit_price": str(limit_price),
            "time_in_force": "ioc",
            "mmp": "disabled",
            "post_only": False,
            "reduce_only": False,
            "client_order_id": f"ji{int(time.time() * 1000)}{attempt_index}"[:32],
            "cancel_orders_accepted": False,
        }
        if attempt_index == 1:
            first_attempt_started = time.monotonic()
        try:
            response = await run_trade_call(
                trade_client._private_request, "POST", "/v2/orders", payload
            )
            order_id, order_state, _ = _parse_delta_order_response(response)
        except Exception as exc:
            detail = (
                f"{symbol} IOC attempt {attempt_index} response is uncertain; no blind retry was sent. "
                f"Check Delta order history. {str(exc)[:160]}"
            )
            add_order_event(symbol, side, "Unverified", detail)
            add_log(detail, "error")
            raise UnverifiedOrderError(symbol, None, detail) from exc

        try:
            order_data = await run_trade_call(trade_client.get_order, order_id)
        except Exception as exc:
            detail = (
                f"IOC order {order_id} was submitted but its fill could not be verified; "
                f"symbol blocked to prevent duplicate entry. {str(exc)[:150]}"
            )
            add_order_event(symbol, side, "Unverified", detail, order_id)
            add_log(detail, "error")
            raise UnverifiedOrderError(symbol, order_id, detail) from exc

        try:
            order_size = int(order_data.get("size"))
            unfilled_size = int(order_data.get("unfilled_size"))
            this_filled = order_size - unfilled_size
            if order_size != quantity or this_filled < 0 or this_filled > quantity:
                raise ValueError("Unexpected size/unfilled_size returned by Delta.")
            this_average = Decimal(str(order_data.get("average_fill_price") or "0"))
            if this_filled > 0 and this_average <= 0:
                raise ValueError("Delta did not return an average fill price for a filled IOC order.")
        except Exception as exc:
            detail = f"Could not safely verify IOC fill details for order {order_id}: {str(exc)[:150]}"
            add_order_event(symbol, side, "Unverified", detail, order_id)
            add_log(detail, "error")
            raise UnverifiedOrderError(symbol, order_id, detail) from exc

        add_log(
            f"{symbol} {side.upper()} IOC attempt {attempt_index}/3: limit {limit_price}, "
            f"LTP {current_ltp}, state {order_state}, filled {this_filled}/{quantity}.",
            "info",
        )
        if this_filled > 0:
            accepted_order_id = order_id
            accepted_order = order_data
            filled_size = this_filled
            average_fill = this_average
            # A partial IOC fill is protected as-is; its unfilled remainder is cancelled by IOC.
            break
        if attempt_index == 1:
            add_log(
                f"{symbol}: first IOC attempt had zero fill; second 0.10% cap scheduled at 5 seconds.",
                "warning",
            )
        elif attempt_index == 2:
            add_log(
                f"{symbol}: second IOC attempt had zero fill; final 0.20% cap scheduled at 10 seconds.",
                "warning",
            )

    if filled_size == 0 or accepted_order_id is None:
        detail = f"{symbol} {side.upper()} skipped: all three capped IOC attempts had zero fill; no pending order remains."
        add_order_event(symbol, side, "Skipped", detail)
        add_log(detail, "warning")
        return {"status": "skipped", "order_id": None, "quantity": 0}

    # Derive the protective levels from the exchange-reported average fill, never candle close/LTP.
    if side == "buy":
        raw_stop = average_fill * (Decimal("1") - stop_loss_pct / Decimal("100"))
        raw_target = average_fill * (Decimal("1") + target_pct / Decimal("100"))
        stop_loss = (raw_stop / tick_size).to_integral_value(rounding=ROUND_DOWN) * tick_size
        target = (raw_target / tick_size).to_integral_value(rounding=ROUND_UP) * tick_size
        actual_sl_pct = (average_fill - stop_loss) / average_fill * Decimal("100")
        actual_tp_pct = (target - average_fill) / average_fill * Decimal("100")
    else:
        raw_stop = average_fill * (Decimal("1") + stop_loss_pct / Decimal("100"))
        raw_target = average_fill * (Decimal("1") - target_pct / Decimal("100"))
        stop_loss = (raw_stop / tick_size).to_integral_value(rounding=ROUND_UP) * tick_size
        target = (raw_target / tick_size).to_integral_value(rounding=ROUND_DOWN) * tick_size
        actual_sl_pct = (stop_loss - average_fill) / average_fill * Decimal("100")
        actual_tp_pct = (average_fill - target) / average_fill * Decimal("100")

    # Preserve the previously agreed proportional tolerance: SL 0.98x–1.06x,
    # target 0.98x–1.02x of configured percentages (e.g. 0.49–0.53% and 1.96–2.04%).
    tolerance_warnings = []
    if not (stop_loss_pct * Decimal("0.98") <= actual_sl_pct <= stop_loss_pct * Decimal("1.06")):
        tolerance_warnings.append(
            f"tick-rounded SL risk {actual_sl_pct:.5f}% is outside the agreed range for {stop_loss_pct}%"
        )
    if not (target_pct * Decimal("0.98") <= actual_tp_pct <= target_pct * Decimal("1.02")):
        tolerance_warnings.append(
            f"tick-rounded target {actual_tp_pct:.5f}% is outside the agreed range for {target_pct}%"
        )

    # Delta's exchange-side position bracket triggers from Mark Price.
    # Both exits are market orders.
    bracket_payload = {
        "product_id": int(product_id),
        "product_symbol": symbol,
        "stop_loss_order": {"order_type": "market_order", "stop_price": str(stop_loss)},
        "take_profit_order": {"order_type": "market_order", "stop_price": str(target)},
        "bracket_stop_trigger_method": "mark_price",
    }
    bracket_verified = False
    bracket_post_attempted = False
    bracket_errors: list[str] = []

    def price_matches(actual: Any, expected: Decimal) -> bool:
        try:
            return Decimal(str(actual)) == expected
        except Exception:
            return False

    for bracket_attempt in range(1, 4):
        # Always inspect Delta first. Never POST another bracket while an existing
        # bracket/stop leg is visible; this avoids duplicate bracket requests.
        try:
            live_orders = await run_trade_call(trade_client.get_open_orders, int(product_id))
            try:
                parent_order = await run_trade_call(trade_client.get_order, accepted_order_id)
                if isinstance(parent_order, dict):
                    live_orders.append(parent_order)
            except Exception as exc:
                bracket_errors.append(
                    f"attempt {bracket_attempt}: parent order bracket details unavailable: {str(exc)[:120]}"
                )

            sl_found = False
            tp_found = False
            protective_state_present = False
            for live_order in live_orders:
                if int(live_order.get("product_id") or product_id) != int(product_id):
                    continue
                order_type = live_order.get("stop_order_type")
                if order_type in {"stop_loss_order", "take_profit_order"} or live_order.get("bracket_order") is True:
                    protective_state_present = True
                if order_type == "stop_loss_order" and price_matches(live_order.get("stop_price"), stop_loss):
                    sl_found = True
                elif order_type == "take_profit_order" and price_matches(live_order.get("stop_price"), target):
                    tp_found = True

                if live_order.get("bracket_order") is True:
                    if price_matches(live_order.get("bracket_stop_loss_price"), stop_loss):
                        sl_found = True
                    if price_matches(live_order.get("bracket_take_profit_price"), target):
                        tp_found = True

            if sl_found and tp_found:
                bracket_verified = True
                break

            bracket_errors.append(
                f"attempt {bracket_attempt}: Delta shows SL={'yes' if sl_found else 'no'}, "
                f"TP={'yes' if tp_found else 'no'}"
            )
        except Exception as exc:
            # If Delta state cannot be read, do not risk a duplicate POST.
            bracket_errors.append(
                f"attempt {bracket_attempt}: could not read existing Delta bracket state: {str(exc)[:160]}"
            )
            protective_state_present = True

        # Only create a bracket when Delta confirms that no protective bracket/leg
        # exists. If a partial/mismatched bracket is visible, wait and re-check it;
        # never send a second bracket POST over an existing one.
        if not bracket_verified and not protective_state_present and not bracket_post_attempted:
            try:
                # Mark before sending: even a timeout/error can mean Delta accepted
                # the request. Never blindly repeat an ambiguous bracket POST.
                bracket_post_attempted = True
                bracket_response = await run_trade_call(
                    trade_client._private_request, "POST", "/v2/orders/bracket", bracket_payload
                )
                if not isinstance(bracket_response, dict) or bracket_response.get("success") is not True:
                    raise RuntimeError("Delta did not confirm bracket creation.")
            except Exception as exc:
                bracket_errors.append(f"attempt {bracket_attempt}: {str(exc)[:180]}")

        if bracket_attempt < 3:
            await asyncio.sleep(0.75)

    if bracket_verified:
        position = await run_trade_call(trade_client.get_position, int(product_id))
        live_size = int(float(position.get("size") or 0))
        expected_sign = 1 if side == "buy" else -1
        if live_size == 0 or (1 if live_size > 0 else -1) != expected_sign:
            bracket_verified = False
            bracket_errors.append(
                f"Delta live position size {live_size} does not confirm the filled {side} position"
            )

    if not bracket_verified:
        reason = "; ".join(bracket_errors[-3:]) or "Delta did not confirm both protective orders."
        detail = (
            f"Entry {accepted_order_id} filled {filled_size}/{quantity}, but SL and TP were not both "
            f"confirmed by Delta after 3 attempts. Emergency reduce-only IOC close will be attempted. "
            f"Reason: {reason[:420]}"
        )
        add_order_event(symbol, side, "Unverified", detail, accepted_order_id)
        add_log(detail, "error")
        try:
            await _emergency_close_unprotected_entry(symbol, int(product_id))
        except Exception as close_exc:
            blocked_detail = (
                f"{detail} Emergency close also failed: {str(close_exc)[:220]}. "
                "This symbol is blocked; immediately manage the open position in Delta."
            )
            add_log(blocked_detail, "error")
            raise UnverifiedOrderError(symbol, accepted_order_id, blocked_detail) from close_exc

        skipped_detail = (
            f"{symbol} entry was closed and marked Skipped because Delta did not confirm both SL and TP "
            f"after 3 attempts. {reason[:300]}"
        )
        add_order_event(symbol, side, "Skipped", skipped_detail, accepted_order_id)
        add_log(skipped_detail, "warning")
        return {
            "status": "skipped",
            "order_id": accepted_order_id,
            "quantity": 0,
            "requested_quantity": quantity,
            "reason": "Delta did not confirm both SL and TP after 3 attempts; entry closed.",
        }

    detail = (
        f"{filled_size}/{quantity} contract(s) filled at average {average_fill}; "
        f"IOC remainder cancelled; live LTP bracket confirmed · SL {stop_loss} ({actual_sl_pct:.4f}%) "
        f"· TP {target} ({actual_tp_pct:.4f}%)."
    )
    add_order_event(symbol, side, "Accepted", detail, accepted_order_id)
    if tolerance_warnings:
        add_log(
            f"{symbol}: exchange tick size prevents the configured SL/TP tolerance: "
            + "; ".join(tolerance_warnings),
            "warning",
        )
    add_log(
        f"Auto {side.upper()} protected: {symbol} · {detail} · estimated margin ₹{estimated_margin_inr:.2f} "
        f"(₹{one_lot_margin_inr:.2f}/lot) · {leverage}x · order {accepted_order_id}.",
        "success",
    )
    return {
        "status": str(accepted_order.get("state") or "accepted"),
        "order_id": accepted_order_id,
        "quantity": filled_size,
        "requested_quantity": quantity,
        "average_fill_price": float(average_fill),
        "estimated_margin_inr": float(estimated_margin_inr),
        "stop_loss": float(stop_loss),
        "target": float(target),
        "stop_loss_pct_actual": float(actual_sl_pct),
        "target_pct_actual": float(actual_tp_pct),
    }


async def submit_signal_order(symbol: str, side: str, reference_price: float, config: dict[str, Any]) -> dict[str, Any]:
    # Serialize preflight plus order submission so simultaneous signals cannot spend the same balance.
    async with order_submission_lock:
        return await _submit_signal_order(symbol, side, reference_price, config)

async def _get_product_for_symbol(symbol: str) -> dict[str, Any]:
    env = (credentials or {}).get("environment", "india")
    async with httpx.AsyncClient(transport=delta_http_transport(), timeout=10) as client:
        response = await client.get(f"{BASE_URLS[env]}/v2/products/{symbol}")
        response.raise_for_status()
        product = response.json().get("result", {})
    if not isinstance(product, dict) or not product.get("id"):
        raise RuntimeError(f"Could not resolve Delta product id for {symbol}.")
    return product


async def _close_symbol_position(symbol: str, product_id: int) -> None:
    """Keep sending reduce-only IOC closes until Delta confirms zero position.

    Auto Execution remains armed during a reversal. The caller can submit the
    opposite entry only after this function returns successfully.
    """
    while True:
        if trade_client is None or not auto_execution["armed"]:
            raise RuntimeError("Delta disconnected or Auto Execution was manually disarmed during position close.")

        try:
            # Always read the real-time position and close only its remaining size.
            position = await run_trade_call(trade_client.get_position, product_id)
            size = int(float(position.get("size") or 0))
            if size == 0:
                add_order_event(symbol, "close", "Closed", "Delta confirms the position is flat.")
                add_log(f"{symbol} position closed; Delta confirms zero size. Reversal can proceed.", "success")
                return

            close_side = "sell" if size > 0 else "buy"
            payload = {
                "product_id": product_id,
                "product_symbol": symbol,
                "size": abs(size),
                "side": close_side,
                "order_type": "market_order",
                "time_in_force": "ioc",
                "mmp": "disabled",
                "post_only": False,
                "reduce_only": True,
                "client_order_id": f"rv{int(time.time() * 1000)}"[:32],
                "cancel_orders_accepted": False,
            }
            response = await run_trade_call(
                trade_client._private_request, "POST", "/v2/orders", payload
            )
            close_id, close_state, _ = _parse_delta_order_response(response)
            add_order_event(
                symbol, close_side, "Closing",
                f"Reduce-only IOC close submitted for {abs(size)} contract(s). Checking live position again.",
                close_id,
            )
            add_log(
                f"{symbol}: reduce-only {close_side.upper()} close submitted for {abs(size)} contract(s); "
                "waiting for Delta's zero-size confirmation.",
                "warning",
            )
            # IOC orders execute immediately or cancel the unfilled remainder.
            # Re-read the live position before submitting any further close.
            await asyncio.sleep(0.75)

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Never send the opposite entry while the position is uncertain.
            # Keep ARM enabled and retry after a pause; disconnect/manual disarm
            # is handled by the check at the top of the next iteration.
            add_log(
                f"{symbol}: close not confirmed; Auto Execution remains armed. "
                f"Retrying after error: {str(exc)[:160]}",
                "warning",
            )
            await asyncio.sleep(2.0)


async def _emergency_close_unprotected_entry(symbol: str, product_id: int, max_attempts: int = 3) -> None:
    """Make bounded reduce-only IOC attempts for an entry that lacks confirmed SL+TP."""
    last_error = "Delta position did not become flat."
    for attempt in range(1, max_attempts + 1):
        if trade_client is None:
            raise RuntimeError("Delta disconnected during emergency close.")
        try:
            position = await run_trade_call(trade_client.get_position, product_id)
            size = int(float(position.get("size") or 0))
            if size == 0:
                add_log(f"{symbol}: emergency close verified; Delta confirms zero position size.", "success")
                return

            close_side = "sell" if size > 0 else "buy"
            payload = {
                "product_id": product_id,
                "product_symbol": symbol,
                "size": abs(size),
                "side": close_side,
                "order_type": "market_order",
                "time_in_force": "ioc",
                "mmp": "disabled",
                "post_only": False,
                "reduce_only": True,
                "client_order_id": f"sl{int(time.time() * 1000)}{attempt}"[:32],
                "cancel_orders_accepted": False,
            }
            response = await run_trade_call(
                trade_client._private_request, "POST", "/v2/orders", payload
            )
            close_id, _, _ = _parse_delta_order_response(response)
            add_order_event(
                symbol, close_side, "Closing",
                f"Emergency reduce-only IOC close attempt {attempt}/{max_attempts}.", close_id,
            )
            await asyncio.sleep(0.75)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            last_error = str(exc)[:200]
            add_log(
                f"{symbol}: emergency reduce-only IOC close attempt {attempt}/{max_attempts} failed: {last_error}",
                "error",
            )
            if attempt < max_attempts:
                await asyncio.sleep(0.5)

    # One final exchange-side position read is required before declaring failure.
    try:
        position = await run_trade_call(trade_client.get_position, product_id)
        if int(float(position.get("size") or 0)) == 0:
            add_log(f"{symbol}: emergency close verified; Delta confirms zero position size.", "success")
            return
        last_error = f"Delta still reports open position size {position.get('size')}."
    except Exception as exc:
        last_error = f"Final position verification failed: {str(exc)[:160]}"

    critical = (
        f"CRITICAL: {symbol} remains unprotected after SL/TP verification failure. "
        f"Emergency reduce-only IOC close was not confirmed after {max_attempts} attempts. "
        f"{last_error} Symbol is blocked; immediately manage the position in Delta."
    )
    add_log(critical, "error")
    raise RuntimeError(critical)


async def process_auto_signals(rows: list[dict[str, Any]]) -> None:
    if not auto_execution["armed"] or trade_client is None:
        return
    for row in rows:
        side = {"Buy": "buy", "Sell": "sell"}.get(row.get("signal"))
        symbol = str(row.get("symbol") or "").upper()
        candle_time = int(row.get("candle_time") or 0)
        if not side or not symbol or not candle_time:
            continue
        if last_auto_candle.get(symbol) == candle_time or symbol in auto_inflight_symbols:
            continue
        # A failed request on an older candle must never delay a fresh candle signal.
        if auto_retry_candle.get(symbol) == candle_time and time.monotonic() < auto_retry_after.get(symbol, 0):
            continue
        if auto_retry_candle.get(symbol) != candle_time:
            auto_retry_candle.pop(symbol, None)
            auto_retry_after.pop(symbol, None)

        auto_inflight_symbols.add(symbol)
        try:
            if not auto_execution["armed"] or trade_client is None:
                continue
            product = await _get_product_for_symbol(symbol)
            product_id = int(product["id"])
            # Use the real-time endpoint: the margined positions endpoint may lag fills.
            position = await run_trade_call(trade_client.get_position, product_id)
            size = int(float(position.get("size") or 0))

            # If a prior accepted entry is being tracked, do not trust a single
            # temporarily-flat position snapshot. Recheck it before allowing a
            # new entry; this prevents duplicate positions after delayed fills.
            tracked_order_id = auto_entry_orders.get(symbol)
            if tracked_order_id:
                if size == 0:
                    for _ in range(3):
                        await asyncio.sleep(0.35)
                        if trade_client is None:
                            raise RuntimeError("Delta disconnected while confirming the tracked entry position.")
                        position = await run_trade_call(trade_client.get_position, product_id)
                        size = int(float(position.get("size") or 0))
                        if size != 0:
                            break
                if size != 0:
                    auto_entry_orders.pop(symbol, None)
                else:
                    try:
                        tracked_order = await run_trade_call(trade_client.get_order, tracked_order_id)
                        tracked_state = str(tracked_order.get("state") or "").lower()
                    except Exception:
                        tracked_state = "unknown"
                    if tracked_state in {"closed", "cancelled", "canceled", "rejected", "expired"}:
                        auto_entry_orders.pop(symbol, None)
                        add_log(f"{symbol}: Delta confirms the prior entry is no longer pending and position is flat; next candle signal may be processed.", "info")
                    else:
                        last_auto_candle[symbol] = candle_time
                        add_order_event(symbol, side, "Skipped", f"Waiting for Delta to confirm prior entry {tracked_order_id}; duplicate position blocked.", tracked_order_id)
                        continue

            # An accepted but unverified order must never be blindly retried.
            # Keep the global algo armed, but block this symbol until the live
            # position is flat and the original entry order is no longer pending.
            blocked = auto_blocked_symbols.get(symbol)
            if blocked is not None:
                if size == 0:
                    for _ in range(3):
                        await asyncio.sleep(0.35)
                        if trade_client is None:
                            raise RuntimeError("Delta disconnected while confirming blocked-symbol position.")
                        position = await run_trade_call(trade_client.get_position, product_id)
                        size = int(float(position.get("size") or 0))
                        if size != 0:
                            break
                if size != 0:
                    last_auto_candle[symbol] = candle_time
                    add_order_event(
                        symbol, side, "Skipped",
                        f"Unverified {blocked.get('order_id') or 'prior'} order: existing position is still open; duplicate entry/reversal blocked. {blocked.get('reason', '')}"[:240],
                        blocked.get("order_id"),
                    )
                    continue
                blocked_order_id = blocked.get("order_id")
                if blocked_order_id:
                    try:
                        blocked_order = await run_trade_call(trade_client.get_order, blocked_order_id)
                        blocked_state = str(blocked_order.get("state") or "").lower()
                    except Exception:
                        blocked_state = "unknown"
                    if blocked_state not in {"closed", "cancelled", "canceled", "rejected", "expired"}:
                        last_auto_candle[symbol] = candle_time
                        add_order_event(
                            symbol, side, "Skipped",
                            f"Waiting for Delta to confirm prior order {blocked_order_id} is no longer pending; duplicate entry blocked.",
                            blocked_order_id,
                        )
                        continue
                auto_blocked_symbols.pop(symbol, None)
                add_log(f"{symbol} is confirmed flat and its prior uncertain order is no longer pending; symbol entry lock released.", "warning")

            if size:
                current_side = "buy" if size > 0 else "sell"
                if current_side == side:
                    # Re-check briefly before consuming this candle. This avoids treating a
                    # just-filled SL as an open position if the position snapshot is updating.
                    for _ in range(3):
                        await asyncio.sleep(0.35)
                        if trade_client is None:
                            raise RuntimeError("Delta disconnected while checking the current position.")
                        position = await run_trade_call(trade_client.get_position, product_id)
                        size = int(float(position.get("size") or 0))
                        if size == 0:
                            break
                        current_side = "buy" if size > 0 else "sell"
                        if current_side != side:
                            break
                    if size and ("buy" if size > 0 else "sell") == side:
                        last_auto_candle[symbol] = candle_time
                        auto_retry_after.pop(symbol, None)
                        auto_retry_candle.pop(symbol, None)
                        add_order_event(symbol, side, "Skipped", "Same-side position is still open after live position re-check.")
                        continue
                if size:
                    current_side = "buy" if size > 0 else "sell"
                    if current_side != side:
                        last_auto_candle[symbol] = candle_time
                        auto_retry_after.pop(symbol, None)
                        auto_retry_candle.pop(symbol, None)
                        add_order_event(
                            symbol, side, "Skipped",
                            f"Opposite {side.upper()} signal ignored; existing {current_side.upper()} position remains open. No reverse entry submitted.",
                        )
                        add_log(
                            f"{symbol}: opposite {side.upper()} signal ignored because {current_side.upper()} position is open; no auto-close or reverse entry.",
                            "info",
                        )
                        continue

            if not auto_execution["armed"] or trade_client is None:
                continue
            # The candle is consumed only after a successful entry, verified reversal,
            # or a deliberate same-side skip. A transient failure remains retryable.
            symbol_config = dict(auto_execution.get("symbol_settings", {}).get(symbol) or {key: auto_execution[key] for key in ("margin_budget_inr", "leverage", "stop_loss_pct", "target_pct")})
            submitted = await submit_signal_order(symbol, side, float(row["close"]), symbol_config)
            if submitted.get("order_id") is not None:
                auto_entry_orders[symbol] = str(submitted["order_id"])
            last_auto_candle[symbol] = candle_time
            auto_retry_after.pop(symbol, None)
            auto_retry_candle.pop(symbol, None)
        except UnverifiedOrderError as exc:
            # The POST may already have created a position. Consume this candle
            # and lock only this symbol; never retry the same order blindly.
            last_auto_candle[symbol] = candle_time
            auto_retry_after.pop(symbol, None)
            auto_retry_candle.pop(symbol, None)
            auto_blocked_symbols[symbol] = {
                "order_id": exc.order_id,
                "reason": exc.detail,
            }
            # The Unverified activity event was already recorded by submit.
            add_log(f"{symbol} blocked from new entries pending live position/order verification. Global Auto Execution remains armed.", "warning")
        except MarginPreflightError as exc:
            last_auto_candle[symbol] = candle_time
            auto_retry_after.pop(symbol, None)
            auto_retry_candle.pop(symbol, None)
            add_order_event(symbol, side, "Blocked", str(exc)[:240])
            add_log(f"Auto {side.upper()} blocked before submission for {symbol}: {str(exc)[:180]}", "warning")
        except Exception as exc:
            # Retry this candle after a short throttle; a newer candle is always eligible immediately.
            auto_retry_candle[symbol] = candle_time
            auto_retry_after[symbol] = time.monotonic() + 2.0
            add_order_event(symbol, side, "Rejected", str(exc)[:240])
            add_log(f"Auto {side.upper()} failed for {symbol}: {str(exc)[:180]}", "error")
        finally:
            auto_inflight_symbols.discard(symbol)


@app.post("/api/positions/close-all")
async def close_all_positions(body: ConfirmAction):
    raise HTTPException(503, "Scanner position closing is disabled until the Delta close-order integration is verified. Close positions in the Delta Exchange app.")


@app.get("/api/positions")
async def get_positions():
    if trade_client is None:
        return {
            "connected": False,
            "positions": [],
            "error": "Connect to Delta to view account positions.",
        }
    try:
        positions = await asyncio.to_thread(trade_client.get_open_positions)
        return {"connected": True, "positions": positions}
    except Exception as exc:
        add_log(f"Could not refresh open positions: {str(exc)[:180]}", "error")
        raise HTTPException(502, f"Could not refresh positions: {str(exc)[:240]}") from exc


@app.post("/api/positions/close")
async def close_one_position(body: PositionAction):
    raise HTTPException(503, "Scanner position closing is disabled until the Delta close-order integration is verified. Close positions in the Delta Exchange app.")


@app.post("/api/start")
async def start(body: ScanRequest):
    global scan_task, scan_config, latest
    if body.timeframe not in RESOLUTIONS:
        raise HTTPException(400, "Unsupported timeframe")
    symbols = list(dict.fromkeys(s.strip().upper() for s in body.symbols if s.strip()))
    if not symbols:
        raise HTTPException(400, "Add at least one symbol")

    base_url = BASE_URLS[(credentials or {}).get("environment", "india")]
    async with httpx.AsyncClient(transport=delta_http_transport(), timeout=10) as market_client:
        checks = await asyncio.gather(
            *(validate_futures_market(market_client, base_url, symbol) for symbol in symbols),
            return_exceptions=True,
        )
    valid_symbols: list[str] = []
    invalid_markets: dict[str, str] = {}
    for symbol, result in zip(symbols, checks):
        if isinstance(result, Exception):
            invalid_markets[symbol] = f"Could not verify this market with Delta: {str(result)[:120]}"
        elif result[0]:
            valid_symbols.append(symbol)
        else:
            invalid_markets[symbol] = result[1]
    for symbol, reason in invalid_markets.items():
        add_log(
            f"Monitoring skipped for {symbol}: {reason} No candle data, signals, or orders will be generated for this market.",
            "warning",
        )
    if not valid_symbols:
        add_log("Scanner did not start because none of the Watchlist markets are valid live futures markets on Delta.", "error")
        raise HTTPException(422, "No valid live futures markets found on Delta. See Session activity for each skipped market and reason.")

    auto_execution["armed"] = False
    last_auto_candle.clear()
    auto_retry_after.clear()
    auto_retry_candle.clear()
    scan_config = {
        "settings": {**body.dict(), "symbols": symbols},
        "valid_symbols": valid_symbols,
        "invalid_markets": invalid_markets,
        "environment": (credentials or {}).get("environment", "india"),
    }
    if scan_task and not scan_task.done():
        scan_task.cancel()
    latest = {"running": True, "rows": [], "timestamp": None, "error": None}
    scan_task = asyncio.create_task(scan_loop())
    add_log(
        f"Scanner started: monitoring {len(valid_symbols)} valid Delta futures market(s)"
        + (f" · skipped {len(invalid_markets)} invalid/unavailable market(s)" if invalid_markets else "")
        + f" · timeframe {body.timeframe} · EMA {body.ema_period} · Supertrend {body.supertrend_atr_period}/{body.supertrend_multiplier:g}.",
        "info",
    )
    return {"running": True}


@app.post("/api/stop")
async def stop():
    global scan_task, latest
    if scan_task and not scan_task.done():
        scan_task.cancel()
    scan_task = None
    latest["running"] = False
    auto_execution["armed"] = False
    add_log("Scanner stopped.")
    return {"running": False}
