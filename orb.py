"""ORB algos for Nifty/Sensex on Angel One (tab A = ORB-1, tab B = ORB-2). Paper mode by default.
Log in on the dashboard with API key, client code, PIN and TOTP secret (kept in memory only).
Run: pip install smartapi-python flask requests pyotp ; python orb.py ; open http://localhost:5000
"""
import os, json, time, threading, datetime as dt, requests, hmac, codecs
from zoneinfo import ZoneInfo
from flask import Flask, jsonify, request, send_from_directory, Response
from SmartApi import SmartConnect
import broker_execution as broker

IST = ZoneInfo("Asia/Kolkata")
now = lambda: dt.datetime.now(IST)
URLS = (
    "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
    "https://margincalculator.angelbroking.com/OpenAPI_Files/files/OpenAPIScripMaster.json",
)
STATE_FILE = "orb_state.json"
TRADE_HISTORY_FILE = "orb_trade_history.json"
API_KEY = ""     # <- paste your Angel One API key here (keep this file private)
sa = None        # set by /api/login; credentials are kept in memory only, never written to disk
CLIENT = ""
MASTER = []
MASTER_STATUS = "waiting"
MASTER_RETRY_AT = 0
BASE = dict(or_minutes=30, buffer=40, premium=60, hedge=5, sl_pct=30, exit_time="15:15",
            cutoff="15:00", lots=1, expiry=0, mode="paper", cost=1.5, option_buffer=10)
STRATEGY_NAMES = {"A": "ORB-1", "B": "ORB-2", "C": "Supertrend"}
INSTRUMENTS = {
    "NIFTY": dict(name="NIFTY", exchange="NFO", index_exchange="NSE", index_token="99926000",
                  premium=60, hedge=5),
    "SENSEX": dict(name="SENSEX", exchange="BFO", index_exchange="BSE", index_token="99919000",
                   premium=155, hedge=13),
}
CANDLE_CACHE = {}
CANDLE_FETCH_MINUTE = {}
CANDLE_RETRY_AT = {}
CANDLE_ERRORS = {}
CANDLE_LOCK = threading.Lock()
CANDLE_LAST_REQUEST = 0.0
CANDLE_CACHE_DATE = ""
EXPIRY_CACHE = {}
TRADE_HISTORY = []
CHAIN_LOCK = threading.Lock()
MASTER_WARM_LOCK = threading.Lock()
SAVE_LOCK = threading.RLock()
BROKER_LOCK = threading.RLock()


def angel_window(n=None):
    n = n or now()
    return n.weekday() < 5 and dt.time(9, 15) <= n.time() <= dt.time(15, 30)


def smart_call(label, func, retries=3, delay=15):
    if not angel_window():
        raise RuntimeError("Angel One requests are disabled outside 09:15-15:30 IST on weekdays")
    last_error = None
    for attempt in range(retries):
        try:
            r = func()
            if isinstance(r, dict) and r.get("status") is False:
                message = str(r.get("message", "API request failed"))
                raise RuntimeError(message)
            return r
        except Exception as e:
            last_error = e
            message = str(e).lower()
            if attempt + 1 < retries and ("rate" in message or "access denied" in message or "timeout" in message):
                time.sleep(delay * (attempt + 1))
            elif attempt + 1 < retries:
                time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"{label}: {last_error}")


def stream_master(response):
    """Read the JSON array incrementally, retaining only the instruments we use."""
    decoder = json.JSONDecoder()
    utf8 = codecs.getincrementaldecoder("utf-8-sig")()
    buffer, position, started = "", 0, False
    for chunk in response.iter_content(chunk_size=65536):
        buffer = buffer[position:] + utf8.decode(chunk)
        position = 0
        while position < len(buffer):
            if buffer[position].isspace() or (started and buffer[position] == ","):
                position += 1
                continue
            if not started:
                if buffer[position] != "[": raise ValueError("Invalid scrip master")
                started = True
                position += 1
                continue
            if buffer[position] == "]": return
            try: item, end = decoder.raw_decode(buffer, position)
            except json.JSONDecodeError:
                if len(buffer) - position > 2_000_000: raise ValueError("Invalid scrip master record")
                break
            position = end
            if isinstance(item, dict) and item.get("name") in INSTRUMENTS and item.get("instrumenttype") == "OPTIDX" and item.get("exch_seg") in ("NFO", "BFO"):
                yield item
    raise ValueError("Incomplete scrip master")


def chain(cfg=None):
    global MASTER, MASTER_STATUS, MASTER_RETRY_AT
    if not MASTER:
        with CHAIN_LOCK:
            if not MASTER:
                if not angel_window():
                    raise RuntimeError("Scrip master is unavailable outside market hours")
                if time.time() < MASTER_RETRY_AT:
                    raise RuntimeError("Scrip master load failed. Retrying shortly")
                MASTER_STATUS = "loading"
                for url in URLS:
                    try:
                        with requests.get(url, timeout=(10, 30), stream=True) as r:
                            r.raise_for_status()
                            loaded = list(stream_master(r))
                        if loaded:
                            MASTER = loaded
                            MASTER_STATUS = "ready"
                            break
                    except (requests.RequestException, ValueError):
                        continue
                if not MASTER:
                    MASTER_STATUS = "failed"
                    MASTER_RETRY_AT = time.time() + 60
                    raise RuntimeError("Could not load Angel One scrip master")
    name = (cfg or {}).get("instrument", "NIFTY")
    spec = INSTRUMENTS[name]
    return [x for x in MASTER if x["name"] == name and x["exch_seg"] == spec["exchange"]]


def warm_chain():
    if not MASTER_WARM_LOCK.acquire(blocking=False): return
    try:
        while sa and not MASTER and angel_window():
            try: chain()
            except Exception: time.sleep(60)
    finally:
        MASTER_WARM_LOCK.release()


def expiries(cfg=None):
    if not MASTER: chain(cfg)
    name = (cfg or {}).get("instrument", "NIFTY")
    today = now().date()
    key = (name, today, id(MASTER))
    if key in EXPIRY_CACHE: return EXPIRY_CACHE[key]
    d = lambda e: dt.datetime.strptime(e, "%d%b%Y").date()
    dates = {x["expiry"] for x in chain(cfg)}
    EXPIRY_CACHE[key] = sorted((e for e in dates if d(e) >= today), key=d)
    return EXPIRY_CACHE[key]


def ltps(legs):
    out = {}
    grouped = {}
    for leg in legs:
        grouped.setdefault(leg.get("exchange", "NFO"), []).append(leg["token"])
    for exchange, toks in grouped.items():
        for i in range(0, len(toks), 50):
            chunk = toks[i:i + 50]
            r = smart_call("LTP", lambda ex=exchange, ch=chunk: sa.getMarketData("LTP", {ex: ch}), retries=1)
            for f in r["data"]["fetched"]:
                out[str(f["symbolToken"])] = float(f["ltp"])
    return out


def candidates(ot, spot, cfg):
    spec = INSTRUMENTS[cfg.get("instrument", "NIFTY")]
    exp = expiries(cfg)[int(cfg["expiry"])]
    c = []
    for x in chain(cfg):
        if x["expiry"] != exp or not x["symbol"].endswith(ot): continue
        k = float(x["strike"]) / 100
        if (k <= spot if ot == "PE" else k >= spot) and abs(k - spot) <= 1500:
            c.append(dict(symbol=x["symbol"], token=x["token"], strike=k, type=ot, expiry=exp,
                          lot=int(x["lotsize"]), exchange=spec["exchange"],
                          tick_size=float(x.get("tick_size") or 0) / 100))
    px = ltps(c)
    for l in c: l["px"] = px.get(l["token"], 0)
    return [l for l in c if l["px"] > 0]


def pick_legs(side, spot, cfg, fixed=None):
    ot = fixed["type"] if fixed else ("PE" if side == "buy" else "CE")
    c = candidates(ot, spot, cfg)
    if fixed:                                      # ORB-2: short leg chosen at 9:20, refresh its price
        sh = dict(fixed); sh["px"] = ltps([sh])[sh["token"]]
        if not sh.get("tick_size"):
            match = next((leg for leg in c if leg["token"] == sh["token"]), None)
            if match: sh["tick_size"] = match["tick_size"]
    else:
        sh = min(c, key=lambda l: abs(l["px"] - cfg["premium"]))
    far = [l for l in c if (l["strike"] < sh["strike"] if ot == "PE" else l["strike"] > sh["strike"])]
    return sh, min(far, key=lambda l: abs(l["px"] - cfg["hedge"]))


def order(leg, side, qty):
    return sa.placeOrder(dict(variety="NORMAL", tradingsymbol=leg["symbol"], symboltoken=leg["token"],
                              transactiontype=side, exchange=leg.get("exchange", "NFO"), ordertype="MARKET",
                              producttype="INTRADAY", duration="DAY", quantity=str(qty)))


def get_candles(n, exchange="NSE", symboltoken="99926000"):
    global CANDLE_LAST_REQUEST, CANDLE_CACHE_DATE
    minute = n.strftime("%Y-%m-%d %H:%M")
    key = (exchange, symboltoken)
    expected = (n - dt.timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M")
    def fresh(data):
        return bool(data and data[-1].get("date", "") + " " + data[-1]["hm"] >= expected)
    with CANDLE_LOCK:
        if CANDLE_CACHE_DATE != n.strftime("%Y-%m-%d"):
            CANDLE_CACHE.clear(); CANDLE_FETCH_MINUTE.clear(); CANDLE_RETRY_AT.clear(); CANDLE_ERRORS.clear()
            CANDLE_CACHE_DATE = n.strftime("%Y-%m-%d")
        cached = CANDLE_CACHE.get(key, [])
        if CANDLE_FETCH_MINUTE.get(key) == minute and fresh(cached): return cached
        if time.monotonic() < CANDLE_RETRY_AT.get(key, 0):
            if cached: return cached
            raise RuntimeError("Candle data is temporarily unavailable")
        # Limit historical requests across index, call and put requests.
        time.sleep(max(0, 1.1 - (time.monotonic() - CANDLE_LAST_REQUEST)))
        CANDLE_LAST_REQUEST = time.monotonic()
        try:
            if not angel_window(): raise RuntimeError("Market data window closed")
            r = sa.getCandleData(dict(exchange=exchange, symboltoken=symboltoken, interval="ONE_MINUTE",
                                      fromdate=n.strftime("%Y-%m-%d 09:15"), todate=minute))
            if not isinstance(r, dict) or r.get("status") is False:
                message = str(r.get("message", "")) if isinstance(r, dict) else ""
                raise RuntimeError("rate limit" if "rate" in message.lower() else "Broker rejected candle request")
            out = []
            for c in r.get("data") or []:
                t = dt.datetime.fromisoformat(c[0])
                out.append(dict(time=int(t.timestamp()) + 19800, date=t.strftime("%Y-%m-%d"), hm=t.strftime("%H:%M"),
                                open=c[1], high=c[2], low=c[3], close=c[4]))
            if out and (not cached or out[-1]["time"] >= cached[-1]["time"]):
                cached = CANDLE_CACHE[key] = out
            if not fresh(cached):
                CANDLE_ERRORS[key] = "Broker returned delayed candles"
                CANDLE_RETRY_AT[key] = time.monotonic() + 5
            else:
                CANDLE_ERRORS.pop(key, None)
                CANDLE_RETRY_AT.pop(key, None)
                CANDLE_FETCH_MINUTE[key] = minute
        except Exception as e:
            message = str(e).lower()
            category = "Broker rate limit" if "rate" in message or "access denied" in message else "Candle request timed out" if "timeout" in message or "timed out" in message else "Candle request failed"
            CANDLE_ERRORS[key] = category
            CANDLE_RETRY_AT[key] = time.monotonic() + (15 if category == "Broker rate limit" else 10)
            if not cached: raise RuntimeError("Candle request failed") from None
        return cached


def completed_minute_candles(candles, n):
    """Return today's completed one-minute bars in chronological order."""
    bars = {c["time"]: c for c in candles if c.get("date") == str(n.date()) and c["hm"] < n.strftime("%H:%M")}
    return [bars[t] for t in sorted(bars)]


def last_closed_minute(n):
    return (n - dt.timedelta(minutes=1)).strftime("%H:%M")


def supertrend(candles, period=10, multiplier=3):
    """Wilder ATR Supertrend on completed one-minute candles."""
    result, trs = [], []
    atr = upper = lower = direction = previous = None
    for c in candles:
        if previous and c["time"] - previous["time"] != 60:
            trs = []
            atr = upper = lower = direction = previous = None
        tr = max(c["high"] - c["low"], abs(c["high"] - previous["close"]),
                 abs(c["low"] - previous["close"])) if previous else c["high"] - c["low"]
        if atr is None:
            trs.append(tr)
            if len(trs) < period:
                previous = c
                continue
            atr = sum(trs) / period
            mid = (c["high"] + c["low"]) / 2
            upper, lower, direction = mid + multiplier * atr, mid - multiplier * atr, "down"
        else:
            atr = (atr * (period - 1) + tr) / period
            mid = (c["high"] + c["low"]) / 2
            basic_upper, basic_lower = mid + multiplier * atr, mid - multiplier * atr
            upper = basic_upper if basic_upper < upper or previous["close"] > upper else upper
            lower = basic_lower if basic_lower > lower or previous["close"] < lower else lower
            if direction == "down" and c["close"] > upper: direction = "up"
            elif direction == "up" and c["close"] < lower: direction = "down"
        result.append(dict(time=c["time"], value=lower if direction == "up" else upper))
        previous = c
    return result


class Strat:
    def __init__(s, key, over, pre=False):
        s.key, s.pre, s.cfg = key, pre, {**BASE, **over}   # pre = pick the short strikes at 9:20
        s.reset("")

    def reset(s, d):
        s.S = dict(date=d, status="waiting", range=None, buy=None, sell=None, trade=None,
                   trades=[], candles=[], call_candles=[], put_candles=[], call_low=None, put_low=None,
                   call_high=None, put_high=None, call_buffer=None, put_buffer=None,
                   option_candle_time="", signal_cursor={}, trends={}, trend_candles={}, live=None, positions={}, msg="", done=False, done_options=[], picks=None)

    def trend_signals(s, n, cs):
        S, cfg = s.S, s.cfg
        hm = n.strftime("%H:%M")
        expected = last_closed_minute(n)
        S["trends"] = {}
        S["trend_candles"] = {}
        if not S["picks"]:
            S["status"] = "waiting for strike selection"
            return
        S["status"] = "sell" if S["positions"] else "warming up Supertrend"
        for ot, field in (("CE", "call_candles"), ("PE", "put_candles")):
            candles = completed_minute_candles(S[field], n)
            S["trend_candles"][ot] = candles
            trend = supertrend(candles)
            S["trends"][ot] = trend
            if not candles or not trend or candles[-1]["hm"] != expected or trend[-1]["time"] != candles[-1]["time"]:
                continue
            if not S["positions"]: S["status"] = "watching Supertrend"
            latest = candles[-1]
            cursors = S.setdefault("signal_cursor", {})
            previous = cursors.get(ot)
            if previous is not None and latest["time"] <= previous: continue
            cursors[ot] = latest["time"]
            if previous is None or latest["time"] - previous != 60: continue
            reference = S["picks"][ot]["px"]
            if (hm < cfg["cutoff"] and ot not in S["done_options"] and reference > 0
                    and latest["hm"] >= cfg.get("pick_time", "09:20")
                    and latest["close"] <= reference * 0.95 and latest["close"] < trend[-1]["value"]):
                try:
                    s.enter("sell", cs[-1], n, S["picks"][ot], dict(signal_option=ot,
                        signal_candle_time=latest["hm"], supertrend=trend[-1]["value"], reference_premium=reference))
                except Exception as e:
                    S["msg"] = f"{ot} entry failed: {type(e).__name__}"

    def enter(s, side, c, n, fixed=None, signal_info=None):
        cfg, S = s.cfg, s.S
        fx = fixed or (S["picks"]["PE" if side == "buy" else "CE"] if s.pre and S["picks"] else None)
        sh, hg = pick_legs(side, c["open"], cfg, fx)
        qty = cfg["lots"] * sh["lot"]
        if cfg["mode"] == "live" and (not sa or sh.get("tick_size", 0) <= 0 or cfg["sl_pct"] <= 0 or qty <= 0):
            raise RuntimeError("Live entry requires a broker session and a valid option tick size")
        if cfg["mode"] == "live" and live_execution_blocked():
            raise RuntimeError("Reconcile the outstanding live position before opening another")
        trade = dict(strategy=STRATEGY_NAMES[s.key], side=side, idx_entry=c["open"], entry_ts=c["time"], entry_time=n.strftime("%H:%M:%S"),
                     sl=round(sh["px"] * (1 + cfg["sl_pct"] / 100), 2), short=sh, hedge=hg,
                     qty=qty, lots=cfg["lots"], mode=cfg["mode"])
        if signal_info: trade.update(signal_info)
        if s.key == "C":
            target = broker.round_up_tick(trade["supertrend"] * 1.01, sh["tick_size"])
            trade.update(stop_rule="SUPERTREND_PLUS_1PCT", sl=target, desired_sl=target)
        if cfg["mode"] == "live":
            trade["broker"] = dict(phase="HEDGE_SEND", sl_pct=cfg["sl_pct"], short_qty=0,
                                  hedge_qty=0, closed_short=0, short_buy_value=0)
        with BROKER_LOCK:
            if cfg["mode"] == "live" and live_execution_blocked():
                raise RuntimeError("Reconcile the outstanding live position before opening another")
            if s.pre:
                ot = (fx or sh).get("type", sh["type"])
                S["positions"][ot] = trade
                if ot not in S["done_options"]: S["done_options"].append(ot)
                S["done"] = len(S["done_options"]) >= 2
            else:
                S["trade"] = trade
                S["done"] = True
            S["status"] = side
        if cfg["mode"] == "live":
            save()

    def exit_trade(s, reason, idx_px, n, option_type=None, broker_result=None):
        with BROKER_LOCK:
            return s._exit_trade(reason, idx_px, n, option_type, broker_result)

    def _exit_trade(s, reason, idx_px, n, option_type=None, broker_result=None):
        S = s.S
        if (s.pre and option_type not in S["positions"]) or (not s.pre and not S["trade"]):
            return
        t = S["positions"][option_type] if s.pre else S["trade"]
        if t["mode"] == "live" and t.get("broker") and broker_result is None:
            t["broker"]["exit_requested"] = reason
            t["broker"].setdefault("reason", reason)
            save()
            return
        if broker_result is not None:
            sx, hx = broker_result.get("short_exit", 0), broker_result.get("hedge_exit", 0)
            sq, hq = broker_result["short_qty"], broker_result["hedge_qty"]
            pnl = (t["short"]["px"] - sx) * sq + (hx - t["hedge"]["px"]) * hq - s.cfg["cost"] * sq
            pts = pnl / (sq or hq)
        else:
            px = ltps([t["short"], t["hedge"]])
            sx, hx = px[t["short"]["token"]], px[t["hedge"]["token"]]
            if t["mode"] == "live": order(t["short"], "BUY", t["qty"]); order(t["hedge"], "SELL", t["qty"])
            pts = (t["short"]["px"] - sx) + (hx - t["hedge"]["px"]) - s.cfg["cost"]
            pnl = pts * t["qty"]
        t.update(short_exit=sx, hedge_exit=hx, idx_exit=round(idx_px, 2) if idx_px is not None else None, reason=reason,
                 exit_time=n.strftime("%H:%M:%S"), pts=round(pts, 2), pnl=round(pnl, 2))
        if t.get("broker", {}).get("orders"):
            t["broker"]["fill_log_status"] = "pending"
        S["trades"].append(t)
        TRADE_HISTORY.append(dict(t))
        save_trade_history()
        if s.pre:
            S["positions"].pop(option_type, None)
            if isinstance(S["live"], dict): S["live"].pop(option_type, None)
            S["status"] = "sell" if S["positions"] else ("stopped out" if reason == "SL" else "exited")
        else:
            S["trade"] = None; S["live"] = None
            S["status"] = "stopped out" if reason == "SL" else "exited"

    def tick(s, n, cs):
        cfg, S = s.cfg, s.S
        hm = n.strftime("%H:%M"); S["candles"] = cs
        if s.pre:
            instrument = "SENSEX" if n.weekday() in (2, 3) else "NIFTY"
            cfg["instrument"] = instrument
            cfg["premium"] = INSTRUMENTS[instrument]["premium"]
            cfg["hedge"] = INSTRUMENTS[instrument]["hedge"]
            S["instrument"] = instrument
        pick_time = cfg.get("pick_time", "09:20") if s.pre else "09:20"
        range_start_dt = dt.datetime.combine(n.date(), dt.datetime.strptime(pick_time, "%H:%M").time())
        end = (range_start_dt + dt.timedelta(minutes=30)).strftime("%H:%M") if s.pre else (dt.datetime.combine(n.date(), dt.time(9, 15)) + dt.timedelta(minutes=int(cfg["or_minutes"]))).strftime("%H:%M")
        if s.pre and hm >= pick_time and not S["picks"]:
            S["picks"] = {ot: min(candidates(ot, cs[-1]["close"], cfg), key=lambda l: abs(l["px"] - cfg["premium"]))
                          for ot in ("PE", "CE")}
        if s.pre and S["picks"] and S.get("option_candle_time") != hm:
            exchange = INSTRUMENTS[cfg["instrument"]]["exchange"]
            S["call_candles"] = get_candles(n, exchange, S["picks"]["CE"]["token"])
            S["put_candles"] = get_candles(n, exchange, S["picks"]["PE"]["token"])
            expected = (n - dt.timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M")
            health = {}
            for side, field in (("CE", "call_candles"), ("PE", "put_candles")):
                candles = S[field]
                latest = (candles[-1].get("date", "") + " " + candles[-1]["hm"]) if candles else ""
                key = (exchange, S["picks"][side]["token"])
                health[side] = dict(latest=latest or None, stale=latest < expected, error=CANDLE_ERRORS.get(key))
            S["candle_health"] = health
            S["option_candle_time"] = hm if all(not h["stale"] for h in health.values()) else ""
        closed = [c for c in cs if c["hm"] < hm]
        if s.key == "C":
            s.trend_signals(n, cs)
        if s.key not in ("A", "C") and hm >= end and (s.pre or S["trade"] is None) and (s.pre or not S["done"]):
            if s.pre and S["picks"]:
                call_range = [c for c in S["call_candles"] if pick_time <= c["hm"] < end]
                put_range = [c for c in S["put_candles"] if pick_time <= c["hm"] < end]
                option_buffer = float(cfg.get("option_buffer", 10))
                if len({c["hm"] for c in call_range}) == 30:
                    S["call_high"] = round(max(c["high"] for c in call_range), 2)
                    S["call_low"] = round(min(c["low"] for c in call_range), 2)
                    S["call_buffer"] = round(S["call_low"] * (1 - option_buffer / 100), 2)
                else:
                    S["call_high"] = S["call_low"] = S["call_buffer"] = None
                if len({c["hm"] for c in put_range}) == 30:
                    S["put_high"] = round(max(c["high"] for c in put_range), 2)
                    S["put_low"] = round(min(c["low"] for c in put_range), 2)
                    S["put_buffer"] = round(S["put_low"] * (1 - option_buffer / 100), 2)
                else:
                    S["put_high"] = S["put_low"] = S["put_buffer"] = None
                S["status"] = "range ready" if S["call_buffer"] is not None and S["put_buffer"] is not None else "waiting for range candles"
                if hm < cfg["cutoff"]:
                    for ot, buffer, candles in (
                        ("CE", S["call_buffer"], S["call_candles"]),
                        ("PE", S["put_buffer"], S["put_candles"]),
                    ):
                        if ot in S["done_options"]: continue
                        completed = [c for c in candles if c.get("date") == str(n.date()) and c["hm"] < hm]
                        if not completed: continue
                        latest = max(completed, key=lambda c: c["time"])
                        expected = (n - dt.timedelta(minutes=1)).strftime("%H:%M")
                        if latest["hm"] != expected: continue
                        cursors = S.setdefault("signal_cursor", {})
                        previous = cursors.get(ot)
                        if previous is not None and latest["time"] <= previous: continue
                        cursors[ot] = latest["time"]
                        # Seed on login and after gaps. Only the next completed minute can enter.
                        if previous is None or latest["time"] - previous != 60: continue
                        signal = latest if end <= latest["hm"] < hm and buffer is not None and latest["close"] < buffer else None
                        if signal:
                            s.enter("sell", cs[-1], n, S["picks"][ot],
                                    dict(signal_option=ot, signal_candle_time=signal["hm"], option_buffer=buffer))
            else:
                rc = [c for c in cs if c["hm"] < end]
                if rc:
                    H, L = max(c["high"] for c in rc), min(c["low"] for c in rc)
                    S["range"] = dict(h=H, l=L, start=rc[0]["time"], end=rc[-1]["time"])
                    b = (H - L) * cfg["buffer"] / 100
                    S["buy"], S["sell"] = round(H + b, 2), round(L - b, 2)
                    S["status"] = "range ready"
                    for i, c in enumerate(closed):
                        if c["hm"] < end or c["hm"] >= cfg["cutoff"]: continue
                        side = "buy" if c["close"] > S["buy"] else "sell" if c["close"] < S["sell"] else None
                        if side and i + 1 < len(cs):
                            nxt = cs[i + 1]
                            late = (dt.datetime.strptime(nxt["hm"], "%H:%M") + dt.timedelta(minutes=2)).strftime("%H:%M")
                            if nxt["hm"] < cfg["cutoff"] and hm <= late: s.enter(side, nxt, n)
                            else: S["done"] = True; S["msg"] = "Signal missed (too late) - no trade today"
                            break
        if s.pre:
            positions = S["positions"]
            if positions:
                if not isinstance(S["live"], dict): S["live"] = {}
                active_legs = [leg for t in positions.values() for leg in (t["short"], t["hedge"])]
                px = ltps(active_legs)
                for ot, t in list(positions.items()):
                    sp, h = px[t["short"]["token"]], px[t["hedge"]["token"]]
                    t["marks"] = dict(short=sp, hedge=h, observed_at=broker.timestamp())
                    if s.key == "C":
                        trend = S.get("trends", {}).get(ot, [])
                        candles = S.get("trend_candles", {}).get(ot, [])
                        if (trend and candles and candles[-1]["hm"] == last_closed_minute(n)
                                and trend[-1]["time"] == candles[-1]["time"]):
                            target = broker.round_up_tick(trend[-1]["value"] * 1.01, t["short"]["tick_size"])
                            t["stop_rule"] = "SUPERTREND_PLUS_1PCT"
                            t["desired_sl"] = target
                            if t["mode"] != "live": t["sl"] = target
                    if hm >= cfg["exit_time"]:
                        s.exit_trade("TIME", cs[-1]["close"], n, ot)
                    elif stop_fallback_due(t, sp):
                        s.exit_trade("SL", cs[-1]["close"], n, ot)
                    elif s.key == "C" and t.get("desired_sl") and sp >= t["desired_sl"]:
                        s.exit_trade("SL", cs[-1]["close"], n, ot)
                    elif s.key == "C" and S.get("trends", {}).get(ot):
                        closed = S.get("trend_candles", {}).get(ot, [])
                        trend = S["trends"][ot][-1]
                        expected = last_closed_minute(n)
                        if (closed and closed[-1]["hm"] == expected and closed[-1]["time"] == trend["time"]
                                and closed[-1]["close"] > trend["value"]):
                            s.exit_trade("SUPERTREND", cs[-1]["close"], n, ot)
                        else:
                            S["live"][ot] = dict(short=sp, hedge=h,
                                pnl=round(((t["short"]["px"] - sp) + (h - t["hedge"]["px"]) - cfg["cost"]) * t["qty"], 2))
                    else:
                        S["live"][ot] = dict(short=sp, hedge=h,
                            pnl=round(((t["short"]["px"] - sp) + (h - t["hedge"]["px"]) - cfg["cost"]) * t["qty"], 2))
            elif S["live"] == {}:
                S["live"] = None
        else:
            t = S["trade"]
            if t:
                if hm >= cfg["exit_time"]: return s.exit_trade("TIME", cs[-1]["close"], n)
                px = ltps([t["short"], t["hedge"]]); sp, h = px[t["short"]["token"]], px[t["hedge"]["token"]]
                t["marks"] = dict(short=sp, hedge=h, observed_at=broker.timestamp())
                if stop_fallback_due(t, sp): return s.exit_trade("SL", cs[-1]["close"], n)
                S["live"] = dict(short=sp, hedge=h, pnl=round(((t["short"]["px"] - sp) + (h - t["hedge"]["px"]) - cfg["cost"]) * t["qty"], 2))


ST = {"A": Strat("A", {}),
      "B": Strat("B", dict(premium=60, hedge=5, cutoff="14:00", pick_time="09:20"), pre=True),
      "C": Strat("C", dict(premium=60, hedge=5, cutoff="14:00", pick_time="09:20"), pre=True)}


def active_trades(state):
    return ([state["trade"]] if state.get("trade") else []) + list((state.get("positions") or {}).values())


def live_execution_blocked():
    return any(t.get("mode") == "live" and (not t.get("broker") or t["broker"]["phase"] == "ATTENTION")
               for s in ST.values() for t in active_trades(s.S))


def stop_fallback_due(trade, price):
    b = trade.get("broker")
    if not b:
        return price >= trade["sl"]
    # The broker worker handles triggered and unfilled stop-limit orders.
    return False


def manage_broker_orders(n):
    tracked = [(s, t) for s in ST.values() for t in active_trades(s.S) if t.get("broker")]
    if not tracked or not sa or not angel_window(n):
        return
    book = None
    for s, t in tracked:
        b = t["broker"]
        if s.S["date"] != str(n.date()) and b["phase"] != "ATTENTION":
            broker.attention(t, "Position carried across dates. Reconcile with the broker.", save)
        if b["phase"] == "ATTENTION":
            s.S["msg"] = "Broker attention required: " + b.get("message", "Reconcile at the broker.")
            continue
        if n.strftime("%H:%M") >= s.cfg["exit_time"]:
            b.setdefault("exit_requested", "TIME")
            b.setdefault("reason", "TIME")
        if b["phase"] != "DONE" and not b["phase"].endswith("_SEND"):
            if book is None:
                try:
                    response = sa.orderBook()
                    if response.get("status") is not True or not isinstance(response.get("data"), list):
                        raise RuntimeError("Order book unavailable")
                    book = response["data"]
                except Exception:
                    s.S["msg"] = "Broker order book unavailable. Check broker orders."
                    continue
            broker.advance(sa, t, book, save)
        # Submit the next order immediately after a confirmed fill.
        for _ in range(2):
            if not b["phase"].endswith("_SEND"):
                break
            broker.advance(sa, t, [], save)
        if b["phase"] == "ATTENTION":
            s.S["msg"] = "Broker attention required: " + b.get("message", "Reconcile at the broker.")
        if b["phase"] == "DONE":
            ot = next((k for k, v in s.S["positions"].items() if v is t), None) if s.pre else None
            if b["hedge_qty"]:
                s.exit_trade(b.get("reason", "SL"), None, n, ot, broker_result=b)
            elif s.pre:
                s.S["positions"].pop(ot, None)
            else:
                s.S["trade"] = None
            save()


def save():
    with BROKER_LOCK, SAVE_LOCK:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump({k: dict(S=v.S, cfg=v.cfg) for k, v in ST.items()}, f)
        os.replace(tmp, STATE_FILE)


def save_trade_history():
    with SAVE_LOCK:
        tmp = TRADE_HISTORY_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(TRADE_HISTORY, f, indent=2)
        os.replace(tmp, TRADE_HISTORY_FILE)


def collect_fill_logs():
    """Enrich completed trades from today's broker trade book without delaying exits."""
    today = str(now().date())
    with SAVE_LOCK:
        pending = [t for t in TRADE_HISTORY if t.get("broker", {}).get("fill_log_status") == "pending"]
        changed = False
        for t in pending:
            if t["broker"].get("execution_date") != today:
                t["broker"]["fill_log_status"] = "unavailable"
                changed = True
        pending = [t for t in pending if t["broker"]["fill_log_status"] == "pending"]
        if changed: save_trade_history()
    if not pending or not sa or not angel_window(): return
    response = sa.tradeBook()
    if not isinstance(response, dict) or response.get("status") is not True or not isinstance(response.get("data"), list):
        return
    rows = response["data"]
    with SAVE_LOCK:
        changed = False
        for t in pending:
            orders = t["broker"]["orders"]
            complete = True
            for record in orders.values():
                expected = record.get("filled_quantity", 0)
                if not expected: continue
                matches = [r for r in rows if str(r.get("orderid")) == record.get("order_id")]
                fills = [dict(fill_id=str(r.get("fillid") or ""), quantity=int(float(r.get("fillsize") or 0)),
                              price=float(r.get("fillprice") or 0), broker_fill_time=r.get("filltime") or None)
                         for r in matches]
                if sum(f["quantity"] for f in fills) != expected or any(not f["broker_fill_time"] for f in fills):
                    complete = False
                if fills and record.get("fills") != fills:
                    record["fills"] = fills
                    changed = True
            if complete:
                t["broker"]["fill_log_status"] = "complete"
                changed = True
        if changed: save_trade_history()


def fill_log_loop():
    while True:
        try: collect_fill_logs()
        except Exception: pass  # Retry on the next pass without delaying order management.
        time.sleep(30)


def load():
    try:
        d = json.load(open(STATE_FILE))
        for k, v in ST.items():
            if k in d:
                v.cfg.update(d[k]["cfg"])
                if k in ("B", "C"):
                    instrument = "SENSEX" if now().weekday() in (2, 3) else "NIFTY"
                    v.cfg["instrument"] = instrument
                    v.cfg["premium"] = INSTRUMENTS[instrument]["premium"]
                    v.cfg["hedge"] = INSTRUMENTS[instrument]["hedge"]
                v.cfg["mode"] = "paper"      # always restart in paper
                if d[k]["S"]["date"] == str(now().date()) or any(t.get("mode") == "live" for t in active_trades(d[k]["S"])):
                    v.S = d[k]["S"]
                    v.S.setdefault("call_high", None); v.S.setdefault("put_high", None)
                    v.S.setdefault("done_options", [])
                    v.S.setdefault("positions", {})
                    if v.pre: v.S["signal_cursor"] = {}
                    for trade in active_trades(v.S):
                        b = trade.get("broker") or {}
                        if trade.get("mode") == "live" and b.get("phase", "").startswith(("HEDGE_", "SHORT_")) and not b["phase"].startswith("HEDGE_EXIT_"):
                            b.setdefault("exit_requested", "RECOVERY")
                            b.setdefault("reason", "ENTRY_ABORTED")
                    if v.pre:
                        v.S.setdefault("trade", None)
                        if v.S.get("trade"):
                            old_trade = v.S.pop("trade")
                            ot = old_trade.get("short", {}).get("type")
                            if ot in ("CE", "PE"): v.S["positions"].setdefault(ot, old_trade)
                        v.S["trade"] = None
                        v.S["live"] = None
                        active = list(v.S["positions"].values())
                        for trade in v.S.get("trades", []) + active:
                            ot = trade.get("short", {}).get("type")
                            if ot in ("CE", "PE") and ot not in v.S["done_options"]:
                                v.S["done_options"].append(ot)
                        v.S["done"] = len(v.S["done_options"]) >= 2
    except Exception:
        pass
    try:
        global TRADE_HISTORY
        TRADE_HISTORY = json.load(open(TRADE_HISTORY_FILE))
    except Exception:
        TRADE_HISTORY = []
        try:
            old = json.load(open(STATE_FILE))
            seen = set()
            for item in old.values():
                for trade in item.get("S", {}).get("trades", []):
                    key = (trade.get("entry_ts"), trade.get("short", {}).get("token"), trade.get("exit_time"))
                    if key not in seen:
                        TRADE_HISTORY.append(trade); seen.add(key)
            save_trade_history()
        except Exception:
            pass
    # Share the history's execution details with today's dashboard after a restart.
    history_by_key = {(t.get("entry_ts"), (t.get("short") or {}).get("token"), t.get("exit_time")): t for t in TRADE_HISTORY}
    for s in ST.values():
        for t in s.S["trades"]:
            key = (t.get("entry_ts"), (t.get("short") or {}).get("token"), t.get("exit_time"))
            saved = history_by_key.get(key)
            if saved and saved.get("broker"): t["broker"] = saved["broker"]


def loop():
    while True:
        n = now(); cs = None
        try:
            if sa and n.weekday() < 5 and "09:15" <= n.strftime("%H:%M") <= "15:30":
                cs = get_candles(n)
        except Exception as e:
            for s in ST.values(): s.S["msg"] = f"Error: {type(e).__name__}: {e}"
        for s in ST.values():
            try:
                if s.S["date"] != str(n.date()):
                    if any(t.get("mode") == "live" for t in active_trades(s.S)):
                        s.S["msg"] = "An earlier live position requires broker reconciliation."
                        continue
                    s.reset(str(n.date()))
                if cs:
                    if s.S["msg"].startswith("Error"): s.S["msg"] = ""
                    strategy_cs = cs
                    if s.pre:
                        instrument = "SENSEX" if n.weekday() in (2, 3) else "NIFTY"
                        s.cfg["instrument"] = instrument
                        s.cfg["premium"] = INSTRUMENTS[instrument]["premium"]
                        s.cfg["hedge"] = INSTRUMENTS[instrument]["hedge"]
                        spec = INSTRUMENTS[instrument]
                        strategy_cs = get_candles(n, spec["index_exchange"], spec["index_token"])
                        s.S["instrument"] = instrument
                    s.tick(n, strategy_cs)
            except Exception as e:
                s.S["msg"] = f"Error: {type(e).__name__}: {e}"
        save(); time.sleep(5)


def broker_loop():
    while True:
        try:
            with BROKER_LOCK:
                manage_broker_orders(now())
        except Exception:
            for s in ST.values():
                if any(t.get("broker") for t in active_trades(s.S)):
                    s.S["msg"] = "Broker order monitoring failed. Check the broker order book."
        # Angel One limits order-book requests to one per second.
        time.sleep(1.2)


def start_background():
    load()
    threading.Thread(target=broker_loop, daemon=True, name="orb-broker-orders").start()
    threading.Thread(target=fill_log_loop, daemon=True, name="orb-fill-log").start()
    threading.Thread(target=loop, daemon=True, name="orb-polling").start()


app = Flask(__name__)
cur = lambda: ST[request.args.get("s", "A")]


@app.before_request
def protect_dashboard():
    expected = os.environ.get("ORB_ACCESS_PASSWORD", "")
    if not expected:  # Local development can run without the remote access gate.
        return None
    auth = request.authorization
    if auth and auth.username == "orb" and hmac.compare_digest(auth.password or "", expected):
        return None
    return Response("Sign in required", 401, {"WWW-Authenticate": 'Basic realm="ORB dashboard", charset="UTF-8"'})


@app.get("/")
def home(): return send_from_directory(os.path.dirname(os.path.abspath(__file__)), "dashboard.html")


@app.get("/api/state")
def state():
    s = cur()
    if s.pre:
        instrument = "SENSEX" if now().weekday() in (2, 3) else "NIFTY"
        s.cfg["instrument"] = instrument
        s.cfg["premium"] = INSTRUMENTS[instrument]["premium"]
        s.cfg["hedge"] = INSTRUMENTS[instrument]["hedge"]
    try: ex = expiries(s.cfg)[:2] if MASTER else []
    except Exception as e: ex, expiry_error = [], f"{type(e).__name__}: {e}"
    else: expiry_error = ""
    spec = INSTRUMENTS.get(s.cfg.get("instrument", "NIFTY"), INSTRUMENTS["NIFTY"]) if s.pre else INSTRUMENTS["NIFTY"]
    key = (spec["index_exchange"], spec["index_token"])
    cached = CANDLE_CACHE.get(key, [])
    data_status = dict(error=CANDLE_ERRORS.get(key), latest=cached[-1]["date"] + " " + cached[-1]["hm"] if cached else None)
    return jsonify(S=s.S, cfg=s.cfg, expiries=ex, master_status=MASTER_STATUS, logged_in=bool(sa), client=CLIENT, has_key=bool(API_KEY), data_status=data_status,
                   total=round(sum(t["pnl"] for t in s.S["trades"]), 2), expiry_error=expiry_error)


@app.get("/api/history")
def history():
    return jsonify(trades=TRADE_HISTORY)


@app.post("/api/settings")
def settings():
    s = cur()
    if s.pre and "pick_time" in request.json:
        try: pick_time = dt.datetime.strptime(str(request.json["pick_time"]), "%H:%M").strftime("%H:%M")
        except ValueError: return jsonify(ok=False, msg="Pick time must be HH:MM"), 400
        if not "09:15" <= pick_time <= "13:28":
            return jsonify(ok=False, msg="Pick time must be between 09:15 and 13:28 IST"), 400
        if s.S.get("picks") and pick_time != s.cfg.get("pick_time", "09:20"):
            return jsonify(ok=False, msg="Pick time cannot change after today's options are selected"), 400
    for k, v in request.json.items():
        if k in s.cfg and k != "mode":
            if k == "pick_time": s.cfg[k] = pick_time
            else: s.cfg[k] = str(v) if isinstance(s.cfg[k], str) else type(s.cfg[k])(float(v))
    save(); return jsonify(ok=True)


@app.post("/api/mode")
def mode():
    s, d = cur(), request.json
    if d["mode"] == "live" and not d.get("confirm"): return jsonify(ok=False), 400
    if s.S["trade"] or s.S.get("positions"): return jsonify(ok=False, msg="Trade open"), 400
    s.cfg["mode"] = d["mode"]; save(); return jsonify(ok=True)


@app.post("/api/login")
def login():
    global sa, CLIENT
    if not angel_window():
        return jsonify(ok=False, msg="Angel One login is available only 09:15-15:30 IST on weekdays"), 403
    d = request.json
    try:
        import pyotp
        t = d["totp"].replace(" ", "")
        code = t if t.isdigit() and len(t) == 6 else pyotp.TOTP(t).now()   # secret or a live 6-digit code
        s = SmartConnect(api_key=(API_KEY or d.get("api_key", "")).strip(), timeout=10)
        r = s.generateSession(d["client_id"].strip(), d["pin"].strip(), code)
        if not r.get("status"): return jsonify(ok=False, msg=r.get("message", "Login failed")), 401
    except Exception as e:
        return jsonify(ok=False, msg=f"{type(e).__name__}: {e}"), 401
    sa, CLIENT = s, d["client_id"].strip()
    with BROKER_LOCK:
        for strategy in ST.values():
            if strategy.pre: strategy.S["signal_cursor"] = {}
    threading.Thread(target=warm_chain, daemon=True, name="scrip-master-load").start()
    return jsonify(ok=True)


if __name__ == "__main__":
    start_background()
    app.run(host="127.0.0.1", port=5000)
