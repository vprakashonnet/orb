"""ORB algos for Nifty/Sensex on Angel One (tab A = ORB-1, tab B = ORB-2). Paper mode by default.
Log in on the dashboard with API key, client code, PIN and TOTP secret (kept in memory only).
Run: pip install smartapi-python flask requests pyotp ; python orb.py ; open http://localhost:5000
"""
import os, json, time, threading, datetime as dt, requests, hmac
from zoneinfo import ZoneInfo
from flask import Flask, jsonify, request, send_from_directory, Response
from SmartApi import SmartConnect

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
BASE = dict(or_minutes=30, buffer=40, premium=60, hedge=5, sl_pct=30, exit_time="15:15",
            cutoff="15:00", lots=1, expiry=0, mode="paper", cost=1.5, option_buffer=10)
INSTRUMENTS = {
    "NIFTY": dict(name="NIFTY", exchange="NFO", index_exchange="NSE", index_token="99926000",
                  premium=60, hedge=5),
    "SENSEX": dict(name="SENSEX", exchange="BFO", index_exchange="BSE", index_token="99919000",
                   premium=155, hedge=13),
}
CANDLE_CACHE = {}
TRADE_HISTORY = []
CHAIN_LOCK = threading.Lock()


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


def chain(cfg=None):
    global MASTER
    if not MASTER:
        with CHAIN_LOCK:
            if not MASTER:
                if not angel_window():
                    raise RuntimeError("Scrip master is unavailable outside market hours")
                m = None
                for url in URLS:
                    try:
                        r = requests.get(url, timeout=15)
                        if r.ok:
                            m = r.json()
                            break
                    except requests.RequestException:
                        continue
                    except (json.JSONDecodeError, ValueError):
                        continue
                if m is None:
                    raise RuntimeError("Could not load Angel One scrip master")
                MASTER = [x for x in m if x["name"] in INSTRUMENTS and x["instrumenttype"] == "OPTIDX"
                          and x["exch_seg"] in ("NFO", "BFO")]
    name = (cfg or {}).get("instrument", "NIFTY")
    spec = INSTRUMENTS[name]
    return [x for x in MASTER if x["name"] == name and x["exch_seg"] == spec["exchange"]]


def warm_chain():
    try:
        chain()
    except Exception:
        pass


def expiries(cfg=None):
    d = lambda e: dt.datetime.strptime(e, "%d%b%Y").date()
    return sorted({x["expiry"] for x in chain(cfg) if d(x["expiry"]) >= now().date()}, key=d)


def ltps(legs):
    out = {}
    grouped = {}
    for leg in legs:
        grouped.setdefault(leg.get("exchange", "NFO"), []).append(leg["token"])
    for exchange, toks in grouped.items():
        for i in range(0, len(toks), 50):
            chunk = toks[i:i + 50]
            r = smart_call("LTP", lambda ex=exchange, ch=chunk: sa.getMarketData("LTP", {ex: ch}))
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
                          lot=int(x["lotsize"]), exchange=spec["exchange"]))
    px = ltps(c)
    for l in c: l["px"] = px.get(l["token"], 0)
    return [l for l in c if l["px"] > 0]


def pick_legs(side, spot, cfg, fixed=None):
    ot = "PE" if side == "buy" else "CE"          # bullish -> sell put, bearish -> sell call
    c = candidates(ot, spot, cfg)
    if fixed:                                      # ORB-2: short leg chosen at 9:20, refresh its price
        sh = dict(fixed); sh["px"] = ltps([sh])[sh["token"]]
    else:
        sh = min(c, key=lambda l: abs(l["px"] - cfg["premium"]))
    far = [l for l in c if (l["strike"] < sh["strike"] if ot == "PE" else l["strike"] > sh["strike"])]
    return sh, min(far, key=lambda l: abs(l["px"] - cfg["hedge"]))


def order(leg, side, qty):
    return sa.placeOrder(dict(variety="NORMAL", tradingsymbol=leg["symbol"], symboltoken=leg["token"],
                              transactiontype=side, exchange=leg.get("exchange", "NFO"), ordertype="MARKET",
                              producttype="INTRADAY", duration="DAY", quantity=str(qty)))


def get_candles(n, exchange="NSE", symboltoken="99926000"):
    minute = n.strftime("%Y-%m-%d %H:%M")
    cache_key = (exchange, symboltoken, minute)
    if cache_key in CANDLE_CACHE:
        return CANDLE_CACHE[cache_key]

    try:
        r = smart_call("Candle data", lambda: sa.getCandleData(
            dict(exchange=exchange, symboltoken=symboltoken, interval="ONE_MINUTE",
                 fromdate=n.strftime("%Y-%m-%d 09:15"), todate=minute)))
    except Exception:
        for key in sorted(CANDLE_CACHE, reverse=True):
            if key[:2] == (exchange, symboltoken):
                return CANDLE_CACHE[key]
        raise
    out = []
    for c in r["data"] or []:
        t = dt.datetime.fromisoformat(c[0])
        out.append(dict(time=int(t.timestamp()) + 19800, hm=t.strftime("%H:%M"),
                        open=c[1], high=c[2], low=c[3], close=c[4]))
    CANDLE_CACHE[cache_key] = out
    return out


class Strat:
    def __init__(s, key, over, pre=False):
        s.key, s.pre, s.cfg = key, pre, {**BASE, **over}   # pre = pick the short strikes at 9:20
        s.reset("")

    def reset(s, d):
        s.S = dict(date=d, status="waiting", range=None, buy=None, sell=None, trade=None,
                   trades=[], candles=[], call_candles=[], put_candles=[], call_low=None, put_low=None,
                   call_high=None, put_high=None, call_buffer=None, put_buffer=None,
                   option_candle_time="", live=None, positions={}, msg="", done=False, done_options=[], picks=None)

    def enter(s, side, c, n, fixed=None):
        cfg, S = s.cfg, s.S
        fx = fixed or (S["picks"]["PE" if side == "buy" else "CE"] if s.pre and S["picks"] else None)
        sh, hg = pick_legs(side, c["open"], cfg, fx)
        qty = cfg["lots"] * sh["lot"]
        if cfg["mode"] == "live": order(hg, "BUY", qty); order(sh, "SELL", qty)   # hedge first
        trade = dict(side=side, idx_entry=c["open"], entry_ts=c["time"], entry_time=n.strftime("%H:%M:%S"),
                     sl=round(sh["px"] * (1 + cfg["sl_pct"] / 100), 2), short=sh, hedge=hg,
                     qty=qty, lots=cfg["lots"], mode=cfg["mode"])
        if s.pre:
            ot = (fx or sh).get("type", sh["type"])
            S["positions"][ot] = trade
            if ot not in S["done_options"]: S["done_options"].append(ot)
            S["done"] = len(S["done_options"]) >= 2
        else:
            S["trade"] = trade
            S["done"] = True
        S["status"] = side

    def exit_trade(s, reason, idx_px, n, option_type=None):
        S = s.S
        t = S["positions"][option_type] if s.pre else S["trade"]
        px = ltps([t["short"], t["hedge"]])
        sx, hx = px[t["short"]["token"]], px[t["hedge"]["token"]]
        if t["mode"] == "live": order(t["short"], "BUY", t["qty"]); order(t["hedge"], "SELL", t["qty"])
        pts = (t["short"]["px"] - sx) + (hx - t["hedge"]["px"]) - s.cfg["cost"]
        t.update(short_exit=sx, hedge_exit=hx, idx_exit=round(idx_px, 2), reason=reason,
                 exit_time=n.strftime("%H:%M:%S"), pts=round(pts, 2), pnl=round(pts * t["qty"], 2))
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
            S["option_candle_time"] = hm
        closed = [c for c in cs if c["hm"] < hm]
        if hm >= end and (s.pre or S["trade"] is None) and (s.pre or not S["done"]):
            if s.pre and S["picks"]:
                call_range = [c for c in S["call_candles"] if pick_time <= c["hm"] < end]
                put_range = [c for c in S["put_candles"] if pick_time <= c["hm"] < end]
                option_buffer = float(cfg.get("option_buffer", 10))
                if call_range:
                    S["call_high"] = round(max(c["high"] for c in call_range), 2)
                    S["call_low"] = round(min(c["low"] for c in call_range), 2)
                    S["call_buffer"] = round(S["call_low"] * (1 - option_buffer / 100), 2)
                if put_range:
                    S["put_high"] = round(max(c["high"] for c in put_range), 2)
                    S["put_low"] = round(min(c["low"] for c in put_range), 2)
                    S["put_buffer"] = round(S["put_low"] * (1 - option_buffer / 100), 2)
                S["status"] = "range ready"
                if hm < cfg["cutoff"]:
                    for ot, buffer, candles in (
                        ("CE", S["call_buffer"], S["call_candles"]),
                        ("PE", S["put_buffer"], S["put_candles"]),
                    ):
                        if ot in S["done_options"]: continue
                        closed_after_range = [c for c in candles if end <= c["hm"] < hm]
                        signal = next((c for c in closed_after_range if buffer is not None and c["close"] < buffer), None)
                        if signal:
                            s.enter("sell", cs[-1], n, S["picks"][ot])
                            S["positions"][ot].update(signal_option=ot, signal_candle_time=signal["hm"], option_buffer=buffer)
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
                    if hm >= cfg["exit_time"]:
                        s.exit_trade("TIME", cs[-1]["close"], n, ot)
                    elif sp >= t["sl"]:
                        s.exit_trade("SL", cs[-1]["close"], n, ot)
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
                if sp >= t["sl"]: return s.exit_trade("SL", cs[-1]["close"], n)
                S["live"] = dict(short=sp, hedge=h, pnl=round(((t["short"]["px"] - sp) + (h - t["hedge"]["px"]) - cfg["cost"]) * t["qty"], 2))


ST = {"A": Strat("A", {}), "B": Strat("B", dict(premium=60, hedge=5, cutoff="14:00", pick_time="09:20"), pre=True)}


def save():
    json.dump({k: dict(S=v.S, cfg=v.cfg) for k, v in ST.items()}, open(STATE_FILE, "w"))


def save_trade_history():
    tmp = TRADE_HISTORY_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(TRADE_HISTORY, f, indent=2)
    os.replace(tmp, TRADE_HISTORY_FILE)


def load():
    try:
        d = json.load(open(STATE_FILE))
        for k, v in ST.items():
            if k in d:
                v.cfg.update(d[k]["cfg"])
                if k == "B":
                    instrument = "SENSEX" if now().weekday() in (2, 3) else "NIFTY"
                    v.cfg["instrument"] = instrument
                    v.cfg["premium"] = INSTRUMENTS[instrument]["premium"]
                    v.cfg["hedge"] = INSTRUMENTS[instrument]["hedge"]
                v.cfg["mode"] = "paper"      # always restart in paper
                if d[k]["S"]["date"] == str(now().date()):
                    v.S = d[k]["S"]
                    v.S.setdefault("call_high", None); v.S.setdefault("put_high", None)
                    v.S.setdefault("done_options", [])
                    v.S.setdefault("positions", {})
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
    return jsonify(S=s.S, cfg=s.cfg, expiries=ex, logged_in=bool(sa), client=CLIENT, has_key=bool(API_KEY),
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
    threading.Thread(target=warm_chain, daemon=True, name="scrip-master-load").start()
    return jsonify(ok=True)


if __name__ == "__main__":
    load(); threading.Thread(target=loop, daemon=True).start()
    app.run(host="127.0.0.1", port=5000)
