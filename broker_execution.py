"""Track live entry, protective stop and exit orders through broker confirmations.

Order submissions are never retried after an ambiguous response. The saved
SENDING state requires manual reconciliation if the process stops mid-request.
"""
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING


TERMINAL = {"complete", "completed", "executed", "rejected", "cancelled", "canceled"}
STOP_FILL_GRACE_SECONDS = 3
IST = timezone(timedelta(hours=5, minutes=30))


def timestamp():
    return datetime.now(IST).isoformat(timespec="milliseconds")


def order_record(trade, kind, params):
    marks = trade.get("marks") or {}
    reference, source = {
        "HEDGE": (trade["hedge"]["px"], "entry quote"),
        "SHORT": (trade["short"]["px"], "entry quote"),
        "STOP": (trade["sl"], "stop trigger"),
        "COVER": (marks.get("short"), "last observed quote"),
        "HEDGE_EXIT": (marks.get("hedge"), "last observed quote"),
    }[kind]
    return dict(side=params["transactiontype"], order_type=params["ordertype"],
                quantity=int(params["quantity"]), submitted_at=timestamp(),
                reference_price=reference, reference_source=source if reference is not None else None,
                reference_observed_at=marks.get("observed_at") if source == "last observed quote" and reference is not None else None,
                trigger_price=params.get("triggerprice"), limit_price=params.get("price"))


def observe_order(record, row):
    filled = int(float(row.get("filledshares") or 0))
    average = float(row.get("averageprice") or 0)
    ref = record.get("reference_price")
    slip = None if not filled or not average or ref is None else round(
        average - ref if record["side"] == "BUY" else ref - average, 4)
    snapshot = dict(status=str(row.get("orderstatus") or row.get("status") or ""), filled_quantity=filled,
                    average_fill_price=average if filled else None, adverse_slippage_per_unit=slip,
                    broker_fill_time=row.get("filltime") or None,
                    broker_exchange_update_time=row.get("exchorderupdatetime") or None)
    if any(record.get(k) != v for k, v in snapshot.items()):
        record.update(snapshot, observed_at=timestamp())
        return True
    return False


def round_up_tick(value, tick):
    unit = Decimal(str(tick))
    if unit <= 0:
        raise ValueError("A valid exchange tick size is required")
    return float((Decimal(str(value)) / unit).to_integral_value(rounding=ROUND_CEILING) * unit)


def attention(trade, message, save):
    b = trade["broker"]
    b.update(phase="ATTENTION", message=message)
    save()


def parameters(leg, side, qty, variety="NORMAL", ordertype="MARKET", **extra):
    return dict(variety=variety, tradingsymbol=leg["symbol"], symboltoken=leg["token"],
                transactiontype=side, exchange=leg.get("exchange", "NFO"), ordertype=ordertype,
                producttype="INTRADAY", duration="DAY", quantity=str(qty), **extra)


def settle(trade, kind, filled, average, save):
    b = trade["broker"]
    if filled and average <= 0:
        return attention(trade, "Broker fill price is missing. Reconcile the order.", save)
    if kind == "HEDGE":
        b["hedge_qty"] = filled
        if not filled:
            b.update(phase="DONE", reason="ENTRY_ABORTED", short_exit=0, hedge_exit=0)
        else:
            trade["hedge"]["px"] = average
            trade["qty"] = filled
            b["phase"] = "SHORT_SEND"
    elif kind == "SHORT":
        b["short_qty"] = filled
        trade["qty"] = filled
        if not filled:
            b.update(phase="HEDGE_EXIT_SEND", reason="ENTRY_ABORTED", short_exit=0)
        else:
            trade["short"]["px"] = average
            tick = trade["short"]["tick_size"]
            if trade.get("stop_rule") == "SUPERTREND_PLUS_1PCT":
                trade["sl"] = round_up_tick(trade["desired_sl"], tick)
            else:
                trade["sl"] = round_up_tick(Decimal(str(average)) * (1 + Decimal(str(b["sl_pct"])) / 100), tick)
            b["phase"] = "STOP_SEND"
    elif kind in ("STOP", "COVER"):
        b["closed_short"] += filled
        b["short_buy_value"] += filled * average
        if b["closed_short"] > b["short_qty"]:
            return attention(trade, "Buy fills exceed the short quantity. Reconcile immediately.", save)
        if b["closed_short"] < b["short_qty"]:
            if kind == "COVER":
                return attention(trade, "Market cover did not fill fully. Reconcile immediately.", save)
            b["phase"] = "COVER_SEND"
            b.setdefault("reason", "SL")
        else:
            b.update(phase="HEDGE_EXIT_SEND", short_exit=b["short_buy_value"] / b["short_qty"])
            b.setdefault("reason", "SL")
    elif kind == "HEDGE_EXIT":
        if filled != b["hedge_qty"]:
            return attention(trade, "Hedge exit did not fill fully. Reconcile immediately.", save)
        b.update(phase="DONE", hedge_exit=average)
    save()


def advance(client, trade, book, save):
    """Advance one step using a fresh order book. Returns True when finished."""
    b = trade["broker"]
    phase = b["phase"]
    if phase == "DONE":
        return True
    if phase == "ATTENTION":
        return False
    if phase.endswith("_SENDING"):
        attention(trade, "Order submission or cancellation was interrupted. Reconcile at the broker.", save)
        return False
    if phase.endswith("_SEND"):
        kind = phase[:-5]
        if b.get("exit_requested") and kind == "HEDGE":
            b.update(phase="DONE", reason="ENTRY_ABORTED")
            save()
            return True
        if b.get("exit_requested") and kind == "SHORT":
            b.update(phase="HEDGE_EXIT_SEND", reason="ENTRY_ABORTED", short_exit=0, short_qty=0)
            save()
            return False
        if b.get("exit_requested") and kind == "STOP":
            b["phase"] = "COVER_SEND"
            save()
            return False
        if kind == "HEDGE":
            params = parameters(trade["hedge"], "BUY", trade["qty"])
        elif kind == "SHORT":
            params = parameters(trade["short"], "SELL", b["hedge_qty"])
        elif kind == "STOP":
            tick = trade["short"]["tick_size"]
            limit = round_up_tick(trade["sl"] * 1.01, tick)
            params = parameters(trade["short"], "BUY", b["short_qty"], "STOPLOSS", "STOPLOSS_LIMIT",
                                triggerprice=f'{trade["sl"]:.2f}', price=f'{limit:.2f}')
        elif kind == "COVER":
            params = parameters(trade["short"], "BUY", b["short_qty"] - b["closed_short"])
        elif kind == "HEDGE_EXIT":
            params = parameters(trade["hedge"], "SELL", b["hedge_qty"])
        else:
            return False
        record = b.setdefault("orders", {})[kind] = order_record(trade, kind, params)
        b["execution_date"] = record["submitted_at"][:10]
        b["phase"] = kind + "_SENDING"
        save()
        try:
            result = client.placeOrderFullResponse(params)
        except Exception:
            attention(trade, "Order response unknown. Check the broker order book before trading.", save)
            return False
        if isinstance(result, dict) and result.get("status") is False:
            record.update(status="rejected", response_at=timestamp())
            settle(trade, kind, 0, 0, save)
            return False
        order_id = ((result or {}).get("data") or {}).get("orderid")
        if not order_id:
            attention(trade, "Order ID missing. Check the broker order book before trading.", save)
            return False
        b[kind + "_id"] = str(order_id)
        record.update(order_id=str(order_id), acknowledged_at=timestamp())
        b.update(phase=kind + "_WAIT", since=time.time())
        save()
        return False

    if phase == "PROTECTED":
        kind = "STOP"
    elif phase.endswith("_CANCEL_WAIT"):
        kind = phase[:-12]
    elif phase.endswith("_WAIT"):
        kind = phase[:-5]
    else:
        return False
    row = next((r for r in book if str(r.get("orderid")) == b.get(kind + "_id")), None)
    if row is None:
        if time.time() - b.get("since", time.time()) > 30:
            attention(trade, "Order missing from broker book. Reconcile immediately.", save)
        return False
    status = str(row.get("orderstatus") or row.get("status") or "").lower().strip()
    if row.get("filledshares") is None or (status in ("complete", "completed", "executed") and not float(row.get("filledshares") or 0)):
        attention(trade, "Broker fill quantity is missing. Reconcile the order.", save)
        return False
    filled = int(float(row.get("filledshares") or 0))
    average = float(row.get("averageprice") or 0)
    record = b.setdefault("orders", {}).setdefault(kind, {})
    if record and observe_order(record, row):
        save()
    if status in TERMINAL:
        settle(trade, kind, filled, average, save)
        return b["phase"] == "DONE"
    if kind == "STOP" and b.get("stop_modify_pending"):
        pending = b["stop_modify_pending"]
        try: observed = float(row.get("triggerprice") or 0)
        except (TypeError, ValueError): observed = 0
        if abs(observed - pending["target"]) < 0.00001:
            trade["sl"] = observed
            del b["stop_modify_pending"]
            save()
        elif status in ("open", "partially executed", "partially filled") or filled:
            del b["stop_modify_pending"]  # Let the normal fill/exit handling proceed.
            save()
        else:
            if time.time() - pending["since"] > 20:
                attention(trade, "Stop modification unconfirmed. Check the broker order immediately.", save)
            return False
    if phase.endswith("_CANCEL_WAIT") and time.time() - b["since"] > 30:
        attention(trade, "Cancellation remains unresolved. Check the broker immediately.", save)
        return False
    if phase in ("COVER_WAIT", "HEDGE_EXIT_WAIT") and time.time() - b["since"] > 30:
        attention(trade, "Exit order remains unresolved. Check the broker immediately.", save)
        return False
    if phase == "STOP_WAIT" and time.time() - b["since"] > 30 and status not in ("trigger pending", "open", "open pending"):
        attention(trade, "Order status is unresolved. Check the broker immediately.", save)
        return False
    if kind == "STOP" and phase == "STOP_WAIT" and status in ("trigger pending", "open", "open pending", "partially executed", "partially filled"):
        b["phase"] = "PROTECTED"
        save()
    if kind == "STOP" and phase in ("STOP_WAIT", "PROTECTED"):
        order_type = str(row.get("ordertype") or "").upper()
        triggered = status in ("partially executed", "partially filled") or (status == "open" and (order_type == "LIMIT" or filled > 0))
        if status == "trigger pending" and "stop_trigger_seen_at" in b:
            del b["stop_trigger_seen_at"]
            save()
        if triggered:
            if "stop_trigger_seen_at" not in b:
                b["stop_trigger_seen_at"] = time.time()
                save()
            elif time.time() - b["stop_trigger_seen_at"] >= STOP_FILL_GRACE_SECONDS:
                b["exit_requested"] = "SL"
                b.setdefault("reason", "SL")
    cancel_entry = phase in ("HEDGE_WAIT", "SHORT_WAIT") and (filled > 0 or b.get("exit_requested") or time.time() - b["since"] > 30)
    cancel_stop = kind == "STOP" and phase in ("PROTECTED", "STOP_WAIT") and bool(b.get("exit_requested"))
    if cancel_entry or cancel_stop:
        b["phase"] = kind + "_CANCEL_SENDING"
        save()
        try:
            variety = str(row.get("variety") or "").upper()
            if variety not in ("STOPLOSS", "NORMAL"):
                variety = "STOPLOSS" if kind == "STOP" else "NORMAL"
            result = client.cancelOrder(b[kind + "_id"], variety)
            if not isinstance(result, dict) or result.get("status") is not True:
                raise RuntimeError("Cancellation unconfirmed")
        except Exception:
            attention(trade, "Cancellation unconfirmed. Check the broker order book.", save)
            return False
        b.update(phase=kind + "_CANCEL_WAIT", since=time.time())
        save()
    elif (kind == "STOP" and phase == "PROTECTED" and status == "trigger pending" and not filled
          and trade.get("stop_rule") == "SUPERTREND_PLUS_1PCT" and not b.get("exit_requested")):
        target = trade.get("desired_sl")
        try: observed = float(row.get("triggerprice") or 0)
        except (TypeError, ValueError): observed = 0
        if target and observed > 0 and abs(target - observed) > 0.00001:
            tick = trade["short"]["tick_size"]
            limit = round_up_tick(target * 1.01, tick)
            params = parameters(trade["short"], "BUY", b["short_qty"], "STOPLOSS", "STOPLOSS_LIMIT",
                                orderid=b["STOP_id"], triggerprice=f"{target:.2f}", price=f"{limit:.2f}")
            b["stop_modify_pending"] = dict(target=target, since=time.time())
            save()
            try:
                response = client.modifyOrder(params)
                if not isinstance(response, dict) or response.get("status") is not True:
                    raise RuntimeError("Modification unconfirmed")
            except Exception:
                attention(trade, "Stop modification unconfirmed. Check the broker order immediately.", save)
                return False
            save()
    return False
