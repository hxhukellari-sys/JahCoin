"""
kalshi_app.py — JahCoin BTC 15M Trading Assistant  (v2 modular shell)

This file is the shell only. It handles:
    - Shared mutable state (Kalshi vars, position, P&L)
    - Thread wiring (all background threads)
    - Exchange websocket feeds
    - Publisher loop (consumes modules, writes display_state)
    - UI (CustomTkinter v5 Clean Operator layout)
    - App lifecycle

Signal logic lives in:
    entry_engine.py      → System A: ENTER YES / ENTER NO / WAIT
    management_engine.py → System B: HOLD / WEAKEN / EXIT / STAY FLAT
    brain.py             → Learning, pattern stats, persistence
    autopsy_engine.py    → Post-contract film analysis
    contract_recorder.py → Per-second path capture
    market_state.py      → Normalized live state
    config.py            → Constants and thresholds
"""

import os, sys, re, json, csv, time, threading, statistics, requests
import websocket
from collections import deque
from datetime import datetime, timezone, timedelta
from typing import Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# ── Module imports ─────────────────────────────────────────────────────────────
from config import *
import market_state as ms_module
from market_state import (
    record_trade, build_market_state, synth_brti, odds_analytics,
    record_odds, clear_odds_history, secs_left, time_left_str, phase,
    set_kalshi_close_time, get_kalshi_close_time, now_utc,
)
import brain as brain_module
from brain import (
    contract_history, contract_history_lock,
    get_contract_history, add_contract,
    detect_session_regime, build_contract_fingerprint,
    match_historical_patterns, save_brain, load_brain,
    rebuild_pattern_index, compute_learning_stats,
    build_cpe_from_history,
)
import entry_engine
from entry_engine import (
    set_opening_call, reset_opening_call, get_opening_call,
    update_cpe_table,
)
import management_engine
from management_engine import (
    build_thesis, check_thesis, check_odds_alarm,
    update_safety, check_vol_kill, is_safety_paused,
    calc_position_risk, calc_pnl, evaluate as mgmt_evaluate,
)
import contract_recorder as recorder
from contract_recorder import (
    start_async_writer, ensure_headers, record_tick,
    record_path_snapshot, start_new_contract, finalize_contract_path,
    save_contract_summary, update_outcome_in_csv,
    summary_path as _summary_path,
    outcome_path as _outcome_path,
)
import autopsy_engine
from autopsy_engine import enqueue_autopsy, autopsy_worker

try:
    import customtkinter as ctk
    from customtkinter import CTkImage
    from PIL import Image, ImageDraw
    HAS_CTK = True
except ImportError:
    HAS_CTK = False

# ── Shared mutable state ───────────────────────────────────────────────────────
# Price buffers (owned here, passed into build_market_state each tick)
price_buffer         = []   # [(datetime, price), ...] rolling 15-min window
brti_buffer          = []   # [price, ...] last 60 prices for b60 avg
last_synthetic_price = None
BRTI_BUFFER_LEN      = 60

# Kalshi market
kalshi_line       = None
kalshi_ticker     = None
kalshi_yes_ask    = None
kalshi_no_ask     = None
prev_ticker       = None
contract_start_time = None

# Rollover prediction
rollover_prediction = "—"
rollover_conf       = 0
rollover_reason     = ""
rollover_count      = 0
rollover_lock       = threading.Lock()

# Session regime
session_regime = "unknown"
regime_lock    = threading.Lock()

# Contract fingerprint
from brain import current_fingerprint, fingerprint_lock

# Position
position_state      = "FLAT"
position_entry_time = None
position_entry_yes  = None
position_lock       = threading.Lock()

# Thesis (System B)
thesis_state = None
thesis_lock  = threading.Lock()

# Safety
vol_kill_active       = False
safety_paused         = False
daily_loss_triggered  = False
safety_lock           = threading.Lock()

# P&L
pnl_session  = 0.0
pnl_trades   = 0
pnl_wins     = 0
pnl_losses   = 0
pnl_lock     = threading.Lock()
pnl_pending  = []
_consec_losses = [0]

# Signal tracking
signal_history      = deque(maxlen=20)
phase_first_signals = {"EARLY": None, "MID": None, "LATE": None}
phase_first_signal_lock = threading.Lock()

contract_last_dec      = None
contract_strongest_dec = None
contract_lock          = threading.Lock()

# Pending outcomes
pending_outcomes      = []
pending_outcomes_lock = threading.Lock()

# Outcome popup queue
outcome_popup_queue = deque(maxlen=5)
outcome_popup_lock  = threading.Lock()

# Adaptive win rates (kept for display / legacy compat)
ADAPTIVE_WIN_RATES  = {}
ADAPTIVE_SAMPLE_N   = {}
ADAPTIVE_THRESHOLDS = {
    "scalp_mid": 6, "scalp_late": 5,
    "hold_mid":  7, "hold_late":  6,
}
ADAPTIVE_LOCK = threading.Lock()

GRANULAR_STATS = {}
GRANULAR_LOCK  = threading.Lock()

# Ghost monitor
GHOST_STATUS_PATH = os.path.join(LOG_DIR, "ghost_status.json")

# Display
display_state = {
    "ticker": "—", "line": None, "time_left": "??:??", "phase": "NO CLOCK",
    "synth": None, "b60": None, "proj": None,
    "spot_dist": None, "avg_dist": None, "proj_dist": None,
    "m15": None, "m60": None, "m3m": None, "vol": None,
    "yes_ask": None, "no_ask": None,
    "entry_action": "WAIT", "entry_conf": 0, "entry_basis": "",
    "entry_source": "", "entry_inv": "",
    "mgmt_action": "STAY FLAT", "mgmt_conf": 0, "mgmt_basis": "",
    "pos_instruction": "WAIT", "pos_color": AMBER,
    "pos_alarm": "NONE",
    "signal_condition": "NONE",
    "early_call": "—", "early_conf": 0, "early_reason": "",
    "rollover_call": "—", "rollover_conf": 0,
    "opening_call": None,
    "signal_history": [],
    "tick": 0, "last_tick": None,
    "feeds_active": [], "feed_health": {},
    "contracts_seen": 0, "session_regime": "unknown",
    "pnl_session": 0.0, "pnl_trades": 0, "pnl_wins": 0,
    "safety_status": "OK", "safety_reason": "",
    "vol_kill_active": False,
    "brain_phase_stats": {}, "brain_dist_stats": {},
    "ghost_running": False, "ghost_uptime": "—",
    "popup": None,
    "cpe": None,
    "fingerprint": {},
    "thesis": None, "thesis_status": "NONE", "thesis_reason": "",
    "bench_trust": 50,
    "opening_call": None,
}
display_lock = threading.Lock()

tick_count = 0
publisher_heartbeat = None
spark_buffer = deque(maxlen=120)

# ── Outcome CSV helpers ─────────────────────────────────────────────────────────
OUTCOME_COLS = ["timestamp", "ticker", "outcome", "strongest_decision",
                "bot_correct", "status"]


def _append_outcome_row(row: dict):
    path = _outcome_path()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    write_header = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=OUTCOME_COLS)
        if write_header:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in OUTCOME_COLS})


def eval_correct(sig, outcome):
    if sig is None or sig in ("—", "NO TRADE", "WAIT", "NO LINE", "WAIT"): return "no_signal"
    yes_sigs = {"HOLD YES", "SCALP YES", "FINAL-MIN YES", "ENTER YES"}
    no_sigs  = {"HOLD NO",  "SCALP NO",  "FINAL-MIN NO",  "ENTER NO"}
    if sig in yes_sigs and outcome == "yes": return "correct"
    if sig in no_sigs  and outcome == "no":  return "correct"
    return "incorrect"


def best_early_signal():
    with phase_first_signal_lock:
        early = phase_first_signals.get("EARLY")
        mid   = phase_first_signals.get("MID")
    for ph_sig in [early, mid]:
        if ph_sig and ph_sig.get("signal") not in ("—", "WAIT", "NO TRADE", None):
            sig = ph_sig["signal"]
            if "FINAL-MIN" in sig:
                continue
            return sig, ph_sig
    return None, None


def fetch_outcome(ticker):
    try:
        url = KALSHI_MARKET_URL.format(ticker=ticker)
        r = requests.get(url, timeout=8).json()
        m = r.get("market", r)
        status = m.get("status", "")
        result = m.get("result", "")
        if status in ("settled", "finalized") and result in ("yes", "no"):
            return result
    except Exception:
        pass
    return None


# ── Rollover predictor (kept here — uses contract_history) ─────────────────────
def _rollover_predictor(prev_contract, new_line, history):
    if not prev_contract or new_line is None:
        return "—", 0, "No prior contract data"

    bull = 0; bear = 0; notes = []
    prev_price = prev_contract.get("final_price")
    prev_line  = prev_contract.get("line")
    prev_m60   = prev_contract.get("m60_at_close") or 0

    if prev_m60 > 15:   bull += 2; notes.append(f"carry +{prev_m60:.0f}")
    elif prev_m60 < -15: bear += 2; notes.append(f"carry {prev_m60:.0f}")
    elif prev_m60 > 5:  bull += 1
    elif prev_m60 < -5: bear += 1

    if prev_price and prev_line:
        d = prev_price - prev_line
        if d > 30:   bull += 2; notes.append(f"prev settled +${d:.0f}")
        elif d < -30: bear += 2; notes.append(f"prev settled ${d:.0f}")

    if prev_price and new_line:
        gap = prev_price - new_line
        if gap > 20:   bull += 1; notes.append(f"gap ${gap:.0f}")
        elif gap < -20: bear += 1; notes.append(f"gap ${gap:.0f}")

    if len(history) >= 2:
        weighted_up = 0.0; weighted_down = 0.0
        cutoff = max(0, len(history) - 10)
        for i, h in enumerate(history):
            w = 2.0 if i >= cutoff else 1.0
            d = h.get("direction", "")
            if d == "UP":   weighted_up   += w
            if d == "DOWN": weighted_down += w
        total_w = weighted_up + weighted_down
        if total_w > 0:
            ratio = max(weighted_up, weighted_down) / total_w
            dominant = "UP" if weighted_up >= weighted_down else "DOWN"
            if ratio > 0.65:
                recent_5  = [h.get("direction","") for h in list(history)[-5:]]
                boost = 2 if recent_5.count(dominant) >= 4 else 1
                if dominant == "UP":   bull += boost; notes.append(f"trend UP {ratio:.0%}")
                else:                   bear += boost; notes.append(f"trend DOWN {ratio:.0%}")

    total = bull + bear
    if total == 0: return "UNCERTAIN", 30, "No directional evidence"

    conf = 30 + int(max(bull, bear) / total * 45)
    if len(history) >= 5:  conf = min(conf + 4, 78)
    if len(history) >= 10: conf = min(conf + 4, 82)
    if len(history) >= 20: conf = min(conf + 3, 85)
    if len(history) >= 35: conf = min(conf + 3, 88)

    direction = "UP" if bull >= bear else "DOWN"
    return direction, conf, "  |  ".join(notes[:3])




def cpe_watcher():
    """Rebuild CPE table from contract history every 5 minutes."""
    while True:
        time.sleep(300)
        with contract_history_lock:
            hist = list(contract_history)
        if hist:
            table = build_cpe_from_history(hist)
            update_cpe_table(table)


# ── Adaptive thresholds ────────────────────────────────────────────────────────

def load_adaptive_thresholds():
    path = _summary_path()
    if not os.path.exists(path):
        return
    tally = {}
    try:
        with open(path, newline="") as f:
            for row in csv.DictReader(f):
                sig     = row.get("strongest_decision","")
                correct = row.get("bot_correct","")
                if not sig or sig in ("—","no_signal","") or correct == "":
                    continue
                if sig not in tally: tally[sig] = [0,0]
                tally[sig][1] += 1
                if correct == "correct": tally[sig][0] += 1
    except Exception:
        return

    win_rates = {s: (c/t if t>0 else 0) for s,(c,t) in tally.items()}
    sample_ns = {s: t for s,(c,t) in tally.items()}
    with ADAPTIVE_LOCK:
        ADAPTIVE_WIN_RATES.update(win_rates)
        ADAPTIVE_SAMPLE_N.update(sample_ns)


def adaptive_threshold_watcher():
    load_adaptive_thresholds()
    while True:
        time.sleep(600)
        load_adaptive_thresholds()


# ── Brain autosave ─────────────────────────────────────────────────────────────

def brain_autosave():
    while True:
        time.sleep(180)
        with contract_history_lock:
            hist = list(contract_history)
        import market_state as _ms
        with _ms.lag_measurements_lock:
            lags = list(_ms.lag_measurements)
        save_brain(
            adaptive_thresholds = dict(ADAPTIVE_THRESHOLDS),
            win_rates           = dict(ADAPTIVE_WIN_RATES),
            sample_ns           = dict(ADAPTIVE_SAMPLE_N),
            granular            = dict(GRANULAR_STATS),
            lag_measurements    = lags,
        )
        rebuild_pattern_index(hist)


def ghost_monitor():
    while True:
        time.sleep(30)
        alive = False; uptime_str = "offline"
        try:
            if os.path.exists(GHOST_STATUS_PATH):
                with open(GHOST_STATUS_PATH) as f:
                    gs = json.load(f)
                last_beat = gs.get("heartbeat","")
                if last_beat:
                    dt = datetime.fromisoformat(last_beat)
                    diff = (now_utc() - dt).total_seconds()
                    alive = diff < 120
                    if alive:
                        mins = int(diff//60)
                        uptime_str = f"{mins}m ago"
        except Exception:
            pass
        with display_lock:
            display_state["ghost_running"] = alive
            display_state["ghost_uptime"]  = uptime_str


# ── Outcome fetcher ────────────────────────────────────────────────────────────

def outcome_fetcher():
    global pnl_session, pnl_trades, pnl_wins, pnl_losses
    while True:
        time.sleep(30)
        with pending_outcomes_lock:
            still = []
            for item in pending_outcomes:
                ticker    = item["ticker"]
                strongest = item["strongest"]
                close_t   = item["close_time"]
                attempts  = item["attempts"]
                if close_t and (now_utc() - close_t).total_seconds() < 90:
                    still.append(item); continue
                if attempts >= 10:
                    _append_outcome_row({
                        "timestamp": now_utc().isoformat(), "ticker": ticker,
                        "outcome": "unknown", "strongest_decision": strongest,
                        "bot_correct": "unknown", "status": "gave_up",
                    }); continue
                outcome = fetch_outcome(ticker)
                if outcome:
                    correct = eval_correct(strongest, outcome)
                    update_outcome_in_csv(ticker, outcome, correct)
                    _append_outcome_row({
                        "timestamp": now_utc().isoformat(), "ticker": ticker,
                        "outcome": outcome, "strongest_decision": strongest,
                        "bot_correct": correct, "status": "resolved",
                    })
                    pnl_val, is_win = calc_pnl(strongest, outcome,
                                               item.get("yes_ask"), item.get("no_ask"))
                    if pnl_val is not None:
                        with pnl_lock:
                            pnl_session += pnl_val; pnl_trades += 1
                            if is_win:
                                pnl_wins += 1; _consec_losses[0] = 0
                            else:
                                pnl_losses += 1; _consec_losses[0] += 1
                        update_safety(pnl_session, _consec_losses[0])
                    with outcome_popup_lock:
                        outcome_popup_queue.append({
                            "ticker":  ticker, "outcome": outcome,
                            "signal":  strongest, "correct": correct,
                            "pnl":     pnl_val, "time": now_utc().strftime("%H:%M:%S"),
                        })
                    with contract_history_lock:
                        hist = list(contract_history)
                    for h in reversed(hist):
                        if h.get("ticker") == ticker:
                            path = finalize_contract_path(ticker)
                            if path:
                                # Gather rollover/call context stored in the history entry
                                enqueue_autopsy({
                                    "path":             path,
                                    "ticker":           ticker,
                                    "line":             h.get("line") or 0,
                                    "opening_gap":      h.get("gap") or h.get("opening_gap"),
                                    "outcome":          outcome,
                                    "tracked_signal":   strongest,
                                    "signal_secs_left": item.get("secs_at_entry"),
                                    "rollover_dir":     h.get("rollover_dir"),
                                    "opening_call_dir": h.get("opening_call_dir"),
                                    "prev_dir":         h.get("prev_dir"),
                                })
                            break
                else:
                    item["attempts"] += 1; still.append(item)
            pending_outcomes.clear(); pending_outcomes.extend(still)


# ── Fetch Kalshi ────────────────────────────────────────────────────────────────

def fetch_kalshi(verbose=False):
    global kalshi_line, kalshi_ticker, kalshi_yes_ask, kalshi_no_ask
    global prev_ticker, contract_start_time, session_regime
    global rollover_prediction, rollover_conf, rollover_reason, rollover_count
    global contract_last_dec, contract_strongest_dec, thesis_state
    try:
        mkts = requests.get(KALSHI_URL, timeout=5).json().get("markets", [])
        if not mkts: return
        m = mkts[0]; new_t = m.get("ticker")

        if prev_ticker and new_t != prev_ticker:
            # Contract rolled — finalize previous
            with contract_history_lock:
                hist = list(contract_history)
            save_contract_summary({
                "ticker":     prev_ticker,
                "line":       kalshi_line,
                "start_time": contract_start_time.isoformat() if contract_start_time else None,
                "end_time":   now_utc().isoformat(),
                "notes":      "rollover",
            })
            with pending_outcomes_lock:
                early_sig, early_meta = best_early_signal()
                pending_outcomes.append({
                    "ticker":       prev_ticker,
                    "strongest":    early_sig or contract_strongest_dec or "—",
                    "close_time":   now_utc(),
                    "attempts":     0,
                    "yes_ask":      kalshi_yes_ask,
                    "no_ask":       kalshi_no_ask,
                    "secs_at_entry": (early_meta or {}).get("secs_left"),
                })

        kalshi_yes_ask = m.get("yes_ask")
        kalshi_no_ask  = m.get("no_ask")
        record_odds(kalshi_yes_ask, kalshi_no_ask)

        cs = m.get("close_time")
        if cs:
            set_kalshi_close_time(datetime.fromisoformat(cs.replace("Z", "+00:00")))

        match = re.search(r"\$([\d,]+\.\d+)", m.get("yes_sub_title", ""))
        if match:
            kalshi_line = float(match.group(1).replace(",", ""))

        if prev_ticker != new_t:
            kalshi_ticker = new_t; prev_ticker = new_t
            contract_start_time = now_utc()
            # Reset per-contract state
            with contract_lock:
                contract_last_dec = None; contract_strongest_dec = None
            with phase_first_signal_lock:
                phase_first_signals.update({"EARLY": None, "MID": None, "LATE": None})
            with thesis_lock:
                thesis_state = None

            reset_opening_call()
            clear_odds_history()
            start_new_contract(new_t, now_utc())

            # Rollover prediction
            with contract_history_lock:
                hist_snap = list(contract_history)
            prev_c = hist_snap[-1] if hist_snap else None
            rp_dir, rp_conf, rp_rsn = _rollover_predictor(prev_c, kalshi_line, hist_snap)
            with rollover_lock:
                rollover_prediction = rp_dir
                rollover_conf       = rp_conf
                rollover_reason     = rp_rsn
                rollover_count     += 1

            # Session regime
            if len(hist_snap) >= 4:
                new_regime = detect_session_regime(hist_snap)
                with regime_lock:
                    session_regime = new_regime

            # Contract fingerprint
            _vol = None
            try:
                prices = [p for _, p in price_buffer[-10:]]
                if len(prices) > 2:
                    _vol = statistics.pstdev(prices)
            except Exception:
                pass
            build_contract_fingerprint(kalshi_line, last_synthetic_price or None,
                                       prev_c, hist_snap, _vol)

            # Opening call (System A)
            oc = set_opening_call(
                price=last_synthetic_price,
                line=kalshi_line,
                hist=hist_snap,
                rollover_dir=rp_dir,
                rollover_conf=rp_conf,
                rollover_rsn=rp_rsn,
            )

            # Register this contract in brain history immediately so autopsy
            # can find opening context (gap, rollover_dir, opening_call_dir, prev_dir).
            opening_gap = ((last_synthetic_price - kalshi_line)
                           if last_synthetic_price and kalshi_line else None)
            skeleton = {
                "ticker":           new_t,
                "line":             kalshi_line,
                "gap":              round(opening_gap, 1) if opening_gap is not None else None,
                "opening_gap":      round(opening_gap, 1) if opening_gap is not None else None,
                "rollover_dir":     rp_dir,
                "rollover_conf":    rp_conf,
                "opening_call_dir": (oc or {}).get("dir"),
                "prev_dir":         (prev_c or {}).get("direction"),
                "prev_m60":         (prev_c or {}).get("m60_at_close"),
                "direction":        None,    # filled in by autopsy
                "final_price":      None,
                "m60_at_close":     None,
            }
            add_contract(skeleton)

    except Exception as e:
        if verbose: print(f"[Kalshi] {e}")


def kalshi_watcher():
    while True:
        fetch_kalshi()
        secs = secs_left()
        # 1s always — fast enough to catch rollover within 1s.
        # Drop to 0.5s in the final 90s for maximum odds freshness.
        interval = 0.5 if (secs is not None and secs <= 90) else 1.0
        time.sleep(interval)


# ── Exchange feeds ─────────────────────────────────────────────────────────────

def coinbase_on_open(ws):
    ws.send(json.dumps({"type":"subscribe","product_ids":["BTC-USD"],"channels":["matches"]}))

def coinbase_on_msg(ws, message):
    try:
        d = json.loads(message)
        if d.get("type") in ("match","last_match"):
            ts = d.get("time","")
            record_trade("coinbase", float(d["price"]), float(d["size"]),
                datetime.fromisoformat(ts.replace("Z","+00:00")) if ts else now_utc())
    except Exception: pass

def run_coinbase():
    while True:
        try: websocket.WebSocketApp(COINBASE_WS_URL,
                on_open=coinbase_on_open, on_message=coinbase_on_msg).run_forever()
        except Exception: pass
        time.sleep(3)


def kraken_on_open(ws):
    ws.send(json.dumps({"method":"subscribe","params":{"channel":"trade","symbol":["BTC/USD"]}}))

def kraken_on_msg(ws, message):
    try:
        d = json.loads(message)
        if d.get("channel") == "trade" and "data" in d:
            for t in d["data"]:
                ts = t.get("timestamp","")
                record_trade("kraken", float(t["price"]),
                    float(t.get("qty", t.get("volume",0))),
                    datetime.fromisoformat(ts.replace("Z","+00:00")) if ts else now_utc())
    except Exception: pass

def run_kraken():
    while True:
        try: websocket.WebSocketApp(KRAKEN_WS_URL,
                on_open=kraken_on_open, on_message=kraken_on_msg).run_forever()
        except Exception: pass
        time.sleep(3)


def bitstamp_on_open(ws):
    ws.send(json.dumps({"event":"bts:subscribe","data":{"channel":"live_trades_btcusd"}}))

def bitstamp_on_msg(ws, message):
    try:
        d = json.loads(message)
        if d.get("event") == "trade":
            t = d.get("data",{}); micros = t.get("microtimestamp")
            record_trade("bitstamp", float(t["price"]), float(t.get("amount",0)),
                datetime.fromtimestamp(int(micros)/1_000_000, tz=timezone.utc) if micros else now_utc())
    except Exception: pass

def run_bitstamp():
    while True:
        try: websocket.WebSocketApp(BITSTAMP_WS_URL,
                on_open=bitstamp_on_open, on_message=bitstamp_on_msg).run_forever()
        except Exception: pass
        time.sleep(3)


def gemini_on_open(ws): pass

def gemini_on_msg(ws, message):
    try:
        for ev in json.loads(message).get("events",[]):
            if ev.get("type") == "trade":
                ts_ms = ev.get("timestampms")
                record_trade("gemini", float(ev["price"]), float(ev.get("quantity",0)),
                    datetime.fromtimestamp(int(ts_ms)/1000, tz=timezone.utc) if ts_ms else now_utc())
    except Exception: pass

def run_gemini():
    while True:
        try: websocket.WebSocketApp(GEMINI_WS_URL,
                on_open=gemini_on_open, on_message=gemini_on_msg).run_forever()
        except Exception: pass
        time.sleep(3)


_itbit_last_id = None

def run_itbit():
    global _itbit_last_id
    while True:
        try:
            trades = requests.get(ITBIT_REST_URL, timeout=5).json().get("recentTrades",[])
            new = []
            for t in trades:
                tid = t.get("matchNumber") or t.get("tid")
                if tid == _itbit_last_id: break
                new.append(t)
            for t in reversed(new):
                ts = t.get("timestamp","")
                try:    ts_dt = datetime.fromisoformat(ts.replace("Z","+00:00"))
                except: ts_dt = now_utc()
                record_trade("itbit", float(t["price"]), float(t.get("amount",0)), ts_dt)
            if new:
                _itbit_last_id = new[0].get("matchNumber") or new[0].get("tid")
        except Exception: pass
        time.sleep(2)


# ── Publisher — main computation loop ─────────────────────────────────────────

def publisher():
    global contract_last_dec, contract_strongest_dec, tick_count
    global publisher_heartbeat, vol_kill_active, safety_paused, thesis_state

    ensure_headers()
    start_async_writer()

    global last_synthetic_price

    while True:
        tick_start = time.monotonic()   # wall-clock scheduling reference

        try:
            now = now_utc()

            # ── Build normalized state (single-pass computation) ──────────
            ms = build_market_state(
                ticker   = kalshi_ticker or "—",
                line     = kalshi_line,
                yes_ask  = kalshi_yes_ask,
                no_ask   = kalshi_no_ask,
                price_buffer = price_buffer,
                brti_buffer  = brti_buffer,
            )

            if ms.price is None:
                time.sleep(PUBLISHER_INTERVAL_S)
                continue

            spark_buffer.append(ms.price)
    
            # ── CPE estimate ──────────────────────────────────────────────
            secs_rem   = ms.secs_left or 900
            cpe_result = entry_engine.cpe_estimate(
                ms.phase, ms.spot_dist or 0, ms.m60 or 0,
                secs_rem, kalshi_yes_ask or 0.50,
            )
    
            # ── Fingerprint + pattern match ───────────────────────────────
            with fingerprint_lock:
                fp = dict(current_fingerprint)
            brain_match = None
            with contract_history_lock:
                hist = list(contract_history)
            if fp and ENABLE_PATTERN_MATCH:
                brain_match = match_historical_patterns(fp)
    
            # ── System A: Entry Engine ────────────────────────────────────
            # Does the bot see early tradable edge?
            with safety_lock:
                _paused = safety_paused or vol_kill_active
            entry_dec = entry_engine.evaluate(
                ms             = ms,
                hist           = hist,
                cpe_result     = cpe_result,
                pattern_result = brain_match,
                safety_paused  = _paused,
            )
    
            # ── System B: Management Engine ───────────────────────────────
            # Given current position, what's the right action?
            with position_lock:
                pos_now = position_state
            with thesis_lock:
                t_state = thesis_state
    
            if pos_now != "FLAT" and t_state is None:
                t_state = build_thesis(ms, pos_now)
                with thesis_lock:
                    thesis_state = t_state
            elif pos_now == "FLAT":
                with thesis_lock:
                    thesis_state = None
                t_state = None
    
            mgmt_dec = mgmt_evaluate(
                ms             = ms,
                position       = pos_now,
                thesis         = t_state,
                vol_kill_active = _paused,
            )
    
            # Update thesis status
            t_status = "NONE"
            t_reason = mgmt_dec.why if hasattr(mgmt_dec, "why") else ""
    
            # ── Combine into single operator instruction ───────────────────
            # If flat: entry engine decides
            # If in position: management engine decides
            if pos_now == "FLAT":
                pos_instr  = entry_dec.action
                pos_color  = (GREEN if "YES" in pos_instr else
                             RED   if "NO"  in pos_instr else AMBER)
                pos_why    = entry_dec.why
                pos_alarm  = "NONE"
            else:
                pos_instr = mgmt_dec.action
                pos_color  = (GREEN if pos_instr == "HOLD" else
                             RED   if pos_instr in ("EXIT", "WEAKEN") else AMBER)
                pos_why    = mgmt_dec.why
                pos_alarm  = getattr(mgmt_dec, "alarm", "NONE")
    
            # ── Contract signal tracking ───────────────────────────────────
            best_signal = (entry_dec.action if entry_dec.action != "WAIT"
                          else contract_strongest_dec)
            if best_signal and best_signal not in ("WAIT", "STAY FLAT", None):
                entry_str = (now.strftime("%H:%M:%S"), best_signal, ms.phase)
                if not signal_history or signal_history[-1][1] != best_signal:
                    signal_history.append(entry_str)
                if ms.phase in ("EARLY", "MID", "LATE"):
                    with phase_first_signal_lock:
                        if phase_first_signals.get(ms.phase) is None:
                            phase_first_signals[ms.phase] = {
                                "signal":    best_signal,
                                "yes_ask":   kalshi_yes_ask,
                                "no_ask":    kalshi_no_ask,
                                "secs_left": ms.secs_left or 0,
                                "conf":      entry_dec.confidence,
                                "dist":      ms.spot_dist,
                            }
    
            with contract_lock:
                contract_last_dec = best_signal
                if best_signal and best_signal not in ("WAIT", "STAY FLAT"):
                    contract_strongest_dec = (
                        best_signal if contract_strongest_dec is None else
                        contract_strongest_dec
                    )
    
            # ── Vol kill check ─────────────────────────────────────────────
            vk = check_vol_kill(price_buffer, now)
            if vk != vol_kill_active:
                vol_kill_active = vk
    
            # ── Safety ────────────────────────────────────────────────────
            _sp, _sr = is_safety_paused()
            _ss = "PAUSED" if _sp else "OK"
            with safety_lock:
                safety_paused = _sp
    
            # ── Per-second path recording ──────────────────────────────────
            record_path_snapshot(
                ms               = ms,
                entry_signal     = entry_dec.action,
                entry_conf       = entry_dec.confidence,
                mgmt_signal      = mgmt_dec.action,
                position         = pos_now,
                opening_call_dir = (get_opening_call() or {}).get("dir"),
            )
    
            # ── Tick log write (throttled to ~1s) ─────────────────────────
            _tick_write_t = getattr(publisher, "_last_tick_write", None)
            _should_write = (_tick_write_t is None or
                            (now - _tick_write_t).total_seconds() >= 0.95)
            if _should_write:
                publisher._last_tick_write = now
                record_tick(
                    ms           = ms,
                    entry_signal = entry_dec.action,
                    entry_conf   = entry_dec.confidence,
                    mgmt_signal  = mgmt_dec.action,
                    position     = pos_now,
                )
    
            tick_count += 1
            publisher_heartbeat = now
            last_synthetic_price = ms.price
    
            # ── Update display state ───────────────────────────────────────
            oc = get_opening_call()
            with display_lock:
                display_state.update({
                    "ticker":    ms.ticker,
                    "line":      ms.line,
                    "time_left": ms.time_left,
                    "phase":     ms.phase,
                    "synth":     round(ms.price, 2) if ms.price else None,
                    "b60":       round(ms.b60, 2) if ms.b60 else None,
                    "proj":      round(ms.proj, 2) if ms.proj else None,
                    "spot_dist": ms.spot_dist,
                    "avg_dist":  ms.avg_dist,
                    "proj_dist": ms.proj_dist,
                    "m15": ms.m15, "m60": ms.m60, "m3m": ms.m3m,
                    "vol": ms.vol,
                    "yes_ask":   kalshi_yes_ask,
                    "no_ask":    kalshi_no_ask,
                    # System A
                    "entry_action":  entry_dec.action,
                    "entry_conf":    entry_dec.confidence,
                    "entry_basis":   entry_dec.why,
                    "entry_source":  entry_dec.source,
                    "entry_inv":     entry_dec.invalidation,
                    # System B
                    "mgmt_action":   mgmt_dec.action,
                    "mgmt_conf":     0,
                    "mgmt_basis":    mgmt_dec.why if hasattr(mgmt_dec, "why") else "",
                    # Operator instruction
                    "pos_instruction": pos_instr,
                    "pos_color":       pos_color,
                    "pos_why":         pos_why,
                    "pos_alarm":       pos_alarm,
                    # Legacy compat keys for UI
                    "best_action":      entry_dec.action,
                    "best_action_why":  entry_dec.why,
                    "best_action_conf": entry_dec.confidence,
                    "best_action_inv":  entry_dec.invalidation,
                    "signal_condition": ("STRONG" if entry_dec.confidence >= 70 else
                                         "WEAKENING" if entry_dec.confidence >= 50 else
                                         "NONE"),
                    "cpe":           cpe_result,
                    "opening_call":  oc,
                    "rollover_call": rollover_prediction,
                    "rollover_conf": rollover_conf,
                    "rollover_reason": rollover_reason,
                    "rollover_count": rollover_count,
                    "session_regime": session_regime,
                    "feeds_active":  ms.active_feeds,
                    "feed_health":   ms.feed_health,
                    "bench_trust":   ms.trust_score,
                    "signal_history": list(signal_history),
                    "sparkline":     list(spark_buffer),
                    "tick":          tick_count,
                    "last_tick":     now,
                    "contracts_seen": len(list(contract_history)),
                    "pnl_session":   pnl_session,
                    "pnl_trades":    pnl_trades,
                    "pnl_wins":      pnl_wins,
                    "pnl_losses":    pnl_losses,
                    "thesis":        t_state,
                    "thesis_status": t_status,
                    "thesis_reason": t_reason,
                    "safety_status": _ss,
                    "safety_reason": _sr,
                    "vol_kill_active": vol_kill_active,
                    "fingerprint":   fp,
                    # Odds
                    "odds_yes_now":       ms.oan.get("yes_now") if ms.oan else None,
                    "odds_no_now":        ms.oan.get("no_now")  if ms.oan else None,
                    "odds_yes_velocity":  ms.oan.get("yes_velocity") if ms.oan else None,
                    "odds_yes_15s_delta": ms.oan.get("yes_15s_delta") if ms.oan else None,
                    "odds_yes_60s_delta": ms.oan.get("yes_60s_delta") if ms.oan else None,
                    "odds_direction":     ms.oan.get("odds_direction","NEUTRAL") if ms.oan else "NEUTRAL",
                    "slope_15s":          ms.slopes.get("slope_15s") if ms.slopes else None,
                    "slope_60s":          ms.slopes.get("slope_60s") if ms.slopes else None,
                    "velocity_now":       ms.velocity_now,
                    "acceleration":       ms.acceleration,
                    "momentum_structure": ms.structure,
                    "timing_score":       ms.timing_score,
                    "timing_desc":        ms.timing_desc,
                    "odds_imbalance":     ms.odds_imbalance,
                    "odds_smart_money":   ms.smart_money,
                    # Popup
                    "popup": outcome_popup_queue[-1] if outcome_popup_queue else None,
                })
    
        except Exception as e:
            import traceback
            print(f"[publisher ERROR] {e}")
            traceback.print_exc()

        # Wall-clock scheduling: sleep only the remaining time in this 250ms slot.
        # If work took 80ms, we sleep 170ms. If it took 260ms, we skip sleep entirely.
        elapsed = time.monotonic() - tick_start
        sleep_for = PUBLISHER_INTERVAL_S - elapsed
        if sleep_for > 0:
            time.sleep(sleep_for)


# SECTION 14: UI
# =====================================================================

def fmt_price(v) -> str:
    """Format a BTC price as $95,123 — no decimals, comma-separated."""
    if v is None: return "—"
    return f"${v:,.0f}"

def lbl(parent, text="", family=FONT_UI, size=12, weight="normal",
        color=TEXT_2, anchor="w", wraplength=0, **kw):
    font = ctk.CTkFont(family=family, size=size, weight=weight)
    kwargs = dict(text=text, font=font, text_color=color, anchor=anchor)
    if wraplength: kwargs["wraplength"] = wraplength
    return ctk.CTkLabel(parent, **kwargs, **kw)


def divider(parent, color=BORDER, height=1, padx=0):
    ctk.CTkFrame(parent, fg_color=color, height=height).pack(fill="x", padx=padx)


def card(parent, **kw):
    defaults = dict(fg_color=BG_CARD, corner_radius=10)
    defaults.update(kw)
    return ctk.CTkFrame(parent, **defaults)


class Sparkline(ctk.CTkFrame):
    """Pure CTk price widget - no tk.Canvas (crashes Python 3.14 on Mac)."""

    def __init__(self, parent, width=340, height=90, **kw):
        super().__init__(parent, fg_color=BG_CARD, corner_radius=8)
        self._price_lbl = ctk.CTkLabel(self, text="—",
            font=ctk.CTkFont(family=FONT_MONO, size=28, weight="bold"),
            text_color=TEXT_1)
        self._price_lbl.pack(pady=(14, 2))
        self._sub_lbl = ctk.CTkLabel(self, text="Warming up...",
            font=ctk.CTkFont(family=FONT_MONO, size=11), text_color=TEXT_3)
        self._sub_lbl.pack(pady=(0, 10))

    def update_data(self, prices, line=None):
        if not prices:
            self._price_lbl.configure(text="—", text_color=TEXT_1)
            self._sub_lbl.configure(text="Warming up...")
            return
        current = prices[-1]
        mn, mx  = min(prices), max(prices)
        if line:
            diff  = current - line
            arrow = "above" if diff >= 0 else "below"
            color = GREEN if diff >= 0 else RED
            sub   = f"{arrow} ${abs(diff):,.2f} from line  |  range ${mn:,.0f} - ${mx:,.0f}"
        else:
            color = BLUE
            sub   = f"range ${mn:,.0f} - ${mx:,.0f}  ({len(prices)} ticks)"
        self._price_lbl.configure(text=fmt_price(current), text_color=color)
        self._sub_lbl.configure(text=sub)


class PriceGauge(ctk.CTkFrame):
    """
    Visual gauge showing where current price sits vs the Kalshi line.
    Center = line. Bar extends green (above) or red (below).
    Shows distance numerically too.
    """
    def __init__(self, parent, **kw):
        super().__init__(parent, fg_color=BG_CARD2, corner_radius=8)
        self._build()

    def _build(self):
        # Label row
        top = ctk.CTkFrame(self, fg_color="transparent")
        top.pack(fill="x", padx=12, pady=(10, 4))
        self._above_lbl = ctk.CTkLabel(top, text="",
            font=ctk.CTkFont(family=FONT_MONO, size=10), text_color=GREEN)
        self._above_lbl.pack(side="left")
        self._title = ctk.CTkLabel(top, text="PRICE vs LINE",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_3)
        self._title.pack(side="left", expand=True)
        self._below_lbl = ctk.CTkLabel(top, text="",
            font=ctk.CTkFont(family=FONT_MONO, size=10), text_color=RED)
        self._below_lbl.pack(side="right")

        # Gauge track
        track = ctk.CTkFrame(self, fg_color=BORDER, corner_radius=4, height=18)
        track.pack(fill="x", padx=12, pady=(0, 4))
        track.pack_propagate(False)

        self._track = track
        self._bar   = ctk.CTkFrame(track, fg_color=GREEN, corner_radius=3, height=18)
        self._bar.place(relx=0.5, rely=0, relwidth=0, relheight=1.0)

        # Center line marker
        ctk.CTkFrame(track, fg_color=TEXT_2, width=2, corner_radius=0).place(
            relx=0.5, rely=0, relwidth=0.002, relheight=1.0)

        # Distance text
        self._dist_lbl = ctk.CTkLabel(self, text="—",
            font=ctk.CTkFont(family=FONT_MONO, size=11), text_color=TEXT_2)
        self._dist_lbl.pack(pady=(0, 8))

    def update(self, price, line):
        if price is None or line is None:
            self._bar.place(relx=0.5, rely=0, relwidth=0, relheight=1.0)
            self._dist_lbl.configure(text="—", text_color=TEXT_2)
            self._above_lbl.configure(text="")
            self._below_lbl.configure(text="")
            return

        diff    = price - line
        # Max display range = $200 either side
        max_d   = 200.0
        ratio   = min(abs(diff) / max_d, 1.0) * 0.48   # max 48% fill each side

        if diff >= 0:
            self._bar.configure(fg_color=GREEN)
            self._bar.place(relx=0.5, rely=0, relwidth=ratio, relheight=1.0)
            self._above_lbl.configure(text=f"+${diff:,.0f}")
            self._below_lbl.configure(text="")
            self._dist_lbl.configure(
                text=f"${diff:,.2f} above line", text_color=GREEN)
        else:
            self._bar.configure(fg_color=RED)
            self._bar.place(relx=0.5 - ratio, rely=0, relwidth=ratio, relheight=1.0)
            self._below_lbl.configure(text=f"-${abs(diff):,.0f}")
            self._above_lbl.configure(text="")
            self._dist_lbl.configure(
                text=f"${abs(diff):,.2f} below line", text_color=RED)


class ScoreBar(ctk.CTkFrame):
    """Horizontal bull/bear score bar built from CTkFrames — no raw Canvas."""

    def __init__(self, parent, width=220, height=14, **kw):
        super().__init__(parent, width=width, height=height,
                         fg_color=BG_CARD2, corner_radius=3)
        self._bw = width
        self.pack_propagate(False)
        # Inner container
        self._inner = ctk.CTkFrame(self, fg_color="transparent", corner_radius=0)
        self._inner.place(x=0, y=0, relwidth=1.0, relheight=1.0)
        self._bull_bar = ctk.CTkFrame(self._inner, fg_color=GREEN_DIM, corner_radius=0)
        self._bear_bar = ctk.CTkFrame(self._inner, fg_color=RED_DIM,   corner_radius=0)
        self._bull_lbl = ctk.CTkLabel(self._inner, text="",
            font=ctk.CTkFont(family=FONT_MONO, size=9), text_color=TEXT_1)
        self._bear_lbl = ctk.CTkLabel(self._inner, text="",
            font=ctk.CTkFont(family=FONT_MONO, size=9), text_color=TEXT_1)

    def update_score(self, bull, bear):
        total = bull + bear
        if total == 0:
            self._bull_bar.place_forget()
            self._bear_bar.place_forget()
            self._bull_lbl.place_forget()
            self._bear_lbl.place_forget()
            return
        ratio = bull / total
        self._bull_bar.place(relx=0, rely=0, relwidth=ratio,      relheight=1.0)
        self._bear_bar.place(relx=ratio, rely=0, relwidth=1-ratio, relheight=1.0)
        self._bull_lbl.configure(text=f"B{bull}")
        self._bear_lbl.configure(text=f"S{bear}")
        self._bull_lbl.place(relx=0.02, rely=0, relwidth=0.45, relheight=1.0)
        self._bear_lbl.place(relx=0.53, rely=0, relwidth=0.45, relheight=1.0)


class KalshiApp(ctk.CTk):

    def __init__(self):
        super().__init__()
        ctk.set_appearance_mode("light")
        ctk.set_default_color_theme("blue")  # light
        self.title("JahCoin · BTC 15M")
        self.geometry("1360x860")
        self.minsize(960, 700)
        self.resizable(True, True)
        self.configure(fg_color=BG)
        self._build()
        # Start maximized on first launch
        self.after(100, lambda: self.state("zoomed") if sys.platform=="win32"
                   else self.after(100, self._try_fullscreen))
        self.after(1500, self._tick)

    def _try_fullscreen(self):
        try: self.attributes("-zoomed", True)
        except: pass

    # ------------------------------------------------------------------
    # BUILD  — v5 Clean Operator
    # ------------------------------------------------------------------

    def _build(self):
        ctk.CTkFrame(self, fg_color=GOLD_BRIGHT, height=3, corner_radius=0).pack(fill="x")
        self._build_topbar()
        ctk.CTkFrame(self, fg_color=BORDER, height=1, corner_radius=0).pack(fill="x")
        body = ctk.CTkFrame(self, fg_color=BG)
        body.pack(fill="both", expand=True, padx=0, pady=0)
        body.columnconfigure(0, weight=34, uniform="col")
        body.columnconfigure(1, weight=38, uniform="col")
        body.columnconfigure(2, weight=28, uniform="col")
        body.rowconfigure(0, weight=1)
        self._build_decision(body)
        self._build_market(body)
        self._build_context(body)
        ctk.CTkFrame(self, fg_color=BORDER, height=1, corner_radius=0).pack(fill="x")
        self._build_status_bar()

    # ── HELPERS ─────────────────────────────────────────────────────

    def _set_position(self, state):
        global position_state, position_entry_time, position_entry_yes
        with position_lock:
            position_state = state
            if state != "FLAT":
                position_entry_time = now_utc()
                with display_lock:
                    position_entry_yes = display_state.get("yes_ask")
            else:
                position_entry_time = None
                position_entry_yes  = None
        self._update_pos_buttons(state)

    def _update_pos_buttons(self, state):
        for btn, key, col in [
            (self.btn_yes,  "LONG_YES", GREEN),
            (self.btn_no,   "LONG_NO",  RED),
            (self.btn_flat, "FLAT",     AMBER),
        ]:
            if state == key:
                btn.configure(fg_color=col, text_color="white")
            else:
                btn.configure(fg_color=BG_CARD2, text_color=TEXT_2)

    def _update_position_ui(self, state):
        self._update_pos_buttons(state)

    def _card(self, parent, pad=14, **grid_kw):
        """White card with border radius. Returns the inner padding frame."""
        outer = ctk.CTkFrame(parent, fg_color=BG_CARD, corner_radius=10,
                             border_width=1, border_color=BORDER)
        outer.pack(**{k: v for k, v in grid_kw.items() if k != "inner_pad"})
        inner = ctk.CTkFrame(outer, fg_color="transparent")
        inner.pack(fill="both", expand=True, padx=pad, pady=pad)
        return inner

    def _lbl(self, parent, text="", size=13, weight="normal",
             color=None, mono=False, anchor="w", wrap=0):
        color = color or TEXT_1
        fam   = FONT_NUM if mono else FONT_UI
        font  = ctk.CTkFont(family=fam, size=size, weight=weight)
        kw    = {"wraplength": wrap} if wrap else {}
        return ctk.CTkLabel(parent, text=text, font=font, text_color=color,
                            anchor=anchor, **kw)

    def _row(self, parent, pad_y=0):
        f = ctk.CTkFrame(parent, fg_color="transparent")
        f.pack(fill="x", pady=pad_y)
        return f

    def _sep(self, parent, color=None):
        ctk.CTkFrame(parent, fg_color=color or BORDER, height=1,
                     corner_radius=0).pack(fill="x", pady=8)

    # ══════════════════════════════════════════════════════════════════
    # TOP STATUS BAR  — thin, clean
    # ══════════════════════════════════════════════════════════════════
    def _build_topbar(self):
        bar = ctk.CTkFrame(self, fg_color=BG_CARD, corner_radius=0, height=40)
        bar.pack(fill="x"); bar.pack_propagate(False)
        row = ctk.CTkFrame(bar, fg_color="transparent")
        row.place(relx=0, rely=0, relwidth=1, relheight=1)

        # ── Left: brand + ticker + line ──
        lf = ctk.CTkFrame(row, fg_color="transparent"); lf.pack(side="left", padx=14, fill="y")
        ctk.CTkLabel(lf, text="JAHCOIN",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=GOLD).pack(side="left", pady=13)
        ctk.CTkFrame(lf, fg_color=BORDER, width=1, corner_radius=0).pack(
            side="left", fill="y", padx=10, pady=10)
        self.tb_ticker = ctk.CTkLabel(lf, text="—",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_2)
        self.tb_ticker.pack(side="left")
        ctk.CTkFrame(lf, fg_color=BORDER, width=1, corner_radius=0).pack(
            side="left", fill="y", padx=10, pady=10)
        self.tb_line = ctk.CTkLabel(lf, text="LINE  —",
            font=ctk.CTkFont(family=FONT_NUM, size=12, weight="bold"), text_color=TEXT_1)
        self.tb_line.pack(side="left")

        # ── Right: time · phase · position · odds ──
        rf = ctk.CTkFrame(row, fg_color="transparent"); rf.pack(side="right", padx=14, fill="y")

        def rsep():
            ctk.CTkFrame(rf, fg_color=BORDER, width=1, corner_radius=0).pack(
                side="right", fill="y", padx=8, pady=10)

        # Tick counter (far right, tiny)
        self.tb_tick = ctk.CTkLabel(rf, text="",
            font=ctk.CTkFont(family=FONT_UI, size=8), text_color=TEXT_3)
        self.tb_tick.pack(side="right")
        rsep()

        # Phase badge
        self.tb_phase = ctk.CTkLabel(rf, text="—",
            font=ctk.CTkFont(family=FONT_UI, size=8, weight="bold"),
            text_color="white", fg_color=BLUE, corner_radius=4, width=58, height=20)
        self.tb_phase.pack(side="right", pady=10)
        rsep()

        # Time
        self.tb_time = ctk.CTkLabel(rf, text="??:??",
            font=ctk.CTkFont(family=FONT_NUM, size=20, weight="bold"), text_color=TEXT_1)
        self.tb_time.pack(side="right")
        rsep()

        # YES / NO odds — build right to left: NO first (rightmost after rsep)
        nof = ctk.CTkFrame(rf, fg_color="transparent"); nof.pack(side="right")
        ctk.CTkLabel(nof, text="NO", font=ctk.CTkFont(family=FONT_UI,size=7),
                     text_color=TEXT_3).pack(anchor="w")
        self.tb_no = ctk.CTkLabel(nof, text="—¢",
            font=ctk.CTkFont(family=FONT_NUM, size=13, weight="bold"), text_color=RED)
        self.tb_no.pack()

        yf = ctk.CTkFrame(rf, fg_color="transparent"); yf.pack(side="right", padx=(0,6))
        ctk.CTkLabel(yf, text="YES", font=ctk.CTkFont(family=FONT_UI,size=7),
                     text_color=TEXT_3).pack(anchor="w")
        self.tb_yes = ctk.CTkLabel(yf, text="—¢",
            font=ctk.CTkFont(family=FONT_NUM, size=13, weight="bold"), text_color=GREEN)
        self.tb_yes.pack()
        rsep()

        # Position indicator (text only, compact)
        self.tb_pos = ctk.CTkLabel(rf, text="FLAT",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"), text_color=TEXT_3)
        self.tb_pos.pack(side="right")
        rsep()

        # P&L
        self.tb_pnl = ctk.CTkLabel(rf, text="—",
            font=ctk.CTkFont(family=FONT_NUM, size=11), text_color=TEXT_2)
        self.tb_pnl.pack(side="right")
        rsep()

        # compat aliases
        self.h_ticker=self.tb_ticker; self.h_line=self.tb_line
        self.h_time=self.tb_time;     self.h_phase=self.tb_phase
        self.h_pnl=self.tb_pnl;       self.h_wl=ctk.CTkLabel(bar,text="",width=0)
        self.h_yes=self.tb_yes;        self.h_no=self.tb_no
        self.h_rollover=ctk.CTkLabel(bar,text="",width=0)

    # ══════════════════════════════════════════════════════════════════
    # LEFT PANEL — DECISION  (one glance)
    # ══════════════════════════════════════════════════════════════════
    def _build_decision(self, parent):
        col = ctk.CTkFrame(parent, fg_color=BG, corner_radius=0)
        col.grid(row=0, column=0, sticky="nsew")
        ctk.CTkFrame(col, fg_color=BORDER, width=1, corner_radius=0).pack(side="right", fill="y")

        scroll = ctk.CTkFrame(col, fg_color="transparent")
        scroll.pack(fill="both", expand=True, padx=14, pady=16)

        # ══ CARD 1 — THE DECISION ═══════════════════════════════════
        dec = ctk.CTkFrame(scroll, fg_color=BG_CARD, corner_radius=12,
                           border_width=2, border_color=BORDER)
        dec.pack(fill="x", pady=(0, 10))
        self.dec_card = dec
        di = ctk.CTkFrame(dec, fg_color="transparent")
        di.pack(fill="both", expand=True, padx=18, pady=16)

        # Regime badge — tiny, top left
        self.regime_badge = ctk.CTkLabel(di, text="Measuring…",
            font=ctk.CTkFont(family=FONT_UI, size=8), text_color=TEXT_2,
            fg_color=BG_CARD2, corner_radius=4, width=90, height=18)
        self.regime_badge.pack(anchor="w", pady=(0, 10))

        # Action — the biggest text on the screen
        self.dec_action = ctk.CTkLabel(di, text="WAIT",
            font=ctk.CTkFont(family=FONT_UI, size=42, weight="bold"),
            text_color=AMBER, anchor="w")
        self.dec_action.pack(anchor="w")

        # Confidence % + qualitative word on same line
        cr = ctk.CTkFrame(di, fg_color="transparent"); cr.pack(fill="x", pady=(4, 0))
        self.dec_conf_pct = ctk.CTkLabel(cr, text="—%",
            font=ctk.CTkFont(family=FONT_NUM, size=22, weight="bold"), text_color=TEXT_2)
        self.dec_conf_pct.pack(side="left")
        self.dec_conf_qual = ctk.CTkLabel(cr, text="",
            font=ctk.CTkFont(family=FONT_UI, size=13), text_color=TEXT_3)
        self.dec_conf_qual.pack(side="left", padx=(10, 0))

        # One-line summary (condition badge)
        self.dec_summary = ctk.CTkLabel(di, text="",
            font=ctk.CTkFont(family=FONT_UI, size=11), text_color=TEXT_2, anchor="w")
        self.dec_summary.pack(anchor="w", pady=(4, 0))

        # Thesis/alarm — only shows when relevant
        self.dec_alarm = ctk.CTkLabel(di, text="",
            font=ctk.CTkFont(family=FONT_UI, size=11, weight="bold"),
            text_color=RED, anchor="w")
        self.dec_alarm.pack(anchor="w")

        # ══ CARD 2 — WHY THIS CALL ═══════════════════════════════════
        why = ctk.CTkFrame(scroll, fg_color=BG_CARD, corner_radius=10,
                           border_width=1, border_color=BORDER)
        why.pack(fill="x", pady=(0, 8))
        wi = ctk.CTkFrame(why, fg_color="transparent")
        wi.pack(fill="both", padx=16, pady=14)

        ctk.CTkLabel(wi, text="Why this call",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 8))

        self.why_bullets = []
        for _ in range(3):
            lbl = ctk.CTkLabel(wi, text="",
                font=ctk.CTkFont(family=FONT_UI, size=12), text_color=TEXT_1,
                anchor="w", wraplength=260)
            lbl.pack(anchor="w", pady=2)
            self.why_bullets.append(lbl)

        # Thesis state (only when active)
        self.why_thesis = ctk.CTkLabel(wi, text="",
            font=ctk.CTkFont(family=FONT_UI, size=10),
            text_color=TEXT_3, anchor="w")
        self.why_thesis.pack(anchor="w", pady=(6, 0))

        # ══ CARD 3 — INVALIDATION ═════════════════════════════════════
        inv_f = ctk.CTkFrame(scroll, fg_color=BG_CARD, corner_radius=10,
                             border_width=1, border_color=BORDER)
        inv_f.pack(fill="x", pady=(0, 8))
        ii = ctk.CTkFrame(inv_f, fg_color="transparent")
        ii.pack(fill="both", padx=16, pady=12)
        ctk.CTkLabel(ii, text="Invalidation",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 6))
        self.inv_lbl = ctk.CTkLabel(ii, text="—",
            font=ctk.CTkFont(family=FONT_UI, size=11), text_color=TEXT_2,
            anchor="w", wraplength=260)
        self.inv_lbl.pack(anchor="w")

        # ══ POSITION BUTTONS ══════════════════════════════════════════
        pos_f = ctk.CTkFrame(scroll, fg_color=BG_CARD, corner_radius=10,
                             border_width=1, border_color=BORDER)
        pos_f.pack(fill="x", pady=(0, 8))
        pi = ctk.CTkFrame(pos_f, fg_color="transparent")
        pi.pack(fill="both", padx=16, pady=10)
        ctk.CTkLabel(pi, text="Position",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 8))
        br = ctk.CTkFrame(pi, fg_color="transparent"); br.pack(anchor="w")
        self.btn_yes = ctk.CTkButton(br, text="Long YES", width=90, height=30,
            corner_radius=6, fg_color=BG_CARD2, text_color=TEXT_2,
            font=ctk.CTkFont(family=FONT_UI, size=11),
            hover_color=GREEN_DIM, command=lambda: self._set_position("LONG_YES"))
        self.btn_yes.pack(side="left", padx=(0, 5))
        self.btn_no = ctk.CTkButton(br, text="Long NO", width=90, height=30,
            corner_radius=6, fg_color=BG_CARD2, text_color=TEXT_2,
            font=ctk.CTkFont(family=FONT_UI, size=11),
            hover_color=RED_DIM, command=lambda: self._set_position("LONG_NO"))
        self.btn_no.pack(side="left", padx=(0, 5))
        self.btn_flat = ctk.CTkButton(br, text="Exit / Flat", width=90, height=30,
            corner_radius=6, fg_color=BG_CARD2, text_color=TEXT_2,
            font=ctk.CTkFont(family=FONT_UI, size=11),
            hover_color=AMBER_BADGE, command=lambda: self._set_position("FLAT"))
        self.btn_flat.pack(side="left")

        sr = ctk.CTkFrame(pi, fg_color="transparent"); sr.pack(anchor="w", pady=(6, 0))
        self.pos_status = ctk.CTkLabel(sr, text="Flat",
            font=ctk.CTkFont(family=FONT_UI, size=11, weight="bold"), text_color=TEXT_3)
        self.pos_status.pack(side="left")
        self.pos_since = ctk.CTkLabel(sr, text="",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_3)
        self.pos_since.pack(side="left", padx=(8, 0))

        # Next contract preview (compact, bottom of left col)
        nc_f = ctk.CTkFrame(scroll, fg_color=BG_CARD2, corner_radius=8)
        nc_f.pack(fill="x", pady=(0, 0))
        ni = ctk.CTkFrame(nc_f, fg_color="transparent")
        ni.pack(fill="both", padx=14, pady=8)
        nr = ctk.CTkFrame(ni, fg_color="transparent"); nr.pack(anchor="w")
        ctk.CTkLabel(nr, text="Next contract:",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_3).pack(side="left")
        self.rv_dir = ctk.CTkLabel(nr, text="  —",
            font=ctk.CTkFont(family=FONT_UI, size=11, weight="bold"), text_color=TEXT_3)
        self.rv_dir.pack(side="left")
        self.rv_conf = ctk.CTkLabel(nr, text="",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_3)
        self.rv_conf.pack(side="left")

        # invisible compat aliases
        for attr in ("op_action","op_alarm","op_why","op_trust","op_locked","op_inv",
                     "odds_vel_lbl","sr_base","sr_low","sr_high","sr_prob",
                     "rv_reason","rv_count","ec_reason","ec_contracts",
                     "intel_bar_lbl","intel_lbl_compat","dec_condition","dec_thesis",
                     "sig_phase_lbl","an_labels","sig_rows"):
            if not hasattr(self, attr):
                setattr(self, attr, ctk.CTkLabel(col, text="", width=0))
        self.an_labels = {}
        for k in ("m15","m60","m3m","vol","avg_15m"):
            self.an_labels[k] = ctk.CTkLabel(col, text="", width=0)
        self.sig_rows = []
        self.thesis_badge = self.why_thesis
        self.op_action = self.dec_action
        self.op_alarm = self.dec_alarm

    # ══════════════════════════════════════════════════════════════════
    # CENTER PANEL — MARKET
    # ══════════════════════════════════════════════════════════════════
    def _build_market(self, parent):
        col = ctk.CTkFrame(parent, fg_color=BG, corner_radius=0)
        col.grid(row=0, column=1, sticky="nsew")
        ctk.CTkFrame(col, fg_color=BORDER, width=1, corner_radius=0).pack(side="left", fill="y")

        pad = ctk.CTkFrame(col, fg_color="transparent")
        pad.pack(fill="both", expand=True, padx=16, pady=16)

        # ══ BTC PRICE CARD ════════════════════════════════════════════
        pc = ctk.CTkFrame(pad, fg_color=BG_CARD, corner_radius=10,
                          border_width=1, border_color=BORDER)
        pc.pack(fill="x", pady=(0, 10))
        pi = ctk.CTkFrame(pc, fg_color="transparent")
        pi.pack(fill="both", padx=18, pady=16)

        self.r_price = ctk.CTkLabel(pi, text="—",
            font=ctk.CTkFont(family=FONT_NUM, size=46, weight="bold"),
            text_color=TEXT_1, anchor="w")
        self.r_price.pack(anchor="w")

        lr = ctk.CTkFrame(pi, fg_color="transparent"); lr.pack(fill="x", pady=(4, 0))
        lf2 = ctk.CTkFrame(lr, fg_color="transparent"); lf2.pack(side="left")
        ctk.CTkLabel(lf2, text="Line",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_3).pack(anchor="w")
        self.line_price_lbl = ctk.CTkLabel(lf2, text="—",
            font=ctk.CTkFont(family=FONT_NUM, size=14, weight="bold"), text_color=TEXT_2)
        self.line_price_lbl.pack(anchor="w")

        self.dist_lbl = ctk.CTkLabel(lr, text="",
            font=ctk.CTkFont(family=FONT_NUM, size=24, weight="bold"), text_color=TEXT_1)
        self.dist_lbl.pack(side="right")

        # ══ DISTANCE BAR ══════════════════════════════════════════════
        bar_c = ctk.CTkFrame(pad, fg_color=BG_CARD, corner_radius=10,
                             border_width=1, border_color=BORDER)
        bar_c.pack(fill="x", pady=(0, 10))
        bi = ctk.CTkFrame(bar_c, fg_color="transparent")
        bi.pack(fill="both", padx=16, pady=12)

        ctk.CTkLabel(bi, text="Distance from line",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_3).pack(anchor="w", pady=(0,6))
        bar_bg = ctk.CTkFrame(bi, fg_color=BG_CARD2, corner_radius=4, height=22)
        bar_bg.pack(fill="x"); bar_bg.pack_propagate(False)
        self._bar_container = bar_bg
        self._bar_fill = ctk.CTkFrame(bar_bg, fg_color=RED, corner_radius=0, height=22)
        self.bar_label = ctk.CTkLabel(bar_bg, text="",
            font=ctk.CTkFont(family=FONT_NUM, size=8, weight="bold"), text_color="white")
        self.bar_label.place(relx=0.5, rely=0.5, anchor="center")
        self.dist_text_lbl = ctk.CTkLabel(bi, text="",
            font=ctk.CTkFont(family=FONT_UI, size=10), text_color=TEXT_2)
        self.dist_text_lbl.pack(anchor="w", pady=(5, 0))

        # ══ SETTLEMENT CARD ═══════════════════════════════════════════
        sc = ctk.CTkFrame(pad, fg_color=BG_CARD, corner_radius=10,
                          border_width=1, border_color=BORDER)
        sc.pack(fill="x", pady=(0, 10))
        si = ctk.CTkFrame(sc, fg_color="transparent")
        si.pack(fill="both", padx=16, pady=12)
        ctk.CTkLabel(si, text="Projected settlement",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 6))
        sr2 = ctk.CTkFrame(si, fg_color="transparent"); sr2.pack(fill="x")
        self.settle_lbl = ctk.CTkLabel(sr2, text="—",
            font=ctk.CTkFont(family=FONT_NUM, size=22, weight="bold"), text_color=GOLD)
        self.settle_lbl.pack(side="left")
        self.settle_range_lbl = ctk.CTkLabel(sr2, text="",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_3)
        self.settle_range_lbl.pack(side="left", padx=(10, 0), anchor="s")
        self.prob_lbl = ctk.CTkLabel(si, text="",
            font=ctk.CTkFont(family=FONT_UI, size=11, weight="bold"), text_color=TEXT_2)
        self.prob_lbl.pack(anchor="w", pady=(4, 0))

        # ══ MOMENTUM CARD ═════════════════════════════════════════════
        mc = ctk.CTkFrame(pad, fg_color=BG_CARD, corner_radius=10,
                          border_width=1, border_color=BORDER)
        mc.pack(fill="x")
        mi = ctk.CTkFrame(mc, fg_color="transparent")
        mi.pack(fill="both", padx=16, pady=12)
        ctk.CTkLabel(mi, text="Momentum",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 8))

        # One readable row: "15s: flat   60s: slight up   3m: up   Vol: low"
        mom_row = ctk.CTkFrame(mi, fg_color=BG_CARD2, corner_radius=6)
        mom_row.pack(fill="x")
        self.mom_cells = {}
        for key, label in [("m15","15s"), ("m60","60s"), ("m3m","3m"), ("vol","Vol")]:
            cell = ctk.CTkFrame(mom_row, fg_color="transparent")
            cell.pack(side="left", fill="x", expand=True, padx=10, pady=8)
            ctk.CTkLabel(cell, text=label,
                font=ctk.CTkFont(family=FONT_UI, size=8), text_color=TEXT_3).pack(anchor="w")
            val = ctk.CTkLabel(cell, text="—",
                font=ctk.CTkFont(family=FONT_NUM, size=12, weight="bold"), text_color=TEXT_2)
            val.pack(anchor="w")
            self.mom_cells[key] = val

        # Structure line beneath
        str_r = ctk.CTkFrame(mi, fg_color="transparent"); str_r.pack(anchor="w", pady=(8, 0))
        ctk.CTkLabel(str_r, text="Structure:",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_3, width=56).pack(side="left")
        self.struct_lbl = ctk.CTkLabel(str_r, text="—",
            font=ctk.CTkFont(family=FONT_UI, size=11), text_color=TEXT_2)
        self.struct_lbl.pack(side="left")

        # invisible compat
        self.spark_range = ctk.CTkLabel(mi, text="", width=0)
        self.slope_lbl   = ctk.CTkLabel(mi, text="", width=0)
        for attr in ("c_synth","c_b60","c_proj","c_sd","c_ad","c_pd"):
            setattr(self, attr, ctk.CTkLabel(mi, text="", width=0))
        self.gauge = type('G', (), {'update': lambda s,a,b: None, 'pack': lambda **k: None})()
        # wire an_labels to mom_cells for tick compat
        for k, v in self.mom_cells.items():
            self.an_labels[k] = v

    # ══════════════════════════════════════════════════════════════════
    # RIGHT PANEL — CONTEXT
    # ══════════════════════════════════════════════════════════════════
    def _build_context(self, parent):
        col = ctk.CTkFrame(parent, fg_color=BG, corner_radius=0)
        col.grid(row=0, column=2, sticky="nsew")
        ctk.CTkFrame(col, fg_color=BORDER, width=1, corner_radius=0).pack(side="left", fill="y")

        pad = ctk.CTkFrame(col, fg_color="transparent")
        pad.pack(fill="both", expand=True, padx=12, pady=16)

        # ══ ODDS CARD ═════════════════════════════════════════════════
        oc = ctk.CTkFrame(pad, fg_color=BG_CARD, corner_radius=10,
                          border_width=1, border_color=BORDER)
        oc.pack(fill="x", pady=(0, 8))
        oi = ctk.CTkFrame(oc, fg_color="transparent")
        oi.pack(fill="both", padx=12, pady=12)
        ctk.CTkLabel(oi, text="Kalshi odds",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 8))

        odds_row = ctk.CTkFrame(oi, fg_color="transparent"); odds_row.pack(fill="x", pady=(0, 6))
        for side, col_fg, col_text, col_border, attr in [
            ("YES", GREEN_BADGE, GREEN, "#A7F3D0", "odds_yes"),
            ("NO",  RED_BADGE,   RED,   "#FECACA", "odds_no"),
        ]:
            cf = ctk.CTkFrame(odds_row, fg_color=col_fg, corner_radius=8,
                              border_width=1, border_color=col_border)
            cf.pack(side="left", fill="x", expand=True,
                    padx=(0, 4) if side=="YES" else (4, 0))
            ctk.CTkLabel(cf, text=side,
                font=ctk.CTkFont(family=FONT_UI, size=8, weight="bold"),
                text_color=col_text).pack(anchor="w", padx=8, pady=(6, 0))
            big = ctk.CTkLabel(cf, text="—¢",
                font=ctk.CTkFont(family=FONT_NUM, size=26, weight="bold"),
                text_color=col_text)
            big.pack(anchor="w", padx=8)
            vel = ctk.CTkLabel(cf, text="",
                font=ctk.CTkFont(family=FONT_UI, size=8), text_color=col_text)
            vel.pack(anchor="w", padx=8, pady=(0, 6))
            setattr(self, attr+"_val", big)
            setattr(self, attr+"_vel", vel)

        self.odds_dir_lbl = ctk.CTkLabel(oi, text="Odds trend: neutral",
            font=ctk.CTkFont(family=FONT_UI, size=10), text_color=TEXT_3)
        self.odds_dir_lbl.pack(anchor="w")

        # ══ THIS CONTRACT + NEXT ══════════════════════════════════════
        ec_c = ctk.CTkFrame(pad, fg_color=BG_CARD, corner_radius=10,
                            border_width=1, border_color=BORDER)
        ec_c.pack(fill="x", pady=(0, 8))
        eci = ctk.CTkFrame(ec_c, fg_color="transparent")
        eci.pack(fill="both", padx=12, pady=10)
        ctk.CTkLabel(eci, text="This contract",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 6))
        er = ctk.CTkFrame(eci, fg_color="transparent"); er.pack(anchor="w")
        self.ec_dir = ctk.CTkLabel(er, text="—",
            font=ctk.CTkFont(family=FONT_UI, size=18, weight="bold"), text_color=TEXT_3)
        self.ec_dir.pack(side="left")
        self.ec_conf = ctk.CTkLabel(er, text="",
            font=ctk.CTkFont(family=FONT_UI, size=10), text_color=TEXT_2)
        self.ec_conf.pack(side="left", padx=(8, 0))

        # ══ LAST SIGNALS ══════════════════════════════════════════════
        hc = ctk.CTkFrame(pad, fg_color=BG_CARD, corner_radius=10,
                          border_width=1, border_color=BORDER)
        hc.pack(fill="x", pady=(0, 8))
        hci = ctk.CTkFrame(hc, fg_color="transparent")
        hci.pack(fill="both", padx=12, pady=10)
        ctk.CTkLabel(hci, text="Recent signals",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 6))
        self.hist_rows = []
        for _ in range(5):
            row = ctk.CTkFrame(hci, fg_color="transparent", height=19)
            row.pack(fill="x", pady=1); row.pack_propagate(False)
            tl = ctk.CTkLabel(row, text="",
                font=ctk.CTkFont(family=FONT_NUM, size=8), text_color=TEXT_3, width=44)
            tl.pack(side="left")
            pl = ctk.CTkLabel(row, text="",
                font=ctk.CTkFont(family=FONT_UI, size=7), text_color=TEXT_3, width=34)
            pl.pack(side="left")
            sl = ctk.CTkLabel(row, text="",
                font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
                text_color=TEXT_3, anchor="e")
            sl.pack(side="right")
            self.hist_rows.append((tl, pl, sl))

        # ══ INTEL (1–2 lines) ══════════════════════════════════════════
        ic = ctk.CTkFrame(pad, fg_color=BG_CARD, corner_radius=10,
                          border_width=1, border_color=BORDER)
        ic.pack(fill="x")
        ici = ctk.CTkFrame(ic, fg_color="transparent")
        ici.pack(fill="both", padx=12, pady=10)
        ctk.CTkLabel(ici, text="Intel",
            font=ctk.CTkFont(family=FONT_UI, size=10, weight="bold"),
            text_color=TEXT_LABEL).pack(anchor="w", pady=(0, 4))
        self.intel_lbl = ctk.CTkLabel(ici, text="Building…",
            font=ctk.CTkFont(family=FONT_UI, size=10), text_color=TEXT_2,
            anchor="w", wraplength=230)
        self.intel_lbl.pack(anchor="w")

    # ══════════════════════════════════════════════════════════════════
    # BOTTOM STATUS BAR  — single line
    # ══════════════════════════════════════════════════════════════════
    def _build_status_bar(self):
        bar = ctk.CTkFrame(self, fg_color=BG_PANEL, corner_radius=0, height=26)
        bar.pack(fill="x"); bar.pack_propagate(False)
        row = ctk.CTkFrame(bar, fg_color="transparent")
        row.pack(fill="both", expand=True, padx=12)

        self.status_lbl = ctk.CTkLabel(row, text="Initializing…",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_2, anchor="w")
        self.status_lbl.pack(side="left", fill="both", expand=True)

        # Right side: brain learning + ghost dot
        gf = ctk.CTkFrame(row, fg_color="transparent"); gf.pack(side="right")
        self.ghost_dot = ctk.CTkLabel(gf, text="●",
            font=ctk.CTkFont(family=FONT_UI, size=8), text_color=RED)
        self.ghost_dot.pack(side="right")
        ctk.CTkLabel(gf, text=" GHOST ",
            font=ctk.CTkFont(family=FONT_UI, size=8), text_color=TEXT_3).pack(side="right")
        ctk.CTkFrame(gf, fg_color=BORDER_BRIGHT, width=1, corner_radius=0).pack(
            side="right", fill="y", padx=8, pady=6)
        self.learn_lbl = ctk.CTkLabel(gf, text="Brain —",
            font=ctk.CTkFont(family=FONT_UI, size=8), text_color=TEXT_3)
        self.learn_lbl.pack(side="right")
        ctk.CTkFrame(gf, fg_color=BORDER_BRIGHT, width=1, corner_radius=0).pack(
            side="right", fill="y", padx=8, pady=6)
        self.safety_lbl = ctk.CTkLabel(gf, text="Safe: OK",
            font=ctk.CTkFont(family=FONT_UI, size=8), text_color=GREEN)
        self.safety_lbl.pack(side="right")
        self.safety_reason_lbl = ctk.CTkLabel(gf, text="",
            font=ctk.CTkFont(family=FONT_UI, size=8), text_color=RED)
        self.safety_reason_lbl.pack(side="right", padx=(0, 4))

        # compat aliases
        for attr in ("feed_widgets","s_tick","s_feeds","s_log","ghost_info",
                     "learn_rv","learn_ec","learn_contracts","learn_hint"):
            if not hasattr(self, attr):
                setattr(self, attr, ctk.CTkLabel(bar, text="", width=0)
                        if attr != "feed_widgets" else {})

    # ══════════════════════════════════════════════════════════════════
    # OUTCOME POPUP
    # ══════════════════════════════════════════════════════════════════
    def _show_outcome_popup(self, data):
        popup = ctk.CTkToplevel(self)
        popup.title(""); popup.geometry("380x160")
        popup.resizable(False, False)
        popup.configure(fg_color=BG_CARD)
        popup.attributes("-topmost", True)
        x = self.winfo_x() + self.winfo_width()//2 - 190
        popup.geometry(f"+{x}+{self.winfo_y()+80}")
        outcome = data.get("outcome",""); signal = data.get("signal","—")
        correct = data.get("correct",""); pnl     = data.get("pnl")
        is_win  = correct == "correct";  is_none  = correct == "no_signal"
        accent  = GREEN if is_win else (RED if not is_none else TEXT_3)
        ctk.CTkFrame(popup, fg_color=GOLD_BRIGHT, height=3, corner_radius=0).pack(fill="x")
        inner = ctk.CTkFrame(popup, fg_color="transparent")
        inner.pack(fill="both", expand=True, padx=16, pady=10)
        hr = ctk.CTkFrame(inner, fg_color="transparent"); hr.pack(fill="x")
        ctk.CTkLabel(hr, text="Contract settled",
            font=ctk.CTkFont(family=FONT_UI, size=9, weight="bold"),
            text_color=GOLD).pack(side="left")
        ctk.CTkLabel(hr, text=data.get("time",""),
            font=ctk.CTkFont(family=FONT_UI, size=8), text_color=TEXT_3).pack(side="right")
        ctk.CTkLabel(inner, text=data.get("ticker",""),
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_2).pack(anchor="w", pady=(2, 5))
        rr = ctk.CTkFrame(inner, fg_color="transparent"); rr.pack(fill="x")
        out_c = GREEN if outcome=="yes" else RED
        ctk.CTkLabel(rr, text=f"Settled {'YES' if outcome=='yes' else 'NO'}",
            font=ctk.CTkFont(family=FONT_NUM, size=18, weight="bold"),
            text_color=out_c).pack(side="left")
        res = "✓ Correct" if is_win else ("✗ Wrong" if not is_none else "No signal")
        ctk.CTkLabel(rr, text=res,
            font=ctk.CTkFont(family=FONT_UI, size=12, weight="bold"),
            text_color=accent).pack(side="right")
        brow = ctk.CTkFrame(inner, fg_color="transparent"); brow.pack(fill="x", pady=(5, 0))
        ctk.CTkLabel(brow, text=f"Signal: {signal}",
            font=ctk.CTkFont(family=FONT_UI, size=9), text_color=TEXT_2).pack(side="left")
        if pnl is not None:
            p = f"+${pnl:,.2f}" if pnl >= 0 else f"-${abs(pnl):,.2f}"
            ctk.CTkLabel(brow, text=f"Est. {p}",
                font=ctk.CTkFont(family=FONT_NUM, size=11, weight="bold"),
                text_color=GREEN if pnl>0 else RED).pack(side="right")
        popup.after(7000, popup.destroy)

    # ══════════════════════════════════════════════════════════════════
    # TICK — every 1000ms
    # ══════════════════════════════════════════════════════════════════
    def _tick(self):
        try:
            self._tick_inner()
        except Exception as e:
            import traceback
            print(f"[_tick ERROR] {e}")
            traceback.print_exc()
        finally:
            self.after(1000, self._tick)

    def _tick_inner(self):
        with display_lock:
            s = dict(display_state)

        ph   = s.get("phase", "NO CLOCK")
        line = s.get("line")
        sp   = s.get("synth")
        sd   = s.get("spot_dist")
        ph_c = PHASE_COLOR.get(ph, TEXT_3)
        structure = s.get("momentum_structure", "neutral")

        # ── OUTCOME POPUP ────────────────────────────────────────────
        popup_data = s.get("popup")
        if popup_data:
            key = popup_data.get("ticker","") + popup_data.get("time","")
            if key != getattr(self, "_last_popup", ""):
                self._last_popup = key
                self._show_outcome_popup(popup_data)
                with outcome_popup_lock:
                    if outcome_popup_queue: outcome_popup_queue.pop()

        # ── TOP BAR ──────────────────────────────────────────────────
        self.tb_ticker.configure(text=s.get("ticker","—"))
        self.tb_line.configure(text=f"LINE  {fmt_price(line)}" if line else "LINE  —")
        self.tb_time.configure(text=s.get("time_left","??:??"))
        self.tb_phase.configure(text=ph, fg_color=ph_c)

        ya = s.get("yes_ask"); na = s.get("no_ask")
        self.tb_yes.configure(text=f"{ya}¢" if ya is not None else "—¢")
        self.tb_no.configure( text=f"{na}¢" if na is not None else "—¢")

        pnl = s.get("pnl_session", 0.0)
        w   = s.get("pnl_wins",   0)
        l   = s.get("pnl_losses", 0)
        with position_lock:
            pos = position_state; pet = position_entry_time
        if s.get("pnl_trades", 0) > 0:
            self.tb_pnl.configure(
                text=f"{'+'if pnl>=0 else ''}${pnl:,.2f}  {w}W/{l}L",
                text_color=GREEN if pnl>0 else RED if pnl<0 else TEXT_2)
        pos_label = {"LONG_YES":"Long YES","LONG_NO":"Long NO","FLAT":"Flat"}.get(pos,"Flat")
        pos_color = GREEN if pos=="LONG_YES" else RED if pos=="LONG_NO" else TEXT_3
        self.tb_pos.configure(text=pos_label, text_color=pos_color)

        # ── LEFT: DECISION ───────────────────────────────────────────
        pos_instr = s.get("pos_instruction","WAIT")
        pos_color_v = s.get("pos_color", AMBER)
        pos_alarm = s.get("pos_alarm","NONE")
        best_conf  = s.get("best_action_conf", 0)
        best_inv   = s.get("best_action_inv","")
        condition  = s.get("signal_condition","")

        self.dec_action.configure(text=pos_instr, text_color=pos_color_v)
        try: self.dec_card.configure(border_color=pos_color_v)
        except: pass

        c_lbl, c_col = conf_label(best_conf)
        self.dec_conf_pct.configure(
            text=f"{best_conf}%" if best_conf else "—%", text_color=c_col)
        self.dec_conf_qual.configure(text=c_lbl, text_color=c_col)

        # One-line summary
        regime = s.get("session_regime","unknown")
        regime_txt = {"trending_up":"Regime: Momentum up","trending_down":"Regime: Momentum down",
                      "reverting":"Regime: Mean reverting","mixed":"Regime: Mixed",
                      "unknown":"Regime: Measuring"}.get(regime, f"Regime: {regime}")
        if condition == "INVALIDATING":
            summary_txt = f"{regime_txt}  ·  Setup invalidating"
        elif condition == "WEAKENING":
            summary_txt = f"{regime_txt}  ·  Setup weakening"
        elif condition == "STRONG" and best_conf > 60:
            summary_txt = f"{regime_txt}  ·  Strong directional edge"
        else:
            summary_txt = regime_txt
        regime_col = {"trending_up":GREEN,"trending_down":RED,"reverting":CYAN,
                      "mixed":AMBER,"unknown":TEXT_3}.get(regime, TEXT_2)
        self.dec_summary.configure(text=summary_txt, text_color=regime_col)
        try: self.regime_badge.configure(text=regime_txt.replace("Regime: ",""), text_color=regime_col)
        except: pass

        # Alarm
        if pos_alarm in ("THESIS_BROKEN",) or "EXIT" in pos_instr:
            self.dec_alarm.configure(text="⚡ Exit now", text_color=RED)
        elif pos_alarm in ("COLLAPSE","SURGE"):
            self.dec_alarm.configure(text="⚠ Watch closely", text_color=AMBER)
        else:
            self.dec_alarm.configure(text="")

        # Why bullets — explain the DECISION in plain English
        m15 = s.get("m15"); m60 = s.get("m60"); d15_o = s.get("odds_yes_15s_delta")
        ec_dir_v2 = s.get("early_call","—"); ec_conf_v2 = s.get("early_conf",0)
        cpe_d2 = s.get("cpe") or {}; cpe_edge2 = cpe_d2.get("edge")
        best_sig = s.get("best_action","—")

        bullets = []

        # Bullet 1: primary price evidence
        if sd is not None:
            side_w = "above" if sd > 0 else "below"
            bullets.append(f"Price ${abs(sd):.0f} {side_w} line")

        # Bullet 2: momentum alignment with signal
        if m15 is not None and pos_instr not in ("WAIT","TRADING PAUSED"):
            is_no_signal = "NO" in pos_instr
            is_yes_signal = "YES" in pos_instr
            if is_no_signal and m15 < -3:
                bullets.append(f"Momentum confirming down ({m15:+.1f})")
            elif is_yes_signal and m15 > 3:
                bullets.append(f"Momentum confirming up ({m15:+.1f})")
            elif abs(m15) > 3:
                dir_w = "up" if m15 > 0 else "down"
                bullets.append(f"Momentum {dir_w} ({m15:+.1f})")
            else:
                bullets.append("Momentum flat")

        # Bullet 3: best supporting signal
        if ec_dir_v2 not in ("—",None) and ec_conf_v2 >= 60:
            bullets.append(f"Early call: {ec_dir_v2} {ec_conf_v2}% confidence")
        elif cpe_edge2 is not None and abs(cpe_edge2) >= 0.10:
            dir_e = "YES" if cpe_edge2 > 0 else "NO"
            bullets.append(f"CPE edge: {abs(cpe_edge2):.0%} → {dir_e}")
        elif d15_o is not None and abs(d15_o) > 1:
            odds_dir = "rising" if d15_o > 0 else "falling"
            bullets.append(f"Odds {odds_dir} ({d15_o:+.0f}¢/15s)")
        elif best_sig not in ("—","WAIT","NO TRADE",None):
            bullets.append(f"Signal: {best_sig}")

        for i, bl in enumerate(self.why_bullets):
            bl.configure(text=f"• {bullets[i]}" if i < len(bullets) else "",
                         text_color=TEXT_1 if i < len(bullets) else BG)

        # Thesis
        t_status = s.get("thesis_status","NONE")
        if   t_status == "BROKEN":    self.why_thesis.configure(text="Thesis broken — consider exit",  text_color=RED)
        elif t_status == "WEAKENING": self.why_thesis.configure(text="Thesis weakening",               text_color=AMBER)
        elif t_status == "ACTIVE":    self.why_thesis.configure(text="Thesis intact",                  text_color=GREEN)
        else:                         self.why_thesis.configure(text="",                               text_color=TEXT_3)

        # Invalidation
        if best_inv and best_inv not in ("—",""):
            self.inv_lbl.configure(text=best_inv, text_color=TEXT_2)
        else:
            iv_map = {
                "HOLD YES": "Exit if price crosses below line",
                "HOLD NO":  "Exit if price crosses above line",
                "SCALP YES":"Exit if odds fall back below entry",
                "SCALP NO": "Exit if odds rise back above entry",
            }
            self.inv_lbl.configure(text=iv_map.get(pos_instr,"Stay flat while setup is unclear"),
                                   text_color=TEXT_2)

        # Position buttons + status
        self._update_pos_buttons(pos)
        if pet and pos != "FLAT":
            si_secs = int((now_utc()-pet).total_seconds())
            self.pos_since.configure(text=f"  {si_secs//60}:{si_secs%60:02d}", text_color=TEXT_3)
        else:
            self.pos_since.configure(text="")
        if pos == "LONG_YES":   self.pos_status.configure(text="Long YES",  text_color=GREEN)
        elif pos == "LONG_NO":  self.pos_status.configure(text="Long NO",   text_color=RED)
        else:                   self.pos_status.configure(text="Flat",      text_color=TEXT_3)

        # Next contract
        rv_dir = s.get("rollover_call","—"); rv_c = s.get("rollover_conf",0)
        rv_col = GREEN if rv_dir=="UP" else RED if rv_dir=="DOWN" else TEXT_3
        self.rv_dir.configure(text=f"  {rv_dir}" if rv_dir not in ("—",None) else "  —",
                              text_color=rv_col)
        self.rv_conf.configure(text=f"  {rv_c}% confidence" if rv_dir not in ("—","UNCERTAIN") else "",
                               text_color=rv_col)

        # ── CENTER: MARKET ───────────────────────────────────────────
        if sp:
            pr_col = GREEN if (sd or 0) > 0 else RED
            self.r_price.configure(text=fmt_price(sp), text_color=pr_col)
        if line:
            self.line_price_lbl.configure(text=fmt_price(line))
        if sd is not None:
            dist_col = GREEN if sd > 0 else RED
            side_w   = "above" if sd > 0 else "below"
            self.dist_lbl.configure(text=f"{'+' if sd>0 else '−'}${abs(sd):.0f}",
                                    text_color=dist_col)
            self.dist_text_lbl.configure(
                text=f"${abs(sd):.0f} {side_w} the line", text_color=dist_col)

        # Distance bar
        if line and sp:
            max_r   = 300.0
            clamped = max(-0.98, min(0.98, (sp-line)/max_r))
            if clamped > 0:
                fw = clamped*0.5; fx = 0.5; fc = GREEN
            else:
                fw = abs(clamped)*0.5; fx = 0.5-fw; fc = RED
            self._bar_fill.configure(fg_color=fc)
            self._bar_fill.place(relx=fx, rely=0, relwidth=fw, relheight=1.0)
            self.bar_label.configure(text=f"${abs(sd or 0):.0f}",
                text_color="white" if fw>0.06 else TEXT_3)
        else:
            self._bar_fill.place_forget()
            self.bar_label.configure(text="—", text_color=TEXT_3)

        # Settlement
        pb = s.get("proj_base"); pr = s.get("proj_reversion"); ps_v = s.get("proj_stress")
        lcp = s.get("line_cross_prob")
        if pb:
            self.settle_lbl.configure(text=fmt_price(pb))
            if pr and ps_v:
                lo = min(pb, pr, ps_v); hi = max(pb, pr, ps_v)
                self.settle_range_lbl.configure(text=f"  {fmt_price(lo)} – {fmt_price(hi)}")
            if lcp is not None:
                win_side = "YES" if pb and line and pb > line else "NO"
                pct      = max(lcp, 1-lcp)
                self.prob_lbl.configure(
                    text=f"~{pct:.0%} chance {win_side} wins",
                    text_color=GREEN if pct>0.65 else AMBER if pct>0.45 else RED)
            else:
                self.prob_lbl.configure(text="")
        else:
            self.settle_lbl.configure(text="—")
            self.settle_range_lbl.configure(text="")
            self.prob_lbl.configure(text="")

        # Momentum cells — human-readable values
        def mom_word(key, v):
            if v is None: return "—", TEXT_3
            if key == "vol":
                lbl = f"{v:.0f}"
                return lbl, AMBER if v > 18 else TEXT_2
            mag = abs(v)
            if   mag < 2:   word = "flat"
            elif mag < 8:   word = "slight"
            elif mag < 20:  word = "up" if v>0 else "down"
            else:           word = "strong up" if v>0 else "strong dn"
            if "slight" in word:
                word = f"slight {'up' if v>0 else 'dn'}"
            col = GREEN if v>2 else RED if v<-2 else TEXT_2
            return word, col

        for key in ("m15","m60","m3m","vol"):
            val = s.get(key)
            text, col = mom_word(key, val)
            if key in self.mom_cells:
                self.mom_cells[key].configure(text=text, text_color=col)

        struct_map = {"breakout":GREEN,"compression":AMBER,"reversion":CYAN,
                      "trending":GREEN,"fake_breakout":RED,"neutral":TEXT_3}
        self.struct_lbl.configure(text=structure.replace("_"," ").title(),
            text_color=struct_map.get(structure, TEXT_2))

        # ── RIGHT: CONTEXT ───────────────────────────────────────────
        y_now = s.get("odds_yes_now"); n_now = s.get("odds_no_now")
        d15_o = s.get("odds_yes_15s_delta")
        self.odds_yes_val.configure(text=f"{y_now:.0f}¢" if y_now else "—¢")
        self.odds_no_val.configure( text=f"{n_now:.0f}¢" if n_now else "—¢")
        if d15_o is not None:
            arrow = "↑" if d15_o > 0 else "↓"
            self.odds_yes_vel.configure(
                text=f"{arrow} {abs(d15_o):.0f}¢/15s",
                text_color=GREEN if d15_o>2 else RED if d15_o<-2 else TEXT_3)
            self.odds_no_vel.configure(
                text=f"{'↓' if d15_o>0 else '↑'} {abs(d15_o):.0f}¢/15s",
                text_color=RED if d15_o>2 else GREEN if d15_o<-2 else TEXT_3)
        else:
            self.odds_yes_vel.configure(text="")
            self.odds_no_vel.configure(text="")

        odir = s.get("odds_direction","NEUTRAL"); oconv = s.get("odds_conviction",0)
        if   odir == "YES_RISING":  self.odds_dir_lbl.configure(text=f"Odds trend: rising YES · {oconv}% conviction",  text_color=GREEN)
        elif odir == "YES_FALLING": self.odds_dir_lbl.configure(text=f"Odds trend: falling YES · {oconv}% conviction", text_color=RED)
        else:                       self.odds_dir_lbl.configure(text="Odds trend: neutral", text_color=TEXT_3)

        ec_dir_v = s.get("early_call","—"); ec_conf_v = s.get("early_conf",0)
        oc = s.get("opening_call")
        if oc and ph == "EARLY":
            # Show opening call prominently in EARLY phase — it's the committed call
            oc_dir_txt = oc.get("dir","—"); oc_conf_v = oc.get("conf",0)
            ec_col = GREEN if oc_dir_txt=="UP" else RED if oc_dir_txt=="DOWN" else TEXT_3
            self.ec_dir.configure(text=oc_dir_txt, text_color=ec_col)
            self.ec_conf.configure(
                text=f"  {oc_conf_v}% · Opening call  |  gap {oc.get('gap',0):+.0f}",
                text_color=ec_col)
        else:
            ec_col = GREEN if ec_dir_v=="UP" else RED if ec_dir_v=="DOWN" else TEXT_3
            self.ec_dir.configure(text=ec_dir_v if ec_dir_v not in ("—",None) else "—", text_color=ec_col)
            self.ec_conf.configure(text=f"  {ec_conf_v}% confident" if ec_dir_v not in ("—","UNCERTAIN",None) else "",
                                   text_color=ec_col)

        hist = list(reversed(s.get("signal_history",[])))
        for i, (tl, pl, sl) in enumerate(self.hist_rows):
            if i < len(hist):
                ts_h, sig_h, ph_h = hist[i]
                tl.configure(text=ts_h, text_color=TEXT_3)
                pl.configure(text=ph_h[:4], text_color=PHASE_COLOR.get(ph_h, TEXT_3))
                sl.configure(text=sig_h, text_color=SIGNAL_COLOR.get(sig_h, TEXT_3))
            else:
                tl.configure(text=""); pl.configure(text=""); sl.configure(text="")

        # Intel — 1–2 lines, plain English
        lag    = s.get("reaction_lag_avg"); flow = s.get("odds_smart_money","NONE")
        t_scr  = s.get("timing_score",0); imb = s.get("odds_imbalance")
        cpe_d  = s.get("cpe") or {}; sweep = s.get("liquidity_sweep")
        intel_parts = []
        cpe_edge = cpe_d.get("edge"); cpe_n = cpe_d.get("n_samples",0)
        cpe_pm = cpe_d.get("p_mine"); cpe_pk = cpe_d.get("p_kalshi")
        if cpe_edge is not None and cpe_pm is not None and cpe_n >= 25:
            intel_parts.append(f"CPE: {cpe_pm:.0%} vs {cpe_pk:.0%} Kalshi  edge {abs(cpe_edge):.0%} (n={cpe_n})")
        if flow in ("ACCUMULATING_YES","ACCUMULATING_NO"):
            intel_parts.append(f"Smart money → {flow.split('_')[-1]}")
        if lag and lag > 3: intel_parts.append(f"Lag {lag:.1f}s")
        if t_scr >= 50:     intel_parts.append(f"Timing score {t_scr}/100")
        if sweep:           intel_parts.append("Liquidity sweep detected")
        if not intel_parts: intel_parts.append("Building…" if cpe_n < 25 else "No edge detected")
        icol = GREEN if (cpe_edge and abs(cpe_edge) >= CPE_MIN_EDGE) else TEXT_2
        self.intel_lbl.configure(text="  ·  ".join(intel_parts[:2]), text_color=icol)

        # ── BOTTOM STATUS BAR — single line ──────────────────────────
        alive   = s.get("ex_alive") or {}
        prices  = s.get("ex_price") or {}
        fhealth = s.get("feed_health") or {}
        hmap    = {"healthy":"ok","stale":"stale","suspect":"suspect","ignored":"—"}
        feed_parts = []
        for name, short in [("coinbase","CB"),("kraken","KR"),("bitstamp","BS"),
                             ("gemini","GM"),("itbit","IB")]:
            h = fhealth.get(name,"ignored")
            feed_parts.append(f"{short} {hmap.get(h,'—')}")
        n_alive = sum(1 for v in alive.values() if v)
        s_status = s.get("safety_status","OK")

        # Safety lbl
        if s_status == "PAUSED":
            self.safety_lbl.configure(text=f"Safe: PAUSED {s.get('safety_reason','')[:20]}",
                                      text_color=RED)
        elif s.get("vol_kill_active"):
            self.safety_lbl.configure(text="Safe: VOL KILL", text_color=AMBER)
        else:
            cl = s.get("consec_losses",0)
            self.safety_lbl.configure(text="Safe: OK",
                text_color=AMBER if cl>=2 else GREEN)
        self.safety_reason_lbl.configure(text="")

        nc = s.get("contracts_seen",0)
        rv_acc = s.get("rv_accuracy"); ec_acc = s.get("ec_accuracy")
        brain_parts = []
        if rv_acc: brain_parts.append(f"RV {rv_acc:.0%}")
        if ec_acc: brain_parts.append(f"Hold {ec_acc:.0%}")
        brain_txt = f"Brain {' · '.join(brain_parts)} ({nc}c)" if brain_parts else f"Brain warming ({nc}c)"
        self.learn_lbl.configure(text=brain_txt,
            text_color=GREEN if nc>=10 else TEXT_3)

        # Main status line: feeds + sync
        stale_feeds = [short for (name, short) in [("coinbase","CB"),("kraken","KR"),
            ("bitstamp","BS"),("gemini","GM"),("itbit","IB")]
            if fhealth.get(name,"ignored") in ("stale","suspect","ignored")]
        feed_status = f"{n_alive}/5 feeds ok"
        if stale_feeds: feed_status += f"  ·  stale: {' '.join(stale_feeds)}"
        tick_n = s.get("tick",0)
        age_str = ""
        if s.get("last_tick"):
            age = int((now_utc()-s["last_tick"]).total_seconds())
            age_str = f"  ·  t{tick_n:,}  ·  {age}s ago"
        self.status_lbl.configure(text=f"Feeds: {feed_status}{age_str}")

        ghost = s.get("ghost_running",False)
        self.ghost_dot.configure(text_color=GREEN if ghost else RED)
        # reschedule handled by _tick's finally block




# =====================================================================
# SECTION 15: MAINN# =====================================================================

def _on_autopsy_complete(ticker: str, result: dict):
    """
    Called by autopsy_worker when a contract's post-analysis is done.
    Merges autopsy result into brain history and immediately rebuilds CPE.
    """
    if not result.get("autopsy_ok"):
        return
    # Merge result into existing history entry for this ticker
    hist = add_contract({"ticker": ticker, **result})
    # Immediately rebuild CPE so the next contract benefits from this data
    if hist:
        table = build_cpe_from_history(hist)
        update_cpe_table(table)


def start_threads():
    """
    Start all threads in parallel so exchange feeds connect simultaneously.
    Exchange websocket handshakes (Coinbase, Kraken, Bitstamp, Gemini) each
    take 1-3 seconds — sequential startup means waiting 8-12s total.
    Parallel startup means all feeds are live in ~3-4 seconds.
    """

    def _run_autopsy_worker():
        autopsy_worker(on_complete=_on_autopsy_complete)

    threads = [
        (kalshi_watcher,          "kalshi"),
        (run_coinbase,            "coinbase"),
        (run_kraken,              "kraken"),
        (run_bitstamp,            "bitstamp"),
        (run_gemini,              "gemini"),
        (run_itbit,               "itbit"),
        (publisher,               "publisher"),
        (outcome_fetcher,         "outcomes"),
        (adaptive_threshold_watcher, "thresholds"),
        (brain_autosave,          "brain"),
        (cpe_watcher,             "cpe"),
        (ghost_monitor,           "ghost_mon"),
        (_run_autopsy_worker,     "autopsy"),   # was missing — now started
    ]
    # Launch all simultaneously
    started = []
    for target, name in threads:
        t = threading.Thread(target=target, daemon=True, name=name)
        started.append(t)
    for t in started:
        t.start()


def main():
    ensure_headers()
    brain_msg, brain_hist = load_brain()
    print(f"[JahCoin] {brain_msg}")

    # Build CPE table immediately from loaded history — no CSV needed
    if brain_hist:
        cpe_table = build_cpe_from_history(brain_hist)
        from entry_engine import update_cpe_table
        update_cpe_table(cpe_table)
        print(f"[JahCoin] CPE table built: {len(cpe_table)} buckets from {len(brain_hist)} contracts")

    fetch_kalshi()
    start_threads()

    app = KalshiApp()

    def on_close():
        if kalshi_ticker and contract_start_time:
            save_contract_summary({
                "ticker":              kalshi_ticker,
                "kalshi_line":         kalshi_line,
                "contract_start_time": contract_start_time.isoformat() if contract_start_time else None,
                "contract_end_time":   now_utc().isoformat(),
                "notes":               "app_closed",
            })
        with contract_history_lock:
            _n = len(contract_history)
        if _n > 0:
            import market_state as _ms
            with _ms.lag_measurements_lock:
                lags = list(_ms.lag_measurements)
            save_brain(
                adaptive_thresholds = dict(ADAPTIVE_THRESHOLDS),
                win_rates           = dict(ADAPTIVE_WIN_RATES),
                sample_ns           = dict(ADAPTIVE_SAMPLE_N),
                granular            = dict(GRANULAR_STATS),
                lag_measurements    = lags,
            )
        app.destroy()
        sys.exit(0)

    app.protocol("WM_DELETE_WINDOW", on_close)
    app.mainloop()


if __name__ == "__main__":
    main()
