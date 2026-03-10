"""
contract_recorder.py — JahCoin BTC 15M
Per-second contract path recording.

Every contract gets a full time-series film:
  - Second-by-second: price, odds, dist, momentum, regime, signal, confidence
  - Event markers: spikes, crashes, line crosses, signal flips, regime changes
  - Summary metadata: for brain indexing

This runs in a dedicated background thread.
The publisher thread just calls record_snapshot() each tick.
Disk writes are batched — no I/O in the hot path.
"""

import csv
import json
import os
import queue
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Optional, Dict, Any, List

from config import (
    LOG_DIR, PATH_SNAPSHOT_INTERVAL, TICK_LOG_INTERVAL,
    FEATURE_ASYNC_IO,
)
from market_state import MarketState

# ─────────────────────────────────────────────────────────────────
# CURRENT CONTRACT PATH BUFFER
# ─────────────────────────────────────────────────────────────────
_current_path: List[dict] = []   # per-second snapshots for active contract
_current_path_lock = threading.Lock()
_current_ticker: Optional[str] = None
_contract_open_time: Optional[datetime] = None

# ─────────────────────────────────────────────────────────────────
# ASYNC WRITE QUEUE
# ─────────────────────────────────────────────────────────────────
_write_queue: queue.Queue = queue.Queue(maxsize=2000)


def _async_writer():
    """
    Dedicated disk I/O thread.
    Publisher thread only enqueues rows — never writes to disk.
    This prevents disk latency from affecting the hot loop.
    """
    while True:
        try:
            item = _write_queue.get(timeout=1)
            if item is None: continue
            kind, data = item
            if kind == "row":
                path, cols, row = data
                _write_row_sync(path, cols, row)
            elif kind == "json":
                path, obj = data
                _write_json_sync(path, obj)
            _write_queue.task_done()
        except queue.Empty:
            continue
        except Exception:
            continue


def start_async_writer():
    t = threading.Thread(target=_async_writer, daemon=True, name="async_writer")
    t.start()
    return t


def enqueue_row(path: str, cols: list, row: dict):
    """Non-blocking enqueue. Drops if queue is full (never stall the publisher)."""
    try:
        _write_queue.put_nowait(("row", (path, cols, row)))
    except queue.Full:
        pass


def enqueue_json(path: str, obj: dict):
    try:
        _write_queue.put_nowait(("json", (path, obj)))
    except queue.Full:
        pass


# ─────────────────────────────────────────────────────────────────
# SYNC WRITE HELPERS (called from async_writer only)
# ─────────────────────────────────────────────────────────────────
def _write_row_sync(path: str, cols: list, row: dict):
    write_header = not os.path.exists(path)
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        if write_header:
            w.writeheader()
        w.writerow(row)


def _write_json_sync(path: str, obj: dict):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2, default=str)
    os.replace(tmp, path)


# ─────────────────────────────────────────────────────────────────
# PUBLIC API — called from publisher thread (non-blocking)
# ─────────────────────────────────────────────────────────────────
def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def record_tick(ms: MarketState, entry_signal: str, entry_conf: int,
                mgmt_signal: str, position: str):
    """
    Record one tick to the tick log (CSV).
    Non-blocking: always enqueued, never written in-place.
    """
    if not ms.is_valid(): return
    row = {
        "timestamp":     ms.ts.isoformat(),
        "ticker":        ms.ticker,
        "line":          ms.line,
        "price":         ms.price,
        "b60":           ms.b60,
        "phase":         ms.phase,
        "secs_left":     ms.secs_left,
        "spot_dist":     ms.spot_dist,
        "avg_dist":      ms.avg_dist,
        "m15":           ms.m15,
        "m60":           ms.m60,
        "yes_ask":       ms.yes_ask,
        "no_ask":        ms.no_ask,
        "yes_vel_15s":   ms.oan.get("yes_15s_delta"),
        "yes_vel_60s":   ms.oan.get("yes_60s_delta"),
        "structure":     ms.structure,
        "trust_score":   ms.trust_score,
        "entry_signal":  entry_signal,
        "entry_conf":    entry_conf,
        "mgmt_signal":   mgmt_signal,
        "position":      position,
    }
    path = _tick_path(ms.ticker)
    enqueue_row(path, list(row.keys()), row)


def record_path_snapshot(ms: MarketState, entry_signal: str, entry_conf: int,
                          mgmt_signal: str, position: str,
                          opening_call_dir: Optional[str] = None):
    """
    Record one second into the live contract path buffer.
    This is the 'film' — the full story of the contract in progress.
    Called every 1s (not every 250ms).
    """
    global _current_ticker
    if not ms.is_valid(): return

    if ms.ticker != _current_ticker:
        _current_ticker = ms.ticker

    snap = {
        "ts":         ms.ts.isoformat(),
        "secs_left":  ms.secs_left,
        "price":      ms.price,
        "line":       ms.line,
        "dist":       ms.spot_dist,
        "b60":        ms.b60,
        "yes_ask":    ms.yes_ask,
        "no_ask":     ms.no_ask,
        "yes_d15":    ms.oan.get("yes_15s_delta"),
        "yes_d60":    ms.oan.get("yes_60s_delta"),
        "m15":        ms.m15,
        "m60":        ms.m60,
        "structure":  ms.structure,
        "phase":      ms.phase,
        "entry_sig":  entry_signal,
        "entry_conf": entry_conf,
        "mgmt_sig":   mgmt_signal,
        "position":   position,
        "oc_dir":     opening_call_dir,
    }
    with _current_path_lock:
        _current_path.append(snap)


def start_new_contract(ticker: str, ts: datetime):
    """Called at contract rollover. Clears previous path."""
    global _current_ticker, _contract_open_time
    with _current_path_lock:
        _current_path.clear()
    _current_ticker    = ticker
    _contract_open_time = ts


def get_current_path() -> List[dict]:
    """Return a copy of the current contract path buffer."""
    with _current_path_lock:
        return list(_current_path)


def finalize_contract_path(ticker: str) -> List[dict]:
    """
    Called at contract close. Returns and clears the path buffer.
    The returned path is passed to autopsy_engine.
    """
    with _current_path_lock:
        path = list(_current_path)
        _current_path.clear()
    return path


# ─────────────────────────────────────────────────────────────────
# PATHS
# ─────────────────────────────────────────────────────────────────
def _tick_path(ticker: Optional[str] = None) -> str:
    date_str = now_utc().strftime("%Y%m%d")
    fname = f"tick_log_{date_str}.csv"
    return os.path.join(LOG_DIR, fname)


def summary_path() -> str:
    return os.path.join(LOG_DIR, "contract_summary.csv")


def outcome_path() -> str:
    return os.path.join(LOG_DIR, "outcome_updates.csv")


# ─────────────────────────────────────────────────────────────────
# CONTRACT SUMMARY COLUMNS
# ─────────────────────────────────────────────────────────────────
CONTRACT_COLS = [
    "ticker", "kalshi_line", "contract_start_time", "contract_end_time",
    "opening_price", "opening_gap",
    "final_synth_brti", "final_brti_60_avg", "final_projected_avg",
    "final_spot_dist", "final_avg_dist", "final_proj_dist",
    # Tracked signal (EARLY/MID phase only — not final-min)
    "tracked_signal", "signal_phase", "signal_secs_left",
    "yes_ask_at_entry", "no_ask_at_entry",
    # Opening call
    "opening_call_dir", "opening_call_conf", "opening_call_basis",
    # Rollover
    "rollover_dir", "rollover_conf",
    # Outcome
    "actual_outcome", "bot_correct", "early_signal_correct",
    "rollover_correct",
    # Autopsy
    "archetype", "earliest_edge_type", "earliest_edge_secs",
    "first_tell", "failure_reason",
    # Short-horizon edge
    "favorable_pct_30s", "favorable_pct_60s", "hit_before_stop",
    # Metadata
    "notes",
]

OUTCOME_COLS = [
    "timestamp", "ticker", "outcome", "tracked_signal", "bot_correct", "status"
]


def save_contract_summary(row: dict):
    """Enqueue a contract summary row for async write."""
    enqueue_row(summary_path(), CONTRACT_COLS, row)


def update_outcome_in_csv(ticker: str, outcome: str, bot_correct: str):
    """
    Update the actual_outcome and bot_correct columns for a ticker.
    Also log to outcome_updates.csv.
    Note: In async mode we just append to outcome_updates.csv.
    Full CSV rewrite for in-place updates is deferred (use ghost for that).
    """
    row = {
        "timestamp":      now_utc().isoformat(),
        "ticker":         ticker,
        "outcome":        outcome,
        "tracked_signal": "",
        "bot_correct":    bot_correct,
        "status":         "updated",
    }
    enqueue_row(outcome_path(), OUTCOME_COLS, row)


def ensure_headers():
    """Pre-create log files with headers to avoid race conditions."""
    # Tick log: headers created lazily per day
    for path, cols in [(summary_path(), CONTRACT_COLS),
                       (outcome_path(), OUTCOME_COLS)]:
        if not os.path.exists(path):
            try:
                with open(path, "w", newline="") as f:
                    csv.DictWriter(f, fieldnames=cols).writeheader()
            except Exception:
                pass
