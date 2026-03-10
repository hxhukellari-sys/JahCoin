"""
market_state.py — JahCoin BTC 15M
Normalized live market state: one object computed once per tick,
passed immutably to entry_engine and management_engine.

No decisions are made here. Only observation and measurement.
"""

import math
import statistics
import threading
from collections import deque
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass, field
from typing import Optional, Dict, List, Tuple

from config import (
    VWAP_WINDOW_SECONDS, MAX_TRADE_AGE_SECONDS, BRTI_BUFFER_LEN,
    PHASE_EARLY_SECS, PHASE_MID_SECS, PHASE_LATE_SECS, CLOCK_OFFSET_SECS,
    SCALP_MOMENTUM_15S, SCALP_MOMENTUM_60S,
)

# ─────────────────────────────────────────────────────────────────
# EXCHANGE FEED STATE (module-level, shared across threads)
# ─────────────────────────────────────────────────────────────────
_exchange_names  = ["coinbase", "kraken", "bitstamp", "gemini", "itbit"]
exchange_trades       = {n: [] for n in _exchange_names}
exchange_last_price   = {n: None for n in _exchange_names}
exchange_last_update  = {n: None for n in _exchange_names}
exchange_move_times   = {n: deque(maxlen=50) for n in _exchange_names}
exchange_lead_counts  = {n: 0 for n in _exchange_names}
state_lock = threading.Lock()

# Version counter: incremented every time a new trade arrives.
# synth_brti caches its result and only recomputes when version changes,
# so between publisher ticks with no new price data it returns instantly.
_state_version   = [0]
_synth_cache     = {"v": -1, "result": None}
_synth_cache_lock = threading.Lock()

# Odds history
odds_history      = []
odds_history_lock = threading.Lock()

# Lag measurements
lag_measurements      = deque(maxlen=100)
lag_measurements_lock = threading.Lock()
_pending_lag          = [None]
_pending_lag_lock     = threading.Lock()

# ─────────────────────────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────────────────────────
def now_utc() -> datetime:
    return datetime.now(timezone.utc)

def _r(v, d=2):
    return None if v is None else round(v, d)


# ─────────────────────────────────────────────────────────────────
# EXCHANGE FEED RECORDING
# ─────────────────────────────────────────────────────────────────
def record_trade(name: str, price: float, size: float, ts: datetime):
    now = now_utc()
    with state_lock:
        exchange_trades[name].append((ts, price, size))
        # Prune old trades
        cutoff = now - timedelta(seconds=VWAP_WINDOW_SECONDS + 10)
        exchange_trades[name] = [(t, p, s) for t, p, s in exchange_trades[name] if t >= cutoff]
        # Lead detection
        prev = exchange_last_price[name]
        exchange_last_price[name]  = price
        exchange_last_update[name] = ts
        _state_version[0] += 1   # invalidate synth_brti cache
    if prev is not None and abs(price - prev) > 3:
        _check_exchange_lead(name, ts, price, prev)


def _check_exchange_lead(name, ts, price, prev_p):
    """Detect which exchange is moving first."""
    for other, times in exchange_move_times.items():
        if other == name: continue
    exchange_move_times[name].append((ts, price))
    # Check if this exchange moved before others in last 500ms
    cutoff = ts - timedelta(milliseconds=500)
    for other in _exchange_names:
        if other == name: continue
        recent = [p for t, p in exchange_move_times.get(other, []) if t >= cutoff]
        if not recent:
            exchange_lead_counts[name] = exchange_lead_counts.get(name, 0) + 1


def get_exchange_leader() -> Tuple[Optional[str], Dict]:
    total = sum(exchange_lead_counts.values())
    if total == 0:
        return None, {}
    rates = {n: round(c / total, 3) for n, c in exchange_lead_counts.items() if c > 0}
    leader = max(rates, key=rates.get) if rates else None
    return leader, rates


def vwap(trades: list) -> Optional[float]:
    if not trades: return None
    pv = sum(p * s for _, p, s in trades)
    v  = sum(s for _, p, s in trades)
    return pv / v if v > 0 else None


# ─────────────────────────────────────────────────────────────────
# SYNTH BRTI (volume-weighted composite)
# ─────────────────────────────────────────────────────────────────
FEED_WEIGHTS = {
    "coinbase": 0.35, "kraken": 0.30, "bitstamp": 0.15,
    "gemini": 0.12,   "itbit":  0.08
}

def synth_brti() -> Tuple[Optional[float], list, dict]:
    """
    Compute volume-weighted synthetic BRTI from active exchange feeds.
    Returns (price, active_vwaps_list, feed_health_map).

    Cached: only recomputes when a new trade has arrived since last call.
    This makes each publisher tick O(1) when no new price data exists.
    """
    # Fast-path: nothing changed since last computation
    with state_lock:
        cur_v = _state_version[0]

    with _synth_cache_lock:
        if _synth_cache["v"] == cur_v and _synth_cache["result"] is not None:
            return _synth_cache["result"]

    now    = now_utc()
    cutoff = now - timedelta(seconds=MAX_TRADE_AGE_SECONDS)

    active_vwaps = []
    feed_health  = {}

    with state_lock:
        snap_v = _state_version[0]   # re-read under lock for consistency
        for name in _exchange_names:
            last_t = exchange_last_update.get(name)
            trades = [(t, p, s) for t, p, s in exchange_trades[name] if t >= cutoff]

            if last_t and (now - last_t).total_seconds() < MAX_TRADE_AGE_SECONDS:
                p = vwap(trades) or exchange_last_price[name]
                if p:
                    active_vwaps.append((name, p))
                    feed_health[name] = "healthy"
            else:
                feed_health[name] = "stale"

    if not active_vwaps:
        result = (None, [], feed_health)
    elif len(active_vwaps) == 1:
        result = (active_vwaps[0][1], active_vwaps, feed_health)
    else:
        total_w  = sum(FEED_WEIGHTS.get(n, 0.1) for n, _ in active_vwaps)
        weighted = sum(p * FEED_WEIGHTS.get(n, 0.1) for n, p in active_vwaps)
        price    = weighted / total_w if total_w > 0 else None
        result   = (price, active_vwaps, feed_health)

    with _synth_cache_lock:
        _synth_cache["v"]      = snap_v
        _synth_cache["result"] = result

    return result


def benchmark_trust_score(active_vwaps: list, feed_health: dict) -> int:
    """0-100 trust score based on feed count and staleness."""
    n = len(active_vwaps)
    if n >= 4: return 95
    if n == 3: return 80
    if n == 2: return 60
    if n == 1: return 35
    return 0


# ─────────────────────────────────────────────────────────────────
# ODDS TRACKING
# ─────────────────────────────────────────────────────────────────
def record_odds(yes_ask: Optional[float], no_ask: Optional[float]):
    if yes_ask is None or no_ask is None: return
    try:
        y = float(yes_ask) * 100
        n = float(no_ask) * 100
        with odds_history_lock:
            odds_history.append((now_utc(), y, n))
            cutoff = now_utc() - timedelta(seconds=960)
            while odds_history and odds_history[0][0] < cutoff:
                odds_history.pop(0)
    except Exception:
        pass


def clear_odds_history():
    with odds_history_lock:
        odds_history.clear()


def odds_analytics() -> dict:
    with odds_history_lock:
        hist = list(odds_history)

    if len(hist) < 2:
        return {
            "yes_now": None, "no_now": None, "yes_velocity": None,
            "yes_15s_delta": None, "yes_30s_delta": None,
            "yes_60s_delta": None, "yes_120s_delta": None,
            "odds_direction": "NEUTRAL", "odds_conviction": 0,
        }

    now   = now_utc()
    y_now = hist[-1][1]
    n_now = hist[-1][2]

    def get_ago(secs):
        t = now - timedelta(seconds=secs)
        for ts, y, _ in reversed(hist):
            if ts <= t: return y
        return hist[0][1]

    y15, y30, y60, y120 = get_ago(15), get_ago(30), get_ago(60), get_ago(120)
    d15  = y_now - y15
    d30  = y_now - y30
    d60  = y_now - y60
    d120 = y_now - y120

    elapsed = max((now - hist[0][0]).total_seconds() / 60, 0.01)
    vel = (y_now - hist[0][1]) / elapsed

    if d60 < -8:
        direction  = "YES_FALLING"; conviction = min(int(abs(d60) * 2.5), 100)
    elif d60 > 8:
        direction  = "YES_RISING";  conviction = min(int(d60 * 2.5), 100)
    else:
        direction  = "NEUTRAL";     conviction = 0

    return {
        "yes_now":        round(y_now, 1), "no_now":         round(n_now, 1),
        "yes_velocity":   round(vel, 2),
        "yes_15s_delta":  round(d15, 1),   "yes_30s_delta":  round(d30, 1),
        "yes_60s_delta":  round(d60, 1),   "yes_120s_delta": round(d120, 1),
        "odds_direction": direction,        "odds_conviction": conviction,
    }


# ─────────────────────────────────────────────────────────────────
# SPOT ANALYTICS
# ─────────────────────────────────────────────────────────────────
def get_ago(buf: list, now: datetime, secs: int) -> Optional[float]:
    t = now - timedelta(seconds=secs)
    for ts, p in reversed(buf):
        if ts <= t: return p
    return buf[0][1] if buf else None


def calc_analytics(buf: list, now: datetime, price: float,
                   line: Optional[float] = None) -> dict:
    if len(buf) < 2:
        return {"m15": None, "m60": None, "m3m": None, "avg": None, "vol": None}

    p15  = get_ago(buf, now, 15)
    p60  = get_ago(buf, now, 60)
    p3m  = get_ago(buf, now, 180)
    recent_prices = [p for _, p in buf if (now - _).total_seconds() <= 900]
    avg  = statistics.mean(recent_prices) if recent_prices else price
    vol  = statistics.pstdev([p for _, p in buf[-30:]]) if len(buf) >= 5 else None

    return {
        "m15": _r(price - p15)  if p15 else None,
        "m60": _r(price - p60)  if p60 else None,
        "m3m": _r(price - p3m)  if p3m else None,
        "avg": _r(avg),
        "vol": _r(vol),
    }


def compute_slopes(buf: list, now: datetime) -> dict:
    def slope(secs):
        p_old = get_ago(buf, now, secs)
        if p_old is None or not buf: return None
        p_new = buf[-1][1]
        return (p_new - p_old) / secs  # $/second

    s15 = slope(15); s30 = slope(30); s60 = slope(60)
    aligned = (s15 is not None and s30 is not None and s60 is not None
               and (s15 > 0) == (s30 > 0) == (s60 > 0))
    accel = (s15 is not None and s30 is not None
             and abs(s15) > abs(s30) * 1.2)
    return {
        "slope_15s": _r(s15, 3), "slope_30s": _r(s30, 3), "slope_60s": _r(s60, 3),
        "slope_aligned": aligned, "slope_accelerating": accel,
    }


def compute_velocity(buf: list, now: datetime) -> Tuple[Optional[float], Optional[float]]:
    if len(buf) < 4: return None, None
    recent = [(t, p) for t, p in buf if (now - t).total_seconds() <= 10]
    if len(recent) < 3: return None, None
    prices  = [p for _, p in recent]
    vel = (prices[-1] - prices[0]) / max(len(prices) - 1, 1)
    accel = None
    if len(prices) >= 5:
        mid  = len(prices) // 2
        vel1 = prices[mid] - prices[0]
        vel2 = prices[-1]  - prices[mid]
        accel = vel2 - vel1
    return _r(vel, 2), _r(accel, 2)


def detect_momentum_structure(buf: list, now: datetime, an: dict) -> str:
    """
    Classify current micro-structure:
    compression | breakout | fake_breakout | reversion | trending | neutral
    """
    if len(buf) < 10: return "neutral"

    pts15 = [p for t, p in buf if (now - t).total_seconds() <= 15]
    pts60 = [p for t, p in buf if (now - t).total_seconds() <= 60]

    if len(pts15) < 3: return "neutral"

    rng15  = max(pts15) - min(pts15)
    rng60  = max(pts60) - min(pts60) if len(pts60) >= 5 else rng15
    m15    = an.get("m15") or 0
    m60    = an.get("m60") or 0

    # Compression: tight range, small momentum
    if rng15 < 12 and abs(m15) < 8:
        return "compression"

    # Breakout: recent range > 60s range (expanding)
    if rng15 > 0 and rng60 > 0:
        spike = rng15 / max(rng60, 1)
        if spike > 0.6:
            # Check if it held or reversed
            if pts15[-1] < max(pts15) - rng15 * 0.6:
                return "fake_breakout"
            if pts15[-1] > min(pts15) + rng15 * 0.6 and pts15[0] == min(pts15):
                return "fake_breakout"
            return "breakout"

    # Reversion: momentum opposing recent direction
    if m60 is not None and m15 is not None:
        if (m60 > 15 and m15 < -5) or (m60 < -15 and m15 > 5):
            return "reversion"

    # Trending: all momentum aligned
    if abs(m15) > SCALP_MOMENTUM_15S and abs(m60) > SCALP_MOMENTUM_60S:
        if (m15 > 0) == (m60 > 0):
            return "trending"

    return "neutral"


def detect_liquidity_sweep(buf: list, now: datetime) -> Optional[str]:
    """Detect spike-and-reverse pattern (liquidity grab)."""
    recent = [p for t, p in buf if (now - t).total_seconds() <= 30]
    if len(recent) < 6: return None
    peak  = max(recent)
    trough = min(recent)
    rng    = peak - trough
    if rng < 25: return None
    last3  = recent[-3:]
    avg3   = sum(last3) / 3
    if peak == max(recent[:len(recent)//2]) and avg3 < peak - rng * 0.6:
        return "upward_sweep"
    if trough == min(recent[:len(recent)//2]) and avg3 > trough + rng * 0.6:
        return "downward_sweep"
    return None


# ─────────────────────────────────────────────────────────────────
# SPOT→ODDS LAG MEASUREMENT
# ─────────────────────────────────────────────────────────────────
def measure_spot_odds_lag(price: float, oan: dict):
    """Track how long spot moves take to appear in Kalshi odds."""
    global _pending_lag
    if price is None or not oan: return
    y_vel = oan.get("yes_velocity")
    if y_vel is None: return

    now = now_utc()
    with _pending_lag_lock:
        pending = _pending_lag[0]
        if pending is None and abs(y_vel) < 2:
            # Spot is moving but odds haven't moved yet — start pending
            pass   # simplified: just track velocity correlation
        elif pending and abs(y_vel) >= 2:
            lag = (now - pending["ts"]).total_seconds()
            if 0.1 < lag < 30:
                with lag_measurements_lock:
                    lag_measurements.append(lag)
            _pending_lag[0] = None


def get_reaction_lag_avg() -> Optional[float]:
    with lag_measurements_lock:
        lags = list(lag_measurements)
    if not lags: return None
    return round(statistics.mean(lags[-20:]), 2)


def describe_lag_window(lag_avg: Optional[float]) -> str:
    if lag_avg is None: return "—"
    if lag_avg < 3:  return "fast (<3s)"
    if lag_avg < 8:  return f"normal ({lag_avg:.1f}s)"
    if lag_avg < 15: return f"slow ({lag_avg:.1f}s)"
    return f"very slow ({lag_avg:.1f}s)"


def compute_entry_timing_score(oan: dict, slopes: dict,
                                structure: str, lag_avg: Optional[float]) -> Tuple[int, str]:
    """0-100 timing quality for entry right now."""
    score = 50; reasons = []
    d15 = oan.get("yes_15s_delta", 0) or 0
    d30 = oan.get("yes_30s_delta", 0) or 0

    if lag_avg and lag_avg < 5:
        score += 10; reasons.append("fast lag")
    elif lag_avg and lag_avg > 12:
        score -= 10; reasons.append("slow lag")

    if structure == "compression":
        score -= 15; reasons.append("compression")
    elif structure == "trending":
        score += 10; reasons.append("trend")
    elif structure == "fake_breakout":
        score -= 20; reasons.append("fake breakout")

    if slopes.get("slope_accelerating"):
        score += 8; reasons.append("accelerating")
    if slopes.get("slope_aligned"):
        score += 5; reasons.append("slopes aligned")

    if abs(d15) > 4 or abs(d30) > 6:
        score += 8; reasons.append("odds moving")

    score = max(0, min(100, score))
    return score, " · ".join(reasons)


# ─────────────────────────────────────────────────────────────────
# IMBALANCE / SMART MONEY
# ─────────────────────────────────────────────────────────────────
def detect_odds_imbalance(price: float, line: Optional[float],
                           yes_now: Optional[float]) -> Optional[str]:
    if price is None or line is None or yes_now is None: return None
    dist = price - line
    if dist > 30 and yes_now < 45:
        return "YES_CHEAP"    # price above line but odds cheap = opportunity
    if dist < -30 and yes_now > 55:
        return "NO_CHEAP"
    return None


def detect_smart_money(oan: dict) -> str:
    """Detect unusual odds velocity patterns."""
    d15 = oan.get("yes_15s_delta", 0) or 0
    d60 = oan.get("yes_60s_delta", 0) or 0
    if d15 < -6 and d60 < -10:
        return "HEAVY_SELL"
    if d15 > 6 and d60 > 10:
        return "HEAVY_BUY"
    if abs(d15) > 4 and (d15 * d60 < 0):
        return "FLIP"
    return "NONE"


# ─────────────────────────────────────────────────────────────────
# PHASE / TIME
# ─────────────────────────────────────────────────────────────────
_kalshi_close_time: Optional[datetime] = None
_clock_lock = threading.Lock()


def set_kalshi_close_time(t: Optional[datetime]):
    global _kalshi_close_time
    with _clock_lock:
        _kalshi_close_time = t


def get_kalshi_close_time() -> Optional[datetime]:
    with _clock_lock:
        return _kalshi_close_time


def secs_left() -> Optional[int]:
    ct = get_kalshi_close_time()
    if ct is None: return None
    raw = int((ct - now_utc()).total_seconds())
    return max(raw - CLOCK_OFFSET_SECS, 0)


def time_left_str() -> str:
    s = secs_left()
    return "??:??" if s is None else f"{s//60:02d}:{s%60:02d}"


def phase() -> str:
    s = secs_left()
    if s is None:          return "NO CLOCK"
    if s > PHASE_EARLY_SECS: return "EARLY"
    if s > PHASE_MID_SECS:   return "MID"
    if s > PHASE_LATE_SECS:  return "LATE"
    return "FINAL MINUTE"


# ─────────────────────────────────────────────────────────────────
# SETTLEMENT SCENARIOS
# ─────────────────────────────────────────────────────────────────
def settlement_scenarios(price: float, b60: Optional[float], an: dict) -> Optional[dict]:
    secs = secs_left() or 900
    if price is None or b60 is None: return None

    locked_frac = max(0.0, min(1.0, 1.0 - secs / 900))
    m60 = an.get("m60") or 0
    drift_per_sec = m60 / 60 if m60 else 0

    base       = price + drift_per_sec * secs * 0.4
    reversion  = price + (b60 - price) * 0.6 * locked_frac
    vol_1sigma = (an.get("vol") or 50) * math.sqrt(secs / 900)
    stress     = base - vol_1sigma * 1.5 if drift_per_sec > 0 else base + vol_1sigma * 1.5

    # P(price stays on current side of line at settlement)
    line = None  # will be overridden by caller if needed
    lcp  = None

    return {
        "base":            round(base, 1),
        "reversion":       round(reversion, 1),
        "stress":          round(stress, 1),
        "locked_frac":     round(locked_frac, 3),
        "line_cross_prob": lcp,
    }


# ─────────────────────────────────────────────────────────────────
# MARKET STATE DATACLASS
# ─────────────────────────────────────────────────────────────────
@dataclass
class MarketState:
    """
    Single normalized snapshot of all live market observables.
    Computed once per tick, passed immutably to engines.
    All fields are read-only after construction.
    """
    # Time
    ts:          datetime = field(default_factory=now_utc)
    phase:       str      = "NO CLOCK"
    secs_left:   Optional[int]   = None
    time_left:   str             = "??:??"

    # Kalshi
    ticker:      Optional[str]   = None
    line:        Optional[float] = None
    yes_ask:     Optional[float] = None
    no_ask:      Optional[float] = None

    # Spot
    price:       Optional[float] = None   # synth BRTI
    b60:         Optional[float] = None   # 60s average
    proj:        Optional[float] = None   # base settlement projection
    proj_rev:    Optional[float] = None
    proj_stress: Optional[float] = None
    locked_frac: float = 0.0

    # Distance from line
    spot_dist:   Optional[float] = None   # price - line
    avg_dist:    Optional[float] = None   # b60 - line
    proj_dist:   Optional[float] = None   # proj - line

    # Analytics
    m15:         Optional[float] = None
    m60:         Optional[float] = None
    m3m:         Optional[float] = None
    vol:         Optional[float] = None
    avg_15m:     Optional[float] = None

    # Structure
    slopes:           dict = field(default_factory=dict)
    structure:        str  = "neutral"
    velocity_now:     Optional[float] = None
    acceleration:     Optional[float] = None
    sweep:            Optional[str]   = None
    exchange_leader:  Optional[str]   = None
    lead_rates:       dict = field(default_factory=dict)

    # Odds
    oan:              dict = field(default_factory=dict)
    odds_imbalance:   Optional[str] = None
    smart_money:      str  = "NONE"
    lag_avg:          Optional[float] = None
    lag_desc:         str  = "—"
    timing_score:     int  = 50
    timing_desc:      str  = ""

    # Feed health
    active_feeds:     list = field(default_factory=list)
    feed_health:      dict = field(default_factory=dict)
    trust_score:      int  = 0

    def is_valid(self) -> bool:
        return (self.price is not None and
                self.line  is not None and
                self.phase != "NO CLOCK")

    def above_line(self) -> bool:
        return bool(self.price and self.line and self.price > self.line)

    def below_line(self) -> bool:
        return bool(self.price and self.line and self.price < self.line)

    def dist_abs(self) -> float:
        if self.spot_dist is None: return 0.0
        return abs(self.spot_dist)


def build_market_state(
    price_buffer: list,
    brti_buffer:  list,
    ticker: Optional[str],
    line:   Optional[float],
    yes_ask: Optional[float],
    no_ask:  Optional[float],
) -> MarketState:
    """
    Compute a complete MarketState from raw buffers.
    Called once per publisher tick (250ms).

    Only appends a new price to buffers when synth_brti has changed since
    the last tick — avoids injecting duplicate prices and keeps analytics clean.
    """
    now    = now_utc()
    sp, active_vwaps, feed_health = synth_brti()
    trust  = benchmark_trust_score(active_vwaps, feed_health)

    if sp is None:
        return MarketState(
            ts=now, ticker=ticker, line=line,
            yes_ask=yes_ask, no_ask=no_ask,
            active_feeds=[n for n, _ in active_vwaps],
            feed_health=feed_health, trust_score=trust,
        )

    # Only append to buffers when synth price has meaningfully changed.
    # "Changed" = different from last entry by ≥$0.50 OR >1s since last append.
    last_buf_price = price_buffer[-1][1] if price_buffer else None
    last_buf_ts    = price_buffer[-1][0] if price_buffer else None
    elapsed        = (now - last_buf_ts).total_seconds() if last_buf_ts else 999

    if last_buf_price is None or abs(sp - last_buf_price) >= 0.50 or elapsed >= 1.0:
        price_buffer.append((now, sp))
        brti_buffer.append(sp)
        if len(brti_buffer) > BRTI_BUFFER_LEN:
            brti_buffer.pop(0)

    # Trim stale entries from price_buffer (only if buffer is large)
    if len(price_buffer) > 50:
        cutoff = now - timedelta(minutes=15)
        while price_buffer and price_buffer[0][0] < cutoff:
            price_buffer.pop(0)

    an   = calc_analytics(price_buffer, now, sp, line)
    b60  = sum(brti_buffer) / len(brti_buffer) if brti_buffer else None
    scen = settlement_scenarios(sp, b60, an)

    sd  = round(sp - line, 2)  if line else None
    avd = round(b60 - line, 2) if (b60 and line) else None
    prd = round((scen["base"] - line), 2) if (scen and line) else None

    slopes   = compute_slopes(price_buffer, now)
    vel, acc = compute_velocity(price_buffer, now)
    struct   = detect_momentum_structure(price_buffer, now, an)
    sweep    = detect_liquidity_sweep(price_buffer, now)
    leader, lead_rates = get_exchange_leader()
    oan      = odds_analytics()

    imbalance   = detect_odds_imbalance(sp, line, oan.get("yes_now"))
    smart_m     = detect_smart_money(oan)
    measure_spot_odds_lag(sp, oan)
    lag_avg     = get_reaction_lag_avg()
    lag_desc    = describe_lag_window(lag_avg)
    timing_s, timing_d = compute_entry_timing_score(oan, slopes, struct, lag_avg)

    ph   = phase()
    secs = secs_left()
    tl   = time_left_str()

    return MarketState(
        ts=now, phase=ph, secs_left=secs, time_left=tl,
        ticker=ticker, line=line, yes_ask=yes_ask, no_ask=no_ask,
        price=sp, b60=b60,
        proj=scen["base"]       if scen else None,
        proj_rev=scen["reversion"] if scen else None,
        proj_stress=scen["stress"] if scen else None,
        locked_frac=scen["locked_frac"] if scen else 0.0,
        spot_dist=sd, avg_dist=avd, proj_dist=prd,
        m15=an["m15"], m60=an["m60"], m3m=an["m3m"],
        vol=an["vol"], avg_15m=an["avg"],
        slopes=slopes, structure=struct,
        velocity_now=vel, acceleration=acc,
        sweep=sweep, exchange_leader=leader, lead_rates=lead_rates,
        oan=oan, odds_imbalance=imbalance, smart_money=smart_m,
        lag_avg=lag_avg, lag_desc=lag_desc,
        timing_score=timing_s, timing_desc=timing_d,
        active_feeds=[n for n, _ in active_vwaps],
        feed_health=feed_health, trust_score=trust,
    )
