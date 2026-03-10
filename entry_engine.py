"""
entry_engine.py — JahCoin BTC 15M
System A: Entry Engine.

ONE job: is there early tradable edge right now?

Outputs ONLY:
  ENTER YES  — high-confidence early long YES
  ENTER NO   — high-confidence early long NO
  WAIT       — no edge or insufficient evidence

No HOLD. No EXIT. No FINAL-MIN. No settlement logic.
No management. No position awareness.

Signal architecture (clean priority, no blending):
  1. Opening call  — committed at t=0, holds EARLY phase
  2. CPE           — empirical edge vs Kalshi (if trained)
  3. Pattern match — historical archetype similarity
  4. Bayesian live — opening prior + intracontract evidence

Entry is blocked only by:
  - fake_breakout structure (genuine structural reversal)
  - Confirmed line cross (opening call invalidated)
  - No meaningful evidence (conf < 45)
  - Safety pause

All decisions are stateless given a MarketState + brain snapshot.
This makes the engine testable offline with any saved path.
"""

import threading
from dataclasses import dataclass, field
from typing import Optional, Tuple

from config import (
    MIN_DIST, CPE_MIN_EDGE, CPE_MIN_SAMPLES,
    OPENING_CALL_MIN_EVIDENCE, OPENING_CALL_MIN_CONF,
    OPENING_CALL_WRONG_SIDE_SECS,
    ROLLOVER_MIN_CONF, EC_CONFIDENT, EC_MODERATE, EC_UNCERTAIN,
    FEATURE_CPE_ENABLED, FEATURE_PATTERN_MATCH, FEATURE_OPENING_CALL,
    FEATURE_BAYESIAN_UPDATE,
)
from market_state import MarketState, now_utc
from datetime import timedelta

# ─────────────────────────────────────────────────────────────────
# OUTPUT DATACLASS
# ─────────────────────────────────────────────────────────────────
@dataclass
class EntrySignal:
    """
    System A output. Always one of: ENTER YES / ENTER NO / WAIT
    """
    action:      str   = "WAIT"    # "ENTER YES" | "ENTER NO" | "WAIT"
    confidence:  int   = 0         # 0-100
    why:         str   = ""        # plain English
    invalidation:str   = ""        # what would change this
    source:      str   = ""        # "opening_call" | "cpe" | "pattern" | "bayesian"
    condition:   str   = "NONE"    # "STRONG" | "MODERATE" | "WEAK" | "NONE"

    def is_actionable(self) -> bool:
        return self.action in ("ENTER YES", "ENTER NO") and self.confidence >= 45


# ─────────────────────────────────────────────────────────────────
# ENGINE STATE (per-contract, reset at rollover)
# ─────────────────────────────────────────────────────────────────
_opening_call:       Optional[dict] = None   # set once at contract open
_opening_call_lock   = threading.Lock()
_line_cross_watch    = [None]                # timestamp when price first on wrong side

_rollover_prediction = "—"
_rollover_conf       = 0
_rollover_reason     = ""
_rollover_lock       = threading.Lock()

# ─────────────────────────────────────────────────────────────────
# CPE (Calibrated Probability Estimator)
# Built from contract_history at startup and after every contract close.
# No CSV dependency.
# ─────────────────────────────────────────────────────────────────
# Table format: {bucket: {"p_yes": float, "n": int}}
CALIBRATION_TABLE: dict = {}
CPE_TABLE_LOCK = threading.Lock()


def update_cpe_table(table: dict):
    """Push a new CPE table (called from kalshi_app after each contract)."""
    with CPE_TABLE_LOCK:
        CALIBRATION_TABLE.clear()
        CALIBRATION_TABLE.update(table)


def cpe_estimate(phase_str: str, dist_signed: float, m60: float,
                 secs_remaining: int, yes_ask: float) -> dict:
    """
    Calibrated probability estimate from empirical bucket data.
    Falls back gracefully through three tiers:
      1. Specific bucket (phase + side + dist_mag + mom + time_band)
      2. Broad bucket    (phase + side + dist_mag + wildcard)
      3. Global side rate (just above/below line base rate)
    """
    if not FEATURE_CPE_ENABLED:
        return {}

    with CPE_TABLE_LOCK:
        table = dict(CALIBRATION_TABLE)

    if not table:
        return {}

    ph   = {"EARLY": "E", "MID": "M", "LATE": "L", "FINAL MINUTE": "F"}.get(phase_str, "?")
    side = "a" if (dist_signed or 0) >= 0 else "b"
    g    = abs(dist_signed or 0)
    dmag_spec  = "S" if g < 30 else "M" if g < 80 else "L"
    dmag_broad = "S" if g < 50 else "L"
    mom  = "u" if (m60 or 0) > 5 else "d" if (m60 or 0) < -5 else "f"
    band = "E" if (secs_remaining or 900) > 600 else "M" if (secs_remaining or 900) > 300 else "L"

    # Tier 1 — specific
    bucket  = f"{ph}{side}{dmag_spec}{mom}{band}"
    entry   = table.get(bucket)

    # Tier 2 — broad (wildcard mom+band)
    if entry is None or entry.get("n", 0) < CPE_MIN_SAMPLES:
        broad  = f"{ph}{side}{dmag_broad}*"
        entry2 = table.get(broad)
        if entry2 and entry2.get("n", 0) >= CPE_MIN_SAMPLES:
            entry = entry2

    # Tier 3 — global side base rate (just above/below, any phase)
    if entry is None or entry.get("n", 0) < CPE_MIN_SAMPLES:
        yes_n  = sum(v["n"] * v["p_yes"]       for v in table.values() if isinstance(v.get("p_yes"), float))
        tot_n  = sum(v["n"]                     for v in table.values() if isinstance(v.get("n"), int))
        if tot_n >= CPE_MIN_SAMPLES:
            entry = {"p_yes": round(yes_n / tot_n, 3) if tot_n > 0 else 0.5, "n": tot_n}
        else:
            return {"building": True, "n": tot_n}

    p_yes   = entry.get("p_yes")
    n       = entry.get("n", 0)
    if p_yes is None:
        return {}

    ask      = yes_ask or 0.50
    edge     = p_yes - ask

    if abs(edge) < CPE_MIN_EDGE:
        return {"direction": None, "edge": edge, "p_mine": p_yes,
                "p_kalshi": ask, "n": n, "confidence": 0}

    direction  = "YES" if edge > 0 else "NO"
    confidence = 40 + min(int(abs(edge) * 200), 45)   # 40-85

    return {
        "direction":  direction,
        "confidence": confidence,
        "edge":       round(edge, 3),
        "p_mine":     round(p_yes, 3),
        "p_kalshi":   round(ask, 3),
        "n_samples":  n,
    }

# Phase-first signals: accuracy tracking (EARLY/MID only)
_phase_first_signals: dict = {"EARLY": None, "MID": None}
_phase_first_lock    = threading.Lock()


def reset_for_new_contract():
    """Call at every rollover."""
    global _opening_call
    with _opening_call_lock:
        _opening_call = None
    _line_cross_watch[0] = None
    with _phase_first_lock:
        _phase_first_signals.update({"EARLY": None, "MID": None})


def set_rollover(direction: str, conf: int, reason: str):
    """Called by fetch_kalshi when a new contract opens."""
    global _rollover_prediction, _rollover_conf, _rollover_reason
    with _rollover_lock:
        _rollover_prediction = direction
        _rollover_conf       = conf
        _rollover_reason     = reason


def get_opening_call() -> Optional[dict]:
    with _opening_call_lock:
        return _opening_call


def get_phase_first_signals() -> dict:
    with _phase_first_lock:
        return dict(_phase_first_signals)


# ─────────────────────────────────────────────────────────────────
# ROLLOVER PREDICTOR
# ─────────────────────────────────────────────────────────────────
def rollover_predictor(prev_contract: Optional[dict],
                        new_line: float,
                        history: list) -> Tuple[str, int, str]:
    """
    Fires at contract boundary — before ANY new price data exists.
    Uses only previous contract data. Zero intracontract circularity.
    """
    if not prev_contract or new_line is None:
        return "—", 0, "No prior contract data"

    bull = 0.0; bear = 0.0; notes = []

    prev_price  = prev_contract.get("final_price")
    prev_line   = prev_contract.get("line")
    prev_m60    = prev_contract.get("m60_at_close") or 0

    # Evidence 1: closing momentum carry (strongest early predictor)
    if prev_m60 > 15:
        bull += 2.5; notes.append(f"carry m60 +{prev_m60:.0f}")
    elif prev_m60 < -15:
        bear += 2.5; notes.append(f"carry m60 {prev_m60:.0f}")
    elif prev_m60 > 5:   bull += 1.0
    elif prev_m60 < -5:  bear += 1.0

    # Evidence 2: where prev settled vs its own line
    if prev_price and prev_line:
        settle_dist = prev_price - prev_line
        if settle_dist > 30:
            bull += 2.0; notes.append(f"settled +${settle_dist:.0f} above line")
        elif settle_dist < -30:
            bear += 2.0; notes.append(f"settled ${settle_dist:.0f} below line")

    # Evidence 3: new line vs prev close price (gap)
    if prev_price and new_line:
        gap = prev_price - new_line
        if   gap > 20: bull += 1.0; notes.append(f"bull gap +${gap:.0f}")
        elif gap < -20: bear += 1.0; notes.append(f"bear gap ${gap:.0f}")

    # Evidence 4: recency-weighted directional trend
    if len(history) >= 2:
        wu = 0.0; wd = 0.0
        cutoff = max(0, len(history) - 10)
        for i, h in enumerate(history):
            w = 2.0 if i >= cutoff else 1.0
            d = h.get("direction","")
            if d == "UP":   wu += w
            elif d == "DOWN": wd += w
        total_w = wu + wd
        if total_w > 0:
            dominant   = "UP" if wu >= wd else "DOWN"
            trend_rate = max(wu, wd) / total_w
            if trend_rate > 0.65:
                recent5 = [h.get("direction","") for h in list(history)[-5:]]
                boost = 2 if recent5.count(dominant) >= 4 else 1
                if dominant == "UP":  bull += boost; notes.append(f"trend UP {trend_rate:.0%}")
                else:                  bear += boost; notes.append(f"trend DOWN {trend_rate:.0%}")

    total = bull + bear
    if total == 0:
        return "UNCERTAIN", 30, "No evidence"

    ratio = max(bull, bear) / total
    conf  = 30 + int(ratio * 45)   # 30-75
    if len(history) >= 5:  conf = min(conf + 4, 78)
    if len(history) >= 10: conf = min(conf + 4, 82)
    if len(history) >= 20: conf = min(conf + 3, 85)
    if len(history) >= 35: conf = min(conf + 3, 88)

    direction = "UP" if bull >= bear else "DOWN"
    return direction, conf, "  |  ".join(notes[:3])


# ─────────────────────────────────────────────────────────────────
# OPENING CALL (committed at t=0)
# ─────────────────────────────────────────────────────────────────
def make_opening_call(ms: MarketState, hist: list) -> Optional[dict]:
    """
    Called ONCE per contract, immediately at rollover.
    Produces a committed direction using only pre-contract evidence.
    Returns dict or None if insufficient evidence.
    """
    if not FEATURE_OPENING_CALL: return None
    if ms.line is None or ms.price is None: return None

    with _rollover_lock:
        rv_dir  = _rollover_prediction
        rv_conf = _rollover_conf

    gap     = ms.price - ms.line
    gap_abs = abs(gap)
    bull    = 0.0; bear = 0.0; notes = []

    # Evidence 1: rollover prediction (strongest — purely pre-contract)
    if rv_dir in ("UP","DOWN") and rv_conf >= ROLLOVER_MIN_CONF:
        weight = 1.0 + (rv_conf - ROLLOVER_MIN_CONF) / 100
        if rv_dir == "UP":  bull += weight * 3.5; notes.append(f"rollover UP {rv_conf}%")
        else:               bear += weight * 3.5; notes.append(f"rollover DOWN {rv_conf}%")

    # Evidence 2: opening gap (decisive gaps only — $30+ on a $70k asset)
    if   gap_abs >= 50: gap_pts = 3.0
    elif gap_abs >= 30: gap_pts = 1.5
    elif gap_abs >= 15: gap_pts = 0.5
    else:               gap_pts = 0.0
    if gap_pts > 0:
        if gap > 0: bull += gap_pts; notes.append(f"gap +${gap:.0f}")
        else:        bear += gap_pts; notes.append(f"gap ${gap:.0f}")

    # Evidence 3: historical same-side stay rate for this gap magnitude
    if hist and gap_abs >= 20:
        same_stays = 0; same_total = 0
        for h in hist[-15:]:
            h_gap = h.get("gap") or h.get("opening_gap")
            h_dir = h.get("direction","")
            if h_gap is None: continue
            if (h_gap > 0) != (gap > 0): continue
            if abs(h_gap) < 15: continue
            same_total += 1
            if (gap > 0 and h_dir == "UP") or (gap < 0 and h_dir == "DOWN"):
                same_stays += 1
        if same_total >= 3:
            stay_rate = same_stays / same_total
            if stay_rate >= 0.65:
                if gap > 0: bull += stay_rate * 2.5; notes.append(f"hist stay {stay_rate:.0%}")
                else:        bear += stay_rate * 2.5; notes.append(f"hist stay {stay_rate:.0%}")
            elif stay_rate <= 0.40:
                if gap > 0: bear += (1-stay_rate)*2.0; notes.append(f"hist reversion {1-stay_rate:.0%}")
                else:        bull += (1-stay_rate)*2.0; notes.append(f"hist reversion {1-stay_rate:.0%}")

    # Evidence 4: carry momentum
    if hist:
        prev_m60 = hist[-1].get("m60_at_close") or 0
        if abs(prev_m60) >= 15:
            if prev_m60 > 0: bull += 1.5; notes.append(f"carry m60 +{prev_m60:.0f}")
            else:             bear += 1.5; notes.append(f"carry m60 {prev_m60:.0f}")

    total = bull + bear
    if total < OPENING_CALL_MIN_EVIDENCE:
        return None

    raw   = max(bull, bear)
    ratio = raw / total
    conf  = 45 + int(ratio * 40)
    if len(hist) >= 10: conf = min(conf + 3, 86)
    if len(hist) >= 25: conf = min(conf + 4, 90)

    if conf < OPENING_CALL_MIN_CONF:
        return None

    direction = "UP" if bull >= bear else "DOWN"
    return {
        "dir":     direction,
        "conf":    conf,
        "basis":   "  |  ".join(notes[:3]),
        "at_secs": ms.secs_left or 900,
        "gap":     round(gap, 1),
    }


def check_opening_call_valid(ms: MarketState) -> bool:
    """
    Returns True if opening call is still valid.
    Invalidated only after price holds on wrong side for 10s.
    """
    with _opening_call_lock:
        oc = _opening_call
    if oc is None or ms.line is None or ms.price is None:
        return True

    predicted_above = (oc["dir"] == "UP")
    currently_above = (ms.price > ms.line)

    if predicted_above == currently_above:
        _line_cross_watch[0] = None
        return True

    # Price is on wrong side
    now = now_utc()
    if _line_cross_watch[0] is None:
        _line_cross_watch[0] = now
        return True

    secs_wrong = (now - _line_cross_watch[0]).total_seconds()
    return secs_wrong < OPENING_CALL_WRONG_SIDE_SECS


def reset_opening_call():
    """Reset opening call state at contract rollover."""
    global _opening_call
    with _opening_call_lock:
        _opening_call = None
    _line_cross_watch[0] = None


def set_opening_call(price=None, line=None, hist=None,
                     rollover_dir="—", rollover_conf=0, rollover_rsn="") -> Optional[dict]:
    """
    Called once at contract open by fetch_kalshi.
    Builds the opening call from rollover prediction + gap + history,
    stores it internally, and returns it (or None if insufficient evidence).
    """
    global _opening_call
    # Store rollover data first so make_opening_call can read it
    set_rollover(rollover_dir, rollover_conf, rollover_rsn)

    # Build a minimal MarketState-like object for make_opening_call
    class _FakeMS:
        def __init__(self):
            self.price    = price
            self.line     = line
            self.secs_left = 900
            self.phase    = "EARLY"
            self.structure = "unknown"
            def is_valid(self): return price is not None and line is not None
        is_valid = lambda self: (self.price is not None and self.line is not None)
        def dist_abs(self): return abs((self.price or 0) - (self.line or 0))

    oc = make_opening_call(_FakeMS(), hist or [])
    with _opening_call_lock:
        _opening_call = oc
    return oc


def _set_opening_call_raw(oc: Optional[dict]):
    """Internal: set opening call from a pre-built dict."""
    global _opening_call
    with _opening_call_lock:
        _opening_call = oc



# ─────────────────────────────────────────────────────────────────
# BAYESIAN LIVE UPDATE
# ─────────────────────────────────────────────────────────────────
def bayesian_early_update(prior_dir: str, prior_conf: int,
                           ms: MarketState) -> Tuple[str, int, str]:
    """
    Update opening prior with intracontract evidence.
    Used in MID phase to keep the prior fresh.
    Does NOT change direction — only adjusts confidence.
    """
    if not FEATURE_BAYESIAN_UPDATE or prior_dir not in ("UP","DOWN"):
        return prior_dir, prior_conf, "no update"

    conf   = prior_conf
    notes  = []
    oan    = ms.oan
    d15    = oan.get("yes_15s_delta", 0) or 0
    d60    = oan.get("yes_60s_delta", 0) or 0
    is_yes = (prior_dir == "UP")

    # Odds velocity evidence (most reliable live signal)
    if is_yes:
        if d60 > 8:    conf += 6;  notes.append("YES rising")
        elif d60 < -8: conf -= 8;  notes.append("YES falling")
        if d15 > 4:    conf += 3
        elif d15 < -4: conf -= 5
    else:
        if d60 < -8:   conf += 6;  notes.append("YES falling (NO confirmed)")
        elif d60 > 8:  conf -= 8;  notes.append("YES rising (NO threatened)")
        if d15 < -4:   conf += 3
        elif d15 > 4:  conf -= 5

    # Price position confirmation
    if ms.spot_dist is not None:
        if is_yes and ms.spot_dist > 30:   conf += 4
        elif is_yes and ms.spot_dist < -15: conf -= 6
        elif not is_yes and ms.spot_dist < -30: conf += 4
        elif not is_yes and ms.spot_dist > 15:  conf -= 6

    conf = max(25, min(92, conf))
    return prior_dir, conf, "  |  ".join(notes)


# ─────────────────────────────────────────────────────────────────
# MAIN ENTRY POINT
# ─────────────────────────────────────────────────────────────────
def evaluate(ms: MarketState, hist: list,
             cpe_result: Optional[dict] = None,
             pattern_result: Optional[tuple] = None,
             safety_paused: bool = False) -> EntrySignal:
    """
    System A main function.

    Given a MarketState, produce an EntrySignal.
    All inputs are read-only. No side effects except recording phase_first.

    This function is testable offline: pass any saved MarketState + hist.
    """
    global _opening_call
    if safety_paused:
        return EntrySignal("WAIT", 0, "Safety pause active", "", "safety", "NONE")

    if not ms.is_valid():
        return EntrySignal("WAIT", 0, "Warming up", "", "none", "NONE")

    if ms.line is None:
        return EntrySignal("WAIT", 0, "No Kalshi line", "", "none", "NONE")

    dist_abs = ms.dist_abs()
    min_d    = MIN_DIST.get(ms.phase, 20.0)

    # ── EARLY PHASE: Opening call is primary ──────────────────────
    if ms.phase == "EARLY":

        # Hard block: fake breakout is a structural reversal
        if ms.structure == "fake_breakout":
            return EntrySignal("WAIT", 20, "Fake breakout — wait for clean structure",
                               "structure must resolve", "structure_block", "NONE")

        with _opening_call_lock:
            oc = _opening_call

        if oc is not None and FEATURE_OPENING_CALL:
            valid = check_opening_call_valid(ms)
            if valid:
                return _opening_call_signal(ms, oc, cpe_result)
            else:
                # Invalidated — clear and fall through to CPE/pattern
                with _opening_call_lock:
                    _opening_call = None

        # No opening call — try CPE
        if cpe_result and cpe_result.get("direction") and not cpe_result.get("building"):
            sig = _cpe_signal(ms, cpe_result)
            if sig.is_actionable():
                return sig

        # Fall through to pattern match
        if FEATURE_PATTERN_MATCH and pattern_result:
            pdir, pconf, pmatch, preason = pattern_result
            if pmatch >= 3 and pconf >= 55 and pdir in ("UP","DOWN"):
                return _pattern_signal(ms, pdir, pconf, preason)

        # No signal in EARLY
        if dist_abs < min_d:
            return EntrySignal("WAIT", 20, f"Price within ${min_d:.0f} of line",
                               "", "distance", "NONE")
        return EntrySignal("WAIT", 25, "EARLY — building opening prior",
                           "", "warming_up", "NONE")

    # ── MID PHASE: CPE primary, Bayesian updated prior secondary ──
    elif ms.phase == "MID":
        if ms.structure == "fake_breakout":
            return EntrySignal("WAIT", 20, "Fake breakout structure", "", "structure_block", "NONE")

        if cpe_result and cpe_result.get("direction") and not cpe_result.get("building"):
            sig = _cpe_signal(ms, cpe_result)
            if sig.is_actionable():
                return sig

        # Use Bayesian-updated prior from display_state (passed via hist context)
        # The early call carries through if it was set in EARLY
        # For now: pattern match as fallback
        if FEATURE_PATTERN_MATCH and pattern_result:
            pdir, pconf, pmatch, preason = pattern_result
            if pmatch >= 3 and pconf >= 60:
                return _pattern_signal(ms, pdir, pconf, preason)

        if dist_abs < min_d:
            return EntrySignal("WAIT", 20, "Too close to line", "", "distance", "NONE")
        return EntrySignal("WAIT", 30, "MID — no CPE edge", "", "no_edge", "NONE")

    # ── LATE / FINAL MINUTE: entry engine returns WAIT ────────────
    # This is management territory. System B handles exit logic.
    else:
        return EntrySignal("WAIT", 0, f"{ms.phase} — entry window closed",
                           "", "phase", "NONE")


# ─────────────────────────────────────────────────────────────────
# SIGNAL CONSTRUCTORS
# ─────────────────────────────────────────────────────────────────
def _opening_call_signal(ms: MarketState, oc: dict,
                          cpe: Optional[dict]) -> EntrySignal:
    """Construct entry signal from active opening call + confirmation."""
    direction = oc["dir"]
    conf      = oc["conf"]
    is_yes    = (direction == "UP")
    action    = "ENTER YES" if is_yes else "ENTER NO"

    # Confirmation boosts from intracontract data
    if is_yes:
        if ms.above_line():                 conf += 5
        if (ms.m15 or 0) > 5:              conf += 4
        if ms.dist_abs() > 80:              conf += 5
        elif ms.dist_abs() > 50:            conf += 3
        elif ms.dist_abs() < 15:            conf -= 8
    else:
        if ms.below_line():                 conf += 5
        if (ms.m15 or 0) < -5:             conf += 4
        if ms.dist_abs() > 80:              conf += 5
        elif ms.dist_abs() > 50:            conf += 3
        elif ms.dist_abs() < 15:            conf -= 8

    # CPE boost if it agrees
    if cpe and cpe.get("direction") == ("YES" if is_yes else "NO"):
        if abs(cpe.get("edge", 0)) >= CPE_MIN_EDGE:
            conf += 6

    # Penalize if structure is compression (no commitment)
    if ms.structure == "compression":
        conf -= 6

    conf = max(30, min(92, conf))

    why   = (f"Opening call {direction} {oc['conf']}%  ·  gap {oc['gap']:+.0f}"
             f"  ·  {oc['basis'][:60]}")
    inv   = "Exit if price crosses and holds opposite side of line for 10s"
    cond  = ("STRONG" if conf >= 65 else "MODERATE" if conf >= 50 else "WEAK")

    # Record in phase_first if not already set
    with _phase_first_lock:
        if _phase_first_signals.get("EARLY") is None:
            _phase_first_signals["EARLY"] = {
                "signal":    action,
                "conf":      conf,
                "secs_left": ms.secs_left,
                "yes_ask":   ms.yes_ask,
                "no_ask":    ms.no_ask,
                "dist":      ms.spot_dist,
            }

    return EntrySignal(action, conf, why, inv, "opening_call", cond)


def _cpe_signal(ms: MarketState, cpe: dict) -> EntrySignal:
    cpe_dir  = cpe.get("direction")
    cpe_conf = cpe.get("confidence", 0)
    edge     = cpe.get("edge", 0)
    p_mine   = cpe.get("p_mine", 0)
    p_kal    = cpe.get("p_kalshi", 0)
    n        = cpe.get("n_samples", 0)

    if cpe_dir not in ("YES","NO"):
        return EntrySignal("WAIT", 0, "", "", "cpe", "NONE")

    action = "ENTER YES" if cpe_dir == "YES" else "ENTER NO"
    why    = (f"CPE: my est {p_mine:.0%} vs Kalshi {p_kal:.0%} "
              f"(edge {abs(edge):.0%}, n={n})")
    cond   = "STRONG" if cpe_conf >= 65 else "MODERATE"

    # Record phase first
    ph = ms.phase
    if ph in ("EARLY","MID"):
        with _phase_first_lock:
            if _phase_first_signals.get(ph) is None:
                _phase_first_signals[ph] = {
                    "signal": action, "conf": cpe_conf,
                    "secs_left": ms.secs_left, "yes_ask": ms.yes_ask,
                    "no_ask": ms.no_ask, "dist": ms.spot_dist,
                }

    return EntrySignal(action, cpe_conf, why, "CPE edge disappears", "cpe", cond)


def _pattern_signal(ms: MarketState, direction: str, conf: int,
                     reason: str) -> EntrySignal:
    action = "ENTER YES" if direction == "UP" else "ENTER NO"
    cond   = "MODERATE" if conf >= 60 else "WEAK"
    return EntrySignal(action, conf,
                       f"Pattern match → {direction}: {reason}",
                       "Pattern similarity breaks",
                       "pattern", cond)
