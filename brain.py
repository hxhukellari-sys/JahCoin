"""
brain.py — JahCoin BTC 15M
Historical contract database, pattern similarity search,
archetype stats, and learning persistence.

The brain is a film analyst, not a notebook.
Every contract stored here has: metadata, path, events, archetype,
earliest-edge label, and pattern fingerprint.

All public functions are thread-safe.
"""

import json
import os
import statistics
import threading
from collections import deque
from datetime import datetime, timezone
from typing import Optional, List, Dict, Tuple, Any

from config import (
    LOG_DIR, BRAIN_PATH, BRAIN_VERSION,
    PATTERN_MIN_SCORE, PATTERN_MIN_MATCHES,
    ADAPTIVE_THRESHOLDS, ADAPTIVE_LOCK, ADAPTIVE_WIN_RATES, ADAPTIVE_SAMPLE_N,
    ARCHETYPES,
)

# ─────────────────────────────────────────────────────────────────
# STATE
# ─────────────────────────────────────────────────────────────────
contract_history      = deque(maxlen=200)
contract_history_lock = threading.Lock()

GRANULAR_STATS = {}
GRANULAR_LOCK  = threading.Lock()

session_regime      = "unknown"
regime_lock         = threading.Lock()

current_fingerprint = {}
fingerprint_lock    = threading.Lock()

# Archetype stats: {"breakout_up": {"n": 12, "early_edge_n": 9, ...}, ...}
archetype_stats     = {}
archetype_lock      = threading.Lock()

# Pattern fingerprint index (rebuilt after each contract close)
_pattern_index: List[Dict] = []
_pattern_index_lock = threading.Lock()

_brain_lock = threading.Lock()

def now_utc():
    return datetime.now(timezone.utc)


# ─────────────────────────────────────────────────────────────────
# BUCKET HELPERS
# ─────────────────────────────────────────────────────────────────
def _time_bucket() -> str:
    h = now_utc().hour
    if   h <  6: return "overnight"
    elif h < 10: return "premarket"
    elif h < 16: return "market_hours"
    elif h < 20: return "afterhours"
    return "overnight"


def _vol_bucket(vol: Optional[float]) -> str:
    if vol is None: return "?"
    if vol < 15:  return "low"
    if vol < 35:  return "medium"
    return "high"


def _gap_bucket(dist: Optional[float]) -> str:
    if dist is None: return "?"
    d = abs(dist)
    if d < 20:  return "tiny"
    if d < 50:  return "small"
    if d < 100: return "medium"
    return "large"


def _dist_bucket(dist: Optional[float]) -> str:
    if dist is None: return "?"
    d = abs(dist)
    if d < 10:  return "0-10"
    if d < 25:  return "10-25"
    if d < 50:  return "25-50"
    return "50+"


# ─────────────────────────────────────────────────────────────────
# SESSION REGIME DETECTION
# ─────────────────────────────────────────────────────────────────
def detect_session_regime(hist: list) -> str:
    """
    4-stream regime classifier.
    Returns: trending_up | trending_down | reverting | mixed | unknown
    """
    valid = [h for h in hist[-10:]
             if h.get("direction") in ("UP", "DOWN")
             and h.get("final_price") is not None
             and h.get("line") is not None]
    if len(valid) < 3:
        return "unknown"

    n = len(valid)

    # Stream 1: recency-weighted direction
    trend_score = 0.0; total_w = 0.0
    for i, h in enumerate(valid):
        w = 0.85 ** (n - 1 - i)
        d = +1 if h["direction"] == "UP" else -1
        trend_score  += d * w
        total_w      += w
    trend_score = trend_score / total_w if total_w > 0 else 0.0

    # Stream 2: line reversion rate
    rev_votes = 0; rev_total = 0
    for h in valid[-6:]:
        fp  = h.get("final_price"); li = h.get("line")
        gap = h.get("gap")
        if fp is None or li is None: continue
        final_dist = abs(fp - li)
        opening_dist = abs(gap) if gap is not None else final_dist + 20
        if opening_dist > 5:
            if final_dist < opening_dist * 0.85:
                rev_votes += 1
            rev_total += 1
    reversion_rate = (rev_votes / rev_total) if rev_total >= 2 else 0.5

    # Stream 3: close-momentum alignment
    mom_align = 0.0; mom_total = 0
    for h in valid[-6:]:
        m60 = h.get("m60_at_close")
        if m60 is None or abs(m60) < 3: continue
        d = +1 if h["direction"] == "UP" else -1
        m = +1 if m60 > 0 else -1
        mom_align += (1 if d == m else -1)
        mom_total += 1
    mom_signal = (mom_align / mom_total) if mom_total >= 2 else 0.0

    # Stream 4: magnitude trend
    dists = []
    for h in valid[-5:]:
        fp = h.get("final_price"); li = h.get("line")
        if fp and li: dists.append(abs(fp - li))
    mag_trend = 0.0
    if len(dists) >= 3:
        n_d = len(dists); xs = list(range(n_d))
        xm = sum(xs)/n_d; ym = sum(dists)/n_d
        num = sum((x-xm)*(y-ym) for x, y in zip(xs, dists))
        den = sum((x-xm)**2 for x in xs)
        slope = (num/den) if den > 0 else 0.0
        mag_trend = max(-1.0, min(1.0, slope / 15.0))

    te = (abs(trend_score)*0.40 + (1-reversion_rate)*0.25
          + max(0, mom_signal*(1 if trend_score>=0 else -1))*0.20
          + max(0, mag_trend*(1 if trend_score>=0 else -1))*0.15)
    re = ((1-abs(trend_score))*0.35 + reversion_rate*0.35
          + max(0, -mom_signal*(1 if trend_score>=0 else -1))*0.20
          + max(0, -mag_trend*(1 if trend_score>=0 else -1))*0.10)

    if te > 0.52 and abs(trend_score) > 0.35:
        return "trending_up" if trend_score > 0 else "trending_down"
    if re > 0.52 and reversion_rate > 0.50:
        return "reverting"
    return "mixed"


# ─────────────────────────────────────────────────────────────────
# CONTRACT FINGERPRINT
# ─────────────────────────────────────────────────────────────────
def build_contract_fingerprint(new_line: float, price: Optional[float],
                                prev_contract: Optional[dict],
                                hist: list, vol: Optional[float]) -> dict:
    """Build a fingerprint at contract open (t=0). Called from rollover."""
    prev_dir    = prev_contract.get("direction", "")    if prev_contract else ""
    prev_m60    = prev_contract.get("m60_at_close", 0)  if prev_contract else 0
    prev_settle = None
    if prev_contract:
        pp = prev_contract.get("final_price")
        pl = prev_contract.get("line")
        if pp and pl: prev_settle = pp - pl

    gap = (price - new_line) if (price and new_line) else None

    regime = detect_session_regime(hist)
    with regime_lock:
        global session_regime
        session_regime = regime

    fp = {
        "line":        new_line,
        "gap":         gap,
        "gap_dir":     "above" if (gap and gap > 0) else ("below" if (gap and gap < 0) else "flat"),
        "gap_bucket":  _gap_bucket(gap),
        "time_bucket": _time_bucket(),
        "vol_bucket":  _vol_bucket(vol),
        "prev_dir":    prev_dir,
        "prev_m60":    prev_m60 or 0,
        "prev_settle": prev_settle,
        "regime":      regime,
        "timestamp":   now_utc().isoformat(),
        "n_hist":      len(hist),
    }

    with fingerprint_lock:
        current_fingerprint.clear()
        current_fingerprint.update(fp)

    return fp


# ─────────────────────────────────────────────────────────────────
# PATTERN FINGERPRINT INDEX
# ─────────────────────────────────────────────────────────────────
def _fp_score(fp_live: dict, fp_hist: dict) -> int:
    """
    Score similarity between live fingerprint and a historical entry.
    Checks both fp_-prefixed keys (autopsy-written) and raw keys (fingerprint-written).
    Max ~11pts.
    """
    score = 0
    # Read hist fields — check fp_ prefix first, then raw name
    h_gap_dir    = fp_hist.get("fp_gap_dir")    or fp_hist.get("gap_dir")    or ""
    h_gap_bucket = fp_hist.get("fp_gap_bucket") or fp_hist.get("gap_bucket") or ""
    h_prev_dir   = fp_hist.get("fp_prev_dir")   or fp_hist.get("prev_dir")   or ""
    h_regime     = fp_hist.get("fp_regime")     or fp_hist.get("regime")     or ""
    h_time       = fp_hist.get("fp_time_bucket") or fp_hist.get("time_bucket") or ""
    h_vol        = fp_hist.get("fp_vol_bucket")  or fp_hist.get("vol_bucket")  or ""

    l_gap_dir    = fp_live.get("gap_dir",    "")
    l_gap_bucket = fp_live.get("gap_bucket", "")
    l_prev_dir   = fp_live.get("prev_dir",   "")
    l_regime     = fp_live.get("regime",     "")
    l_time       = fp_live.get("time_bucket","")
    l_vol        = fp_live.get("vol_bucket", "")

    if l_gap_dir    and l_gap_dir    == h_gap_dir:    score += 3
    if l_gap_bucket and l_gap_bucket == h_gap_bucket: score += 2
    if l_prev_dir   and l_prev_dir   == h_prev_dir:   score += 2
    if l_regime     and l_regime     == h_regime:     score += 2
    if l_time       and l_time       == h_time:       score += 1
    if l_vol        and l_vol        == h_vol:        score += 1
    return score


def rebuild_pattern_index(hist: list):
    """
    Rebuild the searchable fingerprint index from contract history.
    Handles both old (raw-key) and new (fp_-prefixed) contract formats.
    Skips entries that lack a known direction or gap direction.
    """
    index = []
    for h in hist:
        direction = h.get("direction")
        if direction not in ("UP", "DOWN"):
            continue  # useless without outcome

        gap = h.get("gap") or h.get("opening_gap")

        # Derive fp fields — check stored first, then derive from raw data
        gap_dir = (h.get("fp_gap_dir") or h.get("gap_dir") or
                   ("above" if gap and gap > 0 else "below" if gap and gap < 0 else None))
        if gap_dir is None:
            continue  # can't score without gap direction

        gap_bucket  = (h.get("fp_gap_bucket")  or h.get("gap_bucket")              or _gap_bucket(gap))
        prev_dir    = (h.get("fp_prev_dir")    or h.get("prev_dir",   ""))
        regime      = (h.get("fp_regime")      or h.get("regime")     or h.get("session_regime", ""))
        time_bucket = (h.get("fp_time_bucket") or h.get("time_bucket", ""))
        vol_bucket  = (h.get("fp_vol_bucket")  or h.get("vol_bucket",  ""))

        fp = {
            "fp_gap_dir":      gap_dir,
            "fp_gap_bucket":   gap_bucket,
            "fp_prev_dir":     prev_dir,
            "fp_regime":       regime,
            "fp_time_bucket":  time_bucket,
            "fp_vol_bucket":   vol_bucket,
            "direction":       direction,
            "archetype":       h.get("archetype", "unknown"),
            "earliest_edge":   h.get("earliest_edge_type"),
            "early_trade_pct": h.get("early_favorable_pct_30s"),
            "ticker":          h.get("ticker"),
        }
        index.append(fp)

    with _pattern_index_lock:
        _pattern_index.clear()
        _pattern_index.extend(index)


def build_cpe_from_history(hist: list) -> dict:
    """
    Build CPE calibration table directly from contract history.

    Returns {bucket: {"p_yes": float, "n": int}} — same format entry_engine expects.

    Bucket format matches entry_engine._cpe_bucket: "{ph}{side}{dmag}{mom}{band}"
    For contract-level data we populate EARLY phase buckets using:
      - gap (opening price − line) as proxy for spot_dist
      - prev_m60 (carry momentum) as proxy for opening momentum
      - direction = UP → counted as YES outcome
    """
    from collections import defaultdict
    counts: dict = defaultdict(lambda: {"yes": 0, "no": 0})

    for h in hist:
        direction = h.get("direction")
        if direction not in ("UP", "DOWN"):
            continue

        gap = h.get("gap") or h.get("opening_gap") or 0
        is_yes = (direction == "UP")

        side = "a" if gap >= 0 else "b"
        g    = abs(gap)

        # Specific-bucket magnitude (matches _cpe_bucket)
        dmag_spec  = "S" if g < 30 else "M" if g < 80 else "L"
        # Broad-bucket magnitude (matches _cpe_bucket_broad)
        dmag_broad = "S" if g < 50 else "L"

        # Opening momentum proxy: prev contract m60
        prev_m60 = h.get("prev_m60") or 0
        mom = "u" if prev_m60 > 5 else "d" if prev_m60 < -5 else "f"

        slot = "yes" if is_yes else "no"

        # EARLY phase, early time band — specific bucket (what cpe_estimate tries first)
        counts[f"E{side}{dmag_spec}{mom}E"][slot] += 1

        # EARLY phase — broad bucket (what cpe_estimate falls back to)
        counts[f"E{side}{dmag_broad}*"][slot] += 1

        # MID phase — same gap features as rough prior (better than nothing)
        counts[f"M{side}{dmag_spec}{mom}M"][slot] += 1
        counts[f"M{side}{dmag_broad}*"][slot]     += 1

    table = {}
    for bucket, cnts in counts.items():
        n = cnts["yes"] + cnts["no"]
        if n > 0:
            table[bucket] = {"p_yes": round(cnts["yes"] / n, 3), "n": n}

    return table


def match_historical_patterns(fp: dict) -> Tuple[str, int, int, str]:
    """
    Find contracts that match the current fingerprint.
    Returns (dominant_direction, confidence, match_count, reason)
    """
    with _pattern_index_lock:
        index = list(_pattern_index)

    if not index or not fp:
        return "UNCERTAIN", 35, 0, "No history"

    matches = []
    for entry in index:
        score = _fp_score(fp, entry)
        if score >= PATTERN_MIN_SCORE:
            matches.append((score, entry))

    if len(matches) < PATTERN_MIN_MATCHES:
        return "UNCERTAIN", 38, 0, f"Only {len(matches)} pattern matches"

    matches.sort(key=lambda x: x[0], reverse=True)
    all_dirs = [e["direction"] for _, e in matches if e.get("direction") in ("UP","DOWN")]
    if not all_dirs:
        return "UNCERTAIN", 35, 0, "No direction data in matches"

    up_n   = sum(1 for d in all_dirs if d == "UP")
    down_n = sum(1 for d in all_dirs if d == "DOWN")
    total  = len(all_dirs)

    dominant   = "UP" if up_n >= down_n else "DOWN"
    base_rate  = max(up_n, down_n) / total
    conf = 30 + int((base_rate - 0.5) * 100)
    conf = max(35, min(82, conf))

    # Recency boost
    recent3 = [e["direction"] for _, e in matches[-3:]]
    if len(recent3) == 3 and all(d == dominant for d in recent3):
        conf = min(conf + 8, 88)

    # Archetype hint
    archetypes = [e.get("archetype","unknown") for _, e in matches[:5] if e.get("archetype")]
    top_arch = max(set(archetypes), key=archetypes.count) if archetypes else "unknown"

    reason = (f"{total} matches: {up_n}↑ {down_n}↓ | {base_rate:.0%} | "
              f"typical: {top_arch}")
    return dominant, conf, total, reason


# ─────────────────────────────────────────────────────────────────
# ARCHETYPE STATS
# ─────────────────────────────────────────────────────────────────
def update_archetype_stats(archetype: str, has_early_edge: bool,
                            edge_type: Optional[str] = None):
    with archetype_lock:
        if archetype not in archetype_stats:
            archetype_stats[archetype] = {
                "n": 0, "early_edge_n": 0, "edge_types": {}
            }
        s = archetype_stats[archetype]
        s["n"] += 1
        if has_early_edge:
            s["early_edge_n"] += 1
        if edge_type:
            s["edge_types"][edge_type] = s["edge_types"].get(edge_type, 0) + 1


def get_archetype_stats() -> dict:
    with archetype_lock:
        return {k: dict(v) for k, v in archetype_stats.items()}


def archetype_early_edge_rate(archetype: str) -> Optional[float]:
    with archetype_lock:
        s = archetype_stats.get(archetype)
    if not s or s["n"] < 3: return None
    return round(s["early_edge_n"] / s["n"], 3)


# ─────────────────────────────────────────────────────────────────
# PHASE / DIST STATS
# ─────────────────────────────────────────────────────────────────
def compute_phase_stats(hist: list) -> dict:
    buckets = {"EARLY":{"w":0,"t":0},"MID":{"w":0,"t":0},
               "LATE":{"w":0,"t":0},"FINAL MINUTE":{"w":0,"t":0}}
    for h in hist:
        sig     = h.get("tracked_signal") or h.get("strongest_decision","")
        correct = h.get("bot_correct","")
        ph      = h.get("signal_phase") or h.get("phase_of_signal","")
        if ph in buckets and correct:
            buckets[ph]["t"] += 1
            if correct == "correct": buckets[ph]["w"] += 1
    return {p: round(v["w"]/v["t"],3) if v["t"]>0 else None
            for p, v in buckets.items()}


def compute_dist_stats(hist: list) -> dict:
    buckets = {"0-10":{"w":0,"t":0},"10-25":{"w":0,"t":0},
               "25-50":{"w":0,"t":0},"50+":{"w":0,"t":0}}
    for h in hist:
        correct = h.get("bot_correct","")
        dist    = h.get("final_spot_dist")
        if dist is None or correct == "": continue
        db = _dist_bucket(dist)
        if db in buckets:
            buckets[db]["t"] += 1
            if correct == "correct": buckets[db]["w"] += 1
    return {b: round(v["w"]/v["t"],3) if v["t"]>0 else None
            for b, v in buckets.items()}


# ─────────────────────────────────────────────────────────────────
# LEARNING ACCURACY STATS
# ─────────────────────────────────────────────────────────────────
def compute_learning_stats(hist: list) -> dict:
    """
    Compute accuracy stats based on EARLY/MID phase signals,
    NOT final-minute signals.
    """
    early_correct = 0; early_total = 0
    rv_correct = 0;    rv_total    = 0

    for h in hist:
        # Early call accuracy
        ec  = h.get("early_signal_correct")
        if ec in ("correct","incorrect"):
            early_total += 1
            if ec == "correct": early_correct += 1

        # Rollover prediction accuracy
        rp = h.get("rollover_correct")
        if rp in ("correct","incorrect"):
            rv_total += 1
            if rp == "correct": rv_correct += 1

    return {
        "early_accuracy": round(early_correct/early_total, 3) if early_total > 0 else None,
        "early_sample":   early_total,
        "rv_accuracy":    round(rv_correct/rv_total, 3) if rv_total > 0 else None,
        "rv_sample":      rv_total,
    }


# ─────────────────────────────────────────────────────────────────
# SHORT-HORIZON EDGE STATS (the real performance metric)
# ─────────────────────────────────────────────────────────────────
def compute_edge_stats(hist: list) -> dict:
    """
    For each signal that fired, compute:
    - favorable_30s: avg favorable price move 30s after signal
    - favorable_60s: avg favorable price move 60s after signal
    - hit_rate: % of signals where favorable move > 5pts before adverse move
    """
    f30 = []; f60 = []; hits = 0; total = 0
    for h in hist:
        s30 = h.get("favorable_pct_30s")
        s60 = h.get("favorable_pct_60s")
        hit = h.get("hit_before_stop")
        if s30 is not None: f30.append(s30)
        if s60 is not None: f60.append(s60)
        if hit is not None:
            total += 1
            if hit: hits += 1
    return {
        "avg_favorable_30s": round(statistics.mean(f30), 3) if f30 else None,
        "avg_favorable_60s": round(statistics.mean(f60), 3) if f60 else None,
        "hit_rate":          round(hits/total, 3) if total > 0 else None,
        "edge_sample":       total,
    }


# ─────────────────────────────────────────────────────────────────
# PERSIST
# ─────────────────────────────────────────────────────────────────
GHOST_STATUS_PATH = os.path.join(LOG_DIR, "ghost_status.json")


def save_brain(
    adaptive_thresholds: dict,
    win_rates: dict,
    sample_ns: dict,
    granular: dict,
    lag_measurements: list,
):
    """Save all learned state to brain.json (atomic write)."""
    try:
        # Load existing (ghost may have written richer data)
        if os.path.exists(BRAIN_PATH):
            with open(BRAIN_PATH) as f:
                existing = json.load(f)
        else:
            existing = {
                "version": BRAIN_VERSION,
                "contract_history": [],
                "rollover_accuracy": None,
                "rollover_sample":   0,
            }

        with contract_history_lock:
            hist = list(contract_history)

        # Overlay app-owned data
        existing["version"]             = BRAIN_VERSION
        existing["adaptive_thresholds"] = adaptive_thresholds
        existing["win_rates"]           = win_rates
        existing["sample_ns"]           = sample_ns
        existing["granular_stats"]      = granular
        existing["saved_at"]            = now_utc().isoformat()
        existing["lag_measurements"]    = lag_measurements[-50:]

        with regime_lock:
            existing["session_regime"] = session_regime

        with archetype_lock:
            existing["archetype_stats"] = {k: dict(v) for k, v in archetype_stats.items()}

        if not existing.get("contract_history"):
            existing["contract_history"] = hist[-50:]
        else:
            # Merge: add any contracts we have that ghost doesn't
            ghost_tickers = {c.get("ticker") for c in existing["contract_history"]}
            new_ones = [c for c in hist if c.get("ticker") not in ghost_tickers]
            if new_ones:
                existing["contract_history"] = existing["contract_history"] + new_ones

        # Stats
        existing["phase_stats"]    = compute_phase_stats(hist)
        existing["dist_stats"]     = compute_dist_stats(hist)
        existing["learning_stats"] = compute_learning_stats(hist)
        existing["edge_stats"]     = compute_edge_stats(hist)
        existing["contracts_total"]= len(hist)

        tmp = BRAIN_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(existing, f, indent=2, default=str)
        os.replace(tmp, BRAIN_PATH)

    except Exception as e:
        pass  # Never crash the bot on brain save failure


def load_brain():
    """Load brain.json on startup. Returns (status_string, hist_list)."""
    if not os.path.exists(BRAIN_PATH):
        return "No brain file — starting fresh", []

    try:
        with open(BRAIN_PATH) as f:
            brain = json.load(f)

        if brain.get("version", 0) < 3:
            return "Brain file outdated — starting fresh", []

        hist = brain.get("contract_history", [])
        with contract_history_lock:
            contract_history.clear()
            for h in hist[-100:]:
                contract_history.append(h)

        saved_thr = brain.get("adaptive_thresholds", {})
        with ADAPTIVE_LOCK:
            for k, v in saved_thr.items():
                if k in ADAPTIVE_THRESHOLDS:
                    ADAPTIVE_THRESHOLDS[k] = v
            ADAPTIVE_WIN_RATES.update(brain.get("win_rates", {}))
            ADAPTIVE_SAMPLE_N.update(brain.get("sample_ns", {}))

        saved_gran = brain.get("granular_stats", {})
        with GRANULAR_LOCK:
            GRANULAR_STATS.update(saved_gran)

        saved_regime = brain.get("session_regime", "unknown")
        with regime_lock:
            global session_regime
            session_regime = saved_regime

        saved_arches = brain.get("archetype_stats", {})
        with archetype_lock:
            archetype_stats.update(saved_arches)

        # Rebuild pattern index
        rebuild_pattern_index(hist)

        total    = brain.get("contracts_total", len(hist))
        saved_at = brain.get("saved_at", "?")[:16].replace("T", " ")
        n_lags   = len(brain.get("lag_measurements", []))
        edge_s   = brain.get("edge_stats", {})
        hit_r    = edge_s.get("hit_rate")
        hit_str  = f" | hit rate {hit_r:.0%}" if hit_r else ""
        return (f"Brain v{BRAIN_VERSION}: {total} contracts · "
                f"{len(hist)} loaded{hit_str} · saved {saved_at}", hist)

    except Exception as e:
        return f"Brain load error: {e}", []


def get_contract_history() -> list:
    with contract_history_lock:
        return list(contract_history)


def add_contract(contract: dict):
    """Add or update a contract in history and rebuild index."""
    with contract_history_lock:
        # Update existing entry if ticker already present (e.g. autopsy enriching it)
        ticker = contract.get("ticker")
        for i, h in enumerate(contract_history):
            if h.get("ticker") == ticker:
                contract_history[i] = {**h, **contract}
                hist = list(contract_history)
                break
        else:
            contract_history.append(contract)
            hist = list(contract_history)

    rebuild_pattern_index(hist)

    # Update archetype stats
    arch  = contract.get("archetype", "unknown")
    has_e = bool(contract.get("earliest_edge_type"))
    update_archetype_stats(arch, has_e, contract.get("earliest_edge_type"))

    return hist  # return for CPE rebuild by caller
