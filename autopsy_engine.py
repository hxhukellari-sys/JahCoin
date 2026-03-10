"""
autopsy_engine.py — JahCoin BTC 15M
Post-contract analysis engine.

After every contract closes, this runs in a background thread.
It receives the full second-by-second path and produces:

  1. Archetype classification (what kind of contract was this?)
  2. Earliest edge detection (when was the first tradable opportunity?)
  3. First tell extraction (what signal appeared first?)
  4. Failure reason (if the bot was wrong, why?)
  5. Short-horizon edge metrics (favorable move after signal)
  6. Pattern fingerprint (for similarity matching)

This is the "film analyst" module.
"""

import statistics
import threading
from typing import Optional, List, Dict, Any, Tuple

from config import ARCHETYPES, CPE_HORIZON_SECS

# ─────────────────────────────────────────────────────────────────
# ARCHETYPE CLASSIFICATION
# ─────────────────────────────────────────────────────────────────
def classify_archetype(path: List[dict], line: float,
                        opening_gap: Optional[float]) -> str:
    """
    Classify what kind of contract this was from its full path.

    Archetypes:
      breakout_up      — opened above line, stayed above, extended
      breakout_down    — opened below line, stayed below, extended
      compression      — price stayed near line (dist < 25 most of the time)
      fake_breakout    — large gap that closed back toward line
      mean_reversion   — opened far from line, ended near line
      trend_continuation — same direction as prior contract, extended
      late_reversal    — correct direction early, flipped in last 3 min
      chaotic_chop     — multiple line crosses, no clear direction
      unknown
    """
    if not path or line is None:
        return "unknown"

    dists    = [s.get("dist") for s in path if s.get("dist") is not None]
    prices   = [s.get("price") for s in path if s.get("price") is not None]
    secs_rem = [s.get("secs_left") for s in path if s.get("secs_left") is not None]

    if not dists or not prices:
        return "unknown"

    # Count line crosses (direction flips)
    line_cross_count = 0
    above_count = sum(1 for d in dists if d > 0)
    below_count = sum(1 for d in dists if d < 0)
    total = len(dists)

    sides = [1 if d > 0 else -1 for d in dists]
    for i in range(1, len(sides)):
        if sides[i] != sides[i-1]:
            line_cross_count += 1

    opening_dist  = dists[0]  if dists else 0
    closing_dist  = dists[-1] if dists else 0
    max_dist      = max(abs(d) for d in dists)
    avg_abs_dist  = statistics.mean(abs(d) for d in dists)

    # Fraction of time spent above / below line
    above_frac = above_count / total if total > 0 else 0.5

    # Chaotic chop: many line crosses
    if line_cross_count >= 4:
        return "chaotic_chop"

    # Compression: price hugged line throughout
    if avg_abs_dist < 20 and max_dist < 40:
        return "compression"

    # Fake breakout: large opening gap but ended close to line
    if (opening_gap is not None and abs(opening_gap) > 30
            and abs(closing_dist) < abs(opening_gap) * 0.4):
        return "fake_breakout"

    # Late reversal: dominant direction first half != last 3 minutes
    if secs_rem:
        early_snaps = [s for s in path if (s.get("secs_left") or 0) > 180]
        late_snaps  = [s for s in path if (s.get("secs_left") or 0) <= 180]
        if early_snaps and late_snaps:
            early_dists = [s.get("dist",0) for s in early_snaps]
            late_dists  = [s.get("dist",0) for s in late_snaps]
            early_above = sum(1 for d in early_dists if d > 0) / len(early_dists)
            late_above  = sum(1 for d in late_dists  if d > 0) / len(late_dists)
            if abs(early_above - late_above) > 0.6:
                return "late_reversal"

    # Mean reversion: opened far, ended near
    if (opening_gap is not None and abs(opening_gap) > 50
            and abs(closing_dist) < 25):
        return "mean_reversion"

    # Breakout up: price above line most of the time
    if above_frac > 0.75 and closing_dist > 20:
        return "breakout_up"

    # Breakout down: price below line most of the time
    if above_frac < 0.25 and closing_dist < -20:
        return "breakout_down"

    # Trend continuation: check prev_dir in fingerprint — done by caller
    return "unknown"


# ─────────────────────────────────────────────────────────────────
# EARLIEST EDGE DETECTION
# ─────────────────────────────────────────────────────────────────
def find_earliest_edge(path: List[dict], outcome: str,
                        line: float) -> Tuple[Optional[str], Optional[int]]:
    """
    Find the earliest point in the contract where a profitable trade existed.

    Profitable = if you entered at this moment in the correct direction,
    did price move favorably by at least 5¢ in odds before adverse move?

    Returns (edge_type, secs_into_contract) or (None, None)
    edge_type: "early_YES_edge" | "early_NO_edge" | None
    """
    if not path or outcome not in ("yes","no") or line is None:
        return None, None

    correct_above = (outcome == "yes")  # YES wins if price above line at close

    for i, snap in enumerate(path):
        secs_left  = snap.get("secs_left", 0) or 0
        yes_ask    = snap.get("yes_ask")
        price      = snap.get("price")
        dist       = snap.get("dist")

        if yes_ask is None or price is None: continue

        # Only look in EARLY / MID phase (profitable window)
        if secs_left < 180: break

        # Is this an entry point that would have been profitable?
        if correct_above and (dist is not None and dist > 20):
            # YES trade: price above line, check if odds were favorable
            future_snaps = path[i:i+30]  # next 30 snapshots (~30s)
            future_yes   = [s.get("yes_ask") for s in future_snaps if s.get("yes_ask")]
            if future_yes and max(future_yes) > yes_ask + 0.03:
                secs_into = max(0, 900 - secs_left)
                return "early_YES_edge", secs_into

        elif not correct_above and (dist is not None and dist < -20):
            # NO trade: price below line
            no_ask = snap.get("no_ask")
            if no_ask is None: continue
            future_snaps = path[i:i+30]
            future_no    = [s.get("no_ask") for s in future_snaps if s.get("no_ask")]
            if future_no and max(future_no) > no_ask + 0.03:
                secs_into = max(0, 900 - secs_left)
                return "early_NO_edge", secs_into

    return None, None


# ─────────────────────────────────────────────────────────────────
# FIRST TELL EXTRACTION
# ─────────────────────────────────────────────────────────────────
def extract_first_tell(path: List[dict], outcome: str) -> Optional[str]:
    """
    What was the first observable signal that predicted the final outcome?

    Checks (in order): odds velocity, price position, momentum direction.
    Returns a plain-English description of the first tell.
    """
    if not path or outcome not in ("yes","no"):
        return None

    correct_above = (outcome == "yes")

    for snap in path[:60]:  # first 60 seconds
        secs_left = snap.get("secs_left", 0) or 0
        if secs_left < 720: continue  # only look in first 3 minutes

        d15      = snap.get("yes_d15")
        d60      = snap.get("yes_d60")
        dist     = snap.get("dist")
        m60      = snap.get("m60")
        yes_ask  = snap.get("yes_ask")

        if d15 is None: continue

        if correct_above:
            if d60 and d60 > 8:
                return f"YES odds rising fast (+{d60:.0f}¢/60s)"
            if d15 and d15 > 4:
                return f"YES odds jumping (+{d15:.0f}¢/15s)"
            if dist and dist > 50:
                return f"Price ${dist:.0f} above line"
            if m60 and m60 > 20:
                return f"Strong up momentum ({m60:+.0f})"
        else:
            if d60 and d60 < -8:
                return f"YES odds collapsing ({d60:.0f}¢/60s)"
            if d15 and d15 < -4:
                return f"YES odds dropping ({d15:.0f}¢/15s)"
            if dist and dist < -50:
                return f"Price ${abs(dist):.0f} below line"
            if m60 and m60 < -20:
                return f"Strong down momentum ({m60:+.0f})"

    return "No early tell detected"


# ─────────────────────────────────────────────────────────────────
# FAILURE REASON
# ─────────────────────────────────────────────────────────────────
def extract_failure_reason(path: List[dict], entry_signal: str,
                            outcome: str, archetype: str) -> Optional[str]:
    """
    If the bot called wrong or missed the move, why?
    Returns a plain-English reason string.
    """
    if not entry_signal or entry_signal in ("WAIT","—",None):
        # Bot was silent — did a move happen?
        dists = [s.get("dist",0) for s in path if s.get("dist") is not None]
        if dists:
            max_move = max(abs(d) for d in dists)
            if max_move > 50:
                return f"Missed clean move ({max_move:.0f}pt) — bot was silent"
        return "No signal fired (correct: market was ambiguous)"

    signal_was_yes = "YES" in entry_signal
    outcome_was_yes = (outcome == "yes")

    if signal_was_yes == outcome_was_yes:
        return None  # correct

    # Wrong direction — why?
    reasons = []

    if archetype == "fake_breakout":
        reasons.append("fake breakout — opening gap reversed")
    if archetype == "late_reversal":
        reasons.append("late reversal — correct early, flipped last 3 min")
    if archetype == "chaotic_chop":
        reasons.append("chaotic chop — no clean direction")

    # Check if opening was ambiguous
    if path:
        opening_dist = abs(path[0].get("dist", 0) or 0)
        if opening_dist < 20:
            reasons.append("opened within $20 of line — low edge environment")

    # Check if odds were misleading
    early_yes = [s.get("yes_ask") for s in path[:30] if s.get("yes_ask")]
    late_yes  = [s.get("yes_ask") for s in path[-30:] if s.get("yes_ask")]
    if early_yes and late_yes:
        early_avg = sum(early_yes) / len(early_yes)
        late_avg  = sum(late_yes)  / len(late_yes)
        if signal_was_yes and late_avg < early_avg - 0.15:
            reasons.append(f"YES odds reversed (early {early_avg:.0%} → late {late_avg:.0%})")
        elif not signal_was_yes and late_avg > early_avg + 0.15:
            reasons.append(f"YES odds recovered (early {early_avg:.0%} → late {late_avg:.0%})")

    return " | ".join(reasons) if reasons else "direction misread"


# ─────────────────────────────────────────────────────────────────
# SHORT-HORIZON EDGE METRICS
# ─────────────────────────────────────────────────────────────────
def compute_short_horizon_edge(path: List[dict], signal_fired_secs_left: Optional[int],
                                 entry_signal: str, outcome: str) -> dict:
    """
    Compute how much favorable movement happened after the signal.

    Metrics:
      favorable_pct_30s  — odds change in right direction 30s after entry
      favorable_pct_60s  — 60s after entry
      hit_before_stop    — did a +10¢ move happen before a -6¢ adverse?
    """
    if (signal_fired_secs_left is None or not path
            or entry_signal in ("WAIT","—",None)):
        return {"favorable_pct_30s": None, "favorable_pct_60s": None,
                "hit_before_stop": None}

    signal_yes = "YES" in entry_signal

    # Find entry point in path
    entry_snap = None
    for snap in path:
        if (snap.get("secs_left") or 0) <= signal_fired_secs_left:
            entry_snap = snap
            break
    if entry_snap is None and path:
        entry_snap = path[0]

    entry_yes = entry_snap.get("yes_ask") if entry_snap else None
    if entry_yes is None:
        return {"favorable_pct_30s": None, "favorable_pct_60s": None,
                "hit_before_stop": None}

    # Snaps after entry
    remaining = [s for s in path
                 if (s.get("secs_left") or 900) <= (signal_fired_secs_left or 900)]

    def favorable_move(secs_after: int) -> Optional[float]:
        target_secs = max(0, (signal_fired_secs_left or 0) - secs_after)
        for s in remaining:
            if (s.get("secs_left") or 900) <= target_secs:
                y = s.get("yes_ask")
                if y is None: return None
                return (y - entry_yes) if signal_yes else (entry_yes - y)
        return None

    f30 = favorable_move(30)
    f60 = favorable_move(60)

    # Hit rate: did a +10¢ favorable move happen before -6¢ adverse?
    hit = None
    max_fav = -999; max_adv = -999
    for s in remaining[:120]:
        y = s.get("yes_ask")
        if y is None: continue
        if signal_yes:
            fav = y - entry_yes; adv = entry_yes - y
        else:
            fav = entry_yes - y; adv = y - entry_yes
        max_fav = max(max_fav, fav)
        max_adv = max(max_adv, adv)
        if max_fav >= 0.10:
            hit = True; break
        if max_adv >= 0.06:
            hit = False; break

    return {
        "favorable_pct_30s": round(f30, 3) if f30 is not None else None,
        "favorable_pct_60s": round(f60, 3) if f60 is not None else None,
        "hit_before_stop":   hit,
    }


# ─────────────────────────────────────────────────────────────────
# MAIN AUTOPSY ENTRY POINT
# ─────────────────────────────────────────────────────────────────
def run_autopsy(
    path: List[dict],
    ticker: str,
    line: float,
    opening_gap: Optional[float],
    outcome: str,                    # "yes" | "no" | "unknown"
    tracked_signal: Optional[str],   # first EARLY/MID signal
    signal_secs_left: Optional[int], # when that signal fired
    rollover_dir: Optional[str],
    opening_call_dir: Optional[str],
    prev_dir: Optional[str],
) -> dict:
    """
    Full post-contract analysis.
    Returns a dict suitable for storage in brain.contract_history.
    """
    if not path:
        return {"archetype": "unknown", "autopsy_ok": False}

    archetype = classify_archetype(path, line, opening_gap)

    # Trend continuation check
    if archetype == "unknown" and prev_dir:
        dists = [s.get("dist", 0) for s in path if s.get("dist") is not None]
        if dists:
            above_frac = sum(1 for d in dists if d > 0) / len(dists)
            if prev_dir == "UP"   and above_frac > 0.6 and outcome == "yes":
                archetype = "trend_continuation"
            elif prev_dir == "DOWN" and above_frac < 0.4 and outcome == "no":
                archetype = "trend_continuation"

    edge_type, edge_secs = find_earliest_edge(path, outcome, line)
    first_tell           = extract_first_tell(path, outcome)
    failure_reason       = extract_failure_reason(path, tracked_signal, outcome, archetype)
    horizon_edge         = compute_short_horizon_edge(path, signal_secs_left,
                                                       tracked_signal or "", outcome)

    # Was this bot's early call correct?
    early_correct = None
    if tracked_signal and tracked_signal not in ("WAIT","—",None):
        sig_yes     = "YES" in tracked_signal
        outcome_yes = (outcome == "yes")
        early_correct = "correct" if sig_yes == outcome_yes else "incorrect"

    # Was rollover prediction correct?
    rv_correct = None
    if rollover_dir in ("UP","DOWN") and outcome in ("yes","no"):
        rv_yes     = (rollover_dir == "UP")
        out_yes    = (outcome == "yes")
        rv_correct = "correct" if rv_yes == out_yes else "incorrect"

    # Opening call correct?
    oc_correct = None
    if opening_call_dir in ("UP","DOWN") and outcome in ("yes","no"):
        oc_correct = "correct" if (opening_call_dir=="UP") == (outcome=="yes") else "incorrect"

    # Path summary stats
    dists  = [s.get("dist",0)  for s in path if s.get("dist")  is not None]
    prices = [s.get("price",0) for s in path if s.get("price") is not None]
    max_above = max((d for d in dists if d > 0), default=0)
    max_below = min((d for d in dists if d < 0), default=0)

    return {
        # Identification
        "archetype":              archetype,
        "autopsy_ok":             True,
        # Edge
        "earliest_edge_type":     edge_type,
        "earliest_edge_secs":     edge_secs,
        "first_tell":             first_tell,
        "failure_reason":         failure_reason,
        # Short-horizon metrics
        "favorable_pct_30s":      horizon_edge.get("favorable_pct_30s"),
        "favorable_pct_60s":      horizon_edge.get("favorable_pct_60s"),
        "hit_before_stop":        horizon_edge.get("hit_before_stop"),
        # Accuracy
        "early_signal_correct":   early_correct,
        "rollover_correct":       rv_correct,
        "opening_call_correct":   oc_correct,
        # Fingerprint fields (for pattern matching)
        "fp_gap_dir":    "above" if (opening_gap and opening_gap > 0) else "below",
        "fp_gap_bucket": _gap_bucket_local(opening_gap),
        "fp_prev_dir":   prev_dir or "",
        # Path summary
        "line_cross_count":       _count_line_crosses(dists),
        "max_above_line":         round(max_above, 1),
        "max_below_line":         round(abs(max_below), 1),
        "path_length":            len(path),
    }


def _gap_bucket_local(dist: Optional[float]) -> str:
    if dist is None: return "?"
    d = abs(dist)
    if d < 20: return "tiny"
    if d < 50: return "small"
    if d < 100: return "medium"
    return "large"


def _count_line_crosses(dists: list) -> int:
    if len(dists) < 2: return 0
    sides = [1 if d > 0 else -1 for d in dists]
    return sum(1 for i in range(1, len(sides)) if sides[i] != sides[i-1])


# ─────────────────────────────────────────────────────────────────
# BACKGROUND RUNNER
# ─────────────────────────────────────────────────────────────────
import queue as _queue

_autopsy_queue: _queue.Queue = _queue.Queue(maxsize=50)


def enqueue_autopsy(kwargs: dict):
    """Called from main thread after contract close. Non-blocking."""
    try:
        _autopsy_queue.put_nowait(kwargs)
    except _queue.Full:
        pass


def autopsy_worker(on_complete):
    """
    Background thread: run autopsies without blocking the publisher.
    on_complete(ticker, result_dict) is called when done.
    """
    while True:
        try:
            kwargs = _autopsy_queue.get(timeout=2)
            result = run_autopsy(**kwargs)
            ticker = kwargs.get("ticker", "?")
            on_complete(ticker, result)
            _autopsy_queue.task_done()
        except _queue.Empty:
            continue
        except Exception:
            continue
