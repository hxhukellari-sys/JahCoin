"""
management_engine.py — JahCoin BTC 15M
System B: Management Engine.

ONE job: given an open position, do we keep it, weaken it, or exit?

Outputs ONLY:
  HOLD        — thesis intact, stay in position
  WEAKEN      — thesis showing stress, reduce confidence / be ready to exit
  EXIT        — exit immediately
  STAY FLAT   — no position, no signal to enter (System A's job)

Inputs:
  - MarketState (live observations)
  - Current position ("FLAT" | "LONG_YES" | "LONG_NO")
  - Thesis state (built at entry, checked each tick)
  - Safety state

No entry logic. No opening call. No CPE entry decisions.
No FINAL-MIN settlement direction.

System B DOES use final-minute projection for EXIT decisions only —
because protecting an open trade near close is management, not entry.
"""

import threading
from dataclasses import dataclass, field
from typing import Optional, Tuple
from datetime import timedelta

from config import (
    THESIS_BREAK_LEVEL_YES, THESIS_BREAK_LEVEL_NO,
    THESIS_WEAKEN_ODDS_DROP, THESIS_BREAK_ODDS_DROP,
    ODDS_COLLAPSE_15S, ODDS_SURGE_15S, ODDS_COLLAPSE_30S, ODDS_SURGE_30S,
    RISK_ACCOUNT_SIZE, RISK_MAX_PCT_PER_TRADE, RISK_DAILY_LOSS_LIMIT,
    RISK_CONSEC_LOSS_PAUSE, RISK_VOL_KILL_DOLLARS, RISK_VOL_KILL_WINDOW,
    CONTRACTS_PER_TRADE, KALSHI_FEE_RATE,
)
from market_state import MarketState, now_utc

# ─────────────────────────────────────────────────────────────────
# OUTPUT DATACLASS
# ─────────────────────────────────────────────────────────────────
@dataclass
class ManagementSignal:
    """
    System B output. Always one of: HOLD / WEAKEN / EXIT / STAY FLAT
    """
    action:    str  = "STAY FLAT"
    urgency:   str  = "LOW"        # "LOW" | "MEDIUM" | "HIGH" | "CRITICAL"
    why:       str  = ""
    color:     str  = "#9CA3AF"    # hex for UI
    thesis_ok: bool = True

    def is_exit(self) -> bool:
        return self.action == "EXIT"

    def is_hold(self) -> bool:
        return self.action == "HOLD"


# ─────────────────────────────────────────────────────────────────
# THESIS STATE
# ─────────────────────────────────────────────────────────────────
@dataclass
class ThesisState:
    """Built at entry, checked every tick."""
    position:     str             # "LONG_YES" | "LONG_NO"
    entry_price:  float
    entry_line:   float
    entry_dist:   float
    entry_time:   object          # datetime
    entry_yes_ask: Optional[float]
    entry_phase:  str
    direction:    str             # "UP" | "DOWN"


def build_thesis(ms: MarketState, position: str) -> Optional[ThesisState]:
    if position == "FLAT" or ms.price is None or ms.line is None:
        return None
    direction = "UP" if position == "LONG_YES" else "DOWN"
    return ThesisState(
        position=position,
        entry_price=ms.price,
        entry_line=ms.line,
        entry_dist=ms.spot_dist or 0,
        entry_time=ms.ts,
        entry_yes_ask=ms.yes_ask,
        entry_phase=ms.phase,
        direction=direction,
    )


# ─────────────────────────────────────────────────────────────────
# ODDS ALARM
# ─────────────────────────────────────────────────────────────────
def check_odds_alarm(ms: MarketState, position: str) -> Tuple[str, str]:
    """
    Returns (alarm_state, reason).
    "NONE" | "COLLAPSE" | "SURGE" | "THESIS_BROKEN"
    """
    if position == "FLAT":
        return "NONE", ""

    oan = ms.oan
    d15 = oan.get("yes_15s_delta")
    d30 = oan.get("yes_30s_delta")
    y   = oan.get("yes_now")

    if d15 is None or d30 is None or y is None:
        return "NONE", ""

    if position == "LONG_YES":
        level_wrong = (y <= THESIS_BREAK_LEVEL_YES)
        accel       = d15 < 0 and d30 < 0 and d15 < d30
        if d15 <= ODDS_COLLAPSE_15S and level_wrong:
            return "THESIS_BROKEN", f"YES {y:.0f}¢ · {d15:.0f}¢/15s · flipping NO"
        if d15 <= ODDS_COLLAPSE_15S or (d30 <= ODDS_COLLAPSE_30S and accel):
            return "COLLAPSE", f"YES dropping {d15:.0f}¢/15s · {y:.0f}¢"
        if d30 <= ODDS_COLLAPSE_30S:
            return "COLLAPSE", f"YES {d30:.0f}¢/30s · {y:.0f}¢"

    elif position == "LONG_NO":
        level_wrong = (y >= THESIS_BREAK_LEVEL_NO)
        accel       = d15 > 0 and d30 > 0 and d15 > d30
        if d15 >= ODDS_SURGE_15S and level_wrong:
            return "THESIS_BROKEN", f"YES {y:.0f}¢ · +{d15:.0f}¢/15s · flipping YES"
        if d15 >= ODDS_SURGE_15S or (d30 >= ODDS_SURGE_30S and accel):
            return "SURGE", f"YES surging +{d15:.0f}¢/15s · {y:.0f}¢"
        if d30 >= ODDS_SURGE_30S:
            return "SURGE", f"YES +{d30:.0f}¢/30s · {y:.0f}¢"

    return "NONE", ""


# ─────────────────────────────────────────────────────────────────
# THESIS CHECK
# ─────────────────────────────────────────────────────────────────
def check_thesis(thesis: ThesisState, ms: MarketState) -> Tuple[str, str]:
    """
    Returns (status, reason): "ACTIVE" | "WEAKENING" | "BROKEN"
    """
    if thesis is None or ms.price is None or ms.line is None:
        return "NONE", ""

    warns = []; breaks = []
    is_yes = (thesis.position == "LONG_YES")

    # Line cross check
    if is_yes and ms.price < ms.line and ms.phase in ("MID","LATE","FINAL MINUTE"):
        breaks.append("Price crossed below line")
    elif not is_yes and ms.price > ms.line and ms.phase in ("MID","LATE","FINAL MINUTE"):
        breaks.append("Price crossed above line")

    # Odds alarm
    alarm, alarm_reason = check_odds_alarm(ms, thesis.position)
    if alarm == "THESIS_BROKEN":
        breaks.append(alarm_reason)
    elif alarm in ("COLLAPSE","SURGE"):
        warns.append(alarm_reason)

    # Signal flip check
    m60 = ms.m60 or 0
    if is_yes and m60 < -20:
        warns.append(f"Momentum flipped down ({m60:+.0f})")
    elif not is_yes and m60 > 20:
        warns.append(f"Momentum flipped up ({m60:+.0f})")

    # Structure deterioration
    if ms.structure == "fake_breakout":
        breaks.append("Structure: fake breakout")

    if breaks: return "BROKEN",   "Thesis broken: " + " · ".join(breaks[:2])
    if warns:  return "WEAKENING", "Thesis weakening: " + " · ".join(warns[:2])
    return "ACTIVE", "Thesis intact"


# ─────────────────────────────────────────────────────────────────
# SAFETY CHECKS
# ─────────────────────────────────────────────────────────────────
_safety_state = {
    "paused":         False,
    "vol_kill":       False,
    "daily_loss":     False,
    "consec_losses":  0,
    "session_pnl":    0.0,
    "reason":         "",
}
_safety_lock = threading.Lock()


def update_safety(session_pnl: float, consec_losses: int):
    with _safety_lock:
        _safety_state["session_pnl"]   = session_pnl
        _safety_state["consec_losses"] = consec_losses

        reasons = []
        if session_pnl <= RISK_DAILY_LOSS_LIMIT:
            _safety_state["daily_loss"] = True
            reasons.append(f"Daily loss ${session_pnl:.2f}")
        if consec_losses >= RISK_CONSEC_LOSS_PAUSE:
            reasons.append(f"{consec_losses} consecutive losses — cool down")

        paused = bool(reasons)
        _safety_state["paused"] = paused
        _safety_state["reason"] = " · ".join(reasons)


def check_vol_kill(price_buffer: list, now) -> bool:
    if len(price_buffer) < 5: return False
    cutoff  = now - timedelta(seconds=RISK_VOL_KILL_WINDOW)
    recent  = [p for t, p in price_buffer if t >= cutoff]
    if len(recent) < 5: return False
    rng = max(recent) - min(recent)
    return rng >= RISK_VOL_KILL_DOLLARS


def is_safety_paused() -> Tuple[bool, str]:
    with _safety_lock:
        return _safety_state["paused"], _safety_state["reason"]


# ─────────────────────────────────────────────────────────────────
# POSITION RISK CALC
# ─────────────────────────────────────────────────────────────────
def calc_position_risk(yes_ask: Optional[float],
                        no_ask:  Optional[float],
                        action:  str) -> Tuple[Optional[float], Optional[int], Optional[float]]:
    """Returns (risk_dollars, recommended_contracts, pct_of_account)."""
    max_risk = RISK_ACCOUNT_SIZE * RISK_MAX_PCT_PER_TRADE
    yes_sigs = {"ENTER YES","HOLD YES"}
    no_sigs  = {"ENTER NO","HOLD NO"}

    if action in yes_sigs and yes_ask is not None:
        cost = float(yes_ask)
    elif action in no_sigs and no_ask is not None:
        cost = float(no_ask)
    else:
        return None, None, None

    if cost <= 0: return None, None, None
    rec  = int(max_risk / cost)
    risk = rec * cost
    pct  = risk / RISK_ACCOUNT_SIZE * 100
    return round(risk, 2), rec, round(pct, 1)


# ─────────────────────────────────────────────────────────────────
# P&L TRACKING
# ─────────────────────────────────────────────────────────────────
def calc_pnl(signal: str, outcome: str,
             yes_ask: Optional[float], no_ask: Optional[float]) -> Tuple[Optional[float], Optional[bool]]:
    yes_sigs = {"ENTER YES","HOLD YES"}
    no_sigs  = {"ENTER NO","HOLD NO"}

    if signal in yes_sigs and yes_ask is not None:
        cost = float(yes_ask) * CONTRACTS_PER_TRADE
        correct = (outcome == "yes")
        if correct:
            gross  = 1.0 * CONTRACTS_PER_TRADE
            profit = (gross - cost) * (1 - KALSHI_FEE_RATE)
        else:
            profit = -cost
        return round(profit, 2), correct

    elif signal in no_sigs and no_ask is not None:
        cost = float(no_ask) * CONTRACTS_PER_TRADE
        correct = (outcome == "no")
        if correct:
            gross  = 1.0 * CONTRACTS_PER_TRADE
            profit = (gross - cost) * (1 - KALSHI_FEE_RATE)
        else:
            profit = -cost
        return round(profit, 2), correct

    return None, None


# ─────────────────────────────────────────────────────────────────
# MAIN ENTRY POINT
# ─────────────────────────────────────────────────────────────────
def evaluate(ms: MarketState, position: str,
             thesis: Optional[ThesisState],
             vol_kill_active: bool = False) -> ManagementSignal:
    """
    System B main function.

    Given live state + current position + thesis, produce a management signal.
    Stateless given inputs. Testable offline.
    """
    paused, pause_reason = is_safety_paused()

    # ── FLAT: no management to do ─────────────────────────────────
    if position == "FLAT":
        if paused:
            return ManagementSignal("STAY FLAT", "LOW",
                                    f"Trading paused: {pause_reason}",
                                    "#B45309", True)
        return ManagementSignal("STAY FLAT", "LOW", "No open position",
                                "#9CA3AF", True)

    # ── HAVE POSITION: check thesis ───────────────────────────────
    if thesis is None:
        # Shouldn't happen — but if thesis was never built, exit safely
        return ManagementSignal("EXIT", "HIGH",
                                "No thesis — cannot manage position safely",
                                "#ff0040", False)

    t_status, t_reason = check_thesis(thesis, ms)
    alarm, alarm_reason = check_odds_alarm(ms, position)

    is_yes = (position == "LONG_YES")

    # ── EXIT CONDITIONS ───────────────────────────────────────────
    # Thesis broken
    if t_status == "BROKEN":
        return ManagementSignal("EXIT", "CRITICAL",
                                f"⚡ {t_reason}", "#ff0040", False)

    # Odds alarm: thesis broken by market
    if alarm == "THESIS_BROKEN":
        return ManagementSignal("EXIT", "CRITICAL",
                                f"⚡ {alarm_reason}", "#ff0040", False)

    # Vol kill
    if vol_kill_active:
        return ManagementSignal("EXIT", "HIGH",
                                "Vol kill: extreme market volatility", "#ff0040", False)

    # Safety pause — if we're in a position, don't force exit (position was already entered)
    # But flag as WEAKEN to be ready
    if paused:
        return ManagementSignal("WEAKEN", "MEDIUM",
                                f"Safety pause — prepare to exit: {pause_reason}",
                                "#B45309", False)

    # Signal fully flipped (signal says opposite direction)
    # Checked via odds: if LONG_YES and YES has completely repriced to <30¢
    yes_now = ms.oan.get("yes_now")
    if is_yes and yes_now is not None and yes_now < 25:
        return ManagementSignal("EXIT", "HIGH",
                                f"Market has fully repriced: YES at {yes_now:.0f}¢",
                                "#ff0040", False)
    elif not is_yes and yes_now is not None and yes_now > 75:
        return ManagementSignal("EXIT", "HIGH",
                                f"Market has fully repriced: YES at {yes_now:.0f}¢",
                                "#ff0040", False)

    # Final minute: if in the money, protect it
    if ms.phase == "FINAL MINUTE":
        if (is_yes and ms.above_line()) or (not is_yes and ms.below_line()):
            return ManagementSignal("HOLD", "LOW",
                                    "Final minute — in the money · protect",
                                    "#059669", True)
        else:
            return ManagementSignal("EXIT", "HIGH",
                                    "Final minute — wrong side of line",
                                    "#ff0040", False)

    # ── WEAKEN CONDITIONS ─────────────────────────────────────────
    if t_status == "WEAKENING":
        return ManagementSignal("WEAKEN", "MEDIUM",
                                f"⚠ {t_reason}", "#B45309", True)

    if alarm in ("COLLAPSE","SURGE"):
        return ManagementSignal("WEAKEN", "MEDIUM",
                                f"⚠ {alarm_reason}", "#B45309", True)

    # ── HOLD ──────────────────────────────────────────────────────
    return ManagementSignal("HOLD", "LOW",
                            "Thesis intact · stay in", "#059669", True)
