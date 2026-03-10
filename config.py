"""
config.py — JahCoin BTC 15M
Single source of truth for all constants, thresholds, polling intervals,
risk rules, and feature flags.

To change a threshold: edit here. Nothing else needs to change.
"""

import os
import threading

# ─────────────────────────────────────────────────────────────────
# PATHS
# ─────────────────────────────────────────────────────────────────
BASE_DIR   = os.path.dirname(os.path.abspath(__file__))
LOG_DIR    = os.path.join(BASE_DIR, "logs")
BRAIN_PATH = os.path.join(LOG_DIR, "brain.json")
BRAIN_VERSION = 4   # bump when schema changes incompatibly

os.makedirs(LOG_DIR, exist_ok=True)

# ─────────────────────────────────────────────────────────────────
# DATA SOURCES
# ─────────────────────────────────────────────────────────────────
COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"
KRAKEN_WS_URL   = "wss://ws.kraken.com/v2"
BITSTAMP_WS_URL = "wss://ws.bitstamp.net"
GEMINI_WS_URL   = "wss://api.gemini.com/v1/marketdata/BTCUSD"
ITBIT_REST_URL  = "https://api.itbit.com/v1/markets/XBTUSD/trades"

KALSHI_URL        = "https://api.elections.kalshi.com/trade-api/v2/markets?series_ticker=KXBTC15M&status=open"
KALSHI_MARKET_URL = "https://api.elections.kalshi.com/trade-api/v2/markets/{ticker}"

# ─────────────────────────────────────────────────────────────────
# POLLING INTERVALS (seconds)
# ─────────────────────────────────────────────────────────────────
PUBLISHER_INTERVAL      = 0.25   # 250ms — inner publisher loop
PUBLISHER_INTERVAL_S    = 0.25   # alias used in kalshi_app
KALSHI_POLL_NORMAL      = 2.0    # was 5s — faster baseline
KALSHI_POLL_MIDCONTRACT = 1.0    # <5 min left
KALSHI_POLL_LATE        = 0.5    # <2 min left
TICK_LOG_INTERVAL       = 1.0    # disk write throttle (seconds)
PATH_SNAPSHOT_INTERVAL  = 1.0    # contract path recorder interval
BRAIN_AUTOSAVE_INTERVAL = 180    # 3 min (was 5)
GHOST_CHECK_INTERVAL    = 30     # check ghost status every 30s
CPE_REBUILD_INTERVAL    = 300    # rebuild CPE table every 5 min

# ─────────────────────────────────────────────────────────────────
# PRICE / ANALYTICS WINDOWS
# ─────────────────────────────────────────────────────────────────
VWAP_WINDOW_SECONDS    = 60
MAX_TRADE_AGE_SECONDS  = 30
BRTI_BUFFER_LEN        = 60    # seconds of prices for b60
SPARK_BUFFER_LEN       = 120   # 2 min sparkline
PRICE_HISTORY_MINUTES  = 15
CLOCK_OFFSET_SECS      = 2     # safety buffer vs Kalshi close time

# ─────────────────────────────────────────────────────────────────
# PHASE BOUNDARIES (seconds remaining)
# ─────────────────────────────────────────────────────────────────
PHASE_EARLY_SECS     = 600   # >10 min left  = EARLY
PHASE_MID_SECS       = 180   # >3 min left   = MID
PHASE_LATE_SECS      = 60    # >1 min left   = LATE
                              # <=1 min left  = FINAL MINUTE

# Minimum distance from line before ANY signal fires
MIN_DIST = {
    "EARLY":        25.0,
    "MID":          20.0,
    "LATE":         12.0,
    "FINAL MINUTE":  8.0,
    "NO CLOCK":     20.0,
}

# ─────────────────────────────────────────────────────────────────
# ENTRY ENGINE (System A) THRESHOLDS
# ─────────────────────────────────────────────────────────────────
# Opening call: minimum evidence score to commit a direction at t=0
OPENING_CALL_MIN_EVIDENCE    = 2.0   # total bull/bear pts required
OPENING_CALL_MIN_CONF        = 45    # minimum confidence to output a call

# Opening call invalidation
OPENING_CALL_WRONG_SIDE_SECS = 10    # seconds on wrong side before invalidating

# CPE thresholds
CPE_MIN_EDGE    = 0.12   # 12pp edge vs Kalshi minimum
CPE_MIN_SAMPLES = 25     # minimum bucket samples before trusting

# Short-horizon CPE targets (seconds after signal)
CPE_HORIZON_SECS = [30, 60, 120]

# Pattern matching
PATTERN_MIN_SCORE     = 4    # minimum similarity score to count as a match
PATTERN_MIN_MATCHES   = 2    # minimum matches before using pattern signal
PATTERN_RECENT_BOOST  = 3    # last 3 matches all agree → +8 conf

# Rollover predictor
ROLLOVER_MIN_CONF    = 45    # minimum rollover confidence to use in opening call
ROLLOVER_STRONG_CONF = 65    # threshold for "strong" rollover signal

# Early call confidence thresholds
EC_CONFIDENT    = 70    # confident early call
EC_MODERATE     = 55    # moderate early call
EC_UNCERTAIN    = 35    # uncertain / wait

# Signal debounce
DEBOUNCE_SECS = 12      # signal must persist this long before promoting

# ─────────────────────────────────────────────────────────────────
# MANAGEMENT ENGINE (System B) THRESHOLDS
# ─────────────────────────────────────────────────────────────────
# Thesis build / check
THESIS_STALE_SECS         = 30    # rebuild thesis after this many seconds
THESIS_BREAK_LINE_DIST    = 0     # price must cross LINE to break thesis
THESIS_WEAKEN_ODDS_DROP   = 6     # YES drops 6¢/30s → weakening
THESIS_BREAK_ODDS_DROP    = 10    # YES drops 10¢/30s → broken
THESIS_BREAK_LEVEL_YES    = 35    # YES at 35¢ → market says NO (thesis break for LONG_YES)
THESIS_BREAK_LEVEL_NO     = 65    # YES at 65¢ → market says YES (thesis break for LONG_NO)

# Odds alarm thresholds
ODDS_COLLAPSE_15S  = -4    # ¢/15s YES falling = collapse
ODDS_SURGE_15S     =  4    # ¢/15s YES rising = surge
ODDS_COLLAPSE_30S  = -6    # ¢/30s YES falling = medium alarm
ODDS_SURGE_30S     =  6    # ¢/30s YES rising = medium alarm

# Vol kill
RISK_VOL_KILL_DOLLARS = 150.0   # if BTC moves $150 in RISK_VOL_KILL_WINDOW seconds
RISK_VOL_KILL_WINDOW  = 120

# ─────────────────────────────────────────────────────────────────
# RISK / P&L
# ─────────────────────────────────────────────────────────────────
RISK_ACCOUNT_SIZE       = 1000.0
RISK_MAX_PCT_PER_TRADE  = 0.02    # 2% max per trade
RISK_DAILY_LOSS_LIMIT   = -50.0
RISK_CONSEC_LOSS_PAUSE  = 3
CONTRACTS_PER_TRADE     = 100
KALSHI_FEE_RATE         = 0.07    # 7% fee on winnings

# ─────────────────────────────────────────────────────────────────
# SCALP THRESHOLDS (legacy, demoted to info track)
# ─────────────────────────────────────────────────────────────────
SCALP_DEVIATION_MIN   = 12.0
SCALP_DEVIATION_GOOD  = 20.0
SCALP_DEVIATION_GREAT = 35.0
SCALP_CONFIRM_M15     = 5.0
SCALP_MOMENTUM_15S    = 8.0
SCALP_MOMENTUM_60S    = 15.0
ODDS_IMBALANCE_FLOOR  = 20.0

# ─────────────────────────────────────────────────────────────────
# ADAPTIVE THRESHOLDS (tuned by win-rate learner)
# ─────────────────────────────────────────────────────────────────
ADAPTIVE_THRESHOLDS = {
    "scalp_mid":  6,
    "scalp_late": 5,
    "hold_early": 8,
    "hold_mid":   7,
    "hold_late":  6,
}
ADAPTIVE_LOCK      = threading.Lock()
ADAPTIVE_WIN_RATES = {}
ADAPTIVE_SAMPLE_N  = {}

# ─────────────────────────────────────────────────────────────────
# CONTRACT ARCHETYPES
# ─────────────────────────────────────────────────────────────────
ARCHETYPES = [
    "breakout_up",       # opens above line, holds and extends
    "breakout_down",     # opens below line, holds and extends
    "compression",       # price tight to line, no clear direction
    "fake_breakout",     # breaks one way, reverses back
    "mean_reversion",    # large opening gap that closes toward line
    "trend_continuation",# continues prior contract's direction
    "late_reversal",     # direction correct early, flips late
    "chaotic_chop",      # both sides, multiple line crosses
    "unknown",
]

# ─────────────────────────────────────────────────────────────────
# FEATURE FLAGS
# ─────────────────────────────────────────────────────────────────
FEATURE_CPE_ENABLED         = True
FEATURE_PATTERN_MATCH       = True
FEATURE_OPENING_CALL        = True
FEATURE_AUTOPSY             = True
FEATURE_ASYNC_IO            = True   # async write queue for disk I/O
FEATURE_BAYESIAN_UPDATE     = True   # live Bayesian updates on opening prior

# ENABLE_ aliases (kalshi_app uses this prefix)
ENABLE_PATTERN_MATCH   = FEATURE_PATTERN_MATCH
ENABLE_CPE             = FEATURE_CPE_ENABLED
ENABLE_OPENING_CALL    = FEATURE_OPENING_CALL
ENABLE_AUTOPSY         = FEATURE_AUTOPSY

# ─────────────────────────────────────────────────────────────────
# UI THEME
# ─────────────────────────────────────────────────────────────────
BG           = "#F7F8FA"
BG_CARD      = "#FFFFFF"
BG_CARD2     = "#F3F4F6"
BG_PANEL     = "#EAEDF1"
BORDER       = "#E3E6EB"
BORDER_BRIGHT= "#CBD0D8"

TEXT_1       = "#1F2937"
TEXT_2       = "#6B7280"
TEXT_3       = "#9CA3AF"
TEXT_LABEL   = "#374151"

GREEN        = "#059669"
GREEN_DIM    = "#D1FAE5"
GREEN_BADGE  = "#ECFDF5"
RED          = "#DC2626"
RED_DIM      = "#FEE2E2"
RED_BADGE    = "#FEF2F2"
AMBER        = "#B45309"
AMBER_BADGE  = "#FFFBEB"
BLUE         = "#2563EB"
BLUE_DIM     = "#DBEAFE"
BLUE_BADGE   = "#EFF6FF"
CYAN         = "#0891B2"
PURPLE       = "#7C3AED"
GOLD         = "#92400E"
GOLD_DIM     = "#FEF3C7"
GOLD_BRIGHT  = "#F59E0B"
PLATINUM     = "#6B7280"

SIGNAL_COLOR = {
    "ENTER YES":  GREEN,
    "HOLD YES":   GREEN,
    "ENTER NO":   RED,
    "HOLD NO":    RED,
    "WEAKEN":     AMBER,
    "EXIT":       "#ff0040",
    "WAIT":       AMBER,
    "STAY FLAT":  TEXT_3,
}

PHASE_COLOR = {
    "EARLY": BLUE, "MID": AMBER,
    "LATE": "#EA580C", "FINAL MINUTE": RED, "NO CLOCK": TEXT_3,
}

CONF_LABEL = {
    (0,  35):  ("Very weak",   TEXT_3),
    (35, 50):  ("Weak",        AMBER),
    (50, 65):  ("Moderate",    AMBER),
    (65, 78):  ("Strong",      GREEN),
    (78, 100): ("Very strong", GREEN),
}

def conf_label(conf):
    for (lo, hi), (lbl, col) in CONF_LABEL.items():
        if lo <= conf < hi:
            return lbl, col
    return "—", TEXT_3

FONT_MONO = "Menlo"
FONT_UI   = "SF Pro Text"
FONT_NUM  = "Menlo"        # alias — numeric displays use monospace
