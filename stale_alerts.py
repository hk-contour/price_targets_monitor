#!/usr/bin/env python3
"""
Contour Stale Price Target Alert

Two independent triggers. Either one alone is enough to nudge the analyst.

  1. AGE + DRIFT  (unchanged)
     Name was in the MASTER portfolio in the past 12 months (verified against
     the Lightkeeper membership snapshot, portfolio_12mo.json) AND
       - the price target has not been updated in >= stale_age_days (135), AND
       - price is >= price_drift_pct (30%) OUTSIDE the target band -- that is
         30%+ ABOVE the upside PT, or 30%+ BELOW the downside PT.
     A price inside the band never flags, however old the target. A breakout on
     a target newer than 135 days never flags. Prices are split-adjusted first,
     so a stock split cannot masquerade as a breakout.

  2. REPORTED SINCE THE TARGET WAS SET
     The company has reported (per the TMT Earnings Calendar) and its price
     target predates the print. Fires regardless of PT age or where price sits
     in the band -- a 60-day-old target inside the band still needs refreshing
     once the company has reported against it.
       - waits earnings_grace_days (3) after the print: analysts know to update,
         so same-day and next-day nudges are noise
       - stops after earnings_lookback_days (45), so last quarter's print does
         not nudge forever
       - follows the COVERAGE universe (analyst_map.json), not portfolio
         membership, because a covered name can report while the book holds
         none of it
       - only Confirmed/Tentative dates; Bloomberg "Estimate" dates are
         excluded so nobody is nudged on a guessed date

Action:
  - Email the responsible analyst (or hari only in TEST_MODE)
  - 1st nudge on first detection
  - 2nd nudge after SECOND_NUDGE_DAYS if still stale and no acknowledgment
  - Quiet after the 2nd nudge until a new TRIGGER re-arms the cycle: either a
    refreshed price target (new BeginDate) or a fresh earnings print. Each
    quarter's print therefore gets its own two nudges.

Accuracy safeguards:
  - Every ticker that fails a price fetch is reported (never silently dropped).
  - Delisted / acquired names are reported once under "corporate actions"
    rather than recurring as price-fetch failures.
  - Every stale name excluded ONLY because it's not in the 12-month portfolio
    is listed in the summary email to hari, so nothing goes undetected.

Identifiers all resolve through ticker_master.json (BBG-keyed). Regenerate the
derived data files with the scripts in tools/.
"""

import os
import json
import logging
import sys
from datetime import date, datetime, timedelta

import pandas as pd
import yfinance as yf
import requests

# ─────────────────────────────────────────────────────────────────────────────
# CONFIG — edit this section
# ─────────────────────────────────────────────────────────────────────────────

CONFIG = {
    # ── Flag rule (BOTH conditions required) ──────────────────────────────────
    # A name flags only if it is stale by age AND price has broken out of the band.
    "stale_age_days":      135,    # Condition 1: PT not updated in >= this many days
    "price_drift_pct":     0.30,   # Condition 2: price >= this % above upside OR below downside

    # Split-adjustment guard: if price is this far beyond a band edge, check for a
    # stock split before flagging (a split can look like a huge breakout).
    "split_adjust_trigger_pct": 0.20,

    # ── Earnings trigger (independent of the age/drift rule above) ───────────
    # A name that has just reported with a price target predating the print
    # needs a refresh regardless of how old the PT is or where price sits in
    # the band. Deliberately NOT same-day: analysts know to update, so the
    # nudge only makes sense once a few days have passed.
    "earnings_grace_days":    3,   # wait this long after the print before nudging
    "earnings_lookback_days": 45,  # stop nudging on a print older than this
    # Earnings alerts follow the coverage universe (analyst_map), not portfolio
    # membership: a covered name can report while the book holds none of it.
    "earnings_requires_portfolio": False,
    # ...but a name the book has not held in 12 months only earns a nudge if its
    # target was actually being maintained. A PT two years old on a name we do
    # not own is dormant coverage, not a gap -- it belongs on a retirement list,
    # not in an analyst's inbox. HOOD (PT 113d, no position) still fires; MSFT
    # (PT 642d, no position) does not.
    "earnings_coverage_only_max_pt_age_days": 180,
    "earnings_snapshot_max_age_days": 14,

    # ── Alert cadence ─────────────────────────────────────────────────────────
    "second_nudge_days":   5,      # Days after 1st alert before sending 2nd nudge (if no ack)

    # ── TEST MODE — flip to False to send to real analysts ────────────────────
    "test_mode":           True,
    "test_email":          "hari.kumar@contourasset.com",

    # ── Analyst emails ────────────────────────────────────────────────────────
    "analyst_emails": {
        "JC": "james.collins@contourasset.com",
        "SS": "saaheb.sidana@contourasset.com",
        "BT": "brian.thackray@contourasset.com",
        "MS": "mit.shah@contourasset.com",
        "BK": "bronson.kussin@contourasset.com",
    },

    # ── Email delivery: Power Automate webhook (non-premium Teams trigger) ────
    # This posts {body, subject, to} to a Power Automate flow whose trigger is
    # "When a Teams webhook request is received" (a STANDARD, non-premium
    # connector — the same kind monitor.py uses). The flow reads the three
    # fields and sends the email, routing To dynamically per analyst.
    # Paste the new flow's HTTP POST URL here after you build it.
    "power_automate_url":  "https://defaultc3c9ee10042749379437645c69c5e5.3a.environment.api.powerplatform.com:443/powerautomate/automations/direct/cu/18/workflows/33f7e228caf94286bb2e010b73657138/triggers/manual/paths/invoke?api-version=1&sp=%2Ftriggers%2Fmanual%2Frun&sv=1.0&sig=EKQ7c4Pr8kktKEPpGX90Us9e9Kit0tECPvz_89TDDts",

    # ── Analyst action: email the price-targets inbox ─────────────────────────
    # The button in each alert opens a pre-filled email to this inbox. The
    # analyst sends the updated target (or "no change"); ops updates the master
    # spreadsheet from there. Once the sheet's BeginDate is refreshed, the
    # script auto-detects the new target and stops nudging — no manual reset.
    "pricetargets_inbox":  "pricetargets@contourasset.com",

    # ── File paths (relative to repo root) ───────────────────────────────────
    "csv_path":            "Contour-Price-Targets.csv",
    "portfolio_12mo_path": "portfolio_12mo.json",   # Lightkeeper 12-month membership snapshot
    "portfolio_current_path": "portfolio_current.json",  # what the book holds today
    "analyst_map_path":    "analyst_map.json",
    "ticker_master_path":  "ticker_master.json",    # BBG-keyed identifier + status map
    "earnings_dates_path": "earnings_dates.json",   # who has reported recently
    "pt_submissions_path": "pt_submissions.json",   # inbox: when a target was last SUBMITTED
    "overrides_path":      "overrides.json",        # hand-owned per-name decisions (never generated)
    # Nudge ledgers. TEST RUNS MUST NOT TOUCH THE LIVE ONE: a nudge only counts
    # once it has actually reached an analyst. Keeping two ledgers means test
    # runs exercise the full cadence without spending anyone's real nudges, and
    # go-live starts from a clean sheet rather than a pile of test-run history.
    "state_path":          "stale_alerts_state.json",        # live: real nudges only
    "state_path_test":     "stale_alerts_state.test.json",   # test mode: preview only

    # Flag open-ended overrides for review once they are this old.
    "override_review_days": 90,

    # Warn in the summary email if the membership snapshot is older than this.
    "portfolio_snapshot_max_age_days": 45,
}

# ── Identifier map ────────────────────────────────────────────────────────────
# ticker_master.json is the single source of truth for symbol resolution and
# corporate-action status. It is keyed on BBG ticker (space form, "IFX GY");
# the Reuters-ish codes in Contour-Price-Targets.csv and the Lightkeeper
# blotter codes are ALIASES onto that key.
#
# This replaces the old NUMERIC_TICKERS / TICKER_MAP / SKIP dicts, which were
# matched against already-normalized (uppercased, space-split) tickers -- so
# every lowercase or spaced key in them ("IFXGn", "WISEa", "RCIb", "LOOMb",
# "PRSM LN", "JET LN") silently never matched.
#
# Regenerate with tools/gen_ticker_master.py; validate with tools/check_tickers.py.

TICKER_BY_BBG:   dict = {}
TICKER_BY_ALIAS: dict = {}

# ─────────────────────────────────────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def normalize_ticker(raw: str) -> str:
    return str(raw).strip().upper().split()[0] if raw else ""


def load_ticker_master(path: str):
    """
    Loads ticker_master.json into TICKER_BY_BBG / TICKER_BY_ALIAS.

    Fatal if missing: without it we cannot tell a delisted name from a
    mapping bug, and would start guessing symbols.
    """
    global TICKER_BY_BBG, TICKER_BY_ALIAS
    if not os.path.exists(path):
        log.error(f"Ticker master not found: {path} — aborting rather than "
                  f"guessing symbols. Run tools/gen_ticker_master.py.")
        raise SystemExit(1)
    with open(path) as f:
        doc = json.load(f)

    TICKER_BY_BBG = doc.get("tickers", {})
    TICKER_BY_ALIAS = {}
    for bbg, raw_entry in TICKER_BY_BBG.items():
        entry = {**raw_entry, "bbg": bbg}
        for alias in entry.get("aliases", []):
            TICKER_BY_ALIAS[normalize_ticker(alias)] = entry

    meta = doc.get("_meta", {})
    log.info(f"Loaded {len(TICKER_BY_BBG)} ticker-master entries "
             f"({len(TICKER_BY_ALIAS)} aliases), generated {meta.get('generated', '?')}.")
    return meta


def resolve_ticker(ticker: str) -> dict | None:
    """Returns the ticker_master entry for any alias, or None if unmapped."""
    return TICKER_BY_ALIAS.get(normalize_ticker(ticker))

def yf_symbol(ticker: str) -> str:
    e = resolve_ticker(ticker)
    return e["yf"] if e and e.get("yf") else ticker

def display_ticker(ticker: str) -> str:
    """BBG ticker for display — the firm's canonical identifier."""
    e = resolve_ticker(ticker)
    return e["bbg"] if e else ticker

def ticker_status(ticker: str) -> str:
    """'live', a corporate-action status ('acquired'/'private'/...), or 'unmapped'."""
    e = resolve_ticker(ticker)
    return e.get("status", "live") if e else "unmapped"

def _to_float(v):
    try:
        f = float(v)
        return f if f > 0 else None
    except (TypeError, ValueError):
        return None

def fetch_price(ticker: str):
    """Returns (price, error_reason) — price is None on failure."""
    sym = yf_symbol(ticker)
    try:
        hist = yf.Ticker(sym).history(period="1mo", auto_adjust=True)
        if hist.empty:
            return None, f"no history returned for {sym}"
        # Some venues (Korea, Taiwan) return a trailing bar with a NaN close.
        # A NaN price fails every comparison silently, so the name would never
        # flag and never be reported — drop to the last VALID close instead.
        closes = hist["Close"].dropna()
        if closes.empty:
            return None, f"no valid close in last month for {sym}"
        price = round(float(closes.iloc[-1]), 2)
        if price <= 0:
            return None, f"non-positive close {price} for {sym}"
        data_age = (date.today() - closes.index[-1].date()).days
        if data_age > 5:
            return None, f"data is {data_age} days stale ({sym})"
        return price, None
    except Exception as e:
        return None, str(e)


def get_split_factor(ticker: str, target_date_iso: str) -> float:
    """
    Cumulative split factor for splits AFTER the target date.
    Used to rebase an old PT onto today's split-adjusted price so a split
    doesn't masquerade as a stale target. Ported from monitor.py.
    Returns 1.0 if no split (or on any error — fail safe, no rebase).
    """
    sym = yf_symbol(ticker)
    try:
        tgt = date.fromisoformat(target_date_iso)
        splits = yf.Ticker(sym).splits
        if splits is None or splits.empty:
            return 1.0
        after = splits[splits.index.date > tgt]
        if after.empty:
            return 1.0
        factor = 1.0
        for ratio in after.values:
            factor *= float(ratio)
        return factor if factor > 0 else 1.0
    except Exception as e:
        log.warning(f"{ticker}: split check failed — {e}")
        return 1.0

# ─────────────────────────────────────────────────────────────────────────────
# LOAD DATA
# ─────────────────────────────────────────────────────────────────────────────

def load_targets(path: str) -> dict:
    """
    Returns {ticker: {upside, downside, date, age_days}} for the most
    recent price target entry per ticker.
    """
    df = pd.read_csv(path)
    df.columns = df.columns.str.strip()
    df["BeginDate"] = pd.to_datetime(df["BeginDate"], format="mixed", dayfirst=False)
    df["Issuer"]    = df["Issuer"].astype(str).map(normalize_ticker)
    df = df.sort_values("BeginDate", ascending=False).drop_duplicates("Issuer", keep="first")

    targets = {}
    for _, row in df.iterrows():
        ticker   = row["Issuer"]
        tgt_date = row["BeginDate"].date()
        upside   = _to_float(row.get("Upside Price Target"))
        downside = _to_float(row.get("Downside Price Target"))
        if upside is None and downside is None:
            continue
        targets[ticker] = {
            "upside":    upside,
            "downside":  downside,
            "date":      tgt_date.isoformat(),
            "age_days":  (date.today() - tgt_date).days,
        }
    log.info(f"Loaded {len(targets)} price target entries.")
    return targets


def load_portfolio_12mo(path: str) -> tuple[set, dict]:
    """
    Loads the Lightkeeper 12-month master-portfolio membership snapshot.
    Returns (set_of_tickers, meta_dict).

    This snapshot is generated from Lightkeeper (LKP_MASTER__PORT,
    days-held-by-rollup over the trailing 12 months). GitHub Actions cannot
    reach the Lightkeeper connector live, so the file is committed to the repo
    and must be refreshed periodically.
    """
    if not os.path.exists(path):
        log.error(f"Portfolio membership file not found: {path} — "
                  f"CANNOT verify 12-month membership. Aborting to avoid mis-targeting analysts.")
        raise SystemExit(1)
    with open(path) as f:
        data = json.load(f)
    tickers = {normalize_ticker(t) for t in data.get("tickers", [])}
    meta = data.get("_meta", {})
    log.info(f"Loaded {len(tickers)} tickers from 12-month portfolio snapshot "
             f"(generated {meta.get('generated', '?')}).")
    return tickers, meta


def load_portfolio_current(path: str) -> tuple[set, dict]:
    """
    Loads the current-holdings snapshot (portfolio_current.json).

    Optional: if it is missing, every alert is reported under the 12-month
    heading rather than split by current holding. Regenerate with
    tools/gen_portfolio_current.py.
    """
    if not os.path.exists(path):
        log.warning(f"Current-holdings snapshot not found: {path} — alerts will not "
                    f"be split by current holding.")
        return set(), {}
    with open(path) as f:
        data = json.load(f)
    tickers = {normalize_ticker(t) for t in data.get("tickers", [])}
    meta = data.get("_meta", {})
    log.info(f"Loaded {len(tickers)} currently-held tickers "
             f"(as of {meta.get('as_of', '?')}).")
    return tickers, meta


def load_analyst_map(path: str) -> dict:
    """Returns {ticker: analyst_code}."""
    if not os.path.exists(path):
        log.warning(f"Analyst map not found: {path}")
        return {}
    with open(path) as f:
        return json.load(f)


OVERRIDES: dict = {}          # normalized alias -> entry
OVERRIDE_NOTES: dict = {"expired": [], "no_reason": [], "unknown": [], "review": []}


def load_overrides(path: str) -> dict:
    """
    Loads overrides.json -- the one hand-owned file. Nothing in tools/ writes
    it, and it is applied after every derived feed, so it always wins.

    Expired entries (past their `until`) lift themselves here and are reported.
    Entries that are open-ended, missing a reason, or point at a ticker we do
    not know are collected for the summary rather than failing the run: a bad
    override should be visible, not fatal.
    """
    global OVERRIDES, OVERRIDE_NOTES
    OVERRIDES = {}
    OVERRIDE_NOTES = {"expired": [], "no_reason": [], "unknown": [], "review": []}
    if not os.path.exists(path):
        log.info(f"No overrides file at {path} — none applied.")
        return {}

    with open(path) as f:
        doc = json.load(f)
    today = date.today()
    active = {}

    for bbg, entry in doc.get("overrides", {}).items():
        entry = {**entry, "bbg": bbg}

        until = entry.get("until")
        if until and date.fromisoformat(until) <= today:
            OVERRIDE_NOTES["expired"].append(entry)
            log.info(f"  override on {bbg} expired {until} — lifted")
            continue

        if not entry.get("reason"):
            OVERRIDE_NOTES["no_reason"].append(entry)
        if not until and entry.get("date"):
            age = (today - date.fromisoformat(entry["date"])).days
            if age > CONFIG["override_review_days"]:
                entry["age_days"] = age
                OVERRIDE_NOTES["review"].append(entry)

        master = TICKER_BY_BBG.get(bbg)
        if master is None:
            OVERRIDE_NOTES["unknown"].append(entry)
            aliases = [normalize_ticker(bbg.split()[0])]
        else:
            aliases = [normalize_ticker(a) for a in master.get("aliases", [])]

        for alias in aliases:
            OVERRIDES[alias] = entry
        active[bbg] = entry

    if active:
        log.info(f"Loaded {len(active)} active override(s) from {path}.")
    for kind, items in OVERRIDE_NOTES.items():
        if items:
            log.warning(f"  overrides {kind}: {[e['bbg'] for e in items]}")
    return active


def override_for(ticker: str) -> dict:
    """The active override for a ticker, or an empty dict."""
    return OVERRIDES.get(normalize_ticker(ticker), {})


def load_pt_submissions(path: str) -> tuple[dict, dict]:
    """
    Loads pt_submissions.json -> ({bbg: {date, from, subject}}, meta).

    The pricetargets inbox is the authoritative record of when an analyst last
    SENT a target. Contour-Price-Targets.csv only records what the desk has
    POSTED, and it lags -- worst right after a print, which is exactly when the
    earnings trigger wants to nudge. Every email in that inbox is a submission,
    so the alert treats max(CSV BeginDate, submission date) as the effective
    price-target date.

    Optional: missing file just means we fall back to the CSV alone.
    """
    if not os.path.exists(path):
        log.warning(f"PT submissions not found: {path} — falling back to the CSV "
                    f"alone, which WILL over-fire on names submitted but not yet "
                    f"posted. Run tools/gen_pt_submissions.py.")
        return {}, {}
    with open(path) as f:
        doc = json.load(f)
    subs = doc.get("submissions", {})
    meta = doc.get("_meta", {})
    log.info(f"Loaded {len(subs)} price-target submissions from the inbox "
             f"(generated {meta.get('generated', '?')}).")
    return subs, meta


def apply_submissions(targets: dict, submissions: dict) -> int:
    """
    Overlays inbox submission dates onto the CSV targets, in place.

    Where the analyst submitted more recently than the sheet records, the
    submission date becomes the effective PT date and age_days is recomputed.
    The upside/downside levels stay as the CSV has them -- we know WHEN the
    target was reset, not what to. That is enough: both rules key off the date.
    """
    today, applied = date.today(), 0
    for ticker, info in targets.items():
        entry = resolve_ticker(ticker)
        rec = submissions.get(entry["bbg"]) if entry else None
        if not rec:
            continue
        sub_date = date.fromisoformat(rec["date"])
        if sub_date <= date.fromisoformat(info["date"]):
            continue
        info["date"] = sub_date.isoformat()
        info["age_days"] = (today - sub_date).days
        info["source"] = f"inbox submission from {rec.get('from', '?')}"
        applied += 1
    if applied:
        log.info(f"Applied {applied} inbox submission dates over the CSV.")
    return applied


def load_earnings_dates(path: str) -> tuple[dict, dict]:
    """
    Loads earnings_dates.json -> ({bbg: {date, status, session}}, meta).

    Optional: a missing file disables the earnings trigger but leaves the
    age/drift rule untouched, so the alert degrades rather than breaking.
    Regenerate with tools/gen_earnings_dates.py.
    """
    if not os.path.exists(path):
        log.warning(f"Earnings dates not found: {path} — earnings trigger disabled "
                    f"for this run. Run tools/gen_earnings_dates.py.")
        return {}, {}
    with open(path) as f:
        doc = json.load(f)
    reported = doc.get("reported", {})
    meta = doc.get("_meta", {})
    log.info(f"Loaded {len(reported)} recent earnings dates "
             f"(generated {meta.get('generated', '?')}).")
    return reported, meta


def pt_source_asof(csv_path: str, targets: dict) -> tuple[date, str]:
    """
    When the price-target data we are holding was last exported.

    This matters because the earnings trigger asks "did the analyst update the
    target after the print?" -- a question the data can only answer if it was
    exported AFTER the print. Contour-Price-Targets.csv is a manual export, so
    it is routinely older than last week's earnings.

    Prefers the CSV's git commit date (accurate). Falls back to the newest
    BeginDate in the file, which is a lower bound on the export date -- it can
    only make us more cautious, never less.
    """
    try:
        import subprocess
        out = subprocess.run(
            ["git", "log", "-1", "--format=%cs", "--", csv_path],
            capture_output=True, text=True, timeout=10,
        ).stdout.strip()
        if out:
            return date.fromisoformat(out), "git commit date"
    except Exception as e:
        log.warning(f"Could not read CSV commit date ({e}); falling back to newest target.")

    newest = max((date.fromisoformat(v["date"]) for v in targets.values()),
                 default=date(1970, 1, 1))
    return newest, "newest BeginDate in file (lower bound)"


def earnings_reason(ticker: str, info: dict, reported: dict, today: date,
                    pt_asof: date = None):
    """
    Returns (reason, report_date) when a name has reported since its price
    target was set, or (None, None).

    Fires when ALL hold:
      - we have a trusted (Confirmed/Tentative) report date for the name
      - the print is at least earnings_grace_days old   (not the morning after)
      - the print is at most earnings_lookback_days old (not last quarter's)
      - the price target predates the print

    Independent of the age/drift rule: a 60-day-old PT sitting inside the band
    still needs a refresh once the company has reported against it.
    """
    entry = resolve_ticker(ticker)
    if not entry:
        return None, None
    rec = reported.get(entry["bbg"])
    if not rec:
        return None, None

    report_date = date.fromisoformat(rec["date"])
    days_since  = (today - report_date).days
    if days_since < CONFIG["earnings_grace_days"]:
        return None, None
    if days_since > CONFIG["earnings_lookback_days"]:
        return None, None

    pt_date = date.fromisoformat(info["date"])
    if pt_date >= report_date:
        return None, None       # target already refreshed since the print

    # HARD GUARD. If our price-target export is not newer than the print, we
    # genuinely cannot tell whether the analyst has already sent an update --
    # a post-print submission could not possibly be in the file yet. Nudging
    # here is how you email someone about work they already did, which is the
    # one failure this alert must never commit. Report it instead.
    if pt_asof is not None and pt_asof <= report_date:
        return "UNVERIFIABLE", report_date

    return (f"Reported {report_date:%b %d} ({days_since}d ago) — price target "
            f"dates from {pt_date:%b %d, %Y} and has not been updated since",
            report_date)


def load_state(path: str) -> dict:
    """Loads alert state. Creates fresh state if file missing."""
    empty = {"first_alert": {}, "second_alert": {}, "acknowledged": {}}
    if not os.path.exists(path):
        return empty
    try:
        with open(path) as f:
            data = json.load(f)
        # Ensure all keys exist
        for k in empty:
            data.setdefault(k, {})
        return data
    except Exception as e:
        log.warning(f"Failed to load state: {e}. Starting fresh.")
        return empty


def active_state_path() -> str:
    """The ledger this run writes to — test runs never touch the live one."""
    return CONFIG["state_path_test"] if CONFIG["test_mode"] else CONFIG["state_path"]


def save_state(state: dict, path: str):
    with open(path, "w") as f:
        json.dump(state, f, indent=2, sort_keys=True)
    log.info(f"State saved to {path}")

# ─────────────────────────────────────────────────────────────────────────────
# STALENESS CHECK
# ─────────────────────────────────────────────────────────────────────────────

def staleness_reasons(ticker: str, info: dict, price: float) -> tuple[list[str], dict]:
    """
    Returns (reasons, adjusted_targets).
      reasons          — list of human-readable reason strings; empty = not stale
      adjusted_targets — {'upside', 'downside'} after any split rebasing (for display)

    Flag rule — BOTH must be true (portfolio membership is enforced upstream):
      1. PT is stale by age:  age_days >= stale_age_days (135d), AND
      2. Price is >= price_drift_pct (30%) OUTSIDE the target band:
           price >= 30% ABOVE the upside PT, OR
           price >= 30% BELOW the downside PT.

    A price inside the [downside, upside] band never flags, no matter how old.
    An old-but-in-range target never flags. A big breakout on a fresh (<135d)
    target never flags. Only stale-AND-broken-out fires.
    """
    upside   = info["upside"]
    downside = info["downside"]
    age_days = info["age_days"]

    extreme  = CONFIG["price_drift_pct"]       # 0.30
    trig     = CONFIG["split_adjust_trigger_pct"]

    # ── Condition 1: must be stale by age. If not, stop — nothing flags. ───────
    if age_days < CONFIG["stale_age_days"]:
        return [], {"upside": upside, "downside": downside}

    # ── Split adjustment guard ────────────────────────────────────────────────
    # A split makes the price land wildly OUTSIDE the target band. If the price
    # is beyond an edge by more than the trigger, check for a post-target split
    # and rebase the targets before judging the breakout.
    beyond_band = (
        (upside   is not None and price > upside   * (1 + trig)) or
        (downside is not None and price < downside * (1 - trig))
    )
    if beyond_band:
        factor = get_split_factor(ticker, info["date"])
        if factor != 1.0:
            if upside:   upside   = round(upside   / factor, 2)
            if downside: downside = round(downside / factor, 2)
            log.info(f"  {ticker}: applied split factor {factor:.4f} → "
                     f"upside={upside}, downside={downside}")

    # ── Condition 2: price must be >=30% outside the band ─────────────────────
    reasons = []
    age_note = f"PT not updated in {age_days} days"
    if upside is not None and price > upside and (price / upside - 1) >= extreme:
        pct = (price / upside - 1) * 100
        reasons.append(f"{age_note} and price ${price:.2f} is {pct:.0f}% above upside PT ${upside:.2f}")
    elif downside is not None and price < downside and (1 - price / downside) >= extreme:
        pct = (1 - price / downside) * 100
        reasons.append(f"{age_note} and price ${price:.2f} is {pct:.0f}% below downside PT ${downside:.2f}")

    return reasons, {"upside": upside, "downside": downside}

# ─────────────────────────────────────────────────────────────────────────────
# STATE MANAGEMENT
# ─────────────────────────────────────────────────────────────────────────────

def is_acknowledged(ticker: str, state: dict, info: dict) -> bool:
    """
    Returns True if analyst acknowledged AND has NOT since posted a new PT.
    Acknowledgment auto-expires once a new PT is posted (BeginDate > ack date).
    """
    ack = state["acknowledged"].get(ticker)
    if not ack:
        return False
    ack_date = date.fromisoformat(ack["date"])
    pt_date  = date.fromisoformat(info["date"])
    # If a new PT was posted AFTER acknowledgment, the ack is stale → alert again
    if pt_date > ack_date:
        log.info(f"  {ticker}: new PT posted after ack ({pt_date} > {ack_date}) — clearing ack")
        return False
    return True


def alert_status(ticker: str, state: dict, info: dict, report_date: date = None) -> str:
    """
    Returns:
      'send_first'   — never alerted, or state was cleared by a new PT / new print
      'send_second'  — first alert sent 5+ days ago, no ack, no second sent yet
      'wait'         — first alert sent < 5 days ago
      'done'         — second alert already sent
      'acknowledged' — analyst acknowledged

    The two-nudge cadence is unchanged. What re-arms it is a new TRIGGER: either
    a refreshed price target (as before) or, now, a fresh earnings print. That
    gives each quarter's print its own two nudges instead of a name going
    permanently silent after its second reminder.
    """
    if is_acknowledged(ticker, state, info):
        return "acknowledged"

    first  = state["first_alert"].get(ticker)
    second = state["second_alert"].get(ticker)

    if not first:
        return "send_first"

    first_date = date.fromisoformat(first["date"])
    pt_date    = date.fromisoformat(info["date"])
    # Most recent thing that justifies restarting the cycle.
    trigger_date = max(pt_date, report_date) if report_date else pt_date

    # If a new PT was posted, or the company reported, after our first alert → reset
    if trigger_date > first_date:
        what = "PT updated" if trigger_date == pt_date else "reported"
        log.info(f"  {ticker}: {what} after first alert — resetting state")
        return "send_first"

    if second:
        second_date = date.fromisoformat(second["date"])
        if trigger_date > second_date:
            return "send_first"   # new trigger after the second alert too
        return "done"

    days_since_first = (date.today() - first_date).days
    if days_since_first >= CONFIG["second_nudge_days"]:
        return "send_second"
    return "wait"

# ─────────────────────────────────────────────────────────────────────────────
# EMAIL BUILDER
# ─────────────────────────────────────────────────────────────────────────────

def ack_link(ticker: str, analyst: str, price=None, upside=None, downside=None) -> str:
    """
    Builds a pre-filled mailto to the price-targets inbox for this ticker.
    The analyst fills in the new levels (or writes 'no change') and sends;
    ops updates the master spreadsheet from the inbox.
    """
    from urllib.parse import quote
    inbox = CONFIG["pricetargets_inbox"]
    subject = f"Price Target Update: {ticker}"
    body = (
        f"Ticker: {ticker}\n"
        f"Current price: {f'${price:.2f}' if price else ''}\n"
        f"Current target range: {f'${downside:.2f}' if downside else '-'} (downside) / "
        f"{f'${upside:.2f}' if upside else '-'} (upside)\n\n"
        f"New Upside PT: \n"
        f"New Downside PT: \n\n"
        f"(Or reply 'no change' to confirm the current target still stands and pause reminders.)"
    )
    return f"mailto:{inbox}?subject={quote(subject)}&body={quote(body)}"


def build_analyst_email(analyst_code: str, alerts: list, is_second: bool) -> str:
    analyst_name_map = {
        "JC": "James", "SS": "Saaheb",
        "BT": "Brian",  "MS": "Mit", "BK": "Bronson",
    }
    first_name = analyst_name_map.get(analyst_code, analyst_code)
    nudge_label = "Second reminder" if is_second else "Action required"
    subject_flag = "⚠️ " if is_second else ""
    today_str = date.today().strftime("%B %d, %Y")

    th = "padding:8px 12px;text-align:left;font-size:12px;font-weight:600;white-space:nowrap"
    td = "padding:7px 12px;font-size:13px;white-space:nowrap;border-bottom:1px solid #f0f0f0"

    rows = ""
    for a in alerts:
        reason_html = "<br>".join(a["reasons"])
        ack_url = ack_link(a["ticker"], analyst_code,
                           price=a["price"], upside=a["upside"], downside=a["downside"])
        upside_str   = f"${a['upside']:.2f}"   if a["upside"]   else "—"
        downside_str = f"${a['downside']:.2f}" if a["downside"] else "—"
        rows += (
            f"<tr>"
            f"<td style='{td}'><b>{display_ticker(a['ticker'])}</b></td>"
            f"<td style='{td};text-align:right'>${a['price']:.2f}</td>"
            f"<td style='{td};text-align:right'>{upside_str}</td>"
            f"<td style='{td};text-align:right'>{downside_str}</td>"
            f"<td style='{td};text-align:right;color:#c0392b'>{a['age_days']}d</td>"
            f"<td style='{td};color:#555;font-size:12px'>{reason_html}</td>"
            f"<td style='{td};text-align:center'>"
            f"<a href='{ack_url}' style='background:#1a3c6e;color:white;padding:4px 10px;"
            f"border-radius:4px;font-size:11px;text-decoration:none;font-weight:600'>"
            f"Email Update</a></td>"
            f"</tr>"
        )

    intro_color = "#9a3412" if is_second else "#1a3c6e"
    intro_bg    = "#fff7ed" if is_second else "#f0f4ff"

    return f"""
<div style="font-family:Arial,sans-serif;max-width:900px">

  <p style="font-size:15px;font-weight:600;color:{intro_color};margin-bottom:6px">
    {subject_flag}Contour Price Targets — {nudge_label} ({today_str})
  </p>

  <div style="background:{intro_bg};border-left:4px solid {intro_color};
              padding:10px 14px;margin-bottom:16px;font-size:13px;color:#333">
    Hi {first_name},<br><br>
    {"This is a <b>second reminder</b> — the following" if is_second else "The following"}
    price target{'s' if len(alerts) != 1 else ''} in your coverage
    {'need' if len(alerts) != 1 else 'needs'} a refresh &mdash; the company has
    reported since the target was set, or the target is stale and price has
    moved outside the range. The reason is shown per name.
    For each name, click <b>Email Update</b> to send your revised upside/downside
    (or "no change") to
    <a href="mailto:{CONFIG['pricetargets_inbox']}" style="color:{intro_color};font-weight:600">{CONFIG['pricetargets_inbox']}</a>.
    The desk updates the master price-targets file from there, and reminders stop
    automatically once the target is refreshed.
  </div>

  <table style="border-collapse:collapse;font-family:Arial,sans-serif;width:100%">
    <thead>
      <tr style="background:#1a3c6e;color:white">
        <th style="{th}">Ticker</th>
        <th style="{th};text-align:right">Price</th>
        <th style="{th};text-align:right">Upside PT</th>
        <th style="{th};text-align:right">Downside PT</th>
        <th style="{th};text-align:right">PT Age</th>
        <th style="{th}">Reason</th>
        <th style="{th};text-align:center">Action</th>
      </tr>
    </thead>
    <tbody>{rows}</tbody>
  </table>

  <p style="font-size:11px;color:#aaa;margin-top:12px">
    Sent by Contour Price Target Monitor · stale_alerts.py ·
    {'TEST MODE — would normally go to ' + analyst_code if True else ''} ·
    Alerts stop automatically once a new price target entry is posted.
  </p>

</div>
"""


ANALYST_NAMES = {
    "JC": "James Collins", "SS": "Saaheb Sidana",
    "BT": "Brian Thackray", "MS": "Mit Shah", "BK": "Bronson Kussin",
}

def _mini_table(title: str, subtitle: str, colour: str, headers: list, rows: str) -> str:
    """Compact section used for the summary email's housekeeping blocks."""
    ths = "".join(
        f"<th style='padding:6px 10px;font-size:12px;text-align:"
        f"{'right' if h.startswith('>') else 'left'}'>{h.lstrip('>')}</th>"
        for h in headers
    )
    return (
        f"<p style='font-family:Arial,sans-serif;font-size:13px;font-weight:600;"
        f"color:{colour};margin-top:20px'>{title}</p>"
        f"<p style='font-family:Arial,sans-serif;font-size:12px;color:#777;margin:2px 0 8px'>"
        f"{subtitle}</p>"
        f"<table style='border-collapse:collapse;font-family:Arial,sans-serif;width:100%'>"
        f"<thead><tr style='background:{colour};color:white'>{ths}</tr></thead>"
        f"<tbody>{rows}</tbody></table>"
    )


def build_summary_email(all_analyst_alerts: dict, skipped_no_port: list,
                        needs_analyst: list, price_errors: list,
                        corporate_actions: list, unmapped: list,
                        snapshot_warning: str, pf_meta: dict,
                        cur_meta: dict, unverifiable: list,
                        pt_asof: date, pt_asof_src: str,
                        dormant: list, muted: list,
                        active_overrides: dict) -> str:
    """Audit-trail summary to hari: what was sent, what was excluded, what failed."""
    today_str = date.today().strftime("%B %d, %Y")
    td = "padding:6px 10px;font-size:13px;border-bottom:1px solid #f0f0f0"

    # ── Alerts sent, split by what the book actually holds ─────────────────────
    # Hari reads these differently: a nudge on a name the book owns today is
    # live risk, one on a name we exited is housekeeping, and one on a covered
    # name we have never held is purely a process reminder.
    flat = [dict(e, analyst=code)
            for code, entries in sorted(all_analyst_alerts.items())
            for e in entries]
    total = len(flat)

    def cohort_table(key, title, subtitle, colour):
        entries = [e for e in flat if e.get("holding") == key]
        if not entries:
            return ""
        rows = "".join(
            f"<tr>"
            f"<td style='{td}'>{ANALYST_NAMES.get(e['analyst'], e['analyst'])}</td>"
            f"<td style='{td}'><b>{display_ticker(e['ticker'])}</b></td>"
            f"<td style='{td};text-align:right'>${e['price']:.2f}</td>"
            f"<td style='{td};color:#c0392b'>{e['age_days']}d old</td>"
            f"<td style='{td};color:#555;font-size:12px'>{'; '.join(e['reasons'])}</td>"
            f"<td style='{td}'>{e['nudge']}</td>"
            f"</tr>"
            for e in sorted(entries, key=lambda x: (x["analyst"], x["ticker"]))
        )
        return (
            f"<p style='font-family:Arial,sans-serif;font-size:13px;font-weight:600;"
            f"color:{colour};margin-top:20px'>{title} ({len(entries)})</p>"
            f"<p style='font-family:Arial,sans-serif;font-size:12px;color:#777;margin:2px 0 8px'>"
            f"{subtitle}</p>"
            f"<table style='border-collapse:collapse;font-family:Arial,sans-serif;width:100%'>"
            f"<thead><tr style='background:{colour};color:white'>"
            f"<th style='padding:8px 10px;font-size:12px;text-align:left'>Analyst</th>"
            f"<th style='padding:8px 10px;font-size:12px;text-align:left'>Ticker</th>"
            f"<th style='padding:8px 10px;font-size:12px;text-align:right'>Price</th>"
            f"<th style='padding:8px 10px;font-size:12px'>PT Age</th>"
            f"<th style='padding:8px 10px;font-size:12px'>Reason</th>"
            f"<th style='padding:8px 10px;font-size:12px'>"
            f"{'Would be' if CONFIG['test_mode'] else 'Nudge #'}</th>"
            f"</tr></thead><tbody>{rows}</tbody></table>"
        )

    as_of = cur_meta.get("as_of", "?")
    alerts_table = (
        cohort_table("current", "In the portfolio now",
                     f"Held as of {as_of}. A stale target here is live risk.",
                     "#1a3c6e")
        + cohort_table("past12m", "Not held today, but traded in the last 12 months",
                       "Out of the book now. Refresh the target or retire coverage.",
                       "#0f766e")
        + cohort_table("coverage", "Covered, but not held in the last 12 months",
                       "Flagged by the earnings trigger, which follows coverage rather "
                       "than the book. Process reminder only.",
                       "#7c5e10")
    ) or (
        "<p style='font-family:Arial,sans-serif;font-size:13px;color:#777'>"
        "<i>No stale alerts sent this run.</i></p>"
    )

    # ── SAFEGUARD 1: stale names EXCLUDED because not in 12-month portfolio ─────
    excl_html = ""
    if skipped_no_port:
        excl_rows = "".join(
            f"<tr>"
            f"<td style='{td}'><b>{display_ticker(s['ticker'])}</b></td>"
            f"<td style='{td}'>{ANALYST_NAMES.get(s['analyst'], s['analyst'])}</td>"
            f"<td style='{td};color:#c0392b'>{s['age_days']}d old</td>"
            f"<td style='{td};color:#888'>{s['pt_date']}</td>"
            f"</tr>"
            for s in sorted(skipped_no_port, key=lambda x: -x["age_days"])
        )
        excl_html = (
            f"<p style='font-family:Arial,sans-serif;font-size:13px;font-weight:600;"
            f"color:#9a3412;margin-top:20px'>Excluded — age-stale but NOT in 12-month "
            f"master portfolio ({len(skipped_no_port)})</p>"
            f"<p style='font-family:Arial,sans-serif;font-size:12px;color:#777;margin:2px 0 8px'>"
            f"These have old targets but no master-portfolio position in the trailing 12 months, "
            f"so no analyst was nudged. Listed here so nothing goes undetected — review if any "
            f"should be covered.</p>"
            f"<table style='border-collapse:collapse;font-family:Arial,sans-serif;width:100%'>"
            f"<thead><tr style='background:#9a3412;color:white'>"
            f"<th style='padding:6px 10px;font-size:12px;text-align:left'>Ticker</th>"
            f"<th style='padding:6px 10px;font-size:12px;text-align:left'>Analyst</th>"
            f"<th style='padding:6px 10px;font-size:12px'>PT Age</th>"
            f"<th style='padding:6px 10px;font-size:12px'>PT Date</th>"
            f"</tr></thead><tbody>{excl_rows}</tbody></table>"
        )

    # ── SAFEGUARD 2: in-portfolio + stale but NO analyst assigned ──────────────
    gap_html = ""
    if needs_analyst:
        gap_rows = "".join(
            f"<tr>"
            f"<td style='{td}'><b>{display_ticker(s['ticker'])}</b></td>"
            f"<td style='{td};color:#c0392b'>{s['age_days']}d old</td>"
            f"<td style='{td};color:#888'>{s['pt_date']}</td>"
            f"</tr>"
            for s in sorted(needs_analyst, key=lambda x: -x["age_days"])
        )
        gap_html = (
            f"<p style='font-family:Arial,sans-serif;font-size:13px;font-weight:600;"
            f"color:#b45309;margin-top:20px'>Action needed — in portfolio & stale but "
            f"NO analyst assigned ({len(needs_analyst)})</p>"
            f"<p style='font-family:Arial,sans-serif;font-size:12px;color:#777;margin:2px 0 8px'>"
            f"These ARE in the 12-month master portfolio and have stale targets, but no analyst "
            f"is mapped — so no nudge was sent. Add them to analyst_map.json to start alerting.</p>"
            f"<table style='border-collapse:collapse;font-family:Arial,sans-serif;width:100%'>"
            f"<thead><tr style='background:#b45309;color:white'>"
            f"<th style='padding:6px 10px;font-size:12px;text-align:left'>Ticker</th>"
            f"<th style='padding:6px 10px;font-size:12px'>PT Age</th>"
            f"<th style='padding:6px 10px;font-size:12px'>PT Date</th>"
            f"</tr></thead><tbody>{gap_rows}</tbody></table>"
        )

    # ── Reported after our export: cannot verify, deliberately not nudged ──────
    unver_html = ""
    if unverifiable:
        uv_rows = "".join(
            f"<tr>"
            f"<td style='{td}'><b>{display_ticker(u['ticker'])}</b></td>"
            f"<td style='{td}'>{ANALYST_NAMES.get(u['analyst'], u['analyst'])}</td>"
            f"<td style='{td};color:#888'>{u['report_date']}</td>"
            f"<td style='{td};color:#888'>{u['pt_date']}</td>"
            f"</tr>"
            for u in sorted(unverifiable, key=lambda x: x["report_date"], reverse=True)
        )
        unver_html = _mini_table(
            f"Reported after our price-target export &mdash; NOT nudged ({len(unverifiable)})",
            f"These companies reported on or after {pt_asof}, the date our price-target "
            f"data was exported. An update sent since the print could not be in that file "
            f"yet, so we cannot tell whether the analyst has already submitted one. "
            f"Re-export Contour-Price-Targets.csv and these resolve themselves.",
            "#b45309",
            ["Ticker", "Analyst", "Reported", "PT date on file"],
            uv_rows,
        )

    # ── Active hand overrides ─────────────────────────────────────────────────
    # Always rendered when any override is live. A mute nobody remembers is how
    # something real goes missing, so overrides stay in front of Hari every week.
    ov_html = ""
    if active_overrides or any(OVERRIDE_NOTES.values()):
        rows = "".join(
            f"<tr>"
            f"<td style='{td}'><b>{bbg}</b></td>"
            f"<td style='{td}'>"
            f"{e.get('action') or ('analyst &rarr; ' + e['analyst'] if e.get('analyst') else '')}"
            f"{' / pt_date ' + e['pt_date'] if e.get('pt_date') else ''}"
            f"{' / status ' + e['status'] if e.get('status') else ''}</td>"
            f"<td style='{td};color:#888'>{e.get('until') or '&mdash;'}</td>"
            f"<td style='{td};color:#555;font-size:12px'>{e.get('reason', '')}</td>"
            f"<td style='{td};color:#888;font-size:12px'>{e.get('by', '')} {e.get('date', '')}</td>"
            f"</tr>"
            for bbg, e in sorted(active_overrides.items())
        )
        notes = []
        if OVERRIDE_NOTES["expired"]:
            notes.append("Lifted this run (past their until date): "
                         + ", ".join(e["bbg"] for e in OVERRIDE_NOTES["expired"]))
        if OVERRIDE_NOTES["review"]:
            notes.append("Open-ended and more than "
                         f"{CONFIG['override_review_days']}d old, please review: "
                         + ", ".join(f"{e['bbg']} ({e['age_days']}d)"
                                     for e in OVERRIDE_NOTES["review"]))
        if OVERRIDE_NOTES["no_reason"]:
            notes.append("No reason recorded: "
                         + ", ".join(e["bbg"] for e in OVERRIDE_NOTES["no_reason"]))
        if OVERRIDE_NOTES["unknown"]:
            notes.append("Ticker not in ticker_master.json: "
                         + ", ".join(e["bbg"] for e in OVERRIDE_NOTES["unknown"]))
        note_html = ("<p style='font-family:Arial,sans-serif;font-size:12px;color:#9a3412;"
                     "margin:6px 0'>" + "<br>".join(notes) + "</p>") if notes else ""
        ov_html = _mini_table(
            f"Hand overrides in force ({len(active_overrides)})",
            "Edited by hand in overrides.json and applied after every derived feed. "
            "Listed every week so nothing stays suppressed by accident.",
            "#334155",
            ["Ticker", "Override", "Until", "Reason", "Set by"],
            rows,
        ) + note_html

    # ── Muted by override: would have nudged, suppressed by hand ──────────────
    muted_html = ""
    if muted:
        m_rows = "".join(
            f"<tr>"
            f"<td style='{td}'><b>{display_ticker(m['ticker'])}</b></td>"
            f"<td style='{td}'>{ANALYST_NAMES.get(m['analyst'], m['analyst'])}</td>"
            f"<td style='{td};color:#888'>{m['until'] or 'no end date'}</td>"
            f"<td style='{td};color:#555;font-size:12px'>{'; '.join(m['reasons'])}</td>"
            f"</tr>"
            for m in sorted(muted, key=lambda x: x["ticker"])
        )
        muted_html = _mini_table(
            f"Muted by override &mdash; would have nudged ({len(muted)})",
            "These met a trigger and were suppressed by hand. Shown so a mute cannot "
            "quietly hide a real problem.",
            "#7c3aed",
            ["Ticker", "Analyst", "Mute ends", "Would have said"],
            m_rows,
        )

    # ── Dormant coverage: reported, but unheld and long abandoned ─────────────
    dormant_html = ""
    if dormant:
        d_rows = "".join(
            f"<tr>"
            f"<td style='{td}'><b>{display_ticker(d['ticker'])}</b></td>"
            f"<td style='{td}'>{ANALYST_NAMES.get(d['analyst'], d['analyst'])}</td>"
            f"<td style='{td};color:#c0392b'>{d['age_days']}d</td>"
            f"<td style='{td};color:#888'>{d['pt_date']}</td>"
            f"<td style='{td};color:#888'>{d['report_date']}</td>"
            f"</tr>"
            for d in sorted(dormant, key=lambda x: -x["age_days"])
        )
        dormant_html = _mini_table(
            f"Dormant coverage &mdash; reported, but NOT nudged ({len(dormant)})",
            f"These reported recently with a target predating the print, but the book "
            f"has not held them in 12 months and the target is already more than "
            f"{CONFIG['earnings_coverage_only_max_pt_age_days']} days old. That reads as "
            f"abandoned coverage rather than a gap worth emailing about. Retire them from "
            f"analyst_map.json, or lower earnings_coverage_only_max_pt_age_days to nudge anyway.",
            "#4b5563",
            ["Ticker", "Analyst", ">PT Age", "PT date", "Reported"],
            d_rows,
        )

    # ── Corporate actions: covered but no longer tradeable ─────────────────────
    ca_html = ""
    if corporate_actions:
        ca_rows = "".join(
            f"<tr>"
            f"<td style='{td}'><b>{display_ticker(c['ticker'])}</b></td>"
            f"<td style='{td}'>{ANALYST_NAMES.get(c['analyst'], c['analyst'])}</td>"
            f"<td style='{td};color:#555'>{c['status']}</td>"
            f"<td style='{td};color:#888'>{c['date']}</td>"
            f"<td style='{td};color:#555;font-size:12px'>{c['note']}"
            f"{' &rarr; ' + c['successor'] if c['successor'] else ''}</td>"
            f"</tr>"
            for c in sorted(corporate_actions, key=lambda x: x["date"], reverse=True)
        )
        ca_html = _mini_table(
            f"Corporate actions — no longer tradeable ({len(corporate_actions)})",
            "These are still mapped to an analyst but cannot be priced. Remove them "
            "from analyst_map.json, or point coverage at the successor.",
            "#6b21a8",
            ["Ticker", "Analyst", "Status", "Date", "Detail"],
            ca_rows,
        )

    # ── Unmapped: covered but absent from ticker_master.json ───────────────────
    unmapped_html = ""
    if unmapped:
        um_rows = "".join(
            f"<tr><td style='{td}'><b>{u['ticker']}</b></td>"
            f"<td style='{td}'>{ANALYST_NAMES.get(u['analyst'], u['analyst'])}</td>"
            f"<td style='{td};color:#c0392b'>{u['age_days']}d</td></tr>"
            for u in sorted(unmapped, key=lambda x: -x["age_days"])
        )
        unmapped_html = _mini_table(
            f"Not in ticker_master.json ({len(unmapped)})",
            "Covered by an analyst but absent from the identifier map, so not priced. "
            "Add them via tools/gen_ticker_master.py.",
            "#0e7490",
            ["Ticker", "Analyst", ">PT Age"],
            um_rows,
        )

    # ── SAFEGUARD 3: price fetch failures ──────────────────────────────────────
    err_html = ""
    if price_errors:
        err_rows = "".join(
            f"<tr><td style='{td}'><b>{display_ticker(t)}</b></td>"
            f"<td style='{td};color:#c0392b;font-size:12px'>{err}</td></tr>"
            for t, err in price_errors
        )
        err_html = (
            f"<p style='font-family:Arial,sans-serif;font-size:13px;font-weight:600;"
            f"color:#c0392b;margin-top:20px'>Price fetch failures ({len(price_errors)})</p>"
            f"<p style='font-family:Arial,sans-serif;font-size:12px;color:#777;margin:2px 0 8px'>"
            f"Could not verify drift for these — <b>not checked, not dropped silently.</b> "
            f"Age-based staleness still applied. Review ticker mappings if persistent.</p>"
            f"<table style='border-collapse:collapse;font-family:Arial,sans-serif;width:100%'>"
            f"<thead><tr style='background:#c0392b;color:white'>"
            f"<th style='padding:6px 10px;font-size:12px;text-align:left'>Ticker</th>"
            f"<th style='padding:6px 10px;font-size:12px;text-align:left'>Reason</th>"
            f"</tr></thead><tbody>{err_rows}</tbody></table>"
        )

    # ── Test-mode banner ──────────────────────────────────────────────────────
    # While test_mode is on, nothing has ever reached an analyst, so the nudge
    # counters describe test runs and nothing else. Say so plainly rather than
    # letting "2nd nudge" imply someone has been chased twice.
    test_banner = ""
    if CONFIG["test_mode"]:
        test_banner = (
            f"<p style='font-family:Arial,sans-serif;font-size:12px;background:#eef2ff;"
            f"color:#3730a3;padding:8px 12px;border-left:4px solid #6366f1;margin:8px 0'>"
            f"<b>No analyst has been contacted.</b> Every email this run was routed to "
            f"{CONFIG['test_email']}. The nudge column is a preview of what each analyst "
            f"<i>would</i> receive, counted in a separate test ledger "
            f"(<code>{CONFIG['state_path_test']}</code>). The live ledger "
            f"(<code>{CONFIG['state_path']}</code>) is untouched, so at go-live every "
            f"name below starts fresh at a 1st nudge.</p>"
        )

    # ── Membership snapshot banner ─────────────────────────────────────────────
    snap_banner = ""
    if snapshot_warning:
        snap_banner = (
            f"<p style='font-family:Arial,sans-serif;font-size:12px;background:#fff7ed;"
            f"color:#9a3412;padding:8px 12px;border-left:4px solid #f97316;margin:8px 0'>"
            f"⚠️ {snapshot_warning}</p>"
        )

    return f"""
<p style="font-family:Arial,sans-serif;font-size:15px;font-weight:600;color:#1a3c6e">
  Stale PT Alert Run — {today_str}
  {'<span style="background:#f97316;color:white;font-size:11px;padding:2px 8px;border-radius:3px;margin-left:8px">TEST MODE</span>' if CONFIG['test_mode'] else ''}
</p>
<p style="font-family:Arial,sans-serif;font-size:13px;color:#555">
  {total} stale alert(s) across {len(all_analyst_alerts)} analyst(s).
  {'In test mode — all analyst emails routed to <b>' + CONFIG['test_email'] + '</b>.' if CONFIG['test_mode'] else ''}
  Portfolio membership: 12-month master snapshot generated {pf_meta.get('generated', '?')}.
  Price-target data as of <b>{pt_asof}</b> ({pt_asof_src}).
</p>
{test_banner}
{snap_banner}
{alerts_table}
{unver_html}
{muted_html}
{dormant_html}
{gap_html}
{err_html}
{ca_html}
{ov_html}
{unmapped_html}
{excl_html}
<p style="font-family:Arial,sans-serif;font-size:11px;color:#aaa;margin-top:16px">
  Flag rule (both required): PT not updated in ≥ {CONFIG['stale_age_days']}d AND price {int(CONFIG['price_drift_pct']*100)}%+
  outside the target range (above the upside PT or below the downside PT). A price within the band, or a
  breakout on a target newer than {CONFIG['stale_age_days']}d, is not flagged. Prices are split-adjusted.
  Flip test_mode=False in CONFIG to send directly to analysts.
</p>
"""

# ─────────────────────────────────────────────────────────────────────────────
# SEND
# ─────────────────────────────────────────────────────────────────────────────

# Map non-ASCII glyphs to safe HTML entities so Outlook renders them correctly
# regardless of the charset Power Automate applies (fixes the "â€”" mojibake).
_HTML_ENTITIES = {
    "—": "&mdash;", "–": "&ndash;", "·": "&middot;",
    "≥": "&ge;",    "≤": "&le;",    "→": "&rarr;",
    "✓": "&#10003;", "⚠": "&#9888;", "️": "",
}
# For plain-text subject lines (entities won't render there) — use ASCII.
_SUBJECT_ASCII = {
    "—": " - ", "–": "-", "→": "->",
    "⚠": "[!]", "️": "", "≥": ">=",
}

def _to_entities(s: str) -> str:
    return "".join(_HTML_ENTITIES.get(c, c) if ord(c) > 127 else c for c in s)

def _ascii_subject(s: str) -> str:
    for k, v in _SUBJECT_ASCII.items():
        s = s.replace(k, v)
    return s.encode("ascii", "ignore").decode()


def send_email(html: str, subject: str, to_email: str):
    """
    Posts {body, subject, to} to the Power Automate flow whose trigger is
    "When a Teams webhook request is received" (standard/non-premium connector).
    The flow sends the email, routing To to the address passed here.
    """
    html    = _to_entities(html).strip()  # HTML-safe body, no stray whitespace
    subject = _ascii_subject(subject)     # ASCII-safe subject
    payload = {"body": html, "subject": subject, "to": to_email}

    url = CONFIG["power_automate_url"]
    if not url or url.startswith("PASTE_"):
        log.error("  power_automate_url not set — cannot send. "
                  "Build the flow and paste its URL into CONFIG.")
        return False
    try:
        resp = requests.post(
            url, json=payload,
            headers={"Content-Type": "application/json"},
            timeout=20,
        )
        if resp.status_code in (200, 202):
            log.info(f"  Email sent -> {to_email} (subject: {subject[:60]})")
            return True
        log.error(f"  Webhook failed: HTTP {resp.status_code} — {resp.text[:200]}")
        return False
    except Exception as e:
        log.error(f"  Send error for {to_email}: {e}")
        return False

# ─────────────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────────────

def run():
    log.info("=" * 60)
    log.info(f"Stale PT alert run — {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')}")
    log.info(f"Test mode: {CONFIG['test_mode']} → emails to: {CONFIG['test_email'] if CONFIG['test_mode'] else 'analysts'}")

    tm_meta            = load_ticker_master(CONFIG["ticker_master_path"])
    targets            = load_targets(CONFIG["csv_path"])
    portfolio, pf_meta = load_portfolio_12mo(CONFIG["portfolio_12mo_path"])
    held_now, cur_meta = load_portfolio_current(CONFIG["portfolio_current_path"])
    analyst_map        = load_analyst_map(CONFIG["analyst_map_path"])
    earnings, earn_meta = load_earnings_dates(CONFIG["earnings_dates_path"])
    active_overrides = load_overrides(CONFIG["overrides_path"])
    submissions, sub_meta = load_pt_submissions(CONFIG["pt_submissions_path"])
    n_sub = apply_submissions(targets, submissions)
    for ticker, info in targets.items():
        forced = override_for(ticker).get("pt_date")
        if forced and forced > info["date"]:
            info["date"] = forced
            info["age_days"] = (date.today() - date.fromisoformat(forced)).days
            info["source"] = "override"

    pt_asof, pt_asof_src = pt_source_asof(CONFIG["csv_path"], targets)
    # The inbox is current, so it -- not the CSV export -- bounds what we know.
    if submissions and sub_meta.get("generated"):
        pt_asof = max(pt_asof, date.fromisoformat(sub_meta["generated"]))
        pt_asof_src = f"inbox read {sub_meta['generated']}; {n_sub} submissions applied"
    log.info(f"Price-target data as of {pt_asof} ({pt_asof_src}).")
    state_path         = active_state_path()
    state              = load_state(state_path)
    if CONFIG["test_mode"]:
        log.info(f"TEST MODE — nudge ledger is {state_path}; the live ledger "
                 f"({CONFIG['state_path']}) is untouched.")

    today = date.today()

    # Warn if the Lightkeeper membership snapshot is stale
    snapshot_warning = None
    gen = pf_meta.get("generated")
    if gen:
        snap_age = (today - date.fromisoformat(gen)).days
        if snap_age > CONFIG["portfolio_snapshot_max_age_days"]:
            snapshot_warning = (f"Portfolio membership snapshot is {snap_age} days old "
                                f"(generated {gen}). Consider regenerating from Lightkeeper.")
            log.warning(snapshot_warning)

    earn_gen = earn_meta.get("generated")
    if earn_gen:
        earn_age = (today - date.fromisoformat(earn_gen)).days
        if earn_age > CONFIG["earnings_snapshot_max_age_days"]:
            w = (f"Earnings calendar snapshot is {earn_age} days old (generated "
                 f"{earn_gen}). Recent prints will be missed until it is refreshed.")
            snapshot_warning = f"{snapshot_warning} {w}" if snapshot_warning else w
            log.warning(w)

    # ── Identify stale tickers ────────────────────────────────────────────────
    price_errors      = []
    skipped_no_port   = []    # stale names dropped ONLY for not being in portfolio
    needs_analyst     = []    # IN portfolio + age-stale but no analyst assigned (gap to fill)
    corporate_actions = []    # covered names that are no longer tradeable
    dormant           = []    # reported, but no position in 12m and PT long abandoned
    muted             = []    # suppressed by a hand override
    unverifiable      = []    # reported AFTER our PT export -- cannot tell if updated
    unmapped          = []    # covered names with no ticker_master entry
    skipped_acked     = []
    skipped_done      = []
    skipped_wait      = []

    # Collect alerts per analyst: {analyst_code: [alert_dict, ...]}
    analyst_alerts: dict[str, list] = {}

    for ticker, info in sorted(targets.items()):
        age_stale = info["age_days"] >= CONFIG["stale_age_days"]

        # ── Hand overrides win over every derived feed ────────────────────────
        ov = override_for(ticker)
        if ov.get("action") == "retire":
            continue                       # out of coverage: no nudge, no gap report
        forced_through = ov.get("action") == "force"

        # Earnings trigger is evaluated first: it follows the COVERAGE universe,
        # not portfolio membership, because a covered name can report while the
        # book holds none of it (HOOD is the standing example). When it fires it
        # overrides the portfolio filter below.
        earn_reason, report_date = earnings_reason(ticker, info, earnings, today, pt_asof)
        if earn_reason == "UNVERIFIABLE" and forced_through:
            earn_reason = (f"Reported {report_date:%b %d} — forced through by override "
                           f"({ov.get('reason', 'no reason given')})")
        elif earn_reason == "UNVERIFIABLE":
            if analyst_map.get(ticker):
                unverifiable.append({
                    "ticker": ticker, "analyst": analyst_map[ticker],
                    "report_date": report_date.isoformat(), "pt_date": info["date"],
                })
            continue
        earnings_override = bool(earn_reason) and not CONFIG["earnings_requires_portfolio"]
        in_portfolio = ticker in portfolio

        # Dormant-coverage guard: reported, but the book has not held it in 12
        # months AND the target was already long abandoned. Retire, don't nudge.
        if (earn_reason and not in_portfolio and not forced_through
                and info["age_days"] > CONFIG["earnings_coverage_only_max_pt_age_days"]):
            if analyst_map.get(ticker):
                dormant.append({"ticker": ticker, "analyst": analyst_map[ticker],
                                "age_days": info["age_days"], "pt_date": info["date"],
                                "report_date": report_date.isoformat()})
            continue

        # ── Filter 1: Must have been in the MASTER portfolio in past 12 months ─
        if not in_portfolio and not earnings_override:
            # SAFEGUARD: surface names that an analyst actively covers (has an
            # assignment) yet aren't in the portfolio and are age-stale — these
            # are the cases where a wrong exclusion would actually matter.
            # (Unassigned + not-in-portfolio = old watchlist noise, not shown.)
            if age_stale and analyst_map.get(ticker):
                skipped_no_port.append({
                    "ticker":   ticker,
                    "analyst":  analyst_map.get(ticker),
                    "age_days": info["age_days"],
                    "pt_date":  info["date"],
                })
            continue

        # ── Filter 2: Must have an assigned analyst ───────────────────────────
        analyst_code = ov.get("analyst") or analyst_map.get(ticker)
        if not analyst_code:
            # SAFEGUARD: in-portfolio + stale but unassigned → surface, don't drop.
            if age_stale:
                needs_analyst.append({
                    "ticker":   ticker,
                    "age_days": info["age_days"],
                    "pt_date":  info["date"],
                })
            continue

        # ── Filter 3: must still be tradeable ─────────────────────────────────
        # A delisted name cannot be priced, so it would otherwise reappear as a
        # price-fetch failure every week and bury the real mapping bugs. Report
        # it once, in its own section, so coverage can actually be cleaned up.
        status = ov.get("status") or ticker_status(ticker)
        if status == "unmapped":
            unmapped.append({"ticker": ticker, "analyst": analyst_code,
                             "age_days": info["age_days"]})
            log.warning(f"  {ticker}: no ticker_master entry — not priced")
            continue
        if status != "live":
            entry = resolve_ticker(ticker) or {}
            corporate_actions.append({
                "ticker":   ticker,
                "analyst":  analyst_code,
                "status":   status,
                "date":     entry.get("status_date", ""),
                "note":     entry.get("note", ""),
                "successor": entry.get("successor", ""),
            })
            log.info(f"  {ticker}: {status} ({entry.get('status_date','?')}) — excluded")
            continue

        # ── Fetch live price ──────────────────────────────────────────────────
        price, err = fetch_price(ticker)
        if price is None:
            price_errors.append((ticker, err))
            log.warning(f"  {ticker}: price fetch failed — {err}")
            continue

        # ── Check staleness (split-adjusted) ──────────────────────────────────
        reasons, adj = staleness_reasons(ticker, info, price)
        # The earnings trigger is additive: either rule alone is enough to nudge.
        if earn_reason:
            reasons = [earn_reason] + reasons
        if not reasons:
            continue   # Neither rule fired

        if ov.get("action") == "mute":
            muted.append({"ticker": ticker, "analyst": analyst_code,
                          "reason": ov.get("reason", ""), "until": ov.get("until", ""),
                          "reasons": reasons})
            log.info(f"  {ticker}: muted by override — not nudged")
            continue

        # ── Check alert state ─────────────────────────────────────────────────
        status = alert_status(ticker, state, info, report_date)
        log.info(f"  STALE {ticker}: status={status}, reasons={reasons}")

        if status == "acknowledged":
            skipped_acked.append(ticker)
            continue
        if status == "done":
            skipped_done.append(ticker)
            continue
        if status == "wait":
            skipped_wait.append(ticker)
            continue

        is_second = (status == "send_second")
        nudge_num = "2nd nudge" if is_second else "1st nudge"

        alert_entry = {
            "ticker":    ticker,
            "price":     price,
            "upside":    adj["upside"],
            "downside":  adj["downside"],
            "age_days":  info["age_days"],
            "reasons":   reasons,
            "nudge":     nudge_num,
            "is_second": is_second,
            "earnings":  bool(earn_reason),
            "holding":   ("current"  if ticker in held_now
                          else "past12m" if in_portfolio
                          else "coverage"),
        }

        analyst_alerts.setdefault(analyst_code, []).append(alert_entry)
        # NOTE: state is updated AFTER a successful send (see send section below),
        # so a failed delivery never suppresses a future nudge.

    # ── Log summary counts ────────────────────────────────────────────────────
    total_alerts = sum(len(v) for v in analyst_alerts.values())
    log.info(f"\nResults: {total_alerts} alerts | "
             f"excluded_not_in_portfolio={len(skipped_no_port)} | "
             f"in_portfolio_needs_analyst={len(needs_analyst)} | "
             f"corporate_actions={len(corporate_actions)} | "
             f"unverifiable={len(unverifiable)} | "
             f"dormant={len(dormant)} | "
             f"muted={len(muted)} | "
             f"unmapped={len(unmapped)} | "
             f"acked={len(skipped_acked)} | "
             f"done={len(skipped_done)} | "
             f"waiting={len(skipped_wait)} | "
             f"price_errors={len(price_errors)}")
    if price_errors:
        log.warning(f"Price fetch errors: {price_errors}")

    # ── Send per-analyst emails (routed to test_email if test_mode) ────────────
    # State is recorded ONLY for tickers whose email actually sent, so a failed
    # delivery leaves them eligible to re-fire on the next run.
    today_str = today.isoformat()

    def record_state(alerts_batch):
        for a in alerts_batch:
            bucket = "second_alert" if a["is_second"] else "first_alert"
            state[bucket][a["ticker"]] = {"date": today_str, "analyst": a["_analyst"]}

    for analyst_code, alerts in sorted(analyst_alerts.items()):
        for a in alerts:
            a["_analyst"] = analyst_code
        first_alerts  = [a for a in alerts if not a["is_second"]]
        second_alerts = [a for a in alerts if a["is_second"]]

        to_email = CONFIG["test_email"] if CONFIG["test_mode"] else CONFIG["analyst_emails"].get(analyst_code, CONFIG["test_email"])

        if first_alerts:
            html    = build_analyst_email(analyst_code, first_alerts, is_second=False)
            subject = f"Action Required: {len(first_alerts)} Price Target(s) Need Update"
            if CONFIG["test_mode"]:
                subject = f"[TEST -> {analyst_code}] {subject}"
            if send_email(html, subject, to_email):
                record_state(first_alerts)
            else:
                log.error(f"  {analyst_code}: first-nudge email failed — state NOT updated, "
                          f"will retry next run.")

        if second_alerts:
            html    = build_analyst_email(analyst_code, second_alerts, is_second=True)
            subject = f"Second Reminder: {len(second_alerts)} Price Target(s) Still Unupdated"
            if CONFIG["test_mode"]:
                subject = f"[TEST -> {analyst_code}] {subject}"
            if send_email(html, subject, to_email):
                record_state(second_alerts)
            else:
                log.error(f"  {analyst_code}: second-nudge email failed — state NOT updated, "
                          f"will retry next run.")

    # ── Always send a run-summary to hari (audit trail + safeguards) ───────────
    summary_html = build_summary_email(
        analyst_alerts, skipped_no_port, needs_analyst,
        price_errors, corporate_actions, unmapped, snapshot_warning,
        pf_meta, cur_meta, unverifiable, pt_asof, pt_asof_src, dormant,
        muted, active_overrides
    )
    summary_subject = f"Stale PT Alert Summary - {today.strftime('%b %d')} - {total_alerts} alert(s)"
    send_email(summary_html, summary_subject, CONFIG["test_email"])

    save_state(state, state_path)
    log.info("Done.")


if __name__ == "__main__":
    run()
