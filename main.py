"""
Futures Signal Webhook Backend
------------------------------
Receives TradingView webhook alerts, validates them, applies risk rules,
logs everything, and sends a plain-English Telegram notification.

This system NEVER places trades automatically. It only tells you, in
plain English, that a signal fired and whether it passed your risk checks.
You decide whether to manually execute it on your broker platform.
"""

import os
import json
import sqlite3
from datetime import datetime, timezone, timedelta
from typing import Optional

import httpx
from fastapi import FastAPI, Request, HTTPException
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# CONFIG — set these as environment variables on your host (Render/Railway/VPS)
# Never hardcode secrets directly in this file.
# ---------------------------------------------------------------------------
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "CHANGE_ME")
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

# Risk rules (edit these to taste)
MAX_CONTRACTS_PER_TRADE = int(os.environ.get("MAX_CONTRACTS_PER_TRADE", 2))
DAILY_LOSS_LIMIT = float(os.environ.get("DAILY_LOSS_LIMIT", 300))  # in dollars, your call
ALLOWED_SYMBOLS = {"ES", "MES", "NQ", "MNQ", "CL", "GC"}
ALERT_FRESHNESS_SECONDS = 60   # reject alerts older than this
DEDUPE_WINDOW_HOURS = 24

# Trading session filter (Eastern Time, 24h format) — adjust to your preference.
# Example: only accept signals during regular US futures day session.
SESSION_START_HOUR_ET = 9   # 9:00 AM ET
SESSION_END_HOUR_ET = 16    # 4:00 PM ET

DB_PATH = os.environ.get("DB_PATH", "alerts.db")

app = FastAPI(title="Futures Signal Webhook")


# ---------------------------------------------------------------------------
# DATABASE SETUP — simple SQLite log of every alert received
# ---------------------------------------------------------------------------
def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            alert_id TEXT UNIQUE,
            symbol TEXT,
            side TEXT,
            entry REAL,
            stop REAL,
            target REAL,
            size INTEGER,
            strategy TEXT,
            timestamp TEXT,
            received_at TEXT,
            status TEXT,
            reject_reason TEXT
        )
    """)
    conn.commit()
    conn.close()

init_db()


# ---------------------------------------------------------------------------
# PAYLOAD SCHEMA — matches the TradingView alert JSON you'll configure
# ---------------------------------------------------------------------------
class AlertPayload(BaseModel):
    secret: str
    alert_id: str
    symbol: str
    exchange: Optional[str] = None
    timeframe: Optional[str] = None
    side: str  # "buy" or "sell"
    entry: float
    stop: float
    target: float
    size: int = Field(default=1)
    strategy: Optional[str] = None
    timestamp: str  # ISO 8601, e.g. "2026-06-30T20:29:00Z"


# ---------------------------------------------------------------------------
# HELPERS
# ---------------------------------------------------------------------------
def is_duplicate(alert_id: str) -> bool:
    conn = sqlite3.connect(DB_PATH)
    cur = conn.execute(
        "SELECT 1 FROM alerts WHERE alert_id = ? AND received_at > ?",
        (alert_id, (datetime.now(timezone.utc) - timedelta(hours=DEDUPE_WINDOW_HOURS)).isoformat())
    )
    result = cur.fetchone()
    conn.close()
    return result is not None


def is_fresh(ts_str: str) -> bool:
    try:
        alert_time = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
    except ValueError:
        return False
    age = (datetime.now(timezone.utc) - alert_time).total_seconds()
    return 0 <= age <= ALERT_FRESHNESS_SECONDS


def in_session() -> bool:
    # Convert current UTC time to US Eastern (handles EST/EDT roughly via offset env var if needed)
    # For simplicity in this skeleton, assumes server runs in UTC and ET = UTC-4 (EDT) or UTC-5 (EST).
    # For production accuracy, swap in zoneinfo("America/New_York").
    from zoneinfo import ZoneInfo
    now_et = datetime.now(ZoneInfo("America/New_York"))
    return SESSION_START_HOUR_ET <= now_et.hour < SESSION_END_HOUR_ET


def today_realized_loss() -> float:
    """
    Placeholder: in a real system, you'd pull this from your broker's API
    or from a manually-logged P&L. For now this returns 0 — wire this up
    once you decide how you'll track daily P&L.
    """
    return 0.0


def log_alert(payload: AlertPayload, status: str, reject_reason: str = ""):
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        INSERT OR IGNORE INTO alerts
        (alert_id, symbol, side, entry, stop, target, size, strategy, timestamp, received_at, status, reject_reason)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        payload.alert_id, payload.symbol, payload.side, payload.entry,
        payload.stop, payload.target, payload.size, payload.strategy,
        payload.timestamp, datetime.now(timezone.utc).isoformat(), status, reject_reason
    ))
    conn.commit()
    conn.close()


async def send_telegram(message: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("[WARN] Telegram not configured — message not sent:", message)
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    async with httpx.AsyncClient() as client:
        await client.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": message})


def format_plain_english(payload: AlertPayload, approved: bool, reason: str = "") -> str:
    if approved:
        return (
            f"✅ SIGNAL: {payload.side.upper()} {payload.size} {payload.symbol} "
            f"contract(s) at {payload.entry}, stop {payload.stop}, target {payload.target}.\n"
            f"Strategy: {payload.strategy or 'n/a'}\n"
            f"Alert ID: {payload.alert_id}\n"
            f"This is NOT auto-executed — review and place manually if you agree."
        )
    else:
        return (
            f"🚫 Signal REJECTED for {payload.symbol} ({payload.side}).\n"
            f"Reason: {reason}\n"
            f"Alert ID: {payload.alert_id}"
        )


# ---------------------------------------------------------------------------
# MAIN WEBHOOK ENDPOINT
# ---------------------------------------------------------------------------
@app.post("/tv-webhook")
async def tv_webhook(request: Request):
    try:
        body = await request.json()
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON")

    try:
        payload = AlertPayload(**body)
    except Exception as e:
        raise HTTPException(status_code=422, detail=f"Bad payload: {e}")

    # 1. Secret check
    if payload.secret != WEBHOOK_SECRET:
        raise HTTPException(status_code=401, detail="Invalid secret")

    # 2. Freshness check
    if not is_fresh(payload.timestamp):
        log_alert(payload, "rejected", "stale alert")
        await send_telegram(format_plain_english(payload, False, "Alert too old (delivery delay)"))
        return {"status": "rejected", "reason": "stale alert"}

    # 3. Duplicate check
    if is_duplicate(payload.alert_id):
        log_alert(payload, "rejected", "duplicate")
        return {"status": "rejected", "reason": "duplicate alert"}

    # 4. Symbol whitelist
    if payload.symbol.upper() not in ALLOWED_SYMBOLS:
        log_alert(payload, "rejected", "symbol not whitelisted")
        await send_telegram(format_plain_english(payload, False, "Symbol not on your approved list"))
        return {"status": "rejected", "reason": "symbol not allowed"}

    # 5. Position size cap
    if payload.size > MAX_CONTRACTS_PER_TRADE:
        log_alert(payload, "rejected", "size exceeds cap")
        await send_telegram(format_plain_english(payload, False, f"Size {payload.size} exceeds your max of {MAX_CONTRACTS_PER_TRADE}"))
        return {"status": "rejected", "reason": "size cap exceeded"}

    # 6. Session filter
    if not in_session():
        log_alert(payload, "rejected", "outside trading session window")
        await send_telegram(format_plain_english(payload, False, "Outside your allowed trading session hours"))
        return {"status": "rejected", "reason": "outside session"}

    # 7. Daily loss limit
    if today_realized_loss() >= DAILY_LOSS_LIMIT:
        log_alert(payload, "rejected", "daily loss limit reached")
        await send_telegram(format_plain_english(payload, False, "Daily loss limit reached — no new signals today"))
        return {"status": "rejected", "reason": "daily loss limit"}

    # All checks passed
    log_alert(payload, "approved")
    await send_telegram(format_plain_english(payload, True))
    return {"status": "approved"}


@app.get("/")
async def health_check():
    return {"status": "ok", "service": "futures-webhook"}
