

import os
import time
import json
import tempfile
import traceback
import smtplib
from email.message import EmailMessage
from datetime import datetime, time as dtime, timedelta
from zoneinfo import ZoneInfo
from typing import List, Dict, Any

import requests
import pandas as pd


ACCESS_TOKEN = os.environ.get("UPSTOX_ACCESS_TOKEN", "YOUR_ACCESS_TOKEN") 
SYMBOL = "NSE_INDEX|Nifty 50"
INTERVAL_MINUTES = 5
DATA_DIR = "data"
FILEPATH = os.path.join(DATA_DIR, "nifty_5m.csv")
STATE_FILE = os.path.join(DATA_DIR, "state.json")
POLL_SECONDS = 50


SENDER_EMAIL = os.environ.get("ALERT_SENDER_EMAIL", "add your mail")
SENDER_PASSWORD = os.environ.get("ALERT_APP_PASSWORD", "Add your password")  
RECEIVER_EMAILS = [
    "shubhamlandge1834@gmail.com",
    "yourmail@gmail.com"  
]


EMA_FAST = 9
EMA_SLOW = 15
MACD_FAST = 12
MACD_SLOW = 26
MACD_SIGNAL = 9


MATCH_WINDOW = 2 


IST = ZoneInfo("Asia/Kolkata")
MARKET_OPEN = dtime(9, 15)
MARKET_CLOSE = dtime(22, 30)

CSV_COLUMNS = ["timestamp", "open", "high", "low", "close", "volume"]


HEADERS = {
    "accept": "application/json",
    "Authorization": f"Bearer {ACCESS_TOKEN}"
}


def ensure_data_dir():
    os.makedirs(DATA_DIR, exist_ok=True)

def atomic_write_csv(df: pd.DataFrame, path: str):
    dirpath = os.path.dirname(path) or "."
    os.makedirs(dirpath, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", delete=False, dir=dirpath, suffix=".tmp", encoding="utf-8") as tmp:
        tmp_name = tmp.name
        df.to_csv(tmp_name, index=False)
    os.replace(tmp_name, path)

def atomic_write_json(obj, path):
    dirpath = os.path.dirname(path) or "."
    os.makedirs(dirpath, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", delete=False, dir=dirpath, suffix=".tmp", encoding="utf-8") as tmp:
        tmp_name = tmp.name
        json.dump(obj, tmp)
    os.replace(tmp_name, path)

def is_market_time(now: datetime) -> bool:
    local_time = now.astimezone(IST).time()
    return (local_time >= MARKET_OPEN) and (local_time <= MARKET_CLOSE)

def normalize_to_5m(ts: datetime) -> datetime:
  
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=IST)
    else:
        ts = ts.astimezone(IST)
    minute = (ts.minute // 5) * 5
    return ts.replace(minute=minute, second=0, microsecond=0)


def parse_to_ist(ts_raw) -> datetime:
    """Parse various timestamp formats and return tz-aware IST datetime."""
    try:
        parsed = pd.to_datetime(ts_raw)
    except Exception:
       
        try:
            if isinstance(ts_raw, (int, float)):
                if ts_raw > 1e12:
                    parsed = datetime.fromtimestamp(ts_raw / 1000.0, tz=IST)
                else:
                    parsed = datetime.fromtimestamp(ts_raw, tz=IST)
            else:
                raise
        except Exception:
            raise ValueError(f"Could not parse timestamp: {ts_raw}")

    
    if hasattr(parsed, "tzinfo") and parsed.tzinfo is not None:
        dt = parsed.to_pydatetime().astimezone(IST)
    elif getattr(parsed, "tz", None) is not None and parsed.tz is not None:
      
        dt = parsed.tz_convert(IST).to_pydatetime()
    else:
        dt = parsed.to_pydatetime().replace(tzinfo=IST)
    return dt

def read_existing_csv(path: str) -> pd.DataFrame:
    if not os.path.exists(path):
        return pd.DataFrame(columns=CSV_COLUMNS)
    try:
        df = pd.read_csv(path)
        df.columns = [c.lower() for c in df.columns]
        if "timestamp" in df.columns:
            df["timestamp"] = df["timestamp"].apply(lambda x: parse_to_ist(x))
       
        for col in ("open","high","low","close","volume"):
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        return df
    except Exception:
        print(" Failed to read existing CSV, returning empty DataFrame.")
        traceback.print_exc()
        return pd.DataFrame(columns=CSV_COLUMNS)

def append_new_candles_to_csv(new_df: pd.DataFrame, path: str) -> int:
    """Append only timestamps missing in existing CSV. Returns number of rows added."""
    if new_df.empty:
        return 0
    existing = read_existing_csv(path)
  
    if existing.empty:
        existing_ts_set = set()
    else:
        existing_ts_set = set(existing["timestamp"].apply(lambda dt: dt.strftime("%Y-%m-%dT%H:%M:%S%z")))

    new_copy = new_df.copy()
    new_copy["timestamp"] = new_copy["timestamp"].apply(lambda t: parse_to_ist(t))
    new_copy["ts_iso"] = new_copy["timestamp"].apply(lambda dt: dt.strftime("%Y-%m-%dT%H:%M:%S%z"))

    to_add = new_copy[~new_copy["ts_iso"].isin(existing_ts_set)].copy()
    if to_add.empty:
        return 0

    if existing.empty:
        final = to_add.drop(columns=["ts_iso"]).copy()
    else:
        final = pd.concat([existing, to_add.drop(columns=["ts_iso"])], ignore_index=True)

    final["timestamp"] = final["timestamp"].apply(lambda dt: dt.strftime("%Y-%m-%dT%H:%M:%S%z") if hasattr(dt, "strftime") else str(dt))
    final = final.drop_duplicates(subset=["timestamp"], keep="first")
    final = final.sort_values("timestamp").reset_index(drop=True)
    atomic_write_csv(final[CSV_COLUMNS], path)
    return len(to_add)


def fetch_candles_upstox(interval_minutes: int = 5) -> List[Dict[str, Any]]:
    url = f"https://api.upstox.com/v3/historical-candle/intraday/{SYMBOL}/minutes/{interval_minutes}"
    try:
        resp = requests.get(url, headers=HEADERS, timeout=15)
    except Exception as e:
        print("Network error fetching Upstox:", e)
        return []
    if resp.status_code != 200:
        print(f"Error fetching Upstox: {resp.status_code} {resp.text}")
        return []
    try:
        data = resp.json().get("data", {}).get("candles", [])
    except Exception:
        print(" Unexpected Upstox response format")
        return []

    candles = []
    for c in data:
       
        candles.append({
            "timestamp": c[0],
            "open": c[1],
            "high": c[2],
            "low": c[3],
            "close": c[4],
            "volume": c[5] if len(c) > 5 else 0
        })
    return candles

def normalize_and_clean_candles(candles: List[Dict[str, Any]]) -> pd.DataFrame:
    if not candles:
        return pd.DataFrame(columns=CSV_COLUMNS)
    rows = []
    for c in candles:
        ts_raw = c.get("timestamp")
        if ts_raw is None:
            continue
        try:
            dt = parse_to_ist(ts_raw)
        except Exception:
            continue
        dt_norm = normalize_to_5m(dt)
        rows.append({
            "timestamp": dt_norm,  
            "open": float(c.get("open")),
            "high": float(c.get("high")),
            "low": float(c.get("low")),
            "close": float(c.get("close")),
            "volume": int(c.get("volume", 0))
        })
    if not rows:
        return pd.DataFrame(columns=CSV_COLUMNS)
    df = pd.DataFrame(rows).drop_duplicates(subset=["timestamp"]).sort_values("timestamp").reset_index(drop=True)
    return df[CSV_COLUMNS]


def ema(series, period):
    return series.ewm(span=period, adjust=False).mean()

def macd(close):
    fast = ema(close, MACD_FAST)
    slow = ema(close, MACD_SLOW)
    macd_line = fast - slow
    signal = ema(macd_line, MACD_SIGNAL)
    return macd_line, signal

def detect_combined_signals_from_df(df: pd.DataFrame):
    """Return list of signal dicts with timestamp (pd.Timestamp), type, index, close_price, x."""
    if df.empty:
        return [], df
    df = df.copy()

    
    df["timestamp"] = df["timestamp"].apply(lambda t: parse_to_ist(t) if not hasattr(t, "tzinfo") or t.tzinfo is None else t.astimezone(IST))
    df["close"] = df["close"].astype(float)

  
    df["ema_fast"] = ema(df["close"], EMA_FAST)
    df["ema_slow"] = ema(df["close"], EMA_SLOW)
    df["ema_fast_prev"] = df["ema_fast"].shift(1)
    df["ema_slow_prev"] = df["ema_slow"].shift(1)

    df["macd"], df["macd_sig"] = macd(df["close"])
    df["macd_prev"] = df["macd"].shift(1)
    df["macd_sig_prev"] = df["macd_sig"].shift(1)

   
    ema_up_mask = (df["ema_fast_prev"] <= df["ema_slow_prev"]) & (df["ema_fast"] > df["ema_slow"])
    ema_dn_mask = (df["ema_fast_prev"] >= df["ema_slow_prev"]) & (df["ema_fast"] < df["ema_slow"])
    macd_up_mask = (df["macd_prev"] <= df["macd_sig_prev"]) & (df["macd"] > df["macd_sig"])
    macd_dn_mask = (df["macd_prev"] >= df["macd_sig_prev"]) & (df["macd"] < df["macd_sig"])

    ema_up_i = ema_up_mask[ema_up_mask].index.tolist()
    ema_dn_i = ema_dn_mask[ema_dn_mask].index.tolist()
    macd_up_i = macd_up_mask[macd_up_mask].index.tolist()
    macd_dn_i = macd_dn_mask[macd_dn_mask].index.tolist()

   
    signals = []
    n = len(df)
    used_pairs = set()

    def find_matches(listA, listB, sig_type):
        matches = []
        for i in listA:
           
            start = max(0, i - MATCH_WINDOW)
            end = min(n - 1, i + MATCH_WINDOW)
            for j in range(start, end + 1):
                if j in listB:
                    pair = tuple(sorted((i, j)))
                    if pair in used_pairs:
                        continue
                    used_pairs.add(pair)
                    sig_index = max(i, j) 
                    ts = df.at[sig_index, "timestamp"]
                    close_price = float(df.at[sig_index, "close"])
                    x = ts.strftime("%d-%b<br>%H:%M")
                    matches.append({
                        "index": int(sig_index),
                        "timestamp": ts,
                        "x": x,
                        "type": sig_type,
                        "close_price": close_price
                    })
                    break
        return matches

    
    buy_matches = find_matches(ema_up_i, macd_up_i, "BUY")
   
    sell_matches = find_matches(ema_dn_i, macd_dn_i, "SELL")

    all_signals = sorted(buy_matches + sell_matches, key=lambda s: s["timestamp"])
    return all_signals, df


def send_single_signal_email(signal, timeframe=f"{INTERVAL_MINUTES}m"):
    if not signal:
        return
    if not SENDER_PASSWORD:
        return

    sig_type = signal["type"]
    emoji = "🟢 BUY" if sig_type == "BUY" else "🔴 SELL"
    subject = f"🚨 TradingBot: {emoji} — NIFTY ({timeframe}) — {signal['timestamp'].strftime('%Y-%m-%d %H:%M')}"
    ts_str = signal["timestamp"].strftime('%Y-%m-%d %H:%M:%S')

    body = (
        f"Dear Trader,\n\n"
        f"New NIFTY signal detected:\n\n"
        f"Signal : {emoji}\n"
        f"Type   : {sig_type}\n"
        f"Price  : {signal['close_price']:.2f}\n"
        f"Time   : {ts_str} ({timeframe} candle close)\n"
        f"Candle : {signal['x']}\n\n"
        f"Kamate raho, Khush raho 😎💰\n\n"
        f"- Shubham Landge\n"
    )

    msg = EmailMessage()
    msg.set_content(body)
    msg["Subject"] = subject
    msg["From"] = f"AI-Signal <{SENDER_EMAIL}>"
    
   
    msg["To"] = ", ".join(RECEIVER_EMAILS)

    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
        server.login(SENDER_EMAIL, SENDER_PASSWORD)
       
        server.send_message(msg)


def load_state():
    ensure_data_dir()
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                arr = json.load(f)
            return set(arr if isinstance(arr, list) else [])
        except Exception as e:
            print(" Could not load state:", e)
            return set()
    return set()

def save_state(seen_set):
    try:
        atomic_write_json(list(seen_set), STATE_FILE)
    except Exception as e:
        print(" Could not persist state:", e)

def make_uid(signal):
   
    ts_iso = signal["timestamp"].strftime("%Y-%m-%dT%H:%M:%S%z")
    return f"{ts_iso}|{signal['index']}|{signal['type']}|{signal['close_price']:.2f}"

def main_loop():
    ensure_data_dir()
    seen = load_state()
    print(" Starting combined candle fetcher + alert loop (±3 matching).")
    try:
        while True:
            now = datetime.now(tz=IST)

           
            if not is_market_time(now):
                print(f"[{now.isoformat()}] Market closed or outside trading hours. Sleeping.")
                today = now.date()
                open_dt = datetime.combine(today, MARKET_OPEN, tzinfo=IST)
                if now.time() > MARKET_CLOSE:
                    open_dt = open_dt + timedelta(days=1)
                wait_seconds = (open_dt - now).total_seconds()
                time.sleep(min(max(wait_seconds, 60), 300))
                continue

           
            try:
                raw = fetch_candles_upstox(INTERVAL_MINUTES)
                fetched_df = normalize_and_clean_candles(raw)
                added = append_new_candles_to_csv(fetched_df, FILEPATH)
                if added > 0:
                    print(f"[{now.isoformat()}] Appended {added} new 5m candle(s).")
                else:
                    print(f"[{now.isoformat()}] No new 5m candles to append.")
            except Exception as e:
                print(f"[{now.isoformat()}] Error fetching/appending candles: {e}")
                traceback.print_exc()

            
            try:
                df_all = read_existing_csv(FILEPATH)
                if not df_all.empty:
                    signals, _ = detect_combined_signals_from_df(df_all)
                else:
                    signals = []
                unseen = []
                for s in signals:
                    uid = make_uid(s)
                    if uid not in seen:
                        unseen.append((s, uid))
                if unseen:
                    unseen_sorted = sorted(unseen, key=lambda t: t[0]["timestamp"])
                    oldest_signal, oldest_uid = unseen_sorted[0]
                    send_single_signal_email(oldest_signal, f"{INTERVAL_MINUTES}m")
                    seen.add(oldest_uid)
                    save_state(seen)
                else:
                    print(f"[{now.isoformat()}] No new signals.")
            except Exception as e:
                print(f"[{now.isoformat()}] Error detecting/sending signals: {e}")
                traceback.print_exc()

            
            time.sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        print("⏹️  Stopped by user.")

if __name__ == "__main__":
    main_loop()


# this is Nikhil's 1st commit with changes in code
