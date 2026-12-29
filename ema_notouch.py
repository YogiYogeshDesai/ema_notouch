import os
import io
import gzip
import json
import time
import requests
import pandas as pd
import gspread
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
import pytz

# ================= CONFIGURATION =================
IST = pytz.timezone('Asia/Kolkata')

TOKEN_SHEET_ID = "1kIKvEm7YGPdYwSH4aW6ozulQM0D1KwSjO9DNDz40jQY"
TOKEN_TAB_NAME = "Config"
TOKEN_CELL = "B1"

SCREENER_SHEET_ID = "1KPjTSFWFK8HMvQuEKgMecGvGHWAYUPyM4rudv7eradQ"
MASTER_TAB = "Master_Data"
OUTPUT_TAB = "EMA_NoTouch_Data"

def get_gspread_client():
    creds_json = json.loads(os.environ["GCP_CREDENTIALS"])
    return gspread.service_account_from_dict(creds_json)

def get_upstox_instruments():
    host = "".join(["https://", "assets", ".upstox.com"])
    url = host + "/market-quote/instruments/exchange/NSE.json.gz"
    res = requests.get(url, timeout=30)
    with gzip.GzipFile(fileobj=io.BytesIO(res.content)) as f:
        data = json.loads(f.read().decode('utf-8'))

    inst_map = {}
    for item in data:
        if item.get("segment") == "NSE_EQ" and item.get("instrument_type") == "EQ":
            inst_map[item.get("trading_symbol")] = item.get("instrument_key")
    return inst_map

def filter_stocks_price_vol(symbols, inst_map, access_token):
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {access_token}"
    }
    quote_url = "".join(["https://", "api", ".upstox.com", "/v2/market-quote/quotes"])
    valid_keys = [inst_map[s] for s in symbols if s in inst_map]
    filtered_stocks = {}
    rev_map = {v: k for k, v in inst_map.items()}

    for i in range(0, len(valid_keys), 500):
        batch = valid_keys[i:i+500]
        params = {"instrument_key": ",".join(batch)}
        res = requests.get(quote_url, headers=headers, params=params, timeout=20)
        if res.status_code == 200:
            data = res.json().get("data", {})
            for _, info in data.items():
                ltp = info.get("last_price", 0)
                vol = info.get("volume", 0)
                token_key = info.get("instrument_token")
                if ltp and (500 < ltp < 10000) and (vol > 100000) and token_key in rev_map:
                    sym_name = rev_map[token_key]
                    filtered_stocks[sym_name] = int(vol)
    return filtered_stocks

def fetch_5m_candles(instrument_key, access_token):
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {access_token}"
    }
    today = datetime.now(IST).strftime("%Y-%m-%d")
    from_date = (datetime.now(IST) - timedelta(days=3)).strftime("%Y-%m-%d")
    encoded_key = requests.utils.quote(instrument_key, safe='')
    base_api = "".join(["https://", "api", ".upstox.com", "/v2/historical-candle"])

    hist_url = f"{base_api}/{encoded_key}/1minute/{today}/{from_date}"
    r_hist = requests.get(hist_url, headers=headers, timeout=15)
    candles = []
    if r_hist.status_code == 200:
        candles.extend(r_hist.json().get("data", {}).get("candles", []))

    intra_url = f"{base_api}/intraday/{encoded_key}/1minute"
    r_intra = requests.get(intra_url, headers=headers, timeout=15)
    if r_intra.status_code == 200:
        candles.extend(r_intra.json().get("data", {}).get("candles", []))

    if not candles:
        return pd.DataFrame()

    df = pd.DataFrame(candles, columns=["timestamp", "open", "high", "low", "close", "volume", "oi"])
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df = df.drop_duplicates(subset=["timestamp"]).sort_values("timestamp").set_index("timestamp")

    df_5m = df.resample("5min").agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum"
    }).dropna().reset_index()

    return df_5m

def check_5ema_signal(df):
    df = df.copy()
    df["ema5"] = df["close"].ewm(span=5, adjust=False).mean()

    active_signal = None
    touch_idx = None
    touch_low = None

    for i in range(1, len(df)):
        h = df["high"].iloc[i]
        l = df["low"].iloc[i]
        e = df["ema5"].iloc[i]
        ts = df["timestamp"].iloc[i]

        prev_h = df["high"].iloc[i - 1]
        prev_e = df["ema5"].iloc[i - 1]

        # 1. એન્ટ્રી શરત: આગલી કેન્ડલ 5 EMA ની નીચે No-Touch હોય અને નવી 5m કેન્ડલ તેનો High તોડે
        if (prev_h < prev_e) and (h > prev_h):
            active_signal = {
                "signal_time": ts.strftime("%d-%b %H:%M"),
                "breakout_level": round(prev_h, 2),
                "ema5": round(e, 2)
            }
            touch_idx = None
            touch_low = None

        # 2. એક્ઝિટ / રિમૂવ શરત: 5 EMA ની લાઈન ટચ કર્યા પછી 3 કેન્ડલમાં Low તૂટે તો રિમૂવ
        if active_signal is not None:
            if l <= e <= h and touch_idx is None:
                touch_idx = i
                touch_low = l
            elif touch_idx is not None:
                if (i - touch_idx) <= 3:
                    if l < touch_low:
                        active_signal = None
                        touch_idx = None
                        touch_low = None
                else:
                    touch_idx = None
                    touch_low = None

    return active_signal

def process_single_stock(sym, inst_key, access_token, scan_time):
    try:
        df = fetch_5m_candles(inst_key, access_token)
        if df.empty or len(df) < 15:
            return None

        sig = check_5ema_signal(df)
        if sig is not None:
            ltp = round(df["close"].iloc[-1], 2)
            return [
                sym,
                ltp,
                "NO TOUCH 5M BREAKOUT",
                sig["signal_time"],
                sig["breakout_level"],
                sig["ema5"],
                scan_time
            ]
    except Exception:
        pass
    return None

def run_scanner():
    now_ist = datetime.now(IST)
    force_run = os.environ.get("FORCE_RUN", "false").lower() == "true"

    market_open = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    market_close = now_ist.replace(hour=15, minute=35, second=0, microsecond=0)

    if not force_run and not (market_open <= now_ist <= market_close):
        print("Market is closed and FORCE_RUN is false. Exiting.")
        return

    client = get_gspread_client()

    token_sheet = client.open_by_key(TOKEN_SHEET_ID)
    token_ws = token_sheet.worksheet(TOKEN_TAB_NAME)
    access_token = token_ws.acell(TOKEN_CELL).value
    if not access_token:
        print(f"Upstox Access Token not found in {TOKEN_TAB_NAME} {TOKEN_CELL}.")
        return

    sheet = client.open_by_key(SCREENER_SHEET_ID)
    master_ws = sheet.worksheet(MASTER_TAB)
    symbols = [s.strip() for s in master_ws.col_values(1)[1:] if s.strip()]
    inst_map = get_upstox_instruments()

    symbols = filter_stocks_above_1000(symbols, inst_map, access_token)
    print(f"Scanning {len(symbols)} stocks above Rs. 1000...")

    try:
        out_ws = sheet.worksheet(OUTPUT_TAB)
    except gspread.WorksheetNotFound:
        out_ws = sheet.add_worksheet(title=OUTPUT_TAB, rows=500, cols=10)

    headers = [
        "Symbol", "LTP", "Signal", "NoTouch_Breakout_Time",
        "Breakout_High", "Current_5EMA", "Last_Updated"
    ]
    rows = [headers]
    scan_time = now_ist.strftime("%H:%M:%S")

    # 10 Workers સાથે Parallel સ્કેનિંગ (20-25 સેકન્ડમાં બધા સ્ટોક પૂરા થશે)
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [
            executor.submit(process_single_stock, sym, inst_map[sym], access_token, scan_time)
            for sym in symbols if sym in inst_map
        ]
        for future in as_completed(futures):
            res = future.result()
            if res is not None:
                rows.append(res)

    out_ws.clear()
    out_ws.update(rows, "A1")
    print(f"Active 5 EMA No-Touch Stocks: {len(rows) - 1} updated at {scan_time}")

if __name__ == "__main__":
    run_scanner()
