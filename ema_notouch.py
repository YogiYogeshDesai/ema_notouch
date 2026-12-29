import os
import io
import gzip
import json
import time
import requests
import pandas as pd
import gspread
from datetime import datetime, timedelta
import pytz

# ================= CONFIGURATION =================
IST = pytz.timezone('Asia/Kolkata')

TOKEN_SHEET_ID = "1kIKvEm7YGPdYwSH4aW6ozulQM0D1KwSjO9DNDz40jQY"
TOKEN_TAB_NAME = "Config"
TOKEN_CELL = "B1"

SHEET_NAME = "Yogi_3000_Screener"
MASTER_TAB = "Master_Data"
OUTPUT_TAB = "EMA_NoTouch_Data"
OFFSET_FACTOR = 0.0008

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

def filter_stocks_above_1000(symbols, inst_map, access_token):
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {access_token}"
    }
    quote_url = "".join(["https://", "api", ".upstox.com", "/v2/market-quote/ltp"])
    valid_keys = [inst_map[s] for s in symbols if s in inst_map]
    above_1000_symbols = []
    rev_map = {v: k for k, v in inst_map.items()}

    for i in range(0, len(valid_keys), 500):
        batch = valid_keys[i:i+500]
        params = {"instrument_key": ",".join(batch)}
        res = requests.get(quote_url, headers=headers, params=params, timeout=20)
        if res.status_code == 200:
            data = res.json().get("data", {})
            for _, info in data.items():
                ltp = info.get("last_price", 0)
                token_key = info.get("instrument_token")
                if ltp and ltp > 1000 and token_key in rev_map:
                    above_1000_symbols.append(rev_map[token_key])
    return above_1000_symbols

def fetch_5m_candles(instrument_key, access_token):
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {access_token}"
    }
    today = datetime.now(IST).strftime("%Y-%m-%d")
    from_date = (datetime.now(IST) - timedelta(days=3)).strftime("%Y-%m-%d")
    encoded_key = requests.utils.quote(instrument_key, safe='')
    base_api = "".join(["https://", "api", ".upstox.com", "/v2/historical-candle"])

    # 1. છેલ્લા 3 દિવસનો 1minute ડેટા લેવો
    hist_url = f"{base_api}/{encoded_key}/1minute/{today}/{from_date}"
    r_hist = requests.get(hist_url, headers=headers, timeout=15)
    candles = []
    if r_hist.status_code == 200:
        candles.extend(r_hist.json().get("data", {}).get("candles", []))

    # 2. આજનો લાઈવ 1minute ડેટા લેવો
    intra_url = f"{base_api}/intraday/{encoded_key}/1minute"
    r_intra = requests.get(intra_url, headers=headers, timeout=15)
    if r_intra.status_code == 200:
        candles.extend(r_intra.json().get("data", {}).get("candles", []))

    if not candles:
        return pd.DataFrame()

    df = pd.DataFrame(candles, columns=["timestamp", "open", "high", "low", "close", "volume", "oi"])
    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df = df.drop_duplicates(subset=["timestamp"]).sort_values("timestamp").set_index("timestamp")

    # 1minute કેન્ડલને 5-મિનિટ (5min) કેન્ડલમાં કન્વર્ટ કરવી
    df_5m = df.resample("5min", origin="start_day", offset="15min").agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum"
    }).dropna().reset_index()

    return df_5m



def calc_ema_notouch(df, length):
    ema_series = df["close"].ewm(span=length, adjust=False).mean()
    
    hh = None
    red_price = None
    ll = None
    green_price = None

    for i in range(len(df)):
        h = df["high"].iloc[i]
        l = df["low"].iloc[i]
        e = ema_series.iloc[i]

        no_touch = not (l <= e and h >= e)
        above = l > e
        below = h < e

        if above and no_touch:
            if hh is None or h > hh:
                hh = h
        elif hh is not None:
            red_price = hh
            hh = None

        if red_price is not None and h > red_price:
            red_price = None

        if below and no_touch:
            if ll is None or l < ll:
                ll = l
        elif ll is not None:
            green_price = ll
            ll = None

        if green_price is not None and l < green_price:
            green_price = None

    ltp = df["close"].iloc[-1]
    red_purple = round(red_price + (ltp * OFFSET_FACTOR), 2) if red_price else ""
    green_purple = round(green_price - (ltp * OFFSET_FACTOR), 2) if green_price else ""

    status = ""
    if red_price and abs(ltp - red_price) / ltp <= 0.003:
        status = "NEAR_RED"
    elif green_price and abs(ltp - green_price) / ltp <= 0.003:
        status = "NEAR_GREEN"
    elif red_price and green_price:
        status = "ACTIVE_BOTH"
    elif red_price:
        status = "RED_ACTIVE"
    elif green_price:
        status = "GREEN_ACTIVE"

    return {
        "red": round(red_price, 2) if red_price else "",
        "red_purple": red_purple,
        "green": round(green_price, 2) if green_price else "",
        "green_purple": green_purple,
        "status": status
    }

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

    sheet = client.open(SHEET_NAME)
    master_ws = sheet.worksheet(MASTER_TAB)
    symbols = [s.strip() for s in master_ws.col_values(1)[1:] if s.strip()]
    inst_map = get_upstox_instruments()

    symbols = filter_stocks_above_1000(symbols, inst_map, access_token)
    symbols = symbols[:10]
    print(f"Testing with {len(symbols)} stocks")


    try:
        out_ws = sheet.worksheet(OUTPUT_TAB)
    except gspread.WorksheetNotFound:
        out_ws = sheet.add_worksheet(title=OUTPUT_TAB, rows=len(symbols) + 50, cols=20)

    headers = [
        "Symbol", "Time", "LTP",
        "EMA5_Status", "EMA5_Red", "EMA5_Red_Purple", "EMA5_Green", "EMA5_Green_Purple",
        "EMA20_Status", "EMA20_Red", "EMA20_Red_Purple", "EMA20_Green", "EMA20_Green_Purple",
        "EMA50_Status", "EMA50_Red", "EMA50_Red_Purple", "EMA50_Green", "EMA50_Green_Purple"
    ]
    rows = [headers]
    scan_time = now_ist.strftime("%H:%M:%S")

    for sym in symbols:
        inst_key = inst_map.get(sym)
        if not inst_key:
            continue

    try:
        out_ws = sheet.worksheet(OUTPUT_TAB)
    except gspread.WorksheetNotFound:
        out_ws = sheet.add_worksheet(title=OUTPUT_TAB, rows=len(symbols) + 50, cols=20)

    headers = [
        "Symbol", "Time", "LTP",
        "EMA5_Status", "EMA5_Red", "EMA5_Red_Purple", "EMA5_Green", "EMA5_Green_Purple",
        "EMA20_Status", "EMA20_Red", "EMA20_Red_Purple", "EMA20_Green", "EMA20_Green_Purple",
        "EMA50_Status", "EMA50_Red", "EMA50_Red_Purple", "EMA50_Green", "EMA50_Green_Purple"
    ]
    rows = [headers]
    scan_time = now_ist.strftime("%H:%M:%S")

    for sym in symbols:
        inst_key = inst_map.get(sym)
        if not inst_key:
            continue

        try:
            df = fetch_5m_candles(inst_key, access_token)
            if df.empty or len(df) < 50:
                continue

            ltp = round(df["close"].iloc[-1], 2)
            res5 = calc_ema_notouch(df, 5)
            res20 = calc_ema_notouch(df, 20)
            res50 = calc_ema_notouch(df, 50)

            rows.append([
                sym, scan_time, ltp,
                res5["status"], res5["red"], res5["red_purple"], res5["green"], res5["green_purple"],
                res20["status"], res20["red"], res20["red_purple"], res20["green"], res20["green_purple"],
                res50["status"], res50["red"], res50["red_purple"], res50["green"], res50["green_purple"]
            ])
            time.sleep(0.05)
        except Exception as e:
            print(f"Error on {sym}: {e}")

    out_ws.clear()
    out_ws.update(rows, "A1")
    print(f"Updated {len(rows) - 1} stocks in {OUTPUT_TAB} at {scan_time}")

if __name__ == "__main__":
    run_scanner()

