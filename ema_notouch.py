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

IST = pytz.timezone('Asia/Kolkata')

TOKEN_SHEET_ID = "1kIKvEm7YGPdYwSH4aW6ozulQM0D1KwSjO9DNDz40jQY"
TOKEN_TAB_NAME = "Config"
TOKEN_CELL = "B1"

SCREENER_SHEET_ID = "1KPjTSFWFK8HMvQuEKgMecGvGHWAYUPyM4rudv7eradQ"
MASTER_TAB = "Master_Data"

OUTPUT_SHEET_ID = "1Ad8Mwe-sL7wGGdq-Su1gK6I5ZldzxYTjuBVGCTPLBUc"
OUTPUT_TAB = "Dashboard"

TIMEFRAME = "15min"

def get_gspread_client():
    creds_json = json.loads(os.environ["GCP_CREDENTIALS"])
    return gspread.service_account_from_dict(creds_json)

def gspread_call(func, *args, **kwargs):
    for attempt in range(5):
        try:
            return func(*args, **kwargs)
        except gspread.exceptions.APIError as e:
            if "429" in str(e) and attempt < 4:
                time.sleep(15 * (attempt + 1))
            else:
                raise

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
    unique_symbols = list(dict.fromkeys(symbols))
    valid_keys = [inst_map[s] for s in unique_symbols if s in inst_map]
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
                if ltp and (500 < ltp < 10000) and token_key in rev_map:
                    sym_name = rev_map[token_key]
                    filtered_stocks[sym_name] = int(vol)
    return filtered_stocks

def fetch_candles(instrument_key, access_token):
    headers = {
        "Accept": "application/json",
        "Authorization": f"Bearer {access_token}"
    }
    now_ist = datetime.now(IST)
    today = now_ist.strftime("%Y-%m-%d")
    from_date = (now_ist - timedelta(days=30)).strftime("%Y-%m-%d")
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

    df_tf = df.resample(TIMEFRAME, offset="15min").agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum"
    }).dropna().reset_index()

    return df_tf

def calc_tv_ema(series, length=5):
    sma = series.rolling(window=length, min_periods=length).mean()
    ema = series.copy()
    ema.iloc[:length-1] = float('nan')
    ema.iloc[length-1] = sma.iloc[length-1]
    alpha = 2.0 / (length + 1)
    for i in range(length, len(series)):
        ema.iloc[i] = alpha * series.iloc[i] + (1 - alpha) * ema.iloc[i - 1]
    return ema

def check_pinescript_5ema_green(df):
    df = df.copy()
    df["ema5"] = calc_tv_ema(df["close"], 5)
    df = df.dropna(subset=["ema5"]).reset_index(drop=True)

    now_ist = datetime.now(IST)
    market_open = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    market_close = now_ist.replace(hour=15, minute=30, second=0, microsecond=0)
    is_market_live = (market_open <= now_ist < market_close)

    latest_date = df["timestamp"].iloc[-1].date()
    today_prefix = latest_date.strftime("%d-%b")

    ll5 = None
    ll5High = None
    ll5Time = None
    ll5Idx = None

    active_green_lines = []
    last_idx = len(df) - 1
    prev_bar_date = None

    for i in range(len(df)):
        ts = df["timestamp"].iloc[i]
        curr_bar_date = ts.date()
        if prev_bar_date is not None and curr_bar_date != prev_bar_date:
            ll5 = None
            ll5High = None
            ll5Time = None
            ll5Idx = None
        prev_bar_date = curr_bar_date

        h = round(float(df["high"].iloc[i]), 2)
        l = round(float(df["low"].iloc[i]), 2)
        e = round(float(df["ema5"].iloc[i]), 2)

        is_unclosed = is_market_live and (i == last_idx)

        remaining = []
        for line_obj in active_green_lines:
            if l < line_obj["protected_low"]:
                continue
            if l <= e <= h:
                line_obj["ever_touched"] = True
            remaining.append(line_obj)
        active_green_lines = remaining

        if ll5 is not None and l < ll5:
            ll5 = None
            ll5High = None
            ll5Time = None
            ll5Idx = None

        if is_unclosed:
            continue

        is_valid_time = (ts.hour < 15) or (ts.hour == 15 and ts.minute == 0)
        below5 = (h < e)

        if below5 and is_valid_time:
            if ll5 is None or l < ll5:
                ll5 = l
                ll5High = h
                ll5Time = ts.strftime("%d-%b %H:%M")
                ll5Idx = i
        elif ll5 is not None:
            if h > ll5High:
                active_green_lines.append({
                    "signal_time": ll5Time,
                    "breakout_level": ll5High,
                    "protected_low": ll5,
                    "signal_idx": ll5Idx,
                    "entry_idx": i,
                    "ever_touched": False
                })
            ll5 = None
            ll5High = None
            ll5Time = None
            ll5Idx = None

    final_signals = []
    for sig in active_green_lines:
        if not sig["signal_time"].startswith(today_prefix):
            continue
        check_df = df.iloc[sig["signal_idx"] + 1:]
        if not check_df.empty:
            min_subsequent_low = round(float(check_df["low"].min()), 2)
            if min_subsequent_low < sig["protected_low"]:
                continue
        final_signals.append(sig)

    return final_signals
def process_single_stock(sym, inst_key, quote_vol, access_token, scan_time):
    stock_results = []
    try:
        df = fetch_candles(inst_key, access_token)
        if df.empty or len(df) < 15:
            return stock_results

        unique_dates = sorted(df["timestamp"].dt.date.unique())
        if len(unique_dates) < 2:
            return stock_results

        latest_date = unique_dates[-1]
        prev_date = unique_dates[-2]

        prev_day_df = df[df["timestamp"].dt.date == prev_date]
        today_df = df[df["timestamp"].dt.date == latest_date]

        prev_day_vol = int(prev_day_df["volume"].sum())
        today_candle_vol = int(today_df["volume"].sum())
        display_vol = max(quote_vol, today_candle_vol)

        if prev_day_vol <= 25000:
            return stock_results

        prev_day_high = round(float(prev_day_df["high"].max()), 2)
        prev_day_low = round(float(prev_day_df["low"].min()), 2)

        signals = check_pinescript_5ema_green(df)
        if signals:
            ltp = round(float(df["close"].iloc[-1]), 2)
            live_ema5 = round(float(calc_tv_ema(df["close"], 5).iloc[-1]), 2)
            for sig in signals:
                if ltp < sig["protected_low"]:
                    continue

                is_untouched_upside = (not sig["ever_touched"]) and (ltp > live_ema5)
                priority = 0 if is_untouched_upside else 1
                touch_status = "UNTOUCHED_UPSIDE (TOP)" if is_untouched_upside else "TOUCHED_ACTIVE"

                row_data = [
                    sym,
                    ltp,
                    display_vol,
                    prev_day_vol,
                    prev_day_high,
                    prev_day_low,
                    touch_status,
                    sig["signal_time"],
                    sig["breakout_level"],
                    live_ema5,
                    scan_time
                ]
                stock_results.append((sig["signal_time"], priority, row_data))
    except Exception:
        pass
    return stock_results

def run_scanner():
    now_ist = datetime.now(IST)
    force_run = os.environ.get("FORCE_RUN", "false").lower() == "true"

    market_open = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    market_close = now_ist.replace(hour=15, minute=15, second=0, microsecond=0)

    if not force_run and not (market_open <= now_ist <= market_close):
        print("Market is closed and FORCE_RUN is false. Exiting.")
        return

    client = get_gspread_client()

    token_sheet = gspread_call(client.open_by_key, TOKEN_SHEET_ID)
    token_ws = gspread_call(token_sheet.worksheet, TOKEN_TAB_NAME)
    access_token = gspread_call(token_ws.acell, TOKEN_CELL).value
    if not access_token:
        print(f"Upstox Access Token not found in {TOKEN_TAB_NAME} {TOKEN_CELL}.")
        return

    sheet = gspread_call(client.open_by_key, SCREENER_SHEET_ID)
    master_ws = gspread_call(sheet.worksheet, MASTER_TAB)
    raw_symbols = gspread_call(master_ws.col_values, 1)
    symbols = [s.strip() for s in raw_symbols[1:] if s.strip()]
    inst_map = get_upstox_instruments()

    filtered_map = filter_stocks_price_vol(symbols, inst_map, access_token)
    print(f"Scanning {len(filtered_map)} stocks on {TIMEFRAME} (Price 500-10000 & Prev Vol > 25K)...")

    try:
        out_ws = gspread_call(sheet.worksheet, OUTPUT_TAB)
    except gspread.WorksheetNotFound:
        out_ws = gspread_call(sheet.add_worksheet, title=OUTPUT_TAB, rows=500, cols=15)

    headers = [
        "Symbol", "LTP", "Today_Volume", "Prev_Day_Volume",
        "Prev_Day_High", "Prev_Day_Low", "Status",
        "NoTouch_Breakout_Time", "Breakout_High", "Current_5EMA", "Last_Updated"
    ]
    results = []
    scan_time = now_ist.strftime("%H:%M:%S")

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [
            executor.submit(process_single_stock, sym, inst_map[sym], vol, access_token, scan_time)
            for sym, vol in filtered_map.items() if sym in inst_map
        ]
        for future in as_completed(futures):
            res = future.result()
            if res:
                results.extend(res)

    results.sort(key=lambda x: (x[0], x[1]))
    rows = [headers] + [r[2] for r in results]

    gspread_call(out_ws.clear)
    gspread_call(out_ws.update, rows, "A1")
    print(f"Updated {len(rows) - 1} signals at {scan_time}")

if __name__ == "__main__":
    run_scanner()
