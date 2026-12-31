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
UP_TAB = "upside Breakout"
DOWN_TAB = "downside Breakout"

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
    nifty_futs = []
    for item in data:
        seg = item.get("segment")
        itype = item.get("instrument_type")
        if seg == "NSE_EQ" and itype == "EQ":
            inst_map[item.get("trading_symbol")] = item.get("instrument_key")
        elif seg == "NSE_FO" and itype == "FUT" and item.get("name") == "NIFTY":
            nifty_futs.append((item.get("expiry", 0), item.get("instrument_key")))

    nifty_futs.sort(key=lambda x: x[0])
    nifty_fut_key = nifty_futs[0][1] if nifty_futs else None
    return inst_map, nifty_fut_key

def scan_index_ema_notouch(label, inst_key, access_token, scan_time):
    blank_row = [label, "-", "-", "-", "-", "-", "-", "-", "-", "-", "NO_DATA", "-", scan_time]
    if not inst_key:
        return blank_row, blank_row
    try:
        df = fetch_candles(inst_key, access_token)
        if df.empty or len(df) < 15:
            return blank_row, blank_row

        unique_dates = sorted(df["timestamp"].dt.date.unique())
        if len(unique_dates) < 2:
            return blank_row, blank_row

        latest_date = unique_dates[-1]
        prev_date = unique_dates[-2]

        prev_day_df = df[df["timestamp"].dt.date == prev_date]
        today_df = df[df["timestamp"].dt.date == latest_date]

        today_high = round(float(today_df["high"].max()), 2)
        today_low = round(float(today_df["low"].min()), 2)
        prev_day_high = round(float(prev_day_df["high"].max()), 2)
        prev_day_low = round(float(prev_day_df["low"].min()), 2)

        ltp = round(float(df["close"].iloc[-1]), 2)
        live_ema5 = round(float(calc_tv_ema(df["close"], 5).iloc[-1]), 2)
        signals_up, signals_down = check_pinescript_5ema_signals(df)

        valid_up = [s for s in signals_up if ltp >= s["protected_level"]]
        if valid_up:
            valid_up.sort(key=lambda s: (0 if (not s["ever_touched"] and ltp > live_ema5) else 1, s["signal_time"]))
            sig = valid_up[0]
            b_high = sig["trigger_level"]
            b_low = sig["protected_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            is_untouched = (not sig["ever_touched"]) and (ltp > live_ema5)
            status = "UNTOUCHED_UPSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            up_row = [
                label, ltp, today_high, today_low,
                prev_day_high, prev_day_low, b_high, b_low, b_mid,
                sig["signal_time"], status, live_ema5, scan_time
            ]
        else:
            up_row = [
                label, ltp, today_high, today_low,
                prev_day_high, prev_day_low, "-", "-", "-",
                "-", "NO_SIGNAL", live_ema5, scan_time
            ]

        valid_down = [s for s in signals_down if ltp <= s["protected_level"]]
        if valid_down:
            valid_down.sort(key=lambda s: (0 if (not s["ever_touched"] and ltp < live_ema5) else 1, s["signal_time"]))
            sig = valid_down[0]
            b_high = sig["protected_level"]
            b_low = sig["trigger_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            is_untouched = (not sig["ever_touched"]) and (ltp < live_ema5)
            status = "UNTOUCHED_DOWNSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            down_row = [
                label, ltp, today_high, today_low,
                prev_day_high, prev_day_low, b_high, b_low, b_mid,
                sig["signal_time"], status, live_ema5, scan_time
            ]
        else:
            down_row = [
                label, ltp, today_high, today_low,
                prev_day_high, prev_day_low, "-", "-", "-",
                "-", "NO_SIGNAL", live_ema5, scan_time
            ]

        return up_row, down_row
    except Exception:
        return blank_row, blank_row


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
def check_pinescript_5ema_signals(df):
    df = df.copy()
    df["ema5"] = calc_tv_ema(df["close"], 5)
    df = df.dropna(subset=["ema5"]).reset_index(drop=True)

    now_ist = datetime.now(IST)
    market_open = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    market_close = now_ist.replace(hour=15, minute=30, second=0, microsecond=0)
    is_market_live = (market_open <= now_ist < market_close)

    latest_date = df["timestamp"].iloc[-1].date()
    today_prefix = latest_date.strftime("%d-%b")

    ll5, ll5High, ll5Time, ll5Idx = None, None, None, None
    hh5, hh5Low, hh5Time, hh5Idx = None, None, None, None

    active_green_lines = []
    active_red_lines = []
    last_idx = len(df) - 1
    prev_bar_date = None

    for i in range(len(df)):
        ts = df["timestamp"].iloc[i]
        curr_bar_date = ts.date()
        if prev_bar_date is not None and curr_bar_date != prev_bar_date:
            ll5, ll5High, ll5Time, ll5Idx = None, None, None, None
            hh5, hh5Low, hh5Time, hh5Idx = None, None, None, None
        prev_bar_date = curr_bar_date

        h = round(float(df["high"].iloc[i]), 2)
        l = round(float(df["low"].iloc[i]), 2)
        e = round(float(df["ema5"].iloc[i]), 2)

        is_unclosed = is_market_live and (i == last_idx)

        rem_green = []
        for line_obj in active_green_lines:
            if l < line_obj["protected_level"]:
                continue
            if l <= e <= h:
                line_obj["ever_touched"] = True
            rem_green.append(line_obj)
        active_green_lines = rem_green

        rem_red = []
        for line_obj in active_red_lines:
            if h > line_obj["protected_level"]:
                continue
            if l <= e <= h:
                line_obj["ever_touched"] = True
            rem_red.append(line_obj)
        active_red_lines = rem_red

        if ll5 is not None and l < ll5:
            ll5, ll5High, ll5Time, ll5Idx = None, None, None, None
        if hh5 is not None and h > hh5:
            hh5, hh5Low, hh5Time, hh5Idx = None, None, None, None

        if is_unclosed:
            continue

        is_valid_time = (ts.hour < 15) or (ts.hour == 15 and ts.minute == 0)
        below5 = (h <= round(e * 1.0005, 2))
        above5 = (l >= round(e * 0.9995, 2))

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
                    "trigger_level": ll5High,
                    "protected_level": ll5,
                    "signal_idx": ll5Idx,
                    "ever_touched": False
                })
            ll5, ll5High, ll5Time, ll5Idx = None, None, None, None

        if above5 and is_valid_time:
            if hh5 is None or h > hh5:
                hh5 = h
                hh5Low = l
                hh5Time = ts.strftime("%d-%b %H:%M")
                hh5Idx = i
        elif hh5 is not None:
            if l < hh5Low:
                active_red_lines.append({
                    "signal_time": hh5Time,
                    "trigger_level": hh5Low,
                    "protected_level": hh5,
                    "signal_idx": hh5Idx,
                    "ever_touched": False
                })
            hh5, hh5Low, hh5Time, hh5Idx = None, None, None, None

    final_up = []
    for sig in active_green_lines:
        if not sig["signal_time"].startswith(today_prefix):
            continue
        check_df = df.iloc[sig["signal_idx"] + 1:]
        if not check_df.empty and round(float(check_df["low"].min()), 2) < sig["protected_level"]:
            continue
        final_up.append(sig)

    final_down = []
    for sig in active_red_lines:
        if not sig["signal_time"].startswith(today_prefix):
            continue
        check_df = df.iloc[sig["signal_idx"] + 1:]
        if not check_df.empty and round(float(check_df["high"].max()), 2) > sig["protected_level"]:
            continue
        final_down.append(sig)

    return final_up, final_down

def process_single_stock(sym, inst_key, quote_vol, access_token, scan_time):
    up_results = []
    down_results = []
    try:
        df = fetch_candles(inst_key, access_token)
        if df.empty or len(df) < 15:
            return up_results, down_results

        unique_dates = sorted(df["timestamp"].dt.date.unique())
        if len(unique_dates) < 2:
            return up_results, down_results

        latest_date = unique_dates[-1]
        prev_date = unique_dates[-2]

        prev_day_df = df[df["timestamp"].dt.date == prev_date]
        today_df = df[df["timestamp"].dt.date == latest_date]

        prev_day_vol = int(prev_day_df["volume"].sum())
        if prev_day_vol <= 25000:
            return up_results, down_results

        today_high = round(float(today_df["high"].max()), 2)
        today_low = round(float(today_df["low"].min()), 2)
        prev_day_high = round(float(prev_day_df["high"].max()), 2)
        prev_day_low = round(float(prev_day_df["low"].min()), 2)

        signals_up, signals_down = check_pinescript_5ema_signals(df)
        ltp = round(float(df["close"].iloc[-1]), 2)
        live_ema5 = round(float(calc_tv_ema(df["close"], 5).iloc[-1]), 2)

        for sig in signals_up:
            if ltp < sig["protected_level"]:
                continue
            b_high = sig["trigger_level"]
            b_low = sig["protected_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            is_untouched = (not sig["ever_touched"]) and (ltp > live_ema5)
            priority = 0 if is_untouched else 1
            status = "UNTOUCHED_UPSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            row_data = [
                sym, ltp, today_high, today_low,
                prev_day_high, prev_day_low, b_high, b_low, b_mid,
                sig["signal_time"], status, live_ema5, scan_time
            ]
            up_results.append((sig["signal_time"], priority, row_data))

        for sig in signals_down:
            if ltp > sig["protected_level"]:
                continue
            b_high = sig["protected_level"]
            b_low = sig["trigger_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            is_untouched = (not sig["ever_touched"]) and (ltp < live_ema5)
            priority = 0 if is_untouched else 1
            status = "UNTOUCHED_DOWNSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            row_data = [
                sym, ltp, today_high, today_low,
                prev_day_high, prev_day_low, b_high, b_low, b_mid,
                sig["signal_time"], status, live_ema5, scan_time
            ]
            down_results.append((sig["signal_time"], priority, row_data))

    except Exception:
        pass
    return up_results, down_results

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

    master_sheet = gspread_call(client.open_by_key, SCREENER_SHEET_ID)
    master_ws = gspread_call(master_sheet.worksheet, MASTER_TAB)
    raw_symbols = gspread_call(master_ws.col_values, 1)
    symbols = [s.strip() for s in raw_symbols[1:] if s.strip()]
    inst_map, nifty_fut_key = get_upstox_instruments()

    scan_time = now_ist.strftime("%H:%M:%S")

    n_up, n_down = scan_index_ema_notouch("NIFTY 50", "NSE_INDEX|Nifty 50", access_token, scan_time)
    f_up, f_down = scan_index_ema_notouch("NIFTY FUTURE", nifty_fut_key, access_token, scan_time)
    b_up, b_down = scan_index_ema_notouch("NIFTY BANK", "NSE_INDEX|Nifty Bank", access_token, scan_time)

    index_rows_up = [n_up, f_up, b_up]
    index_rows_down = [n_down, f_down, b_down]

    filtered_map = filter_stocks_price_vol(symbols, inst_map, access_token)
    print(f"Scanning {len(filtered_map)} stocks on {TIMEFRAME} (Price 500-10000 & Prev Vol > 25K)...")

    out_sheet = gspread_call(client.open_by_key, OUTPUT_SHEET_ID)

    try:
        out_ws1 = gspread_call(out_sheet.worksheet, UP_TAB)
    except gspread.WorksheetNotFound:
        out_ws1 = gspread_call(out_sheet.add_worksheet, title=UP_TAB, rows=500, cols=16)

    try:
        out_ws2 = gspread_call(out_sheet.worksheet, DOWN_TAB)
    except gspread.WorksheetNotFound:
        out_ws2 = gspread_call(out_sheet.add_worksheet, title=DOWN_TAB, rows=500, cols=16)

    headers_up = [
        "Symbol", "LTP", "High", "Low",
        "P.Day_High", "P.Day_Low", "Breakout_High", "Breakout_Low", "Breakout_Mid",
        "NoTouch_Breakout_Time", "Status", "Current_5EMA", "Last_Updated"
    ]
    headers_down = [
        "Symbol", "LTP", "High", "Low",
        "P.Day_High", "P.Day_Low", "Breakdown_High", "Breakdown_Low", "Breakdown_Mid",
        "NoTouch_Breakdown_Time", "Status", "Current_5EMA", "Last_Updated"
    ]

    all_up = []
    all_down = []

    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [
            executor.submit(process_single_stock, sym, inst_map[sym], vol, access_token, scan_time)
            for sym, vol in filtered_map.items() if sym in inst_map
        ]
        for future in as_completed(futures):
            up_res, down_res = future.result()
            if up_res:
                all_up.extend(up_res)
            if down_res:
                all_down.extend(down_res)

    all_up.sort(key=lambda x: (x[0], x[1]))
    all_down.sort(key=lambda x: (x[0], x[1]))

    rows_up = [headers_up] + [r[2] for r in all_up]
    rows_down = [headers_down] + [r[2] for r in all_down]

    gspread_call(out_ws1.batch_clear, ["B4:N500"])
    gspread_call(out_ws1.update, index_rows_up, "B4")
    gspread_call(out_ws1.update, rows_up, "B7")

    gspread_call(out_ws2.batch_clear, ["B4:N500"])
    gspread_call(out_ws2.update, index_rows_down, "B4")
    gspread_call(out_ws2.update, rows_down, "B7")

    print(f"Updated Indices (B4:N6), {len(rows_up) - 1} UP & {len(rows_down) - 1} DOWN at {scan_time}")

if __name__ == "__main__":
    run_scanner()

