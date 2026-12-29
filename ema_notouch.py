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
    from_date = (datetime.now(IST) - timedelta(days=10)).strftime("%Y-%m-%d")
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

    # TradingView મુજબ 09:15 થી 5-મિનિટની કેન્ડલ બનાવવા માટે origin="start" અથવા offset="15min"
    df_5m = df.resample("5min", origin="start").agg({
        "open": "first",
        "high": "max",
        "low": "min",
        "close": "last",
        "volume": "sum"
    }).dropna().reset_index()

    return df_5m

def check_5ema_signals(df):
    df = df.copy()
    # ચાર્ટમાં દેખાતી લાલ લાઈન (5 EMA)
    df["ema5"] = df["close"].ewm(span=5, adjust=False).mean()
    today_date = datetime.now(IST).date()

    active_signals = []
    alert_candle = None

    for i in range(1, len(df)):
        h = df["high"].iloc[i]
        l = df["low"].iloc[i]
        e = df["ema5"].iloc[i]

        prev_h = df["high"].iloc[i - 1]
        prev_l = df["low"].iloc[i - 1]
        prev_e = df["ema5"].iloc[i - 1]
        prev_ts = df["timestamp"].iloc[i - 1]

        if prev_ts.date() != today_date:
            continue

        # 1. જો કોઈ એક્ટિવ સિગ્નલનો Low (લીલી લાઈન) તૂટે તો તે સિગ્નલ રિમૂવ કરો
        remaining = []
        for sig in active_signals:
            if i > sig["entry_idx"] and l < sig["protected_low"]:
                continue
            if l <= e <= h:
                sig["ever_touched"] = True
            remaining.append(sig)
        active_signals = remaining

        # 2. ચાર્ટ મુજબ: જ્યારે પણ કેન્ડલ 5 EMA ને અડક્યા વગર નીચે બને (prev_h < prev_e)
        if prev_h < prev_e:
            # જો નવી નીચી કેન્ડલ બને તો એલર્ટ લેવલ અપડેટ કરો
            if alert_candle is None or prev_l < alert_candle["low"]:
                alert_candle = {
                    "high": prev_h,
                    "low": prev_l,
                    "time": prev_ts.strftime("%d-%b %H:%M")
                }

        # 3. જો એલર્ટ કેન્ડલનો High (જાંબલી લાઈન) તૂટે તો નવું બ્રેકઆઉટ સિગ્નલ ઉમેરો
        if alert_candle is not None and h > alert_candle["high"]:
            if not any(s["signal_time"] == alert_candle["time"] for s in active_signals):
                touched_now = (l <= e <= h)
                active_signals.append({
                    "signal_time": alert_candle["time"],
                    "breakout_level": round(alert_candle["high"], 2),
                    "protected_low": alert_candle["low"],
                    "entry_idx": i,
                    "ema5": round(e, 2),
                    "ever_touched": touched_now
                })
            # બ્રેકઆઉટ થયા પછી આ એલર્ટ કેન્ડલ રીસેટ કરો જેથી ફરી નવો No-Touch બને ત્યારે જ નવી લાઈન બને
            alert_candle = None

    return active_signals


        # જ્યારે કેન્ડલનો Close 5 EMA ની ઉપર બંધ થાય ત્યારે જ વેવ અનલોક થશે
        if prev_c > prev_e:
            wave_locked = False
            if prev_l > prev_e:
                ll = None
                ll_time = None

        # 2. એકદમ કડક No-Touch શરત (prev_h < prev_e) અને વેવ લોક ન હોય ત્યારે
        if (prev_h < prev_e) and (not wave_locked):
            if ll is None or prev_l < ll:
                ll = prev_l
                ll_time = prev_ts.strftime("%d-%b %H:%M")

            if h > prev_h:
                if not any(s["signal_time"] == ll_time for s in active_signals):
                    touched_now = (l <= e <= h)
                    active_signals.append({
                        "signal_time": ll_time,
                        "breakout_level": round(prev_h, 2),
                        "protected_low": ll,
                        "entry_idx": i,
                        "ema5": round(e, 2),
                        "ever_touched": touched_now
                    })
                ll = None
                ll_time = None
                wave_locked = True

    return active_signals


def process_single_stock(sym, inst_key, today_vol, access_token, scan_time):
    stock_results = []
    try:
        df = fetch_5m_candles(inst_key, access_token)
        if df.empty or len(df) < 15:
            return stock_results

        signals = check_5ema_signals(df)
        if signals:
            ltp = round(df["close"].iloc[-1], 2)
            live_ema5 = round(df["close"].ewm(span=5, adjust=False).mean().iloc[-1], 2)
            for sig in signals:
                is_untouched_upside = (not sig["ever_touched"]) and (ltp > live_ema5)
                priority = 0 if is_untouched_upside else 1
                touch_status = "UNTOUCHED_UPSIDE (TOP)" if is_untouched_upside else "TOUCHED_ACTIVE"

                row_data = [
                    sym,
                    ltp,
                    today_vol,
                    touch_status,
                    sig["signal_time"],
                    sig["breakout_level"],
                    live_ema5,
                    scan_time
                ]
                stock_results.append((priority, sig["signal_time"], row_data))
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

    filtered_map = filter_stocks_price_vol(symbols, inst_map, access_token)
    print(f"Scanning {len(filtered_map)} stocks (Price 500-10000 & Vol > 1L)...")

    try:
        out_ws = sheet.worksheet(OUTPUT_TAB)
    except gspread.WorksheetNotFound:
        out_ws = sheet.add_worksheet(title=OUTPUT_TAB, rows=500, cols=10)

    headers = [
        "Symbol", "LTP", "Today_Volume", "Status",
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

    untouched = [r for r in results if r[0] == 0]
    touched = [r for r in results if r[0] == 1]
    untouched.sort(key=lambda x: x[1], reverse=True)
    touched.sort(key=lambda x: x[1], reverse=True)

    rows = [headers] + [r[2] for r in untouched] + [r[2] for r in touched]

    out_ws.clear()
    out_ws.update(rows, "A1")
    print(f"Updated {len(rows) - 1} signals (Top Untouched: {len(untouched)}) at {scan_time}")

if __name__ == "__main__":
    run_scanner()
