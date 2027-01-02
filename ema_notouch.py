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
ALERT_LOG_TAB = "Alert_Log"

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

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

def send_telegram_alert(message):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    host = "".join(["https://", "api.telegram", ".org/bot"])
    url = f"{host}{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }
    try:
        res = requests.post(url, json=payload, timeout=10)
        if res.status_code != 200:
            print("Telegram API Error:", res.status_code, res.text)
        return res.status_code == 200
    except Exception as e:
        print("Telegram Exception:", e)
        return False
        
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
    blank_row = [label, "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "-", "NO_DATA", "-", scan_time]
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
        ema20_1h = calc_1h_ema20(df)
        signals_up, signals_down = check_pinescript_5ema_signals(df)

        valid_up = [s for s in signals_up if ltp >= s["protected_level"]]
        if valid_up:
            valid_up.sort(key=lambda s: (0 if (not s["ever_touched"] and ltp > live_ema5) else 1, s["signal_time"]))
            sig = valid_up[0]
            b_high = sig["trigger_level"]
            b_low = sig["protected_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            risk = round(b_high - b_low, 2)
            sl_pct = round((risk / b_high) * 100, 2) if b_high > 0 else 0.0
            target_1_2 = round(b_high + (2 * risk), 2)
            is_untouched = (not sig["ever_touched"]) and (ltp > live_ema5)
            h1_ok = (ema20_1h is not None and ltp > ema20_1h)
            grade = "A+ SETUP" if (is_untouched and h1_ok and sl_pct <= 1.5) else ("A SETUP" if is_untouched else "B SETUP")
            conf = "1H_20EMA" if h1_ok else "-"
            status = "UNTOUCHED_UPSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            up_row = [
                label, ltp, sig["signal_time"], b_low, b_mid, b_high,
                f"{sl_pct}%", target_1_2, grade, conf,
                today_high, prev_day_high, today_low, prev_day_low,
                status, live_ema5, scan_time
            ]
        else:
            up_row = [
                label, ltp, "-", "-", "-", "-",
                "-", "-", "-", "-",
                today_high, prev_day_high, today_low, prev_day_low,
                "NO_SIGNAL", live_ema5, scan_time
            ]

        valid_down = [s for s in signals_down if ltp <= s["protected_level"]]
        if valid_down:
            valid_down.sort(key=lambda s: (0 if (not s["ever_touched"] and ltp < live_ema5) else 1, s["signal_time"]))
            sig = valid_down[0]
            b_high = sig["protected_level"]
            b_low = sig["trigger_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            risk = round(b_high - b_low, 2)
            sl_pct = round((risk / b_low) * 100, 2) if b_low > 0 else 0.0
            target_1_2 = round(b_low - (2 * risk), 2)
            is_untouched = (not sig["ever_touched"]) and (ltp < live_ema5)
            h1_ok = (ema20_1h is not None and ltp < ema20_1h)
            grade = "A+ SETUP" if (is_untouched and h1_ok and sl_pct <= 1.5) else ("A SETUP" if is_untouched else "B SETUP")
            conf = "1H_20EMA" if h1_ok else "-"
            status = "UNTOUCHED_DOWNSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            down_row = [
                label, ltp, sig["signal_time"], b_low, b_mid, b_high,
                f"{sl_pct}%", target_1_2, grade, conf,
                today_high, prev_day_high, today_low, prev_day_low,
                status, live_ema5, scan_time
            ]
        else:
            down_row = [
                label, ltp, "-", "-", "-", "-",
                "-", "-", "-", "-",
                today_high, prev_day_high, today_low, prev_day_low,
                "NO_SIGNAL", live_ema5, scan_time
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
    if len(series) < length:
        return pd.Series([float('nan')] * len(series), index=series.index)
    sma = series.rolling(window=length, min_periods=length).mean()
    ema = series.copy()
    ema.iloc[:length-1] = float('nan')
    ema.iloc[length-1] = sma.iloc[length-1]
    alpha = 2.0 / (length + 1)
    for i in range(length, len(series)):
        ema.iloc[i] = alpha * series.iloc[i] + (1 - alpha) * ema.iloc[i - 1]
    return ema

def calc_1h_ema20(df_15m):
    try:
        temp = df_15m.set_index("timestamp")
        df_1h = temp.resample("1h", offset="15min").agg({"close": "last"}).dropna()
        if len(df_1h) < 20:
            return None
        ema20 = calc_tv_ema(df_1h["close"], 20).iloc[-1]
        return round(float(ema20), 2) if pd.notna(ema20) else None
    except Exception:
        return None

def calc_today_vwap(today_df):
    try:
        vol = today_df["volume"]
        total_vol = vol.sum()
        if total_vol <= 0:
            return None
        typical_price = (today_df["high"] + today_df["low"] + today_df["close"]) / 3.0
        vwap = (typical_price * vol).sum() / total_vol
        return round(float(vwap), 2)
    except Exception:
        return None

def check_pinescript_5ema_signals(df):
    df = df.copy()
    df["ema5"] = calc_tv_ema(df["close"], 5)
    df["avg_vol10"] = df["volume"].rolling(window=10, min_periods=3).mean().shift(1)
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
        v = float(df["volume"].iloc[i])
        avg_v = float(df["avg_vol10"].iloc[i]) if pd.notna(df["avg_vol10"].iloc[i]) else 0.0
        is_vol_spike = (avg_v > 0 and v >= avg_v * 1.5)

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
                    "ever_touched": False,
                    "vol_spike": is_vol_spike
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
                    "ever_touched": False,
                    "vol_spike": is_vol_spike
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
        ema20_1h = calc_1h_ema20(df)
        vwap = calc_today_vwap(today_df)

        for sig in signals_up:
            if ltp < sig["protected_level"]:
                continue
            b_high = sig["trigger_level"]
            b_low = sig["protected_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            risk = round(b_high - b_low, 2)
            sl_pct = round((risk / b_high) * 100, 2) if b_high > 0 else 0.0
            target_1_2 = round(b_high + (2 * risk), 2)

            is_untouched = (not sig["ever_touched"]) and (ltp > live_ema5)
            vol_ok = sig["vol_spike"]
            vwap_ok = (vwap is not None and ltp > vwap)
            h1_ok = (ema20_1h is not None and ltp > ema20_1h)

            tags = []
            if vol_ok:
                tags.append("VOL_1.5X")
            if vwap_ok:
                tags.append("ABOVE_VWAP")
            if h1_ok:
                tags.append("1H_20EMA")
            conf_str = " + ".join(tags) if tags else "-"

            if is_untouched and vol_ok and vwap_ok and h1_ok and sl_pct <= 1.5:
                grade = "A+ SETUP"
                grade_rank = 0
            elif is_untouched and (vwap_ok or h1_ok):
                grade = "A SETUP"
                grade_rank = 1
            elif is_untouched:
                grade = "B+ SETUP"
                grade_rank = 2
            else:
                grade = "B SETUP"
                grade_rank = 3

            status = "UNTOUCHED_UPSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            row_data = [
                sym, ltp, sig["signal_time"], b_low, b_mid, b_high,
                f"{sl_pct}%", target_1_2, grade, conf_str,
                today_high, prev_day_high, today_low, prev_day_low,
                status, live_ema5, scan_time
            ]
            alert_id = f"UP|{sym}|{sig['signal_time']}"
            up_results.append((grade_rank, sig["signal_time"], row_data, alert_id, grade))

        for sig in signals_down:
            if ltp > sig["protected_level"]:
                continue
            b_high = sig["protected_level"]
            b_low = sig["trigger_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            risk = round(b_high - b_low, 2)
            sl_pct = round((risk / b_low) * 100, 2) if b_low > 0 else 0.0
            target_1_2 = round(b_low - (2 * risk), 2)

            is_untouched = (not sig["ever_touched"]) and (ltp < live_ema5)
            vol_ok = sig["vol_spike"]
            vwap_ok = (vwap is not None and ltp < vwap)
            h1_ok = (ema20_1h is not None and ltp < ema20_1h)

            tags = []
            if vol_ok:
                tags.append("VOL_1.5X")
            if vwap_ok:
                tags.append("BELOW_VWAP")
            if h1_ok:
                tags.append("1H_20EMA")
            conf_str = " + ".join(tags) if tags else "-"

            if is_untouched and vol_ok and vwap_ok and h1_ok and sl_pct <= 1.5:
                grade = "A+ SETUP"
                grade_rank = 0
            elif is_untouched and (vwap_ok or h1_ok):
                grade = "A SETUP"
                grade_rank = 1
            elif is_untouched:
                grade = "B+ SETUP"
                grade_rank = 2
            else:
                grade = "B SETUP"
                grade_rank = 3

            status = "UNTOUCHED_DOWNSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            row_data = [
                sym, ltp, sig["signal_time"], b_low, b_mid, b_high,
                f"{sl_pct}%", target_1_2, grade, conf_str,
                today_high, prev_day_high, today_low, prev_day_low,
                status, live_ema5, scan_time
            ]
            alert_id = f"DOWN|{sym}|{sig['signal_time']}"
            down_results.append((grade_rank, sig["signal_time"], row_data, alert_id, grade))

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
    today_str = now_ist.strftime("%Y-%m-%d")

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
        out_ws1 = gspread_call(out_sheet.add_worksheet, title=UP_TAB, rows=500, cols=20)

    try:
        out_ws2 = gspread_call(out_sheet.worksheet, DOWN_TAB)
    except gspread.WorksheetNotFound:
        out_ws2 = gspread_call(out_sheet.add_worksheet, title=DOWN_TAB, rows=500, cols=20)

    try:
        log_ws = gspread_call(out_sheet.worksheet, ALERT_LOG_TAB)
    except gspread.WorksheetNotFound:
        log_ws = gspread_call(out_sheet.add_worksheet, title=ALERT_LOG_TAB, rows=1000, cols=3)

    logged_rows = gspread_call(log_ws.get_all_values)
    sent_alerts = {r[1] for r in logged_rows if len(r) >= 2 and r[0] == today_str}

    headers_up = [
        "Symbol", "LTP", "NoTouch_Breakout_Time", "Breakout_Low", "Breakout_Mid", "Breakout_High",
        "SL_%", "Target_1_2", "Target_Status", "Setup_Grade", "Confluence",
        "High", "P.Day_High", "Low", "P.Day_Low",
        "Status", "Current_5EMA", "Last_Updated"
    ]
    headers_down = [
        "Symbol", "LTP", "NoTouch_Breakdown_Time", "Breakdown_Low", "Breakdown_Mid", "Breakdown_High",
        "SL_%", "Target_1_2", "Target_Status", "Setup_Grade", "Confluence",
        "High", "P.Day_High", "Low", "P.Day_Low",
        "Status", "Current_5EMA", "Last_Updated"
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

    gspread_call(out_ws1.batch_clear, ["B4:R500"])
    gspread_call(out_ws1.update, index_rows_up, "B4")
    gspread_call(out_ws1.update, rows_up, "B7")

    gspread_call(out_ws2.batch_clear, ["B4:R500"])
    gspread_call(out_ws2.update, index_rows_down, "B4")
    gspread_call(out_ws2.update, rows_down, "B7")

    new_logs = []

    def handle_stock_alerts(items_list, side):
        direction_txt = "🟢 UPSIDE" if side == "UPSIDE" else "🔴 DOWNSIDE"
        for item in items_list:
            row = item[2]
            sym = row[0]
            ltp = row[1]
            nt_time = row[2]
            low_v = row[3]
            high_v = row[5]
            sl_pct = row[6]
            tgt_v = row[7]
            tgt_status = row[8]
            grade = row[9]
            conf = row[10]

            entry_lbl = f"High: {high_v}" if side == "UPSIDE" else f"Low: {low_v}"
            sl_lbl = f"Low: {low_v}" if side == "UPSIDE" else f"High: {high_v}"

            # 1. New Setup Alert (A+ SETUP અને A SETUP માટે)
            setup_key = f"{sym}_{side}_{nt_time}_SETUP"
            if grade in ["A+ SETUP", "A SETUP"] and setup_key not in sent_alerts:
                msg = (
                    f"🚀 <b>5 EMA NO-TOUCH ({direction_txt})</b>\n"
                    f"📌 <b>Stock:</b> #{sym}\n"
                    f"⭐ <b>Grade:</b> {grade}\n"
                    f"⏰ <b>Candle Time:</b> {nt_time}\n"
                    f"💰 <b>LTP:</b> {ltp}\n"
                    f"🎯 <b>Trigger ({entry_lbl})</b> | <b>SL ({sl_lbl} | {sl_pct}%)</b>\n"
                    f"🏆 <b>Target (1:2):</b> {tgt_v}\n"
                    f"📊 <b>Confluence:</b> {conf if conf else 'None'}"
                )
                if send_telegram_alert(msg):
                    sent_alerts.add(setup_key)
                    new_logs.append([today_str, setup_key, f"{sym} ({grade})"])

            # 2. Target Hit Alert (TARGET HIT ✅ થવા પર)
            target_key = f"{sym}_{side}_{nt_time}_TARGET"
            if tgt_status == "TARGET HIT ✅" and target_key not in sent_alerts:
                msg = (
                    f"✅ <b>TARGET HIT (1:2) - {direction_txt}</b>\n"
                    f"📌 <b>Stock:</b> #{sym}\n"
                    f"⭐ <b>Grade:</b> {grade}\n"
                    f"⏰ <b>Setup Time:</b> {nt_time}\n"
                    f"🏆 <b>Target:</b> {tgt_v} | <b>Current LTP:</b> {ltp}"
                )
                if send_telegram_alert(msg):
                    sent_alerts.add(target_key)
                    new_logs.append([today_str, target_key, f"{sym} (TARGET HIT)"])

    handle_stock_alerts(all_up, "UPSIDE")
    handle_stock_alerts(all_down, "DOWNSIDE")

    if new_logs:
        gspread_call(log_ws.append_rows, new_logs)

    print(f"Updated Indices & Screener: {len(all_up)} UP & {len(all_down)} DOWN at {scan_time}")


if __name__ == "__main__":
    run_scanner()


