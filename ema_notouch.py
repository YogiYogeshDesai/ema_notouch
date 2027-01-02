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
    blank_row = [
        label, "-", "-", "-", "-", "-", "-", "-", "-",
        "-", "-", "-", "-", "-", "-", "NO_DATA", "-", scan_time
    ]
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
            b_high, b_low = sig["trigger_level"], sig["protected_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            risk = round(b_high - b_low, 2)
            sl_pct = round((risk / b_high) * 100, 2) if b_high > 0 else 0.0
            target_1_2 = round(b_high + (2 * risk), 2)
            tgt_status = "TARGET HIT ✅" if today_high >= target_1_2 else "OPEN"
            is_untouched = (not sig["ever_touched"]) and (ltp > live_ema5)
            h1_ok = (ema20_1h is not None and ltp > ema20_1h)
            grade = "A+ SETUP" if (is_untouched and h1_ok and sl_pct <= 1.5) else ("A SETUP" if is_untouched else "B SETUP")
            conf = "1H_20EMA" if h1_ok else "-"
            status = "UNTOUCHED_UPSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            up_row = [
                label, ltp, sig["signal_time"], b_low, b_mid, b_high,
                f"{sl_pct}%", target_1_2, tgt_status, grade, conf,
                today_high, prev_day_high, today_low, prev_day_low,
                status, live_ema5, scan_time
            ]
        else:
            up_row = [
                label, ltp, "-", "-", "-", "-", "-", "-", "-", "-", "-",
                today_high, prev_day_high, today_low, prev_day_low, "NO_SIGNAL", live_ema5, scan_time
            ]

        valid_down = [s for s in signals_down if ltp <= s["protected_level"]]
        if valid_down:
            valid_down.sort(key=lambda s: (0 if (not s["ever_touched"] and ltp < live_ema5) else 1, s["signal_time"]))
            sig = valid_down[0]
            b_high, b_low = sig["protected_level"], sig["trigger_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            risk = round(b_high - b_low, 2)
            sl_pct = round((risk / b_low) * 100, 2) if b_low > 0 else 0.0
            target_1_2 = round(b_low - (2 * risk), 2)
            tgt_status = "TARGET HIT ✅" if today_low <= target_1_2 else "OPEN"
            is_untouched = (not sig["ever_touched"]) and (ltp < live_ema5)
            h1_ok = (ema20_1h is not None and ltp < ema20_1h)
            grade = "A+ SETUP" if (is_untouched and h1_ok and sl_pct <= 1.5) else ("A SETUP" if is_untouched else "B SETUP")
            conf = "1H_20EMA" if h1_ok else "-"
            status = "UNTOUCHED_DOWNSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            down_row = [
                label, ltp, sig["signal_time"], b_low, b_mid, b_high,
                f"{sl_pct}%", target_1_2, tgt_status, grade, conf,
                today_high, prev_day_high, today_low, prev_day_low,
                status, live_ema5, scan_time
            ]
        else:
            down_row = [
                label, ltp, "-", "-", "-", "-", "-", "-", "-", "-", "-",
                today_high, prev_day_high, today_low, prev_day_low, "NO_SIGNAL", live_ema5, scan_time
            ]

        return up_row, down_row
    except Exception:
        return blank_row, blank_row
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

        latest_date, prev_date = unique_dates[-1], unique_dates[-2]
        prev_day_df = df[df["timestamp"].dt.date == prev_date]
        today_df = df[df["timestamp"].dt.date == latest_date]

        if int(prev_day_df["volume"].sum()) <= 25000:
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
            b_high, b_low = sig["trigger_level"], sig["protected_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            risk = round(b_high - b_low, 2)
            sl_pct = round((risk / b_high) * 100, 2) if b_high > 0 else 0.0
            target_1_2 = round(b_high + (2 * risk), 2)

            after_df = df.iloc[sig["signal_idx"] + 1:]
            max_after = round(float(after_df["high"].max()), 2) if not after_df.empty else ltp
            tgt_status = "TARGET HIT ✅" if max_after >= target_1_2 else "OPEN"

            is_untouched = (not sig["ever_touched"]) and (ltp > live_ema5)
            vol_ok = sig["vol_spike"]
            vwap_ok = (vwap is not None and ltp > vwap)
            h1_ok = (ema20_1h is not None and ltp > ema20_1h)

            tags = [t for t, ok in [("VOL_1.5X", vol_ok), ("ABOVE_VWAP", vwap_ok), ("1H_20EMA", h1_ok)] if ok]
            conf_str = " + ".join(tags) if tags else "-"

            if is_untouched and vol_ok and vwap_ok and h1_ok and sl_pct <= 1.5:
                grade, grade_rank = "A+ SETUP", 0
            elif is_untouched and (vwap_ok or h1_ok):
                grade, grade_rank = "A SETUP", 1
            elif is_untouched:
                grade, grade_rank = "B+ SETUP", 2
            else:
                grade, grade_rank = "B SETUP", 3

            status = "UNTOUCHED_UPSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            row_data = [
                sym, ltp, sig["signal_time"], b_low, b_mid, b_high,
                f"{sl_pct}%", target_1_2, tgt_status, grade, conf_str,
                today_high, prev_day_high, today_low, prev_day_low,
                status, live_ema5, scan_time
            ]
            up_results.append((grade_rank, sig["signal_time"], row_data, f"UP|{sym}|{sig['signal_time']}", grade))

        for sig in signals_down:
            if ltp > sig["protected_level"]:
                continue
            b_high, b_low = sig["protected_level"], sig["trigger_level"]
            b_mid = round((b_high + b_low) / 2.0, 2)
            risk = round(b_high - b_low, 2)
            sl_pct = round((risk / b_low) * 100, 2) if b_low > 0 else 0.0
            target_1_2 = round(b_low - (2 * risk), 2)

            after_df = df.iloc[sig["signal_idx"] + 1:]
            min_after = round(float(after_df["low"].min()), 2) if not after_df.empty else ltp
            tgt_status = "TARGET HIT ✅" if min_after <= target_1_2 else "OPEN"

            is_untouched = (not sig["ever_touched"]) and (ltp < live_ema5)
            vol_ok = sig["vol_spike"]
            vwap_ok = (vwap is not None and ltp < vwap)
            h1_ok = (ema20_1h is not None and ltp < ema20_1h)

            tags = [t for t, ok in [("VOL_1.5X", vol_ok), ("BELOW_VWAP", vwap_ok), ("1H_20EMA", h1_ok)] if ok]
            conf_str = " + ".join(tags) if tags else "-"

            if is_untouched and vol_ok and vwap_ok and h1_ok and sl_pct <= 1.5:
                grade, grade_rank = "A+ SETUP", 0
            elif is_untouched and (vwap_ok or h1_ok):
                grade, grade_rank = "A SETUP", 1
            elif is_untouched:
                grade, grade_rank = "B+ SETUP", 2
            else:
                grade, grade_rank = "B SETUP", 3

            status = "UNTOUCHED_DOWNSIDE (TOP)" if is_untouched else "TOUCHED_ACTIVE"
            row_data = [
                sym, ltp, sig["signal_time"], b_low, b_mid, b_high,
                f"{sl_pct}%", target_1_2, tgt_status, grade, conf_str,
                today_high, prev_day_high, today_low, prev_day_low,
                status, live_ema5, scan_time
            ]
            down_results.append((grade_rank, sig["signal_time"], row_data, f"DOWN|{sym}|{sig['signal_time']}", grade))

    except Exception:
        pass
    return up_results, down_results
def run_scanner():
    now_ist = datetime.now(IST)
    force_run = os.environ.get("FORCE_RUN", "false").lower() == "true"

    is_weekend = now_ist.weekday() >= 5
    market_open = now_ist.replace(hour=9, minute=15, second=0, microsecond=0)
    market_close = now_ist.replace(hour=15, minute=15, second=0, microsecond=0)
    is_market_time = (not is_weekend) and (market_open <= now_ist <= market_close)

    if not force_run and not is_market_time:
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

    filtered_map = filter_stocks_price_vol(symbols, inst_map, access_token)
    print(f"Scanning {len(filtered_map)} stocks on {TIMEFRAME}...")

    out_sheet = gspread_call(client.open_by_key, OUTPUT_SHEET_ID)
    out_ws1 = gspread_call(out_sheet.worksheet, UP_TAB)
    out_ws2 = gspread_call(out_sheet.worksheet, DOWN_TAB)
    log_ws = gspread_call(out_sheet.worksheet, ALERT_LOG_TAB)

    logged_rows = gspread_call(log_ws.get_all_values)
    sent_alerts = {r[1] for r in logged_rows if len(r) >= 2 and r[0] == today_str}

    headers_up = [
        "Symbol", "LTP", "NoTouch_Breakout_Time", "Breakout_Low", "Breakout_Mid", "Breakout_High",
        "SL_%", "Target_1_2", "Target_Status", "Setup_Grade", "Confluence",
        "High", "P.Day_High", "Low", "P.Day_Low", "Status", "Current_5EMA", "Last_Updated"
    ]
    headers_down = [
        "Symbol", "LTP", "NoTouch_Breakdown_Time", "Breakdown_Low", "Breakdown_Mid", "Breakdown_High",
        "SL_%", "Target_1_2", "Target_Status", "Setup_Grade", "Confluence",
        "High", "P.Day_High", "Low", "P.Day_Low", "Status", "Current_5EMA", "Last_Updated"
    ]
    all_up, all_down = [], []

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

    gspread_call(out_ws1.batch_clear, ["B4:S500"])
    gspread_call(out_ws1.update, [n_up, f_up, b_up], "B4")
    gspread_call(out_ws1.update, [headers_up] + [r[2] for r in all_up], "B7")

    gspread_call(out_ws2.batch_clear, ["B4:S500"])
    gspread_call(out_ws2.update, [n_down, f_down, b_down], "B4")
    gspread_call(out_ws2.update, [headers_down] + [r[2] for r in all_down], "B7")

    new_logs = []

    def handle_alerts(items_list, side):
        dir_txt = "🟢 UPSIDE" if side == "UPSIDE" else "🔴 DOWNSIDE"
        for item in items_list:
            row = item[2]
            sym, ltp, nt_time, low_v, high_v = row[0], row[1], row[2], row[3], row[5]
            sl_pct, tgt_v, tgt_status, grade, conf = row[6], row[7], row[8], row[9], row[10]
            entry_lbl = f"High: {high_v}" if side == "UPSIDE" else f"Low: {low_v}"
            sl_lbl = f"Low: {low_v}" if side == "UPSIDE" else f"High: {high_v}"

            s_key = f"{sym}_{side}_{nt_time}_SETUP"
            if grade in ["A+ SETUP", "A SETUP"] and s_key not in sent_alerts:
                msg = (
                    f"🚀 <b>5 EMA NO-TOUCH ({dir_txt})</b>\n"
                    f"📌 <b>Stock:</b> #{sym} | ⭐ <b>{grade}</b>\n"
                    f"⏰ <b>Time:</b> {nt_time} | 💰 <b>LTP:</b> {ltp}\n"
                    f"🎯 <b>Trigger ({entry_lbl})</b> | <b>SL ({sl_lbl} | {sl_pct})</b>\n"
                    f"🏆 <b>Target (1:2):</b> {tgt_v} | 📊 <b>Conf:</b> {conf}"
                )
                if send_telegram_alert(msg):
                    sent_alerts.add(s_key)
                    new_logs.append([today_str, s_key, f"{sym} ({grade})"])

            t_key = f"{sym}_{side}_{nt_time}_TARGET"
            if tgt_status == "TARGET HIT ✅" and t_key not in sent_alerts:
                msg = (
                    f"✅ <b>TARGET HIT (1:2) - {dir_txt}</b>\n"
                    f"📌 <b>Stock:</b> #{sym} | ⭐ <b>{grade}</b>\n"
                    f"⏰ <b>Setup Time:</b> {nt_time} | 🏆 <b>Target:</b> {tgt_v} | 💰 <b>LTP:</b> {ltp}"
                )
                if send_telegram_alert(msg):
                    sent_alerts.add(t_key)
                    new_logs.append([today_str, t_key, f"{sym} (TARGET HIT)"])

    handle_alerts(all_up, "UPSIDE")
    handle_alerts(all_down, "DOWNSIDE")

    if new_logs:
        gspread_call(log_ws.append_rows, new_logs)

    print(f"Updated Indices & Screener: {len(all_up)} UP & {len(all_down)} DOWN at {scan_time}")

if __name__ == "__main__":
    run_scanner()
