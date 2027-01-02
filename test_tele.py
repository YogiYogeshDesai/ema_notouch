import requests

BOT_TOKEN = " 8922331326:AAHpzXM9R_H2x6jKyNGFJuFWPZqJl1UYmlg"
CHAT_ID = "તમારો_CHAT_ID_અહીં_મૂકો"

url = f"https://telegram.org{BOT_TOKEN}/sendMessage"
payload = {
    "chat_id": CHAT_ID,
    "text": "👋 Hello! 5 EMA Screener Bot તૈયાર છે! 🚀"
}

res = requests.post(url, json=payload, timeout=10)
print("Status Code:", res.status_code)
print("Response:", res.json())
