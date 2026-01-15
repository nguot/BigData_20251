import websocket
import json
from datetime import datetime

def on_open(ws):
    print("✅ CONNECTED")

def on_message(ws, message):
    data = json.loads(message)   # 🔥 KHÔNG ["data"]

    print(
        "📥 BINANCE MESSAGE RECEIVED",
        data["s"],
        data["p"],
        datetime.fromtimestamp(data["T"] / 1000)
    )


def on_error(ws, error):
    print("❌ ERROR", error)

def on_close(ws):
    print("🔌 CLOSED")

if __name__ == "__main__":
    ws = websocket.WebSocketApp(
        "wss://stream.binance.com:9443/ws/btcusdt@aggTrade",
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )
    ws.run_forever()
