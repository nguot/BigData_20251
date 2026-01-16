# from dotenv import load_dotenv
# from datetime import datetime, timedelta, time, timezone
# import yfinance as yf
# import json
# import time as t

# load_dotenv()

# def _to_jsonable(v):
#     # pandas Series -> lấy 1 giá trị (thường là ticker đang xử lý)
#     try:
#         import pandas as pd
#         if isinstance(v, pd.Series):
#             # nếu Series có 1 phần tử thì lấy luôn, nếu nhiều thì lấy phần tử đầu
#             v = v.iloc[0]
#         if isinstance(v, pd.Timestamp):
#             return v.to_pydatetime().isoformat()
#     except Exception:
#         pass

#     # numpy types -> python native
#     try:
#         import numpy as np
#         if isinstance(v, np.generic):
#             return v.item()
#     except Exception:
#         pass

#     # python primitives ok
#     if v is None or isinstance(v, (str, int, float, bool)):
#         return v

#     # fallback: stringify
#     return str(v)

# def delivery_report(err, msg):
#     if err is not None:
#         print('Message delivery failed: {}'.format(err))
#     else:
#         print('Message delivered to {} [{}]'.format(msg.topic(), msg.partition()))

# def send_to_kafka(producer, topic, key, partition, message):
#     clean = {k: _to_jsonable(v) for k, v in message.items()}
#     producer.produce(
#         topic,
#         key=key,
#         # nếu muốn ép partition theo symbol_index thì bật dòng dưới
#         # partition=partition,
#         value=json.dumps(clean).encode("utf-8"),
#         callback=delivery_report
#     )
#     producer.flush()
    
# def retrieve_real_time_data(producer, stock_symbol, kafka_topic):
#     stock_symbols = stock_symbol.split(",") if stock_symbol else []
#     if not stock_symbols:
#         print(f"No stock symbols provided in the environment variable.")
#         exit(1)
#     while True:
#         # Fetch real-time data for the last 1 minute
#         is_market_open_bool = True
#         if is_market_open_bool:
#             end_time = datetime.now()
#             start_time = end_time - timedelta(days=1)
#             for symbol_index, stock_symbol in enumerate(stock_symbols):
#                 real_time_data = yf.download(stock_symbol, start=start_time, end=end_time, interval="1m")
#                 if not real_time_data.empty:
#                     # Convert and send the latest real-time data point to Kafka
#                     latest_data_point = real_time_data.iloc[-1]
#                     real_time_data_point = {
#                         'stock': stock_symbol,
#                         'date': latest_data_point.name.isoformat(),
#                         'open': latest_data_point['Open'],
#                         'high': latest_data_point['High'],
#                         'low': latest_data_point['Low'],
#                         'close': latest_data_point['Close'],
#                         'volume': latest_data_point['Volume']
#                     }
#                     send_to_kafka(producer, kafka_topic, stock_symbol, symbol_index, real_time_data_point)
#         else:
#             print("Market is closing")
#         t.sleep(5)

from dotenv import load_dotenv
from datetime import datetime
import websocket
import json
import time

load_dotenv()

# ========== Kafka helpers ==========
def delivery_report(err, msg):
    if err:
        print(" Delivery failed:", err)

def send_to_kafka(producer, topic, key, message):
    producer.produce(
        topic,
        key=key,
        value=json.dumps(message).encode("utf-8"),
        callback=delivery_report
    )
    producer.poll(0)   # không flush mỗi message

# ========== Symbol normalize ==========
def normalize_binance_symbol(s: str) -> str:
    s = s.strip().upper()
    if "-" in s:
        base, quote = s.split("-")
        if quote == "USD":
            return base + "USDT"
    return s

# ========== Binance WS ==========
def retrieve_real_time_data(producer, symbols, kafka_topic):
    """
    symbols: "BTC-USD,ETH-USD,SOL-USD"
    """

    symbol_list = [
        normalize_binance_symbol(s).lower()
        for s in symbols.split(",")
        if s.strip()
    ]

    if not symbol_list:
        raise RuntimeError("No symbols provided")

    # DÙNG KLINE 1 PHÚT (GIỐNG YFINANCE)
    streams = "/".join([f"{s}@kline_1m" for s in symbol_list])
    socket_url = f"wss://stream.binance.com:9443/stream?streams={streams}"

    websocket.enableTrace(True)

    def on_open(ws):
        print("Connected to Binance WebSocket")
        print("WS URL:", socket_url)

    def on_message(ws, message):
        """
        Binance kline message:
        {
          "stream": "btcusdt@kline_1m",
          "data": {
            "s": "BTCUSDT",
            "k": {
              "t": 123400000,
              "o": "96500.0",
              "h": "96620.0",
              "l": "96480.0",
              "c": "96610.0",
              "v": "123.45",
              "x": true
            }
          }
        }
        """
        try:
            wrapper = json.loads(message)
            payload = wrapper["data"]
            k = payload["k"]

            #  chỉ lấy khi nến ĐÃ ĐÓNG (1 phút xong)
            if not k["x"]:
                return

            symbol = payload["s"]           # BTCUSDT
            base = symbol.replace("USDT", "")

            legacy_data = {
                #  GIỮ NGUYÊN FORMAT CŨ
                "stock": f"{base}-USD",

                # dùng start time của candle
                "date": datetime.fromtimestamp(k["t"] / 1000).isoformat(),

                # OHLC
                "open": float(k["o"]),
                "high": float(k["h"]),
                "low": float(k["l"]),
                "close": float(k["c"]),

                # VOLUME THẬT
                "volume": float(k["v"]),          # base volume (BTC)
                "quoteVolume": float(k["q"]),      # quote volume (USD)
                "tradeCount": int(k["n"]),         # số lệnh khớp
                }

            # DEBUG
            print(
                legacy_data["stock"],
                legacy_data["close"],
                legacy_data["date"]
            )

            send_to_kafka(
                producer,
                kafka_topic,
                key=legacy_data["stock"],
                message=legacy_data
            )

        except Exception as e:
            print(" on_message error:", e)

    def on_error(ws, error):
        print(" WS error:", error)

    def on_close(ws, close_status_code, close_msg):
        print("🔌 WS closed:", close_status_code, close_msg)

    ws = websocket.WebSocketApp(
        socket_url,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )

    # QUAN TRỌNG CHO DOCKER
    while True:
        try:
            ws.run_forever(
                ping_interval=20,
                ping_timeout=10
            )
        except Exception as e:
            print("Reconnecting WS...", e)
            time.sleep(5)


