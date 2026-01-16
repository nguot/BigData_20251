from fastapi import FastAPI, Query
from pymongo import MongoClient
from typing import List
from datetime import datetime
from typing import Optional

# =========================
# App
# =========================
app = FastAPI(title="Batch Stock API")

# =========================
# MongoDB
# =========================
MONGO_URI = "mongodb://root:admin@mongodb:27017/?authSource=admin"

client = MongoClient(MONGO_URI)
db = client["bigdata"]

basic_col = db["basic_stats"]
daily_col = db["daily_change_stats"]

# =========================
# Health check (Grafana test)
# =========================
@app.get("/health")
def health():
    return {"status": "ok"}

# =========================
# BASIC STATS (STAT PANEL)
# =========================
# @app.get("/api/batch/basic")
# def get_basic(stock: str):
#     doc = basic_col.find_one({"stock": stock})
#     return [{
#         "stock": doc.get("stock"),

#         "avg_open": doc.get("avg_open"),
#         "avg_high": doc.get("avg_high"),
#         "avg_low": doc.get("avg_low"),
#         "avg_close": doc.get("avg_close"),

#         "avg_volume": doc.get("avg_volume"),

#         # đổi tên cho dễ hiểu trong dashboard
#         "volatility": doc.get("std_dev_close"),

#         "historical_high": doc.get("historical_high"),
#         "historical_low": doc.get("historical_low"),
#     }]
@app.get("/api/batch/basic")
def get_basic(
    stock: Optional[str] = Query(None)
):
    query = {}
    if stock:
        query["stock"] = stock

    docs = basic_col.find(query)

    return [
        {
            "stock": doc.get("stock"),

            "avg_open": doc.get("avg_open"),
            "avg_high": doc.get("avg_high"),
            "avg_low": doc.get("avg_low"),
            "avg_close": doc.get("avg_close"),

            "avg_volume": doc.get("avg_volume"),

            # đổi tên cho dashboard
            "volatility": doc.get("std_dev_close"),

            "historical_high": doc.get("historical_high"),
            "historical_low": doc.get("historical_low"),
        }
        for doc in docs
    ]



# =========================
# DAILY TIME SERIES (LINE / BAR)
# =========================
@app.get("/api/batch/daily")
def get_daily_series(
    stock: str = Query(..., example="BNB-USD"),
    limit: int = Query(30, ge=1, le=500),
):
    docs = (
        daily_col.find({"stock": stock})
        .sort("date", -1)
        .limit(limit)
    )

    result = []
    for d in docs:
        # date phải convert sang epoch ms cho Grafana
        date_val = d.get("date")
        if isinstance(date_val, datetime):
            ts = int(date_val.timestamp() * 1000)
        else:
            ts = int(date_val)  # fallback nếu đã là epoch

        result.append({
            "time": ts,
            "close": d.get("close"),
            "volume": d.get("volume"),
            "change": d.get("change"),
        })

    # đảo lại cho Grafana vẽ từ trái → phải
    return list(reversed(result))

# =========================
# MOVING AVERAGE (MA7 / MA21) – BATCH
# =========================
@app.get("/api/batch/ma")
def get_moving_average(
    stock: str = Query(..., example="BNB-USD"),
    limit: int = Query(50, ge=21, le=500),
):
    docs = list(
        daily_col.find({"stock": stock})
        .sort("date", -1)
        .limit(limit)
    )

    docs.reverse()

    closes = [d["close"] for d in docs]
    times = [
        int(d["date"].timestamp() * 1000)
        if isinstance(d["date"], datetime)
        else int(d["date"])
        for d in docs
    ]

    def ma(data, n):
        out = []
        for i in range(len(data)):
            if i + 1 < n:
                out.append(None)
            else:
                out.append(sum(data[i+1-n:i+1]) / n)
        return out

    ma7 = ma(closes, 7)
    ma21 = ma(closes, 21)

    return [
        {
            "time": times[i],
            "ma7": ma7[i],
            "ma21": ma21[i],
        }
        for i in range(len(times))
        if ma7[i] is not None or ma21[i] is not None
    ]
