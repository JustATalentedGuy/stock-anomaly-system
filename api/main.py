from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
import time
from typing import Optional

app = FastAPI(title="Stock Tick Anomaly Detection API", version="2.0")

# Allow UI dashboard to call this API
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

cluster = None
session = None

SYMBOLS = ["AAPL", "TSLA", "GOOG", "MSFT", "NVDA"]


@app.on_event("startup")
def connect():
    global session, cluster
    for i in range(15):
        try:
            cluster = Cluster(["cassandra-node1"])
            session = cluster.connect("stock_data")
            print("[API] Connected to Cassandra!")
            return
        except Exception as e:
            print(f"[API] Cassandra not ready (attempt {i+1}), retrying...", e)
            time.sleep(6)
    raise Exception("Failed to connect to Cassandra after retries")


@app.on_event("shutdown")
def disconnect():
    if cluster:
        cluster.shutdown()


# -----------------------------------------------
# Health
# -----------------------------------------------
@app.get("/health")
def health():
    return {"status": "ok", "cassandra": session is not None}


# -----------------------------------------------
# Ticks — latest windowed aggregates
# -----------------------------------------------
@app.get("/ticks")
def get_ticks(limit: int = Query(default=100, le=500)):
    results = []
    for symbol in SYMBOLS:
        stmt = SimpleStatement(
            "SELECT * FROM stock_ticks WHERE symbol = %s LIMIT %s",
        )
        rows = session.execute(stmt, (symbol, limit // len(SYMBOLS) or 10))
        results.extend([dict(r._asdict()) for r in rows])
    return results


@app.get("/ticks/{symbol}")
def get_ticks_by_symbol(symbol: str, limit: int = Query(default=100, le=500)):
    symbol = symbol.upper()
    if symbol not in SYMBOLS:
        raise HTTPException(status_code=404, detail=f"Unknown symbol: {symbol}")
    stmt = SimpleStatement("SELECT * FROM stock_ticks WHERE symbol = %s LIMIT %s")
    rows = session.execute(stmt, (symbol, limit))
    return [dict(r._asdict()) for r in rows]


# -----------------------------------------------
# Alerts
# -----------------------------------------------
@app.get("/alerts")
def get_alerts(limit: int = Query(default=100, le=500)):
    results = []
    for symbol in SYMBOLS:
        stmt = SimpleStatement(
            "SELECT * FROM stock_alerts WHERE symbol = %s LIMIT %s"
        )
        rows = session.execute(stmt, (symbol, limit // len(SYMBOLS) or 10))
        results.extend([dict(r._asdict()) for r in rows])
    # Sort by timestamp desc across all symbols
    results.sort(key=lambda x: x.get("timestamp", ""), reverse=True)
    return results[:limit]


@app.get("/alerts/{symbol}")
def get_alerts_by_symbol(symbol: str, limit: int = Query(default=50, le=200)):
    symbol = symbol.upper()
    if symbol not in SYMBOLS:
        raise HTTPException(status_code=404, detail=f"Unknown symbol: {symbol}")
    stmt = SimpleStatement(
        "SELECT * FROM stock_alerts WHERE symbol = %s LIMIT %s"
    )
    rows = session.execute(stmt, (symbol, limit))
    return [dict(r._asdict()) for r in rows]


# -----------------------------------------------
# Summary stats per symbol
# -----------------------------------------------
@app.get("/summary")
def get_summary():
    summary = {}
    for symbol in SYMBOLS:
        tick_stmt = SimpleStatement(
            "SELECT price, volume, market_state, price_drop_pct, z_score, timestamp "
            "FROM stock_ticks WHERE symbol = %s LIMIT 1"
        )
        alert_stmt = SimpleStatement(
            "SELECT count(*) FROM stock_alerts WHERE symbol = %s"
        )
        tick_rows = list(session.execute(tick_stmt, (symbol,)))
        alert_rows = list(session.execute(alert_stmt, (symbol,)))

        latest = dict(tick_rows[0]._asdict()) if tick_rows else {}
        alert_count = alert_rows[0][0] if alert_rows else 0

        summary[symbol] = {
            "latest_price": latest.get("price"),
            "latest_volume": latest.get("volume"),
            "market_state": latest.get("market_state"),
            "price_drop_pct": latest.get("price_drop_pct"),
            "z_score": latest.get("z_score"),
            "last_updated": str(latest.get("timestamp", "")),
            "total_alerts": alert_count,
        }
    return summary
