import json
import time
import random
import math
from datetime import datetime, timezone
from kafka import KafkaProducer

# -----------------------------------------------
# Kafka connection with retry
# -----------------------------------------------
producer = None
for i in range(10):
    try:
        producer = KafkaProducer(
            bootstrap_servers='kafka:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("[Producer] Connected to Kafka!")
        break
    except Exception as e:
        print(f"[Producer] Kafka not ready (attempt {i+1}), retrying...", e)
        time.sleep(5)

if producer is None:
    raise Exception("Failed to connect to Kafka after retries")

# -----------------------------------------------
# Realistic stock universe
# Base prices close to real-world magnitudes
# -----------------------------------------------
stocks = {
    "AAPL": {"price": 189.30, "volatility": 0.012, "beta": 1.1},
    "TSLA": {"price": 248.50, "volatility": 0.028, "beta": 1.8},
    "GOOG": {"price": 175.20, "volatility": 0.014, "beta": 1.2},
    "MSFT": {"price": 415.80, "volatility": 0.010, "beta": 0.9},
    "NVDA": {"price": 875.40, "volatility": 0.032, "beta": 2.0},
}

# -----------------------------------------------
# Market state machine
# Transitions: NORMAL → (VOLATILE | TRENDING_UP | TRENDING_DOWN) → CRASH → RECOVERY → NORMAL
# -----------------------------------------------
market_regime = {
    "state": "NORMAL",       # NORMAL | VOLATILE | TRENDING_UP | TRENDING_DOWN | CRASH | RECOVERY
    "ticks_in_state": 0,
    "regime_duration": random.randint(30, 60),  # ticks before next state
}

REGIME_TRANSITIONS = {
    "NORMAL":        [("NORMAL", 0.70), ("VOLATILE", 0.10), ("TRENDING_UP", 0.10), ("TRENDING_DOWN", 0.10)],
    "VOLATILE":      [("NORMAL", 0.50), ("CRASH", 0.20), ("VOLATILE", 0.30)],
    "TRENDING_UP":   [("NORMAL", 0.60), ("VOLATILE", 0.20), ("TRENDING_UP", 0.20)],
    "TRENDING_DOWN": [("NORMAL", 0.40), ("VOLATILE", 0.30), ("CRASH", 0.30)],
    "CRASH":         [("RECOVERY", 0.80), ("CRASH", 0.20)],
    "RECOVERY":      [("NORMAL", 0.70), ("VOLATILE", 0.20), ("RECOVERY", 0.10)],
}

def next_regime(current):
    transitions = REGIME_TRANSITIONS[current]
    states, weights = zip(*transitions)
    return random.choices(states, weights=weights)[0]

def update_market_regime():
    regime = market_regime
    regime["ticks_in_state"] += 1
    if regime["ticks_in_state"] >= regime["regime_duration"]:
        new_state = next_regime(regime["state"])
        print(f"[Producer] Market regime: {regime['state']} → {new_state}")
        regime["state"] = new_state
        regime["ticks_in_state"] = 0
        regime["regime_duration"] = random.randint(15, 45)

# -----------------------------------------------
# Price simulation using Geometric Brownian Motion
# with regime-dependent drift and volatility scaling
# -----------------------------------------------
REGIME_PARAMS = {
    #               drift_per_tick, vol_multiplier
    "NORMAL":       (0.0001,        1.0),
    "VOLATILE":     (0.0000,        2.5),
    "TRENDING_UP":  (0.0008,        1.2),
    "TRENDING_DOWN":(-0.0006,       1.4),
    "CRASH":        (-0.0180,       4.0),   # ~1.8% drop per tick
    "RECOVERY":     (0.0060,        1.5),
}

def gbm_price_step(symbol):
    stock = stocks[symbol]
    regime = market_regime["state"]
    drift, vol_mult = REGIME_PARAMS[regime]

    sigma = stock["volatility"] * vol_mult
    dt = 1.0  # 1 tick ≈ 1 second

    # GBM: S(t+1) = S(t) * exp((mu - sigma²/2)*dt + sigma*sqrt(dt)*Z)
    Z = random.gauss(0, 1)
    log_return = (drift - 0.5 * sigma ** 2) * dt + sigma * math.sqrt(dt) * Z
    new_price = stock["price"] * math.exp(log_return)

    # Hard floor: price never goes below 1.0
    new_price = max(new_price, 1.0)
    stock["price"] = round(new_price, 4)
    return stock["price"]

# -----------------------------------------------
# Volume simulation
# Volume spikes during crashes and volatile regimes
# -----------------------------------------------
VOLUME_PROFILES = {
    "NORMAL":        (5_000,  15_000),
    "VOLATILE":      (15_000, 80_000),
    "TRENDING_UP":   (8_000,  30_000),
    "TRENDING_DOWN": (10_000, 40_000),
    "CRASH":         (80_000, 500_000),
    "RECOVERY":      (20_000, 100_000),
}

def generate_volume():
    lo, hi = VOLUME_PROFILES[market_regime["state"]]
    # Add a small chance of a volume spike (block trade)
    if random.random() < 0.03:
        return random.randint(hi, hi * 3)
    return random.randint(lo, hi)

# -----------------------------------------------
# Bid/Ask spread simulation (wider in volatile markets)
# -----------------------------------------------
SPREAD_BPS = {
    "NORMAL":        (5, 15),
    "VOLATILE":      (20, 80),
    "TRENDING_UP":   (8, 25),
    "TRENDING_DOWN": (10, 35),
    "CRASH":         (80, 300),
    "RECOVERY":      (15, 60),
}

def generate_spread(mid_price):
    lo_bps, hi_bps = SPREAD_BPS[market_regime["state"]]
    spread_bps = random.uniform(lo_bps, hi_bps)
    half_spread = mid_price * spread_bps / 20_000
    bid = round(mid_price - half_spread, 4)
    ask = round(mid_price + half_spread, 4)
    return bid, ask

# -----------------------------------------------
# Trade direction (buy/sell pressure)
# -----------------------------------------------
def trade_side():
    state = market_regime["state"]
    if state in ("TRENDING_UP", "RECOVERY"):
        return "BUY" if random.random() < 0.65 else "SELL"
    elif state in ("CRASH", "TRENDING_DOWN"):
        return "SELL" if random.random() < 0.70 else "BUY"
    else:
        return "BUY" if random.random() < 0.50 else "SELL"

# -----------------------------------------------
# Main loop
# -----------------------------------------------
tick_count = 0
print("[Producer] Starting tick emission...")

while True:
    update_market_regime()

    symbol = random.choice(list(stocks.keys()))
    mid_price = gbm_price_step(symbol)
    bid, ask = generate_spread(mid_price)
    volume = generate_volume()
    side = trade_side()

    # Compute VWAP approximation (running average for this session)
    # For the tick message, trade_price is either bid or ask depending on side
    trade_price = ask if side == "BUY" else bid

    tick = {
        "symbol":       symbol,
        "mid_price":    mid_price,
        "trade_price":  trade_price,
        "bid":          bid,
        "ask":          ask,
        "spread":       round(ask - bid, 4),
        "volume":       volume,
        "side":         side,
        "market_state": market_regime["state"],
        "timestamp":    datetime.now(timezone.utc).isoformat(),
        "tick_id":      tick_count,
    }

    producer.send("stock_ticks", tick)
    print(f"[Producer] {tick['symbol']} | {tick['market_state']:12s} | "
          f"mid={tick['mid_price']:.4f} | vol={tick['volume']:>7,} | {tick['side']}")

    tick_count += 1
    time.sleep(0.5)  # 2 ticks/sec for richer data
