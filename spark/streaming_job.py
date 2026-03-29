from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, avg, stddev, max as spark_max, min as spark_min,
    sum as spark_sum, count, window, when, lit, to_timestamp,
    round as spark_round, expr, first, last
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, LongType
)
import time

# -----------------------------------------------
# Spark Initialization with retry
# -----------------------------------------------
spark = None
for i in range(10):
    try:
        print(f"[INIT] Attempt {i+1} to start Spark...")
        spark = SparkSession.builder \
            .appName("StockTickAnomalyDetection") \
            .config("spark.cassandra.connection.host", "cassandra-node1") \
            .config("spark.cassandra.connection.port", "9042") \
            .config("spark.cassandra.output.consistency.level", "ONE") \
            .config("spark.cassandra.output.batch.size.rows", "50") \
            .config("spark.cassandra.output.concurrent.writes", "2") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.default.parallelism", "2") \
            .getOrCreate()
        print("[INIT] Spark started successfully")
        break
    except Exception as e:
        print("[INIT ERROR] Retrying Spark init...", e)
        time.sleep(5)

if spark is None:
    raise Exception("Spark failed to start after retries")

spark.sparkContext.setLogLevel("WARN")


# -----------------------------------------------
# Schema — matches producer output exactly
# -----------------------------------------------
schema = StructType([
    StructField("symbol",       StringType()),
    StructField("mid_price",    DoubleType()),
    StructField("trade_price",  DoubleType()),
    StructField("bid",          DoubleType()),
    StructField("ask",          DoubleType()),
    StructField("spread",       DoubleType()),
    StructField("volume",       LongType()),
    StructField("side",         StringType()),
    StructField("market_state", StringType()),
    StructField("timestamp",    StringType()),
    StructField("tick_id",      LongType()),
])


# -----------------------------------------------
# Kafka Source
# -----------------------------------------------
print("[KAFKA] Connecting to Kafka topic: stock_ticks ...")

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "stock_ticks") \
    .option("startingOffsets", "latest") \
    .load()

print("[KAFKA] Stream created")


# -----------------------------------------------
# Parse & Clean
# -----------------------------------------------
parsed = raw.selectExpr("CAST(value AS STRING) AS json_str") \
    .select(from_json(col("json_str"), schema).alias("d")) \
    .select("d.*") \
    .withColumn("timestamp", to_timestamp("timestamp")) \
    .dropna(subset=["symbol", "mid_price", "volume", "timestamp"])

print("[TRANSFORM] Parsing + cleaning ready")


# -----------------------------------------------
# Window Aggregation (2-minute windows, 30s slide)
# This gives enough ticks (0.5s cadence → ~240 ticks/window)
# for meaningful stddev and z-score computation
# -----------------------------------------------
windowed = parsed \
    .withWatermark("timestamp", "5 minutes") \
    .groupBy(
        col("symbol"),
        window(col("timestamp"), "2 minutes", "30 seconds")
    ) \
    .agg(
        avg("mid_price").alias("avg_price"),
        stddev("mid_price").alias("std_dev"),
        spark_max("mid_price").alias("max_price"),
        spark_min("mid_price").alias("min_price"),
        spark_sum("volume").alias("total_volume"),
        count("*").alias("tick_count"),
        avg("spread").alias("avg_spread"),
        # Buy/sell pressure: fraction of buy-side ticks
        (spark_sum(when(col("side") == "BUY", 1).otherwise(0)) /
         count("*")).alias("buy_ratio"),
        # Dominant market state in this window
        first("market_state").alias("market_state"),
        spark_max("trade_price").alias("max_trade_price"),
        spark_min("trade_price").alias("min_trade_price"),
    )

print("[TRANSFORM] Window aggregation ready")


# -----------------------------------------------
# Feature Engineering
# -----------------------------------------------
features = windowed \
    .withColumn(
        # % drop from window high to window low (intra-window drawdown)
        "price_drop_pct",
        spark_round(
            ((col("max_price") - col("min_price")) / col("max_price")) * 100,
            4
        )
    ) \
    .withColumn(
        # z-score of the window low relative to the window mean
        # A strongly negative z-score means the price dipped far below average
        "z_score",
        spark_round(
            when(
                col("std_dev").isNotNull() & (col("std_dev") > 0),
                (col("min_price") - col("avg_price")) / col("std_dev")
            ).otherwise(lit(0.0)),
            4
        )
    ) \
    .withColumn(
        # Spread widening ratio — crash regimes show dramatically wider spreads
        # Normalized by avg_price to be comparable across symbols
        "spread_bps",
        spark_round(
            when(
                col("avg_price") > 0,
                (col("avg_spread") / col("avg_price")) * 10000
            ).otherwise(lit(0.0)),
            2
        )
    ) \
    .withColumn(
        # Sell pressure: what fraction of ticks were sell-side
        "sell_pressure",
        spark_round(1.0 - col("buy_ratio"), 4)
    )

print("[TRANSFORM] Feature engineering ready")


# -----------------------------------------------
# Anomaly / Alert Detection
#
# PRICE_CRASH:
#   - Intra-window drawdown > 3% (calibrated for GBM crash drift ~1.8%/tick × ~240 ticks)
#   - z-score < -2.0 (min_price is at least 2 std_devs below window mean)
#   - High sell pressure (> 60% sell ticks)
#   - Elevated volume (crash regime generates 80k–500k/tick)
#
# SPREAD_SPIKE:
#   - Spread exceeds 50bps (crash/volatile regime injects 80–300 bps)
#   - High volume
#
# SELL_PRESSURE_SURGE:
#   - > 75% of ticks are sell-side
#   - Meaningful tick count (not just 1–2 noisy ticks)
# -----------------------------------------------
alerts = features \
    .withColumn(
        "alert_type",
        when(
            (col("price_drop_pct") > 3.0) &
            (col("z_score") < -2.0) &
            (col("sell_pressure") > 0.60) &
            (col("total_volume") > 500_000),
            lit("PRICE_CRASH")
        ).when(
            (col("spread_bps") > 50.0) &
            (col("total_volume") > 300_000),
            lit("SPREAD_SPIKE")
        ).when(
            (col("sell_pressure") > 0.75) &
            (col("tick_count") >= 10),
            lit("SELL_PRESSURE_SURGE")
        ).otherwise(lit("NONE"))
    ) \
    .withColumn(
        "is_anomaly",
        when(col("alert_type") != "NONE", lit(1)).otherwise(lit(0))
    )

print("[TRANSFORM] Anomaly detection ready")


# -----------------------------------------------
# Batch Writer
# -----------------------------------------------
def process_batch(df, epoch_id):
    print(f"\n[BATCH] Processing epoch {epoch_id}")

    if df.rdd.isEmpty():
        print("[BATCH] Empty batch, skipping")
        return

    df = df.coalesce(1)

    try:
        count_val = df.count()
        print(f"[BATCH] Rows in batch: {count_val}")

        # -------------------
        # Write aggregated ticks to stock_ticks
        # Uses window.start as the canonical timestamp
        # -------------------
        ticks_df = df.select(
            col("symbol"),
            col("window.start").alias("timestamp"),
            col("avg_price").alias("price"),
            col("total_volume").alias("volume"),
            col("std_dev"),
            col("max_price"),
            col("min_price"),
            col("tick_count"),
            col("avg_spread"),
            col("buy_ratio"),
            col("market_state"),
            col("price_drop_pct"),
            col("z_score"),
            col("spread_bps"),
            col("sell_pressure"),
        )

        print(f"[WRITE] Writing {count_val} tick aggregates to Cassandra...")
        ticks_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .options(table="stock_ticks", keyspace="stock_data") \
            .mode("append") \
            .save()
        print("[WRITE] stock_ticks write SUCCESS")

        # -------------------
        # Write alerts (only anomalous windows)
        # -------------------
        alerts_df = df.filter(col("alert_type") != "NONE").select(
            col("symbol"),
            col("window.start").alias("timestamp"),
            col("alert_type"),
            col("price_drop_pct").alias("value"),
            col("z_score"),
            col("spread_bps"),
            col("sell_pressure"),
            col("total_volume"),
            col("market_state"),
        )

        alert_count = alerts_df.count()
        if alert_count > 0:
            print(f"[ALERT] Writing {alert_count} alert(s)...")
            alerts_df.write \
                .format("org.apache.spark.sql.cassandra") \
                .options(table="stock_alerts", keyspace="stock_data") \
                .mode("append") \
                .save()
            print("[WRITE] stock_alerts write SUCCESS")
        else:
            print("[BATCH] No anomalies detected in this epoch")

        print(f"[BATCH] Epoch {epoch_id} completed")

    except Exception as e:
        print(f"[ERROR] Batch {epoch_id} failed: {e}")
        import traceback
        traceback.print_exc()


# -----------------------------------------------
# Start Streaming Query
# -----------------------------------------------
print("[STREAM] Starting streaming query...")

query = alerts.writeStream \
    .foreachBatch(process_batch) \
    .option("checkpointLocation", "/tmp/checkpoints/main") \
    .outputMode("update") \
    .start()

print("[STREAM] Streaming active, awaiting termination...")
query.awaitTermination()
