"""Spark Structured Streaming job: Kafka 'emojiaggregator' -> MySQL + 'highestemoji'.

Delivery guarantee for the MySQL sink: exactly-once.
  * Source offsets for every micro-batch are recorded in the checkpoint before
    the batch runs, so after a crash Spark replays the *same* batch_id over the
    *same* offsets instead of skipping to 'latest'.
  * Every row is written with a deterministic key -- (kafka_partition,
    kafka_offset) for raw events, (batch_id, emoji_type) for aggregates -- as an
    upsert inside one MySQL transaction, so a replayed batch overwrites itself
    rather than duplicating rows, and a crash mid-write leaves nothing partial.
The 'highestemoji' Kafka message is at-least-once (it carries batch_id so
consumers can de-duplicate).

WRITE_STRATEGY selects the sink implementation:
  batched (default) - one Spark action per batch, O(n) hash aggregation on the
                      driver, multi-row INSERTs in a single round trip per chunk.
  rowwise           - the original implementation (4 Spark actions that each
                      re-read the batch from Kafka, one INSERT per row, blocking
                      1 s CPU sample). Kept as the latency-benchmark baseline.
"""
import csv
import json
import os
import time
from collections import Counter

import mysql.connector
import psutil
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, from_json, lit, to_timestamp, unix_millis
from pyspark.sql.types import StringType, StructType

from performance_logger import process_streaming_batch

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "emojiaggregator")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "./checkpoints/emoji_stream")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "2 seconds")
WRITE_STRATEGY = os.getenv("WRITE_STRATEGY", "batched")
LATENCY_LOG = os.getenv("LATENCY_LOG", f"latency_events_{WRITE_STRATEGY}.csv")
INSERT_CHUNK = 1000
# Test-only fault injection: comma-separated batch ids at which the process hard-exits
# right after the MySQL commit but before Spark records the batch as done (once each).
FAULT_CRASH_AFTER_COMMIT = {int(b) for b in os.getenv("FAULT_CRASH_AFTER_COMMIT", "").split(",") if b}

mysql_config = {
    "host": os.getenv("MYSQL_HOST", "localhost"),
    "port": int(os.getenv("MYSQL_PORT", "3306")),
    "user": os.getenv("MYSQL_USER", "amogh"),
    "password": os.getenv("MYSQL_PASSWORD", "yourpassword"),
    "database": os.getenv("MYSQL_DATABASE", "emostream"),
}

schema = StructType() \
    .add("event_id", StringType()) \
    .add("user_id", StringType()) \
    .add("emoji_type", StringType()) \
    .add("timestamp", StringType())

spark = SparkSession.builder \
    .appName("EmojiAggregatorEvery2Sec") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", INPUT_TOPIC) \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "true") \
    .load()

data = from_json(col("value").cast("string"), schema)
parsed_stream = kafka_stream.select(
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    data.alias("data"),
    # Event creation time from the payload; fall back to Kafka's record time.
    unix_millis(coalesce(to_timestamp(data["timestamp"]), col("timestamp"))).alias("event_ms"),
).select("kafka_partition", "kafka_offset", "data.*", "event_ms")

RAW_COLS = "(kafka_partition, kafka_offset, event_id, user_id, emoji_type, timestamp)"
RAW_UPSERT_SUFFIX = " ON DUPLICATE KEY UPDATE kafka_offset = kafka_offset"
AGG_SQL = (
    "INSERT INTO aggregated_emoji_data (batch_id, emoji_type, count, normalized_count) "
    "VALUES (%s, %s, %s, %s) AS new "
    "ON DUPLICATE KEY UPDATE count = new.count, normalized_count = new.normalized_count"
)

process = psutil.Process()
process.cpu_percent(interval=None)  # prime the non-blocking sampler


def raw_tuple(row):
    return (row["kafka_partition"], row["kafka_offset"], row["event_id"],
            row["user_id"], row["emoji_type"], row["timestamp"])


def maybe_inject_crash(batch_id):
    marker = os.path.join(os.path.dirname(CHECKPOINT_DIR), f".crashed_after_commit_{batch_id}")
    if batch_id in FAULT_CRASH_AFTER_COMMIT and not os.path.exists(marker):
        open(marker, "w").close()
        print(f"FAULT_INJECTED crash after MySQL commit of batch {batch_id}", flush=True)
        os._exit(137)


def publish_top_emoji(batch_id, counts, total):
    """Send the most used emoji if it holds >= 26% of the batch (original rule)."""
    emoji, n = max(counts.items(), key=lambda kv: kv[1])
    if n / total >= 0.26:
        producer.send("highestemoji", {"emoji_type": emoji, "batch_id": batch_id})
    producer.flush()


def record_latency(batch_id, rows, commit_ms):
    new = not os.path.exists(LATENCY_LOG)
    with open(LATENCY_LOG, "a", newline="") as f:
        w = csv.writer(f)
        if new:
            w.writerow(["batch_id", "commit_ms", "event_ms", "latency_ms"])
        for r in rows:
            w.writerow([batch_id, int(commit_ms), r["event_ms"], int(commit_ms - r["event_ms"])])


def process_batch_batched(batch_df, batch_id):
    start = time.time()
    rows = batch_df.collect()  # single Spark action: each Kafka offset is read once
    if not rows:
        return

    counts = Counter(r["emoji_type"] for r in rows)  # one O(n) hash pass on the driver
    total = len(rows)

    conn = mysql.connector.connect(**mysql_config)
    try:
        cur = conn.cursor()
        cur.executemany(AGG_SQL, [(batch_id, e, n, n / total) for e, n in counts.items()])
        for i in range(0, total, INSERT_CHUNK):
            chunk = rows[i:i + INSERT_CHUNK]
            placeholders = ",".join(["(%s,%s,%s,%s,%s,%s)"] * len(chunk))
            params = [v for r in chunk for v in raw_tuple(r)]
            cur.execute(f"INSERT INTO raw_emojis {RAW_COLS} VALUES {placeholders}{RAW_UPSERT_SUFFIX}", params)
        conn.commit()  # aggregates + raw rows become visible atomically
    finally:
        conn.close()
    maybe_inject_crash(batch_id)
    commit_ms = time.time() * 1000

    publish_top_emoji(batch_id, counts, total)
    record_latency(batch_id, rows, commit_ms)

    duration = time.time() - start
    cpu = process.cpu_percent(interval=None)
    mem = process.memory_info().rss / 1024 ** 2
    print(f"Batch {batch_id}: {total} rows committed in {duration:.2f}s")
    top = [{"emoji": e, "count": n} for e, n in counts.most_common(10)]
    process_streaming_batch(batch_id, duration, cpu, mem, top)


def process_batch_rowwise(batch_df, batch_id):
    """Original algorithm, made idempotent so both strategies are compared fairly."""
    start = time.time()
    total_rows = batch_df.count()
    if total_rows == 0:
        return
    emoji_counts = batch_df.groupBy("emoji_type").count()
    total = emoji_counts.agg({"count": "sum"}).collect()[0][0]
    results = emoji_counts.withColumn("normalized_count", col("count") / lit(total)).collect()
    rows = batch_df.collect()

    conn = mysql.connector.connect(**mysql_config)
    try:
        cur = conn.cursor()
        for r in results:
            cur.execute(AGG_SQL, (batch_id, r["emoji_type"], int(r["count"]), float(r["normalized_count"])))
        for r in rows:
            cur.execute(f"INSERT INTO raw_emojis {RAW_COLS} VALUES (%s,%s,%s,%s,%s,%s){RAW_UPSERT_SUFFIX}",
                        raw_tuple(r))
        conn.commit()
    finally:
        conn.close()
    maybe_inject_crash(batch_id)
    commit_ms = time.time() * 1000

    counts = {r["emoji_type"]: r["count"] for r in results}
    publish_top_emoji(batch_id, counts, total)
    record_latency(batch_id, rows, commit_ms)

    duration = time.time() - start
    cpu = process.cpu_percent(interval=1)  # blocking 1 s sample, as in the original
    mem = process.memory_info().rss / 1024 ** 2
    print(f"Batch {batch_id}: {total_rows} rows committed in {duration:.2f}s")
    top = [{"emoji": e, "count": n} for e, n in sorted(counts.items(), key=lambda kv: -kv[1])[:10]]
    process_streaming_batch(batch_id, duration, cpu, mem, top)


handler = process_batch_rowwise if WRITE_STRATEGY == "rowwise" else process_batch_batched

query = parsed_stream.writeStream \
    .foreachBatch(handler) \
    .option("checkpointLocation", CHECKPOINT_DIR) \
    .trigger(processingTime=TRIGGER_INTERVAL) \
    .start()

print(f"STREAM_READY strategy={WRITE_STRATEGY} checkpoint={CHECKPOINT_DIR}", flush=True)
query.awaitTermination()
