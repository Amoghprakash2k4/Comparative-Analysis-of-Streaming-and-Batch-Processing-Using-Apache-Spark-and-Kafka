# Emoji Stream & Batch Analytics System

A real-time and batch emoji analytics system using Apache Kafka, Apache Spark (Streaming & SQL), and MySQL.

---

## 📊 Architecture Diagram

This diagram illustrates the flow:

![Emoji Stream & Batch Analytics System](1.png)


**Modules**:
- **Kafka Producer**: Feeds emoji data to `emoji_topic`
- **Spark Streaming**: Processes live Kafka data in 2-sec microbatches
- **Spark Batch**: Periodically loads emoji data from MySQL for offline analysis
- **MySQL**: Stores raw and processed emoji data
- **Performance Logger**: Logs CPU, memory, and execution time into CSV for comparison

---

## ⚙️ Requirements

- Python 3.x
- Apache Kafka & Zookeeper
- Apache Spark
- MySQL
- PySpark
- psutil
- kafka-python
- seaborn (for visualization)

---

## 🚀 Running the Project

### 1. Kafka Setup

```bash
# Start spark
/opt/spark/sbin/start-all.sh

# Start Kafka 
sudo systemctl start kafka

# Run
./start.sh
```

---

## 🛡️ Fault Tolerance & Latency Results

The streaming job (`DBT_PROJECT_MAIN_!/pyspark2.py`) writes to MySQL **exactly once**:

- **Checkpointing:** Spark records each micro-batch's Kafka offsets before running it, so after a crash it replays the same batch instead of skipping ahead.
- **Idempotent writes:** raw events are upserted on `(kafka_partition, kafka_offset)` and aggregates on `(batch_id, emoji_type)`, all in one MySQL transaction. A replayed batch overwrites its own rows instead of duplicating them.

### Crash-recovery test (`results/fault_test.json`)

60,000 events at 1,000 events/sec, with 6 crashes during the run: 4 random `SIGKILL`s, plus 2 crashes injected right after the MySQL commit but before Spark marks the batch done (the case that duplicates data without idempotent writes).

| Events sent | Rows in MySQL | Lost | Duplicated |
|---|---|---|---|
| 60,000 | 60,000 | 0 | 0 |

### Latency benchmark (`results/latency_test.json`)

End-to-end latency is measured per event, from event creation to MySQL commit. Each run sends 90,000 events at 1,000 events/sec, with a 2-second trigger.

| Write path | p50 | p95 | p99 |
|---|---|---|---|
| Original (row-by-row inserts, 4 Spark actions per batch) | 1,445 ms | 2,364 ms | 3,574 ms |
| Optimized (1 Spark action, batched multi-row upserts) | 1,181 ms | 2,080 ms | 2,428 ms |
| **Improvement** | **18%** | **12%** | **32%** |

### Reproduce

Requires Docker.

```bash
cd "DBT_PROJECT_MAIN_!"
docker compose build spark && docker compose up -d kafka mysql
python3 experiments.py fault     # crash-recovery test
python3 experiments.py latency   # original vs optimized latency
docker compose down
```
