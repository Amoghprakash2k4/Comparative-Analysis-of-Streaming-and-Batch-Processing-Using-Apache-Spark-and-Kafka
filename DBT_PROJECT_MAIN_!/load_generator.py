"""Send a fixed number of emoji events to Kafka at a target rate.

Every event carries a unique event_id and its creation time, so the sink can be
checked for lost/duplicated events and end-to-end latency can be measured.

    python3 load_generator.py --events 60000 --rate 1000 --run-id test1
"""
import argparse
import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

EMOJIS = ["😊", "😢", "😠", "🎉"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--events", type=int, default=60000)
    p.add_argument("--rate", type=float, default=1000, help="events per second")
    p.add_argument("--run-id", default=str(int(time.time())))
    p.add_argument("--topic", default="emojiaggregator")
    args = p.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        linger_ms=5,
    )

    start = time.time()
    for i in range(args.events):
        target = start + i / args.rate
        delay = target - time.time()
        if delay > 0:
            time.sleep(delay)
        producer.send(args.topic, {
            "event_id": f"{args.run_id}-{i}",
            "user_id": f"user{i % 50}",
            "emoji_type": random.choice(EMOJIS),
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        })
    producer.flush()
    elapsed = time.time() - start
    print(json.dumps({"events": args.events, "seconds": round(elapsed, 2),
                      "achieved_rate": round(args.events / elapsed, 1)}), flush=True)


if __name__ == "__main__":
    main()
