"""Kafka producer streaming synthetic retail POS telemetry into topic `retail.pos.events`."""

from __future__ import annotations

import argparse
import json
import os
import time

from lakehouse.simulator import generate_pos_stream


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "retail.pos.events"))
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--delay-ms", type=float, default=10.0)
    args = parser.parse_args()

    from kafka import KafkaProducer  # installed via .[kafka]

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    events = generate_pos_stream(n_events=args.count, seed=42)
    for ev in events:
        producer.send(args.topic, key=ev.sku_id, value=ev.to_dict())
        if args.delay_ms > 0:
            time.sleep(args.delay_ms / 1000.0)
    producer.flush()
    print(f"Published {len(events)} POS events to {args.topic} on {args.bootstrap_servers}")


if __name__ == "__main__":
    main()
