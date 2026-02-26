"""
直接 Kafka Producer 壓力腳本（不走 HTTP API）
用途：直接壓測 Kafka + Consumer 的吞吐量

使用方式：
  python producer/ticket_producer.py --orders 10000 --event-id event_001
  python producer/ticket_producer.py --orders 50000 --rate 5000  # 限速 5000 msg/s
"""
import argparse
import json
import time
import uuid
import random
import threading
from dataclasses import dataclass, field
from confluent_kafka import Producer

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_ORDERS, DEFAULT_EVENT_ID


# ─── Stats ────────────────────────────────────────────────────────────────────
@dataclass
class Stats:
    sent:     int = 0
    acked:    int = 0
    failed:   int = 0
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record_ack(self):
        with self.lock:
            self.acked += 1

    def record_fail(self):
        with self.lock:
            self.failed += 1


# ─── Helpers ──────────────────────────────────────────────────────────────────
def make_order(event_id: str, user_prefix: str = "user") -> dict:
    return {
        "order_id": str(uuid.uuid4()),
        "user_id":  f"{user_prefix}_{random.randint(1, 999_999):06d}",
        "event_id": event_id,
        "quantity": 1,
        "timestamp": time.time(),
    }


def produce_orders(
    num_orders:  int,
    event_id:    str,
    rate_limit:  int = 0,          # 0 = unlimited
    show_every:  int = 1000,
) -> Stats:
    stats    = Stats()
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks":               "all",
        "linger.ms":          10,
        "batch.size":         65536,
        "compression.type":   "lz4",
        "queue.buffering.max.messages": 500_000,
    })

    def _delivery_cb(err, msg):
        if err:
            stats.record_fail()
        else:
            stats.record_ack()

    interval    = 1.0 / rate_limit if rate_limit > 0 else 0
    start       = time.perf_counter()
    next_tick   = start + interval

    print(f"\n{'─'*55}")
    print(f"  Producing {num_orders:,} orders → topic: {KAFKA_TOPIC_ORDERS}")
    print(f"  Event: {event_id}  |  Rate limit: {'unlimited' if rate_limit==0 else f'{rate_limit:,}/s'}")
    print(f"{'─'*55}")

    for i in range(num_orders):
        order = make_order(event_id)
        producer.produce(
            KAFKA_TOPIC_ORDERS,
            key=order["user_id"].encode(),
            value=json.dumps(order).encode(),
            callback=_delivery_cb,
        )
        stats.sent += 1
        producer.poll(0)   # trigger callbacks without blocking

        # Periodic flush + progress
        if stats.sent % show_every == 0:
            producer.flush()
            elapsed = time.perf_counter() - start
            tput    = stats.sent / elapsed
            print(
                f"  [{stats.sent:>{len(str(num_orders))}}/{num_orders}] "
                f"{tput:7.0f} msg/s  acked={stats.acked}  failed={stats.failed}"
            )

        # Rate limiting
        if interval > 0:
            now = time.perf_counter()
            if now < next_tick:
                time.sleep(next_tick - now)
            next_tick += interval

    producer.flush(timeout=30)
    elapsed = time.perf_counter() - start

    print(f"\n{'─'*55}")
    print(f"  Done in {elapsed:.2f}s  ({stats.sent/elapsed:,.0f} avg msg/s)")
    print(f"  Sent={stats.sent:,}  Acked={stats.acked:,}  Failed={stats.failed:,}")
    print(f"{'─'*55}\n")

    return stats


# ─── CLI ──────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Ticket order Kafka producer")
    parser.add_argument("--orders",   type=int, default=10_000,      help="Number of orders to produce")
    parser.add_argument("--event-id", type=str, default=DEFAULT_EVENT_ID, help="Event ID")
    parser.add_argument("--rate",     type=int, default=0,            help="Max msg/s (0 = unlimited)")
    args = parser.parse_args()

    produce_orders(
        num_orders=args.orders,
        event_id=args.event_id,
        rate_limit=args.rate,
    )


if __name__ == "__main__":
    main()
