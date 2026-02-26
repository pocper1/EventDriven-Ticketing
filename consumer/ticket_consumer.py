"""
Kafka Consumer — 票券訂單處理器
- 從 ticket-orders topic 消費訂單
- 用 Redis DECR 原子扣庫存（防超賣）
- 成功 → 寫入 PostgreSQL orders 表
- 失敗 → 送往 DLQ topic，Redis 計數器記錄拒絕數
- Prometheus metrics 即時上報
"""
import json
import time
import signal
import logging
import threading

import redis
import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, Producer, KafkaError
from prometheus_client import start_http_server

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_ORDERS, KAFKA_TOPIC_DLQ,
    KAFKA_CONSUMER_GROUP,
    REDIS_HOST, REDIS_PORT, REDIS_DB,
    DATABASE_URL,
    PROMETHEUS_CONSUMER_PORT,
)
from metrics.metrics import (
    tickets_sold_total,
    tickets_rejected_total,
    kafka_messages_consumed_total,
    order_processing_duration_seconds,
    inventory_remaining,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [Consumer] %(levelname)s %(message)s"
)
logger = logging.getLogger(__name__)

# ─── Graceful Shutdown ────────────────────────────────────────────────────────
_running = True

def _handle_signal(sig, frame):
    global _running
    logger.info(f"Signal {sig} received, shutting down...")
    _running = False

signal.signal(signal.SIGINT,  _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# ─── DB helpers ───────────────────────────────────────────────────────────────
CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS orders (
    id           SERIAL PRIMARY KEY,
    order_id     VARCHAR(64)  UNIQUE NOT NULL,
    user_id      VARCHAR(64)  NOT NULL,
    event_id     VARCHAR(64)  NOT NULL,
    quantity     INTEGER      NOT NULL DEFAULT 1,
    status       VARCHAR(16)  NOT NULL,
    processed_at TIMESTAMPTZ  DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_orders_event_id ON orders(event_id);
CREATE INDEX IF NOT EXISTS idx_orders_status   ON orders(status);
"""

def _connect_pg(max_retries: int = 15) -> psycopg2.extensions.connection:
    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(DATABASE_URL)
            conn.autocommit = False
            logger.info("PostgreSQL connected")
            return conn
        except Exception as e:
            logger.warning(f"PG connect failed ({attempt}/{max_retries}): {e}")
            time.sleep(2)
    raise RuntimeError("Cannot connect to PostgreSQL after retries")


def _connect_redis(max_retries: int = 15) -> redis.Redis:
    for attempt in range(1, max_retries + 1):
        try:
            r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
            r.ping()
            logger.info("Redis connected")
            return r
        except Exception as e:
            logger.warning(f"Redis connect failed ({attempt}/{max_retries}): {e}")
            time.sleep(2)
    raise RuntimeError("Cannot connect to Redis after retries")


# ─── Order Processor ──────────────────────────────────────────────────────────
def process_order(
    order: dict,
    redis_client: redis.Redis,
    pg_conn: psycopg2.extensions.connection,
    dlq_producer: Producer,
) -> None:
    order_id = order["order_id"]
    event_id = order["event_id"]
    user_id  = order["user_id"]
    quantity = int(order.get("quantity", 1))

    t0 = time.perf_counter()

    # ── Step 1: 原子扣庫存 ────────────────────────────────────────────────────
    inventory_key = f"ticket:inventory:{event_id}"
    remaining = redis_client.decrby(inventory_key, quantity)

    if remaining >= 0:
        # ── Step 2a: 庫存充足 → 寫入 DB ──────────────────────────────────────
        try:
            with pg_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO orders (order_id, user_id, event_id, quantity, status)
                    VALUES (%s, %s, %s, %s, 'success')
                    ON CONFLICT (order_id) DO NOTHING
                    """,
                    (order_id, user_id, event_id, quantity),
                )
            pg_conn.commit()

            # 寫入 Redis 訂單狀態（可供 API /status 查詢）
            redis_client.hset(
                f"order:status:{order_id}",
                mapping={"status": "success", "event_id": event_id},
            )
            redis_client.expire(f"order:status:{order_id}", 3600)

            tickets_sold_total.labels(event_id=event_id).inc()
            inventory_remaining.labels(event_id=event_id).set(remaining)

        except Exception as db_err:
            pg_conn.rollback()
            # DB 寫入失敗 → 恢復庫存，避免庫存洩漏
            redis_client.incrby(inventory_key, quantity)
            logger.error(f"DB write failed for {order_id}: {db_err}")
            raise

    else:
        # ── Step 2b: 庫存不足 → 恢復計數，送 DLQ ────────────────────────────
        redis_client.incrby(inventory_key, quantity)

        # Redis 拒絕計數（供 result_report 使用）
        redis_client.incr(f"ticket:rejected:{event_id}")

        # 寫入 Redis 訂單狀態
        redis_client.hset(
            f"order:status:{order_id}",
            mapping={"status": "rejected", "reason": "sold_out"},
        )
        redis_client.expire(f"order:status:{order_id}", 3600)

        # 送往 DLQ
        dlq_msg = {**order, "reason": "sold_out", "rejected_at": time.time()}
        dlq_producer.produce(
            KAFKA_TOPIC_DLQ,
            key=order_id.encode(),
            value=json.dumps(dlq_msg).encode(),
        )
        dlq_producer.poll(0)

        tickets_rejected_total.labels(event_id=event_id).inc()

    order_processing_duration_seconds.observe(time.perf_counter() - t0)


# ─── Main Loop ────────────────────────────────────────────────────────────────
def main():
    # Start Prometheus metrics server
    threading.Thread(
        target=start_http_server, args=(PROMETHEUS_CONSUMER_PORT,), daemon=True
    ).start()
    logger.info(f"Prometheus metrics on :{PROMETHEUS_CONSUMER_PORT}")

    redis_client = _connect_redis()
    pg_conn      = _connect_pg()

    # Ensure table exists
    with pg_conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)
    pg_conn.commit()

    dlq_producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": 1,
    })

    consumer = Consumer({
        "bootstrap.servers":  KAFKA_BOOTSTRAP_SERVERS,
        "group.id":           KAFKA_CONSUMER_GROUP,
        "auto.offset.reset":  "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": 300000,
        "session.timeout.ms":   30000,
    })
    consumer.subscribe([KAFKA_TOPIC_ORDERS])
    logger.info(f"Subscribed to {KAFKA_TOPIC_ORDERS}, waiting for messages...")

    processed = 0
    errors     = 0
    start_time = time.time()

    try:
        while _running:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(f"Kafka error: {msg.error()}")
                errors += 1
                continue

            try:
                order = json.loads(msg.value().decode("utf-8"))
                process_order(order, redis_client, pg_conn, dlq_producer)
                consumer.commit(message=msg)
                kafka_messages_consumed_total.labels(topic=KAFKA_TOPIC_ORDERS).inc()
                processed += 1

                if processed % 500 == 0:
                    elapsed = time.time() - start_time
                    logger.info(
                        f"Processed {processed} orders "
                        f"({processed / elapsed:.0f} msg/s), errors={errors}"
                    )

            except (json.JSONDecodeError, KeyError) as parse_err:
                logger.error(f"Invalid message format: {parse_err}")
                consumer.commit(message=msg)  # skip bad messages
            except Exception as e:
                logger.error(f"Unhandled error: {e}", exc_info=True)
                errors += 1
                # Reconnect PG on connection errors
                try:
                    pg_conn.close()
                except Exception:
                    pass
                pg_conn = _connect_pg()

    finally:
        consumer.close()
        dlq_producer.flush(timeout=5)
        pg_conn.close()
        elapsed = time.time() - start_time
        logger.info(
            f"Consumer stopped. Total processed={processed}, "
            f"errors={errors}, elapsed={elapsed:.1f}s"
        )


if __name__ == "__main__":
    main()
