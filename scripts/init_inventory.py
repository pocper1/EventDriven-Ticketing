"""
初始化腳本：設定票券庫存 + 建立 DB 表格

使用方式：
  python scripts/init_inventory.py                        # 預設 event_001, 1000 張
  python scripts/init_inventory.py --event-id event_002 --tickets 5000
  python scripts/init_inventory.py --reset                # 清除所有資料重新初始化
"""
import argparse
import time
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import redis
import psycopg2

from config.settings import (
    REDIS_HOST, REDIS_PORT, REDIS_DB,
    DATABASE_URL,
    DEFAULT_EVENT_ID, DEFAULT_INVENTORY,
)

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


def connect_redis(max_retries: int = 15) -> redis.Redis:
    for attempt in range(1, max_retries + 1):
        try:
            r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
            r.ping()
            return r
        except Exception as e:
            print(f"  Redis: retry {attempt}/{max_retries} — {e}")
            time.sleep(2)
    sys.exit("ERROR: Cannot connect to Redis")


def connect_pg(max_retries: int = 15) -> psycopg2.extensions.connection:
    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(DATABASE_URL)
            return conn
        except Exception as e:
            print(f"  PostgreSQL: retry {attempt}/{max_retries} — {e}")
            time.sleep(2)
    sys.exit("ERROR: Cannot connect to PostgreSQL")


def init(event_id: str, tickets: int, reset: bool) -> None:
    print(f"\n{'─'*50}")
    print(f"  Ticket Rush — Init Script")
    print(f"  Event: {event_id}  |  Tickets: {tickets:,}  |  Reset: {reset}")
    print(f"{'─'*50}")

    # ── Redis ────────────────────────────────────────────────────────────────
    print("\n[1/3] Connecting Redis...")
    r = connect_redis()
    print("      OK")

    if reset:
        print("[2/3] Resetting Redis keys...")
        # 清除庫存、拒絕計數、訂單狀態
        keys = r.keys(f"ticket:inventory:{event_id}")
        keys += r.keys(f"ticket:rejected:{event_id}")
        keys += r.keys("order:status:*")
        if keys:
            r.delete(*keys)
            print(f"      Deleted {len(keys)} Redis keys")
    else:
        print("[2/3] Skipping Redis reset (use --reset to clear)")

    inventory_key = f"ticket:inventory:{event_id}"
    r.set(inventory_key, tickets)
    print(f"      Set {inventory_key} = {tickets:,}")

    # ── PostgreSQL ───────────────────────────────────────────────────────────
    print("\n[3/3] Connecting PostgreSQL...")
    conn = connect_pg()
    print("      OK")

    with conn.cursor() as cur:
        cur.execute(CREATE_TABLE_SQL)
        if reset:
            cur.execute("DELETE FROM orders WHERE event_id = %s", (event_id,))
            deleted = cur.rowcount
            print(f"      Deleted {deleted:,} rows from orders (event={event_id})")
    conn.commit()
    conn.close()
    print("      Table 'orders' ready")

    print(f"\n{'─'*50}")
    print(f"  Init complete!")
    print(f"  Inventory: {tickets:,} tickets for '{event_id}'")
    print(f"{'─'*50}\n")


def main():
    parser = argparse.ArgumentParser(description="Initialize ticket inventory")
    parser.add_argument("--event-id", type=str, default=DEFAULT_EVENT_ID)
    parser.add_argument("--tickets",  type=int, default=DEFAULT_INVENTORY)
    parser.add_argument("--reset",    action="store_true",
                        help="Clear existing orders and reset inventory")
    args = parser.parse_args()

    init(event_id=args.event_id, tickets=args.tickets, reset=args.reset)


if __name__ == "__main__":
    main()
