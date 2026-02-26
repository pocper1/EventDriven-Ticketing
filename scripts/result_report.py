"""
測試結果報告產生器

查詢 Redis + PostgreSQL，輸出測試摘要並檢查是否發生超賣。

使用方式：
  python scripts/result_report.py
  python scripts/result_report.py --event-id event_001 --initial-inventory 1000
  python scripts/result_report.py --json          # 輸出 JSON 格式
"""
import argparse
import json
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import redis
import psycopg2
import psycopg2.extras

from config.settings import (
    REDIS_HOST, REDIS_PORT, REDIS_DB,
    DATABASE_URL,
    DEFAULT_EVENT_ID, DEFAULT_INVENTORY,
)


def connect_redis() -> redis.Redis:
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
    r.ping()
    return r


def connect_pg() -> psycopg2.extensions.connection:
    return psycopg2.connect(DATABASE_URL)


def gather_report(event_id: str, initial_inventory: int) -> dict:
    r    = connect_redis()
    conn = connect_pg()

    # ── Redis 資料 ────────────────────────────────────────────────────────────
    remaining_raw = r.get(f"ticket:inventory:{event_id}")
    remaining     = int(remaining_raw) if remaining_raw is not None else None
    rejected_raw  = r.get(f"ticket:rejected:{event_id}")
    rejected_redis = int(rejected_raw) if rejected_raw else 0

    # ── PostgreSQL 資料 ───────────────────────────────────────────────────────
    with conn.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(
            """
            SELECT
                COUNT(*)                                          AS total_orders,
                COUNT(*) FILTER (WHERE status = 'success')        AS success_count,
                COUNT(*) FILTER (WHERE status = 'rejected')       AS db_rejected_count,
                MIN(processed_at)                                 AS first_order,
                MAX(processed_at)                                 AS last_order,
                EXTRACT(EPOCH FROM (MAX(processed_at) - MIN(processed_at))) AS duration_sec
            FROM orders
            WHERE event_id = %s
            """,
            (event_id,),
        )
        row = dict(cur.fetchone())
    conn.close()

    total_orders   = int(row["total_orders"]   or 0)
    success_count  = int(row["success_count"]  or 0)
    duration_sec   = float(row["duration_sec"] or 0)

    # ── 超賣檢查 ──────────────────────────────────────────────────────────────
    sold_from_db     = success_count
    expected_max     = initial_inventory
    oversell_count   = max(0, sold_from_db - expected_max)
    is_oversell      = oversell_count > 0

    # ── 計算 throughput ───────────────────────────────────────────────────────
    throughput = round(success_count / duration_sec, 1) if duration_sec > 0 else 0

    report = {
        "event_id":            event_id,
        "initial_inventory":   initial_inventory,
        "remaining_inventory": remaining,
        "sold":                sold_from_db,
        "rejected":            rejected_redis,
        "total_processed":     sold_from_db + rejected_redis,
        "db_orders_recorded":  total_orders,
        "duration_sec":        round(duration_sec, 2),
        "throughput_per_sec":  throughput,
        "oversell_detected":   is_oversell,
        "oversell_count":      oversell_count,
        "first_order":         str(row["first_order"]) if row["first_order"] else None,
        "last_order":          str(row["last_order"])  if row["last_order"]  else None,
    }
    return report


def print_report(report: dict) -> None:
    oversell_icon = "🔴 OVERSELL DETECTED!" if report["oversell_detected"] else "✅  No oversell"

    print(f"\n{'═'*55}")
    print(f"  Ticket Rush — Result Report")
    print(f"{'═'*55}")
    print(f"  Event ID           : {report['event_id']}")
    print(f"  Initial Inventory  : {report['initial_inventory']:,}")
    print(f"{'─'*55}")
    print(f"  Sold (success)     : {report['sold']:,}")
    print(f"  Rejected           : {report['rejected']:,}")
    print(f"  Total processed    : {report['total_processed']:,}")
    print(f"  Remaining inventory: {report['remaining_inventory']}")
    print(f"{'─'*55}")
    print(f"  DB orders recorded : {report['db_orders_recorded']:,}")
    print(f"  Duration           : {report['duration_sec']}s")
    print(f"  Throughput         : {report['throughput_per_sec']:,} orders/s")
    print(f"{'─'*55}")
    print(f"  Oversell Check     : {oversell_icon}")
    if report["oversell_detected"]:
        print(f"  Oversell Amount    : {report['oversell_count']:,} tickets")
    print(f"{'═'*55}\n")

    # 健全性確認
    sold    = report["sold"]
    initial = report["initial_inventory"]
    remain  = report["remaining_inventory"] or 0

    if sold + remain == initial:
        print("  [PASS] sold + remaining == initial_inventory")
    else:
        print(f"  [WARN] sold({sold}) + remaining({remain}) = {sold+remain} ≠ initial({initial})")


def main():
    parser = argparse.ArgumentParser(description="Print ticket rush test report")
    parser.add_argument("--event-id",          type=str, default=DEFAULT_EVENT_ID)
    parser.add_argument("--initial-inventory", type=int, default=DEFAULT_INVENTORY)
    parser.add_argument("--json",              action="store_true", help="Output JSON")
    args = parser.parse_args()

    report = gather_report(args.event_id, args.initial_inventory)

    if args.json:
        print(json.dumps(report, indent=2, default=str))
    else:
        print_report(report)


if __name__ == "__main__":
    main()
