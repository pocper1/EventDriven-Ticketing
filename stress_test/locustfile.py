"""
Locust 壓力測試腳本 — HTTP API 端對端壓測

執行方式（Headless）：
  locust -f stress_test/locustfile.py \
    --host http://localhost:8000 \
    --users 500 --spawn-rate 50 \
    --run-time 60s --headless

執行方式（Web UI，瀏覽器開 http://localhost:8089）：
  locust -f stress_test/locustfile.py --host http://localhost:8000

場景對照：
  SCENARIO=normal    → 1000 張票，500 用戶（應全部成功）
  SCENARIO=oversell  → 1000 張票，5000 用戶（大量被拒）
  SCENARIO=spike     → 先平穩，再瞬間湧入
"""
import os
import random
import string
import uuid
from locust import HttpUser, task, between, events
from locust.runners import MasterRunner, WorkerRunner


# ─── Config ───────────────────────────────────────────────────────────────────
EVENT_ID    = os.getenv("LOCUST_EVENT_ID",   "event_001")
MIN_WAIT    = float(os.getenv("LOCUST_MIN_WAIT", "0.05"))   # seconds
MAX_WAIT    = float(os.getenv("LOCUST_MAX_WAIT", "0.5"))


# ─── User ─────────────────────────────────────────────────────────────────────
class TicketBuyer(HttpUser):
    """模擬單一搶票用戶"""
    wait_time = between(MIN_WAIT, MAX_WAIT)

    def on_start(self):
        """每個虛擬用戶啟動時分配唯一 user_id"""
        self.user_id = f"user_{uuid.uuid4().hex[:8]}"

    @task(10)
    def buy_ticket(self):
        """主要任務：送出搶票請求（佔 weight 10）"""
        payload = {
            "user_id":  self.user_id,
            "event_id": EVENT_ID,
            "quantity": 1,
        }
        with self.client.post(
            "/buy",
            json=payload,
            catch_response=True,
            name="/buy",
        ) as resp:
            if resp.status_code == 202:
                resp.success()
            elif resp.status_code in (400, 422):
                resp.failure(f"Bad Request: {resp.text[:100]}")
            else:
                resp.failure(f"Unexpected {resp.status_code}: {resp.text[:100]}")

    @task(1)
    def check_inventory(self):
        """次要任務：查詢剩餘庫存（佔 weight 1）"""
        with self.client.get(
            f"/inventory/{EVENT_ID}",
            catch_response=True,
            name="/inventory/{event_id}",
        ) as resp:
            if resp.status_code in (200, 404):
                resp.success()
            else:
                resp.failure(f"Unexpected {resp.status_code}")

    @task(1)
    def health_check(self):
        """健康檢查（佔 weight 1）"""
        with self.client.get("/health", catch_response=True, name="/health") as resp:
            if resp.status_code == 200:
                resp.success()
            else:
                resp.failure(f"Health check failed: {resp.status_code}")


# ─── Spike 場景用戶（繼承 TicketBuyer，wait_time 更短）─────────────────────
class AggressiveBuyer(HttpUser):
    """極積進的搶票用戶，幾乎不等待（模擬 spike）"""
    wait_time = between(0.01, 0.1)

    def on_start(self):
        self.user_id = f"spike_{uuid.uuid4().hex[:8]}"

    @task
    def buy_ticket(self):
        payload = {
            "user_id":  self.user_id,
            "event_id": EVENT_ID,
            "quantity": 1,
        }
        with self.client.post("/buy", json=payload, catch_response=True, name="/buy[spike]") as resp:
            if resp.status_code == 202:
                resp.success()
            else:
                resp.failure(f"{resp.status_code}")


# ─── Event hooks（執行完成後印摘要）─────────────────────────────────────────
@events.quitting.add_listener
def on_quitting(environment, **kwargs):
    stats = environment.stats
    total = stats.total
    print("\n" + "═" * 60)
    print("  Locust Test Summary")
    print("═" * 60)
    print(f"  Total Requests  : {total.num_requests:,}")
    print(f"  Failures        : {total.num_failures:,}  ({total.fail_ratio*100:.1f}%)")
    print(f"  RPS             : {total.current_rps:.1f}")
    print(f"  Avg Latency     : {total.avg_response_time:.0f} ms")
    print(f"  P50 Latency     : {total.get_response_time_percentile(0.50):.0f} ms")
    print(f"  P95 Latency     : {total.get_response_time_percentile(0.95):.0f} ms")
    print(f"  P99 Latency     : {total.get_response_time_percentile(0.99):.0f} ms")
    print("═" * 60 + "\n")
