# EventDriven-Ticketing — Python + Kafka 搶票與動態釋票系統

以 Python + Kafka 模擬大量用戶同時搶購票券，包含防超賣機制、無縫動態釋票功能、壓力測試與即時觀測。

## 架構

```
┌─────────────┐   POST /buy    ┌───────────────┐   produce   ┌─────────────────┐
│   Locust /  │ ─────────────▶ │  FastAPI :8000│ ──────────▶ │  Kafka          │
│   Browser   │                └───────┬───────┘             │  ticket-orders  │
└─────────────┘                        │                      └────────┬────────┘
                                       │ POST /admin/release           │ consume
┌─────────────┐                        ▼                               ▼
│    Admin    │                ┌───────────────┐             ┌─────────────────┐
│  (Makefile) │                │  Redis        │◀────────────│  Consumer       │
└─────────────┘                │  (Inventory)  │             │  (Redis DECR)   │
                               └───────────────┘             └────────┬────────┘
                                       ▲                               │
                                       │                      ┌────────▼─────────┐
                               ┌───────┴───────┐              │   PostgreSQL     │
                               │  Prometheus   │              │   (Orders)       │
                               │  :9090        │              └──────────────────┘
                               └───────┬───────┘
                                       │
                               ┌───────▼───────┐
                               │  Grafana :3000│
                               └───────────────┘
```

**防超賣與動態釋票核心：** 
- Consumer 用 `Redis DECRBY` 原子扣庫存。返回值 ≥ 0 才寫入 DB；< 0 立即恢復並拒絕。
- Admin 用 `Redis INCRBY` 原子加庫存。由於 Redis 單執行緒特性，即便在極端併發搶購當下，加回庫存的操作也完全不會發生 Race Condition，能做到「無縫動態釋票」。

---

## 前置需求

- Python 3.11+
- Docker + Docker Compose v2
- `pip install -r requirements.txt`

---

## 快速開始（5 步驟）

### Step 1 — 啟動基礎設施

```bash
make up
# 等待約 15 秒讓 Kafka 初始化完成
```

### Step 2 — 安裝依賴 + 初始化庫存

```bash
make install
make init          # 設定 1000 張票 for event_001
```

### Step 3 — 執行正常流量模擬（自動化）

```bash
# 這會幫您處理好啟動容器、給予 1000 庫存並執行背景連打 200 個用戶流量
make demo
```

如果您想開啟 Locust 壓測（Web UI）手動打流量：
```bash
make locust
```

### Step 4 — Locust Web UI 啟動壓測

瀏覽器開啟 [http://localhost:8089](http://localhost:8089)，設定：
- **Users**: 500
- **Spawn rate**: 50
- **Host**: http://localhost:8000

按 **Start** 開始壓測。

### Step 5 — 觀測結果

| 介面 | URL | 帳密 |
|------|-----|------|
| Grafana Dashboard | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | — |
| Kafka UI | http://localhost:8080 | — |
| Locust UI | http://localhost:8089 | — |

壓測結束後查看報告：

```bash
make report
```

---

## 測試場景

### 場景一：正常購票（不超賣）

```bash
make demo                               # 啟動基礎設施，初始化 1,000 庫存並自動打入 200 用戶（持續 60 秒）
make report                             # 應顯示 sold ≤ 1000，no oversell
```

### 場景二：超賣壓測（驗證防護機制）

```bash
# 只設定 500 張票，但 5,000 用戶瞬間搶購
make demo-oversell                      # 啟動基礎設施，初始化 500 庫存並自動打入大量負載（持續 30 秒）
make report                             # 應顯示 sold = 500，rejected 大量
```

### 場景三：動態無縫釋票 (Admin 補票)

```bash
# 在搶票壓測進行到一半（或售罄時），打開另一個終端機執行：
make admin-release          # 指定緊急釋出 500 張票
# 或是
make admin-release-random   # 系統隨機釋放 100~1000 張票
# 觀測 Grafana 上的 Inventory Remaining 指標瞬間上升，然後被 Locust 流量消耗。
```

### 場景四：直接 Kafka 壓測（繞過 HTTP）

```bash
make init-reset
# 啟動 consumer
make producer                           # 直接送 10,000 筆進 Kafka
# 觀測 Grafana 上的吞吐量
```

---

## Makefile 指令速查

```bash
make up              # 啟動 Docker 基礎設施 (包含 api 和 consumer)
make down            # 停止並清除 volumes
make install         # pip install -r requirements.txt (若需要在本地執行除錯)
make init            # 初始化庫存（1000 張）
make init-reset      # 清除並重新初始化
make api             # 獨立啟動本地端 FastAPI (Docker Compose 外)
make consumer        # 獨立啟動本地端 Consumer (Docker Compose 外)
make locust          # 啟動 Locust Web UI (Docker 內部)
make locust-normal   # Headless 正常場景 (Docker 內部)
make locust-oversell # Headless 超賣場景 (Docker 內部)
make demo            # 一鍵跑完整正常壓力測試 (Docker 內部)
make demo-oversell   # 一鍵跑完整超賣壓力測試 (Docker 內部)
make producer        # 直接 Kafka 生產 10k 訂單 (Docker 內部)
make admin-release   # Admin 指定釋票 (500張)
make admin-release-random  # Admin 隨機釋票 (100~1000張)
make report          # 輸出測試結果報告 (Docker 內部)
make report-json     # JSON 格式報告
make redis-check     # 查看 Redis 剩餘庫存
make pg-check        # 查看 PostgreSQL 訂單統計
make kafka-check     # 查看 Kafka Consumer Lag
```

---

## 專案結構

```
tickets/
├── CLAUDE.md
├── README.md
├── docker-compose.yml
├── requirements.txt
├── Makefile
├── .env.example
├── config/
│   └── settings.py             # 環境變數設定
├── metrics/
│   └── metrics.py              # Prometheus 指標定義
├── api/
│   ├── app.py                  # FastAPI 入口 (Lifespan, 基礎設定)
│   ├── routes.py               # API 路由邏輯 (Buy, Admin)
│   └── models.py               # Pydantic 資料結構 (Schema)
├── consumer/
│   └── ticket_consumer.py      # Kafka Consumer（核心邏輯）
├── producer/
│   └── ticket_producer.py      # 直接 Kafka 生產腳本
├── stress_test/
│   └── locustfile.py           # Locust 壓測腳本
├── scripts/
│   ├── init_inventory.py       # 初始化庫存 + DB
│   └── result_report.py        # 結果報告
├── prometheus/
│   └── prometheus.yml
└── grafana/
    ├── provisioning/
    │   ├── datasources/datasource.yml
    │   └── dashboards/dashboard.yml
    └── dashboards/
        └── tickets.json        # 預設 Dashboard
```

---

## 關鍵設計說明（如何防止搶票崩潰與錯誤）

本專案針對搶票網站常見的「超賣」、「伺服器被塞爆」、「重複購買」問題提供了深度的架構解決方案。

### 1. 防超賣與無縫釋票（Redis 原子操作）

```python
# 扣除庫存 (Consumer 購買)
remaining = redis.decrby(f"ticket:inventory:{event_id}", quantity)
if remaining >= 0:
    # 成功：寫入 DB
else:
    redis.incrby(...)  # 失敗：恢復庫存並送 DLQ

# Admin 動態釋票
redis_client.incrby(f"ticket:inventory:{event_id}", release_qty)
```

**解決了什麼問題？**
- **無 Race Condition**：因為 Redis 是單執行緒運作，`DECRBY`（扣款）與 `INCRBY`（補票）都是原子操作。就算有上千個 Request 同時砸向 API，Redis 排隊處理時依然只有一個線程在變更數量，絕對不會發生「庫存只有1張，卻有3個人同時查到有1張票而超賣」的狀態。
- **無縫擴容**：因為是原子操作，Admin 在釋放票券時（`INCRBY`），完全不需要把系統暫停/擋下購買請求。一補票進去，原本在排隊被拒絕的 Request 如果剛好多拿到庫存，就會立刻轉成成功訂單。

### 2. 削峰填谷（Kafka Message Queue）

**解決了什麼問題？**
- **伺服器/DB 崩潰**：搶票最常死在所有的 HTTP Request 都擠在同一秒去 Insert DB (連線數耗盡或 Deadlock)。
- **保護機制**：本專案的 `POST /buy` 收到請求後，只會產生 `order_id` 並把資料塞進 Kafka (`_producer.produce`)，馬上回傳 `HTTP 202 Accepted`。
- **後台慢慢消化**：而實際寫入 PostgreSQL 和扣打 Redis 是由 Consumer 以自己能承受的速度非同步處理的。前端拿到 `order_id` 後，再利用 `GET /status/{order_id}` (或 WebSocket) 查詢訂單結果。

### 3. Kafka Consumer 冪等性（防重複購買）

**解決了什麼問題？**
- **重複建立訂單**：網路延遲時，如果同一個 Message 被 Kafka 重複派發，或是 Consumer 當機重試時，可能會讓一位買家不小心買到兩張。
- **防呆設計**：在把資料真實落地到 PostgreSQL 表格時，會依賴 `order_id` 為 Unique Key 上鎖：
  使用 `INSERT ... ON CONFLICT (order_id) DO NOTHING`。重複消費的 Kafka 訊息就不會產生第二筆資料。

### Prometheus 指標

| Metric | 說明 |
|--------|------|
| `tickets_requested_total` | API 收到的請求數 |
| `tickets_sold_total` | 成功售出數 |
| `tickets_rejected_total` | 庫存不足拒絕數 |
| `inventory_remaining` | 即時剩餘庫存 |
| `order_processing_duration_seconds` | Consumer 處理延遲（p50/p95/p99） |
| `kafka_produce_duration_seconds` | Kafka produce 耗時 |

---

## 常見問題

**Q: Kafka 連線失敗？**
```bash
make ps      # 確認 kafka 容器狀態
make logs    # 查看 kafka 日誌，等待 "Kafka started" 出現
```

**Q: Consumer 顯示 "PG connect failed"？**
```bash
make ps      # 確認 postgres 容器健康
```

**Q: Grafana 看不到資料？**
- 確認 API（:8001）和 Consumer（:8002）的 metrics 端口已啟動
- Prometheus → Targets 確認兩個 target 都是 UP

**Q: report 顯示 sold + remaining ≠ initial？**
- 代表有訂單還在 Kafka 積壓尚未被消費，稍等後再執行 `make report`

**Q: macOS 上 Prometheus 無法 scrape？**
- macOS Docker 預設支援 `host.docker.internal`，應正常運作
- Linux 已在 docker-compose.yml 加入 `extra_hosts: host-gateway`
