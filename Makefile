# ─────────────────────────────────────────────────────────────────────────────
# Ticket Rush — Makefile
# 所有 Python 指令都設定 PYTHONPATH=. 確保模組可以正確 import
# ─────────────────────────────────────────────────────────────────────────────

PYTHON    := python
PYTHONENV := PYTHONPATH=.

# ─── Infrastructure ───────────────────────────────────────────────────────────

.PHONY: up down logs ps

up:
	docker compose up -d
	@echo "\n✓ Infrastructure started. Wait ~10s for Kafka to be ready.\n"
	@echo "  Kafka UI  → http://localhost:8080"
	@echo "  Prometheus→ http://localhost:9090"
	@echo "  Grafana   → http://localhost:3000  (admin/admin)\n"

down:
	docker compose down -v

logs:
	docker compose logs -f kafka redis postgres

ps:
	docker compose ps

# ─── Setup ───────────────────────────────────────────────────────────────────

.PHONY: install env init

install:
	pip install -r requirements.txt

env:
	cp .env.example .env
	@echo "Created .env — edit if needed"

init: install
	$(PYTHONENV) $(PYTHON) scripts/init_inventory.py --tickets 1000

init-reset: install
	$(PYTHONENV) $(PYTHON) scripts/init_inventory.py --tickets 1000 --reset

# ─── Run ─────────────────────────────────────────────────────────────────────

.PHONY: api consumer producer

api:
	$(PYTHONENV) uvicorn api.app:app --host 0.0.0.0 --port 8000 --workers 2

consumer:
	$(PYTHONENV) $(PYTHON) consumer/ticket_consumer.py

consumer2:
	$(PYTHONENV) $(PYTHON) consumer/ticket_consumer.py & \
	$(PYTHONENV) $(PYTHON) consumer/ticket_consumer.py

producer:
	docker compose run --rm --entrypoint "" api python producer/ticket_producer.py --orders 10000

producer-oversell:
	docker compose run --rm --entrypoint "" api python producer/ticket_producer.py --orders 50000

# ─── Admin Tools ──────────────────────────────────────────────────────────────

.PHONY: admin-release admin-release-random

admin-release:
	@echo "Requesting generic release..."
	curl -s -X POST http://localhost:8000/admin/release \
		-H "Content-Type: application/json" \
		-d '{"event_id": "event_001", "quantity": 500}'

admin-release-random:
	@echo "Requesting random release..."
	curl -s -X POST http://localhost:8000/admin/release_random \
		-H "Content-Type: application/json" \
		-d '{"event_id": "event_001", "min_quantity": 100, "max_quantity": 1000}'


# ─── Stress Tests ─────────────────────────────────────────────────────────────

.PHONY: locust locust-headless locust-oversell

locust:
	@echo "Locust Web UI → http://localhost:8089"
	docker compose run --rm -p 8089:8089 --entrypoint "" api locust -f stress_test/locustfile.py --host http://api:8000 --web-host 0.0.0.0

locust-normal:
	docker compose run --rm --entrypoint "" api locust -f stress_test/locustfile.py \
		--host http://api:8000 \
		--users 200 --spawn-rate 20 \
		--run-time 60s --headless

locust-oversell:
	docker compose run --rm --entrypoint "" api locust -f stress_test/locustfile.py \
		--host http://api:8000 \
		--users 5000 --spawn-rate 500 \
		--run-time 30s --headless

# ─── Reporting ────────────────────────────────────────────────────────────────

.PHONY: report report-json

report:
	docker compose run --rm --entrypoint "" api python scripts/result_report.py

report-oversell:
	docker compose run --rm --entrypoint "" api python scripts/result_report.py --initial-inventory 500

report-json:
	docker compose run --rm --entrypoint "" api python scripts/result_report.py --json

# ─── Shortcuts ────────────────────────────────────────────────────────────────

.PHONY: demo demo-oversell

# 完整 normal 場景示範
demo:
	docker compose up -d
	@echo "\n[demo] 等待基礎設施就緒 (15s)..."
	sleep 15
	docker compose run --rm --entrypoint "" api python scripts/init_inventory.py --tickets 1000 --reset
	@echo "\n[demo] 正在模擬手量流量...\n"
	make locust-normal

demo-oversell:
	docker compose up -d
	@echo "\n[demo-oversell] 等待基礎設施就緒 (15s)..."
	sleep 15
	docker compose run --rm --entrypoint "" api python scripts/init_inventory.py --tickets 500 --reset
	@echo "\n[demo-oversell] 正在模擬大量流量...\n"
	make locust-oversell
	@echo "\n[demo-oversell] 產生測試報告...\n"
	make report-oversell

# ─── Utils ────────────────────────────────────────────────────────────────────

.PHONY: redis-check pg-check kafka-check

redis-check:
	docker exec $$(docker compose ps -q redis) redis-cli GET ticket:inventory:event_001

pg-check:
	docker exec $$(docker compose ps -q postgres) \
		psql -U postgres -d tickets -c \
		"SELECT status, COUNT(*) FROM orders GROUP BY status;"

kafka-check:
	docker exec $$(docker compose ps -q kafka) \
		kafka-consumer-groups.sh \
		--bootstrap-server localhost:9092 \
		--group ticket-consumer-group --describe 2>/dev/null || \
		docker exec $$(docker compose ps -q kafka) \
		/opt/bitnami/kafka/bin/kafka-consumer-groups.sh \
		--bootstrap-server localhost:9092 \
		--group ticket-consumer-group --describe
