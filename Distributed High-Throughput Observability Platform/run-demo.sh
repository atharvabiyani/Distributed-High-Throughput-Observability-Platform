#!/usr/bin/env bash
# Run from project root with Docker Desktop (or Docker Engine) running.
set -euo pipefail
cd "$(dirname "$0")"

echo "== Building and starting stack (may take a few minutes the first time) =="
docker compose up -d --build

echo ""
echo "== Waiting for Redpanda + Schema Registry + ClickHouse to settle (~30s) =="
sleep 30

echo ""
echo "== Ensuring Kafka topic exists =="
docker compose exec -T redpanda-0 rpk topic create telemetry_stream -p 3 -r 3 2>/dev/null || echo "(topic may already exist — OK)"

echo ""
echo "== Ingestor liveness (Kubernetes-style probe) =="
curl -sS http://localhost:8088/health && echo ""

echo ""
echo "== Recent rows in ClickHouse (telemetry landing zone) =="
docker exec clickhouse clickhouse-client -q "
SELECT ts, service, trace_id, substring(payload, 1, 100) AS payload_preview
FROM observability.telemetry_stream
ORDER BY ts DESC
LIMIT 8
FORMAT Pretty
" || echo "No rows yet — wait ~10s and re-run the SELECT, or check: docker compose logs telemetry-agent ingestor"

echo ""
echo "== Container status =="
docker compose ps

echo ""
echo "Done. Useful commands:"
echo "  docker compose logs -f telemetry-agent   # JFR → Kafka producer"
echo "  docker compose logs -f ingestor         # Kafka → ClickHouse"
echo "  docker compose exec redpanda-0 rpk topic consume telemetry_stream -n 3  # raw Kafka messages"
