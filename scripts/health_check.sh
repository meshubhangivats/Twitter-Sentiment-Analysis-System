#!/bin/bash
set -e

echo "=== Health Check ==="
echo ""

PASS=0
FAIL=0

check_service() {
    local name=$1
    local check=$2
    if eval "$check" > /dev/null 2>&1; then
        echo "  [OK]   $name"
        PASS=$((PASS + 1))
    else
        echo "  [FAIL] $name"
        FAIL=$((FAIL + 1))
    fi
}

# Kafka
echo "Kafka:"
check_service "Broker responding" "docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092"
check_service "Topic 'raw-tweets' exists" "docker exec kafka kafka-topics --describe --topic raw-tweets --bootstrap-server localhost:9092"
check_service "Topic 'analyzed-tweets' exists" "docker exec kafka kafka-topics --describe --topic analyzed-tweets --bootstrap-server localhost:9092"

echo ""
echo "Services:"
check_service "Producer running" "docker compose ps producer | grep -q 'running\|Up'"
check_service "Consumer running" "docker compose ps consumer | grep -q 'running\|Up'"
check_service "Dashboard running" "docker compose ps dashboard | grep -q 'running\|Up'"

echo ""
echo "Dashboard:"
check_service "HTTP responding on :8501" "curl -sf http://localhost:8501 > /dev/null"

echo ""
echo "Data Flow:"
check_service "Consumer processing tweets" "docker compose logs --tail=20 consumer 2>&1 | grep -q 'Batch stored'"

echo ""
echo "=== Results: $PASS passed, $FAIL failed ==="

if [ $FAIL -gt 0 ]; then
    exit 1
fi
