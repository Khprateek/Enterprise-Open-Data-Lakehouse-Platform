#!/usr/bin/env bash
# =============================================================================
# Enterprise Open Data Lakehouse Platform - Environment Bootstrap (Linux/macOS)
# =============================================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$PROJECT_ROOT"

echo "======================================================="
echo "  Starting Enterprise Open Data Lakehouse Platform"
echo "======================================================="
echo ""

# 1. Start Docker containers
echo "[1/2] Starting Docker containers (Kafka KRaft, Spark, Nessie, SeaweedFS S3, Trino)..."
docker compose up -d

# 2. Wait for services to initialize
echo ""
echo "[2/2] Waiting for distributed services to initialize (5s)..."
sleep 5

echo ""
echo "Lakehouse environment is ready."
echo "Use ./scripts/run_iceberg_stream.sh, ./scripts/run_iceberg_transform.sh, or 'make help' to run jobs."
