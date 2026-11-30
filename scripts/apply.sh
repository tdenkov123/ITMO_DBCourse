#!/bin/bash
set -e
cd "$(dirname "$0")/.."
docker compose exec -T postgres psql -U postgres -d warehouse < scripts/postgresql/02_create_tables.sql
for f in \
  scripts/clickhouse/dwh/01_create_database.sql \
  scripts/clickhouse/dwh/02_create_dims.sql \
  scripts/clickhouse/dwh/03_create_facts.sql \
  scripts/clickhouse/dwh/04_seed_static.sql \
  scripts/clickhouse/staging/01_create_staging.sql \
  scripts/clickhouse/staging/02_create_quarantine.sql \
  analytics/01_create_marts.sql
do
  docker compose exec -T clickhouse clickhouse-client --user default --password clickhouse --multiquery < "$f"
done
echo "схемы готовы"
