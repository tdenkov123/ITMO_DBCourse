Склад. Postgres, потом ClickHouse.

Сначала поднять базы из корня репозитория:

docker compose up -d
bash scripts/apply.sh

Дальше генератор, тоже из корня:

python -m generator.main --mode primary --rows 5000
python -m generator.main --mode incremental --days 7

Сам etl запускается из этой папки:

python main.py --mode initial
python main.py --mode incremental
python main.py --mode cleanup

initial тащит таблицы целиком.
incremental берет только modified_at новее метки в staging.etl_watermarks.
cleanup выкидывает из staging строки старше 14 дней, число в config.py.

Папки рядом, не внутри etl:
generator - заливка склада
scripts/postgresql - таблицы oltp
scripts/clickhouse/staging - буфер, карантин, журнал
scripts/clickhouse/dwh - измерения и факты
analytics - витрины и запросы, их гонять руками в клиенте

Пакеты: psycopg2-binary, clickhouse-driver, python-dotenv.
Порты как в .env: postgres 5433, clickhouse 9000, пароль clickhouse.
