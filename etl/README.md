# Склад
Как запустить:
```bash
python -m venv .venv
pip install -r requirements.txt
cp .env.example .env

docker compose up -d
bash scripts/apply.sh
```
Генератор:
```bash
python -m generator.main --mode primary --rows 5000
python -m generator.main --mode incremental --days 7
```
ETL:
```bash
python main.py --mode initial
python main.py --mode incremental
python main.py --mode cleanup
```

Папки вне etl:
```
generator - заливка склада
scripts/postgresql - таблицы oltp
scripts/clickhouse/staging - буфер, карантин, журнал
scripts/clickhouse/dwh - измерения и факты
analytics - витрины и запросы, их гонять руками в клиенте
```
Пакеты: psycopg2-binary, clickhouse-driver, python-dotenv.
Порты как в .env: postgres 5433, clickhouse 9000, пароль clickhouse.
