import argparse
import os
import random
from datetime import datetime, timedelta

import psycopg2
from dotenv import load_dotenv
from psycopg2.extras import execute_values

load_dotenv()


def connect():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "5433")),
        dbname=os.getenv("DB_NAME", "warehouse"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres"),
    )


def seed_dicts(cur, now):
    cur.execute("SELECT count(*) FROM categories")
    if cur.fetchone()[0]:
        return
    execute_values(cur, "INSERT INTO categories (name, created_at, modified_at) VALUES %s",
                   [(f"Категория {i}", now, now) for i in range(1, 6)])
    cur.execute("SELECT category_id FROM categories ORDER BY 1")
    cats = [r[0] for r in cur.fetchall()]
    execute_values(cur, "INSERT INTO products (category_id, sku, name, unit, created_at, modified_at) VALUES %s",
                   [(cats[i % len(cats)], f"SKU-{i:04d}", f"Товар {i}", "шт", now, now) for i in range(1, 41)])
    execute_values(
        cur,
        "INSERT INTO suppliers (name, inn, contact_phone, created_at, modified_at) VALUES %s",
        [(f"Поставщик {i}", f"{7700000000 + i}", "", now, now) for i in range(1, 6)],
    )
    execute_values(cur, "INSERT INTO warehouses (name, address, created_at, modified_at) VALUES %s",
                   [(f"Склад {i}", f"Адрес {i}", now, now) for i in range(1, 4)])
    cur.execute("SELECT warehouse_id FROM warehouses ORDER BY 1")
    whs = [r[0] for r in cur.fetchall()]
    execute_values(cur, "INSERT INTO warehouse_zones (warehouse_id, name, zone_type, created_at, modified_at) VALUES %s",
                   [(w, f"Зона {w}-{k}", t, now, now) for w in whs for k, t in ((1, "storage"), (2, "shipping"))])


def ids(cur):
    cur.execute("SELECT product_id FROM products ORDER BY 1")
    products = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT zone_id, warehouse_id FROM warehouse_zones ORDER BY 1")
    zones = cur.fetchall()
    cur.execute("SELECT supplier_id FROM suppliers ORDER BY 1")
    suppliers = [r[0] for r in cur.fetchall()]
    return products, zones, suppliers


def add_movements(cur, start, days, rows, seed):
    random.seed(seed)
    products, zones, suppliers = ids(cur)
    cur.execute("SELECT product_id, zone_id, quantity FROM stock_balances")
    stock = {(p, z): q for p, z, q in cur.fetchall()}
    per_day = max(1, rows // days)
    batch = []
    total = 0
    for d in range(days):
        day = start + timedelta(days=d)
        if day.date() >= datetime.utcnow().date():
            break
        wh = zones[d % len(zones)][1]
        sup = suppliers[d % len(suppliers)]
        cur.execute(
            """INSERT INTO receipts (supplier_id, warehouse_id, doc_number, doc_date, status, created_at, modified_at)
               VALUES (%s, %s, %s, %s, 'posted', %s, %s) RETURNING receipt_id""",
            (sup, wh, f"R-{day:%Y%m%d}-{wh}", day.date(), day, day),
        )
        receipt_id = cur.fetchone()[0]
        cur.execute(
            """INSERT INTO shipments (warehouse_id, doc_number, doc_date, status, created_at, modified_at)
               VALUES (%s, %s, %s, 'posted', %s, %s) RETURNING shipment_id""",
            (wh, f"S-{day:%Y%m%d}-{wh}", day.date(), day, day),
        )
        shipment_id = cur.fetchone()[0]
        for n in range(per_day):
            product = products[(d + n) % len(products)]
            zone, warehouse = zones[(product + d) % len(zones)]
            key = (product, zone)
            have = stock.get(key, 0)
            if have >= 5 and n % 3 == 0:
                qty, mtype, doc_type, doc_id = -5, "shipment", "shipment", shipment_id
            else:
                qty, mtype, doc_type, doc_id = 10, "receipt", "receipt", receipt_id
            stock[key] = have + qty
            ts = day + timedelta(seconds=n)
            batch.append((product, zone, qty, mtype, ts, doc_type, doc_id, ts, ts))
            total += 1
            if len(batch) >= 5000:
                flush(cur, batch)
                batch = []
    flush(cur, batch)
    execute_values(
        cur,
        """INSERT INTO stock_balances (product_id, zone_id, quantity, modified_at) VALUES %s
           ON CONFLICT (product_id, zone_id) DO UPDATE
           SET quantity = EXCLUDED.quantity, modified_at = EXCLUDED.modified_at""",
        [(p, z, q, start) for (p, z), q in stock.items()],
    )
    return total


def flush(cur, rows):
    if not rows:
        return
    execute_values(
        cur,
        """INSERT INTO stock_movements
           (product_id, zone_id, quantity, movement_type, movement_dt, document_type, document_id, created_at, modified_at)
           VALUES %s""",
        rows,
    )


def primary_start(days):
    today = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
    end = today - timedelta(days=15)
    return end - timedelta(days=days - 1)


def primary(days, rows, seed):
    conn = connect()
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM stock_movements")
    if cur.fetchone()[0]:
        raise SystemExit("база уже заполнена, для новой порции используйте --mode incremental")
    start = primary_start(days)
    seed_dicts(cur, start)
    n = add_movements(cur, start, days, rows, seed)
    conn.commit()
    print(f"primary: {n} движений, с {start.date()}")


def incremental(days, rows, seed):
    conn = connect()
    cur = conn.cursor()
    cur.execute("SELECT max(movement_dt) FROM stock_movements")
    last = cur.fetchone()[0]
    if last is None:
        raise SystemExit("нет истории, сначала --mode primary")
    start = datetime(last.year, last.month, last.day) + timedelta(days=1)
    n = add_movements(cur, start, days, rows, seed)
    cur.execute(
        "UPDATE products SET name = 'Тестовое имя', modified_at = now() WHERE product_id = 1"
    )
    conn.commit()
    print(f"incremental: {n} движений с {start.date()}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["primary", "incremental"], required=True)
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.mode == "primary":
        primary(args.days, args.rows, args.seed)
    else:
        incremental(args.days, args.rows, args.seed)


if __name__ == "__main__":
    main()
