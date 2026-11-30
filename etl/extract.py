from datetime import datetime

import psycopg2
from config import config
from psycopg2.extras import RealDictCursor


def get_pg_conn():
    return psycopg2.connect(
        host=config.pg_host,
        port=config.pg_port,
        dbname=config.pg_db,
        user=config.pg_user,
        password=config.pg_password,
    )


def extract_table(
    table: str,
    watermark: datetime | None = None,
    full: bool = False,
) -> tuple[list[dict], datetime]:
    with get_pg_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        if full or watermark is None:
            cur.execute(f"SELECT * FROM {table}")
        else:
            cur.execute(
                f"SELECT * FROM {table} WHERE modified_at > %s ORDER BY modified_at",
                (watermark,),
            )
        rows = [dict(r) for r in cur.fetchall()]

    max_mod = watermark or datetime(1970, 1, 1)
    for r in rows:
        m = r.get("modified_at")
        if m and m > max_mod:
            max_mod = m

    return rows, max_mod
