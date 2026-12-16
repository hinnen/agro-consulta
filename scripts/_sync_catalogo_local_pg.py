"""Uma vez: copia tabelas de catálogo AGRO_CATALOGO_DEST → DATABASE_URL local."""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

from django.conf import settings
from django.db import connections, transaction

import dj_database_url

FONTE = "catalogo_fonte_sync"
# Lista cadastro usa sobretudo ``produtos_produto``; overlay/histórico opcional (FK usuario local).
TABELAS = ("produtos_produto",)


def main() -> int:
    fonte_url = (getattr(settings, "AGRO_CATALOGO_DEST_DATABASE_URL", "") or "").strip()
    if not fonte_url:
        print("AGRO_CATALOGO_DEST_DATABASE_URL vazio", file=sys.stderr)
        return 1
    dest = dict(settings.DATABASES["default"])
    cfg = dj_database_url.parse(fonte_url, conn_max_age=0)
    for key in ("TIME_ZONE", "CONN_HEALTH_CHECKS", "ATOMIC_REQUESTS", "AUTOCOMMIT", "OPTIONS", "TEST"):
        if key in dest and key not in cfg:
            cfg[key] = dest[key]
    settings.DATABASES[FONTE] = cfg
    connections.databases[FONTE] = cfg

    dest_conn = connections["default"]
    fonte_conn = connections[FONTE]

    with transaction.atomic(using="default"):
        with dest_conn.cursor() as dc, fonte_conn.cursor() as fc:
            for tbl in TABELAS:
                fc.execute(f"SELECT COUNT(*) FROM {tbl}")
                n_fonte = fc.fetchone()[0]
                dc.execute(f"TRUNCATE {tbl} RESTART IDENTITY CASCADE")
                if n_fonte == 0:
                    print(tbl, "fonte vazia — skip")
                    continue
                fc.execute(f"SELECT * FROM {tbl}")
                cols = [d[0] for d in fc.description]
                placeholders = ",".join(["%s"] * len(cols))
                col_list = ",".join(cols)
                copy_sql = f"INSERT INTO {tbl} ({col_list}) VALUES ({placeholders})"
                batch = []
                copied = 0
                for row in fc:
                    batch.append(row)
                    if len(batch) >= 400:
                        dc.executemany(copy_sql, batch)
                        copied += len(batch)
                        batch.clear()
                if batch:
                    dc.executemany(copy_sql, batch)
                    copied += len(batch)
                print(tbl, "copiados", copied, "de", n_fonte)

    with dest_conn.cursor() as dc:
        dc.execute("SELECT COUNT(*) FROM produtos_produto")
        print("local produtos_produto", dc.fetchone()[0])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())