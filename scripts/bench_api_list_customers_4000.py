"""Prova isolada: 4.000 clientes, consultas e tempo antes/depois do lote."""
from __future__ import annotations

import json
import os
import statistics
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

fd, db_path = tempfile.mkstemp(prefix="pdv-cli-4000-", suffix=".sqlite3")
os.close(fd)
os.environ["DATABASE_URL"] = f"sqlite:///{db_path}"
os.environ["REDIS_URL"] = ""
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

from django.conf import settings
from django.core.cache import cache
from django.db import connection
from django.test import RequestFactory
from django.test.utils import CaptureQueriesContext

from produtos.models import ClienteAgro, ClienteCartaoAgro
from produtos.views import (
    API_LIST_CUSTOMERS_CACHE_KEY,
    _linha_clienteagro_pdv,
    api_list_customers,
)

N = 4000


def _isolado():
    db_name = str(settings.DATABASES["default"]["NAME"])
    if os.path.abspath(db_name) != os.path.abspath(db_path):
        raise SystemExit(f"banco não isolado: {db_name}")
    if "locmem" not in settings.CACHES["default"]["BACKEND"].lower():
        raise SystemExit("cache não isolado")
    if (getattr(settings, "REDIS_URL", "") or "").strip():
        raise SystemExit("REDIS_URL ativo")


def _antes():
    qs = ClienteAgro.objects.filter(ativo=True).order_by("nome")[:8000]
    return {"clientes": [_linha_clienteagro_pdv(c) for c in qs]}


def _medir(fn, vezes=3):
    tempos = []
    consultas = None
    payload = None
    rf = RequestFactory()
    for _ in range(vezes):
        cache.clear()
        connection.queries_log.clear()
        t0 = time.perf_counter()
        with CaptureQueriesContext(connection) as ctx:
            if fn is api_list_customers:
                resp = fn(rf.get("/api/listar-clientes/"))
                payload = json.loads(resp.content)
            else:
                payload = fn()
        tempos.append(time.perf_counter() - t0)
        consultas = len(ctx)
    return consultas, statistics.median(tempos), payload


def main():
    _isolado()
    with connection.schema_editor() as se:
        se.create_model(ClienteAgro)
        se.create_model(ClienteCartaoAgro)

    clientes = [
        ClienteAgro(nome=f"Cliente {i:04d}", whatsapp=f"139{i:08d}", ativo=True)
        for i in range(N)
    ]
    ClienteAgro.objects.bulk_create(clientes, batch_size=500)
    salvos = list(ClienteAgro.objects.order_by("id"))
    cartoes = [
        ClienteCartaoAgro(
            codigo=f"981{i:010d}",
            token=f"tok-{i}",
            cliente=salvos[i],
            ativo=True,
        )
        for i in range(0, N, 2)
    ]
    ClienteCartaoAgro.objects.bulk_create(cartoes, batch_size=500)

    q_antes, t_antes, p_antes = _medir(_antes)
    q_depois, t_depois, p_depois = _medir(api_list_customers)

    if [r["id"] for r in p_antes["clientes"]] != [r["id"] for r in p_depois["clientes"]]:
        raise SystemExit("ordem ou ids diferentes")
    if [r["cartao_codigo"] for r in p_antes["clientes"]] != [
        r["cartao_codigo"] for r in p_depois["clientes"]
    ]:
        raise SystemExit("cartão diferente entre antes e depois")
    if len(p_depois["clientes"]) != N:
        raise SystemExit(f"esperava {N} clientes")

    print(f"isolamento banco={db_path}")
    print("isolamento cache=locmem redis=off")
    print(f"clientes={N}")
    print(f"antes consultas={q_antes} tempo_s={t_antes:.3f}")
    print(f"depois consultas={q_depois} tempo_s={t_depois:.3f}")
    print("BENCH_API_LIST_CUSTOMERS_4000_OK")


if __name__ == "__main__":
    try:
        main()
    finally:
        try:
            os.remove(db_path)
        except OSError:
            pass
