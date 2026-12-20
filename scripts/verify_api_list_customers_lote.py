"""Prova local: lista de clientes do PDV busca cartão em lote e mantém o JSON."""
from __future__ import annotations

import json
import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

fd, db_path = tempfile.mkstemp(prefix="pdv-cli-lote-", suffix=".sqlite3")
os.close(fd)
os.environ["DATABASE_URL"] = f"sqlite:///{db_path}"
os.environ["REDIS_URL"] = ""
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

from django.core.cache import cache
from django.db import connection
from django.test import RequestFactory
from django.test.utils import CaptureQueriesContext

from django.conf import settings

from produtos.models import ClienteAgro, ClienteCartaoAgro
from produtos.views import API_LIST_CUSTOMERS_CACHE_KEY, api_list_customers


def _assert_isolado():
    db_name = str(settings.DATABASES["default"]["NAME"])
    cache_backend = settings.CACHES["default"]["BACKEND"]
    if os.path.abspath(db_name) != os.path.abspath(db_path):
        raise SystemExit(f"banco não isolado: {db_name}")
    if "sqlite3" not in settings.DATABASES["default"]["ENGINE"]:
        raise SystemExit("banco não é sqlite de teste")
    if "locmem" not in cache_backend.lower():
        raise SystemExit(f"cache não isolado: {cache_backend}")
    if (getattr(settings, "REDIS_URL", "") or "").strip():
        raise SystemExit("REDIS_URL ainda ativo no teste")

fails = []
oks = 0


def check(cond, msg):
    global oks
    if cond:
        oks += 1
    else:
        fails.append(msg)


def main():
    _assert_isolado()
    with connection.schema_editor() as se:
        se.create_model(ClienteAgro)
        se.create_model(ClienteCartaoAgro)

    ana = ClienteAgro.objects.create(nome="Ana", whatsapp="13911110001")
    bia = ClienteAgro.objects.create(nome="Bia", whatsapp="13911110002")
    ClienteAgro.objects.create(nome="Inativo", whatsapp="13911110003", ativo=False)
    ClienteCartaoAgro.objects.create(
        codigo="9810000000001", token="tok-ana-velho", cliente=ana, ativo=True
    )
    ClienteCartaoAgro.objects.create(
        codigo="9810000000002", token="tok-ana-novo", cliente=ana, ativo=True
    )
    ClienteCartaoAgro.objects.create(
        codigo="9810000000003", token="tok-bia-off", cliente=bia, ativo=False
    )

    cache.delete(API_LIST_CUSTOMERS_CACHE_KEY)
    rf = RequestFactory()
    with CaptureQueriesContext(connection) as ctx:
        resp = api_list_customers(rf.get("/api/listar-clientes/"))
    data = json.loads(resp.content)
    cartao_q = [
        q["sql"] for q in ctx.captured_queries if "clientecartao" in q["sql"].lower()
    ]
    por_nome = {row["nome"]: row for row in data.get("clientes") or []}

    check(resp.status_code == 200, "status 200")
    check("clientes" in data, "payload tem clientes")
    check(set(data.keys()) <= {"clientes", "contagem_fontes"}, "payload sem campo novo")
    check([row["nome"] for row in data["clientes"]] == ["Ana", "Bia"], "ordem e inativo fora")
    check(por_nome.get("Ana", {}).get("cartao_codigo") == "9810000000002", "cartão mais recente")
    check(por_nome.get("Bia", {}).get("cartao_codigo") == "", "cartão inativo não entra")
    check("cliente_agro_pk" in por_nome.get("Ana", {}), "campo cliente_agro_pk")
    check(len(cartao_q) == 1, f"cartão em 1 consulta, veio {len(cartao_q)}")
    check(len(ctx) <= 3, f"poucas consultas no total, veio {len(ctx)}")

    with CaptureQueriesContext(connection) as ctx2:
        resp2 = api_list_customers(rf.get("/api/listar-clientes/"))
    check(resp2.status_code == 200, "cache status 200")
    check(json.loads(resp2.content) == data, "cache devolve o mesmo JSON")
    check(len(ctx2) == 0, f"cache sem consulta, veio {len(ctx2)}")

    print(f"checks_ok={oks} fails={len(fails)}")
    for item in fails:
        print("FAIL", item)
    if fails:
        raise SystemExit(1)
    print("VERIFY_API_LIST_CUSTOMERS_LOTE_OK")


if __name__ == "__main__":
    try:
        main()
    finally:
        try:
            os.remove(db_path)
        except OSError:
            pass
