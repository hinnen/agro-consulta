"""Prova isolada: catálogo slim não reenvia a lista se o carimbo não mudou."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

fd, db_path = tempfile.mkstemp(prefix="pdv-slim-", suffix=".sqlite3")
os.close(fd)
os.environ["DATABASE_URL"] = f"sqlite:///{db_path}"
os.environ["REDIS_URL"] = ""
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

from django.conf import settings
from django.core.cache import cache
from django.test import RequestFactory
from django.utils import timezone

from produtos.catalogo_agro import chave_cache_catalogo_slim_pdv
from produtos.views import api_pdv_catalogo_slim

fails = []
oks = 0


def check(cond, msg):
    global oks
    if cond:
        oks += 1
    else:
        fails.append(msg)


def main():
    db_name = str(settings.DATABASES["default"]["NAME"])
    check(os.path.abspath(db_name) == os.path.abspath(db_path), "banco isolado")
    check("locmem" in settings.CACHES["default"]["BACKEND"], "cache local")
    check(not (getattr(settings, "REDIS_URL", "") or "").strip(), "redis desligado")

    hoje = timezone.localdate().isoformat()
    stamp = "2026-12-20T12:00:00+00:00"
    produtos = [
        {
            "id": str(i),
            "nome": f"Produto {i}",
            "codigo": f"GM{i}",
            "codigo_barras": f"789{i:010d}",
            "preco_venda": 10.5,
            "imagem": "",
        }
        for i in range(200)
    ]
    body = {
        "ok": True,
        "slim": True,
        "produtos": produtos,
        "catalog_version": f"slim-v10-{hoje}-200",
        "catalog_updated_at": stamp,
    }
    cache.set(chave_cache_catalogo_slim_pdv(hoje), body, timeout=1800)
    rf = RequestFactory()

    t0 = time.perf_counter()
    full = api_pdv_catalogo_slim(rf.get("/api/pdv/catalogo-slim/"))
    t_full = time.perf_counter() - t0
    raw_full = full.content

    t1 = time.perf_counter()
    same = api_pdv_catalogo_slim(
        rf.get("/api/pdv/catalogo-slim/", {"catalog_updated_at": stamp})
    )
    t_same = time.perf_counter() - t1
    raw_same = same.content
    data_same = json.loads(raw_same)

    t2 = time.perf_counter()
    changed = api_pdv_catalogo_slim(
        rf.get("/api/pdv/catalogo-slim/", {"catalog_updated_at": "carimbo-velho"})
    )
    t_changed = time.perf_counter() - t2
    data_changed = json.loads(changed.content)

    check(full.status_code == 200, "lista cheia 200")
    check(len(json.loads(raw_full).get("produtos") or []) == 200, "lista cheia com produtos")
    check(data_same.get("unchanged") is True, "mesmo carimbo responde inalterado")
    check("produtos" not in data_same, "inalterado não reenvia produtos")
    check(len(raw_same) < len(raw_full) / 10, "inalterado bem menor")
    check(len(data_changed.get("produtos") or []) == 200, "carimbo diferente reenvia lista")
    check(data_changed["produtos"][0].get("codigo_barras"), "código de barras permanece")
    check(data_changed["produtos"][0].get("codigo") == "GM0", "código GM permanece")
    check(data_changed["produtos"][0].get("preco_venda") == 10.5, "preço permanece")

    body2 = dict(body)
    body2["catalog_updated_at"] = "2026-12-20T13:00:00+00:00"
    body2["produtos"] = [
        {
            "id": "1",
            "nome": "Produto novo",
            "codigo": "GM999",
            "codigo_barras": "789999",
            "preco_venda": 12.0,
            "imagem": "/api/produtos/foto/1",
        }
    ]
    cache.set(chave_cache_catalogo_slim_pdv(hoje), body2, timeout=1800)
    depois = api_pdv_catalogo_slim(
        rf.get("/api/pdv/catalogo-slim/", {"catalog_updated_at": stamp})
    )
    mudou = json.loads(depois.content)
    check(mudou.get("unchanged") is not True, "carimbo novo não responde inalterado")
    check(mudou["produtos"][0]["preco_venda"] == 12.0, "preço novo chega")
    check(mudou["produtos"][0]["codigo"] == "GM999", "código novo chega")
    check(mudou["produtos"][0]["imagem"] == "/api/produtos/foto/1", "foto nova chega")
    check(all(p["id"] != "0" for p in mudou["produtos"]), "produto inativado sai da lista")
    sem = api_pdv_catalogo_slim(rf.get("/api/pdv/catalogo-slim/"))
    check(len(json.loads(sem.content).get("produtos") or []) == 1, "sem carimbo recebe a lista")

    js = open(os.path.join(ROOT, "produtos/static/produtos/js/pdv_wizard.js"), encoding="utf-8").read()
    check("function urlWizardCatalogSlim" in js, "PDV monta URL com carimbo")
    check("d.unchanged" in js, "PDV aceita resposta inalterada")
    check("/api/todos-produtos/delta/" in js, "delta continua")
    check("recarregarPromocoesPdv" in js, "promoção no foco continua")

    print(f"cheio bytes={len(raw_full)} tempo_s={t_full:.4f}")
    print(f"inalterado bytes={len(raw_same)} tempo_s={t_same:.4f}")
    print(f"mudou bytes={len(changed.content)} tempo_s={t_changed:.4f}")
    print("requisicoes antes=1 lista cheia; depois sem mudança=1 resposta curta")
    print(f"checks_ok={oks} fails={len(fails)}")
    for item in fails:
        print("FAIL", item)
    if fails:
        raise SystemExit(1)
    print("VERIFY_PDV_CATALOGO_SLIM_INALTERADO_OK")


if __name__ == "__main__":
    try:
        main()
    finally:
        try:
            os.remove(db_path)
        except OSError:
            pass
