#!/usr/bin/env python
"""Prova da fila de cofrinhos: pedido não recalcula no HTTP; segundo clique reusa."""
from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
os.environ.setdefault("SECRET_KEY", "prova-cofrinho")
os.environ.setdefault("AGRO_MONGO_ERP_DESLIGADO", "1")
os.environ.setdefault("AGRO_ERP_PEDIDOS_DRY_RUN", "1")
os.environ.setdefault("ALLOWED_HOSTS", "testserver,localhost")
db = tempfile.mktemp(suffix=".sqlite3")
os.environ["DATABASE_URL"] = "sqlite:///" + db

import django
from django.conf import settings
from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.test import RequestFactory, override_settings
from unittest.mock import patch as _p

class NoMigrations(dict):
    def __contains__(self, _):
        return True
    def __getitem__(self, _):
        return None

settings.MIGRATION_MODULES = NoMigrations()
from produtos.apps import ProdutosConfig
with _p.object(ProdutosConfig, "_agendar_bootstrap_entrada_nota_rascunho_pg"), _p.object(
    ProdutosConfig, "_agendar_bootstrap_financeiro_pg_producao"
), _p.object(ProdutosConfig, "_agendar_bootstrap_financeiro_pg_staging"):
    django.setup()
call_command("migrate", run_syncdb=True, verbosity=0)

from produtos.cofrinho_calc_job_util import processar_se_pedido
from produtos.repasse_vila_util import obter_config
from produtos.views_repasse_vila import (
    api_repasse_vila_calc,
    api_repasse_vila_cofrinhos_atualizar,
    api_repasse_vila_cofrinhos_status,
)

fails = []


def check(cond, msg):
    if not cond:
        fails.append(msg)


user = get_user_model().objects.create_user("op", password="x")
rf = RequestFactory()
calls = {"n": 0}


def fake_resumo(*a, **k):
    calls["n"] += 1
    return {"ok": True, "pendente_dia": 1, "saldo": 2, "cofre": k.get("cofre")}


def authed(req):
    req.user = user
    return req


with patch("produtos.cofrinho_calc_job_util._despachar"), patch(
    "produtos.cofrinho_calc_job_util.resumo_cofrinho_vila", side_effect=fake_resumo
):
    r1 = api_repasse_vila_cofrinhos_atualizar(authed(rf.post("/api/repasse-vila/cofrinhos/atualizar/", data=b"{}", content_type="application/json")))
    j1 = json.loads(r1.content)
    check(r1.status_code == 200 and j1.get("status") == "queued", "POST enfileira")
    check(calls["n"] == 0, "POST não calcula no pedido")
    r2 = api_repasse_vila_cofrinhos_atualizar(authed(rf.post("/api/repasse-vila/cofrinhos/atualizar/", data=b"{}", content_type="application/json")))
    j2 = json.loads(r2.content)
    check(j2.get("ja_pedido") is True, "segundo POST não duplica")
    st = api_repasse_vila_cofrinhos_status(authed(rf.get("/api/repasse-vila/cofrinhos/status/")))
    check(json.loads(st.content).get("desatualizado") is True, "status desatualizado")
    calc = api_repasse_vila_calc(authed(rf.get("/api/repasse-vila/calc/")))
    jc = json.loads(calc.content)
    check(calc.status_code == 200 and jc.get("ok") is True, "calc leve")
    check("cofrinhos_status" in jc, "calc traz status")

with patch("produtos.cofrinho_calc_job_util.resumo_cofrinho_vila", side_effect=fake_resumo):
    processar_se_pedido()
check(calls["n"] == 2, "processo calcula os dois cofres")
cfg = obter_config()
check(cfg.cofrinhos_status == "idle" and bool(cfg.cofrinho_resumo), "grava snapshot")

js = (ROOT / "produtos/static/produtos/js/pdv_repasse_vila.js").read_text(encoding="utf-8")
html = (ROOT / "produtos/templates/produtos/partials/pdv/repasse_vila_overlay.html").read_text(encoding="utf-8")
check("Atualizar cofrinhos" in html, "botão na tela")
check("cofrinhos/atualizar/" in js, "JS pede atualização")
views = (ROOT / "produtos/views_repasse_vila.py").read_text(encoding="utf-8")
check("solicitar_atualizacao" in views, "API de pedido")
check(views.count("resumo_cofrinho_vila(") <= 1, "abertura/meta não recalcula cofre")

if fails:
    print("FAIL", *fails, sep="\n")
    sys.exit(1)
print("VERIFY_COFRINHO_CALC_JOB_OK")
