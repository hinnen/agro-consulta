#!/usr/bin/env python3
"""Prova do path PLANOGRAMA-EXPOSITOR (multi-sessão, isolamento, import, rollback)."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")


def main() -> int:
    import django
    from django.conf import settings

    class _NoMigrations:
        def __contains__(self, item):
            return True

        def __getitem__(self, item):
            return None

    # Evita 0039/0065 históricos nesta prova isolada (cadeia do zero).
    settings.MIGRATION_MODULES = _NoMigrations()
    django.setup()

    from django.contrib.auth import get_user_model
    from django.db import IntegrityError
    from django.test import Client
    from django.test.utils import setup_test_environment, teardown_test_environment
    from django.test.runner import DiscoverRunner
    from django.urls import reverse

    from produtos.models import PlanogramaExpositor, ProdutoGestaoOverlayAgro

    runner = DiscoverRunner(verbosity=0, interactive=False, keepdb=False)
    old = runner.setup_databases()
    setup_test_environment()
    ok = 0

    def check(cond: bool, label: str) -> None:
        nonlocal ok
        if not cond:
            raise AssertionError(label)
        ok += 1
        print("OK", label)

    try:
        User = get_user_model()
        user = User.objects.create_user(username="plano-path", password="x")
        other = User.objects.create_user(username="outra-conta", password="x")
        c1 = Client()
        c1.force_login(user)
        lista = reverse("api_planograma_expositores")

        r = c1.post(lista, {"nome": "Expositor Pet"}, content_type="application/json")
        check(r.status_code == 200, "cria expositor")
        exp_id = r.json()["id"]
        detail = reverse("api_planograma_expositor", args=[exp_id])
        item = {
            "agroId": "p-1",
            "barcode": "0123456789012",
            "name": "Shampoo",
            "category": "Higiene",
            "width": 9.5,
            "height": 24,
            "depth": 5,
            "display": "tray",
            "quantity": 3,
        }
        r = c1.post(detail, {"produto": item}, content_type="application/json")
        check(r.status_code == 200, "salva produto")
        body = r.json()["produtos"][0]
        check(body["name"] == "Shampoo", "nome")
        check(body["category"] == "Higiene", "categoria")
        check(body["width"] == 9.5 and body["height"] == 24 and body["depth"] == 5, "medidas")
        check(body["display"] == "tray", "exposicao")
        check(body["quantity"] == 3, "quantidade")

        r = c1.post(detail, {"produto": {**item, "quantity": 5}}, content_type="application/json")
        check(r.status_code == 200 and len(r.json()["produtos"]) == 1, "ressalva sem duplicar")

        c2 = Client()
        c2.force_login(user)
        lista2 = c2.get(lista).json()["expositores"]
        check(lista2 == [{"id": exp_id, "nome": "Expositor Pet"}], "outra sessao lista")
        p2 = c2.get(detail).json()["produtos"][0]
        check(
            p2["name"] == "Shampoo"
            and p2["category"] == "Higiene"
            and p2["width"] == 9.5
            and p2["display"] == "tray"
            and p2["quantity"] == 5,
            "outra sessao sem dado local",
        )
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="p-1")
        check(ov.cadastro_extras["planograma"]["unidades"] == 5, "aba 8 gravada")

        outro = c1.post(lista, {"nome": "Outro"}, content_type="application/json").json()["id"]
        c1.post(
            reverse("api_planograma_expositor", args=[outro]),
            {"produto": {**item, "quantity": 9}},
            content_type="application/json",
        )
        check(c1.get(detail).json()["produtos"][0]["quantity"] == 5, "isolamento entre expositores")

        c3 = Client()
        c3.force_login(other)
        check(c3.get(lista).json()["expositores"] == [], "isolamento entre contas")
        check(c3.get(detail).status_code == 404, "conta estranha nao le")

        before_overlay = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="p-2").exists()
        check(not before_overlay, "p-2 ainda nao no cadastro")
        imp = c1.post(
            detail,
            {"produtos": [{**item, "quantity": 10}, {**item, "agroId": "p-2", "name": "Outro"}]},
            content_type="application/json",
        )
        check(imp.status_code == 200, "import backup")
        pairs = [(p["agroId"], p["quantity"]) for p in imp.json()["produtos"]]
        check(pairs == [("p-1", 5), ("p-2", 3)], "import nao sobrescreve item salvo")
        check(
            not ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="p-2").exists(),
            "import nao grava aba 8",
        )

        c1.raise_request_exception = False
        with patch.object(PlanogramaExpositor, "save", side_effect=IntegrityError("falha")):
            bad = c1.post(
                detail,
                {"produto": {**item, "agroId": "p-fail", "name": "Falha", "quantity": 2}},
                content_type="application/json",
            )
        check(bad.status_code == 500, "falha nao confirma")
        check(
            not ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="p-fail").exists(),
            "falha nao grava aba 8 pela metade",
        )
        ids = [p["agroId"] for p in c1.get(detail).json()["produtos"]]
        check("p-fail" not in ids, "falha nao entra na lista")

        html = c1.get(reverse("planograma_pagina"))
        check(html.status_code == 200, "pagina 200")
        text = html.content.decode("utf-8")
        check("/api/planograma/expositores" in text, "html chama API expositores")
        check("localStorage.getItem" in text and "recover-local" in text, "recupera lista local antiga")

        print(f"VERIFY_OK {ok}")
        return 0
    finally:
        teardown_test_environment()
        runner.teardown_databases(old)


if __name__ == "__main__":
    raise SystemExit(main())
