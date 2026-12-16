#!/usr/bin/env python3
"""Prova o caminho Zap → Gestão usando dois SQLite temporários isolados."""
from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))


def sqlite_url(path: Path) -> str:
    return "sqlite:///" + path.as_posix()


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="agro_bug_report_") as tmp:
        temp = Path(tmp)
        # Definir explicitamente os dois bancos antes do setup impede ler
        # qualquer DATABASE_URL ou AGRO_LOJA_DATABASE_URL do ambiente/.env.
        os.environ["DATABASE_URL"] = sqlite_url(temp / "zap.sqlite3")
        os.environ["AGRO_LOJA_DATABASE_URL"] = sqlite_url(temp / "gestao.sqlite3")
        os.environ["AGRO_STAGING_READONLY"] = "true"
        os.environ["AGRO_ERP_PEDIDOS_DRY_RUN"] = "false"
        os.environ["AGRO_MONGO_ERP_DESLIGADO"] = "true"
        os.environ["REDIS_URL"] = ""
        os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
        os.environ.setdefault("SECRET_KEY", "bug-report-routing-isolated-test")

        from django.core.cache import cache

        # Impede o bootstrap automático de outros módulos durante esta prova.
        cache.add("agro_entrada_nf_rascunho_pg_boot_thread_v1", 1, timeout=3600)

        import django

        django.setup()

        from django.contrib.auth import get_user_model
        from django.conf import settings
        from django.db import connections, router
        from django.http import HttpResponse
        from django.test import RequestFactory, override_settings

        from produtos.bug_report_views import api_bug_report_criar, bug_reports_lista_view
        from produtos.models import BugReportAgro

        checks: list[tuple[str, bool]] = []

        def check(label: str, condition: bool) -> None:
            checks.append((label, bool(condition)))
            print(f"  {'OK' if condition else 'FAIL'} {label}")

        try:
            for alias in ("default", "loja"):
                with connections[alias].schema_editor() as editor:
                    editor.create_model(get_user_model())
                    editor.create_model(BugReportAgro)

            check("roteador grava relatos no banco Gestão", router.db_for_write(BugReportAgro) == "loja")
            check("roteador lê relatos do banco Gestão", router.db_for_read(BugReportAgro) == "loja")
            with override_settings(DATABASES={"default": settings.DATABASES["default"]}):
                check("sem banco Gestão continua no default", router.db_for_write(BugReportAgro) == "default")

            request = RequestFactory().post(
                "/api/bug-report/",
                data=json.dumps(
                    {
                        "o_que_aconteceu": "Relato isolado da Joaninha",
                        "usuario_nome": "Joaninha",
                        "url_pagina": "/atendimento-whatsapp/",
                    }
                ),
                content_type="application/json",
            )
            request.user = SimpleNamespace(
                is_authenticated=True,
                pk=987654,
                _state=SimpleNamespace(db="default"),
            )
            with (
                patch("produtos.bug_report_views.ponto_operacao_browser", return_value=""),
                patch("produtos.bug_report_views.notificar_report", return_value={}),
            ):
                response = api_bug_report_criar(request)

            payload = json.loads(response.content.decode("utf-8"))
            check("POST do relato responde recebido", response.status_code == 200 and payload.get("ok"))
            check("relato não foi gravado no banco local do Zap", BugReportAgro.objects.using("default").count() == 0)
            check("relato está no banco consultado pela Gestão", BugReportAgro.objects.using("loja").count() == 1)

            lista_request = RequestFactory().get("/gestao/bugs/")
            lista_request.user = request.user
            def render_lista(_request, _template, context):
                textos = [r.o_que_aconteceu for r in context["reports"]]
                return HttpResponse("\n".join(textos) + f"\nTotal: {context['total']}")

            with patch("produtos.bug_report_views.render", side_effect=render_lista):
                lista_response = bug_reports_lista_view(lista_request)
            html = lista_response.content.decode("utf-8")
            check(
                "relato enviado aparece na lista Gestão",
                lista_response.status_code == 200 and "Relato isolado da Joaninha" in html,
            )
            report = BugReportAgro.objects.using("loja").get()
            check("nome preservado sem vínculo entre bancos", report.usuario_nome == "Joaninha" and report.usuario_id is None)
        finally:
            connections.close_all()

        failed = [label for label, ok in checks if not ok]
        print(f"\nVERIFY_OK {len(checks) - len(failed)}/{len(checks)}")
        return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
