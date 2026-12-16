# -*- coding: utf-8 -*-
"""POST /api/atendimento-whatsapp/enviar/ no ensaio — sem PIN, com CSRF e login."""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")


def bootstrap_ensaio_env() -> None:
    from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

    from run_zap_teste import TEST_SCHEMA, _ler_database_url

    base = ROOT
    url = (os.environ.get("ZAP_TESTE_DATABASE_URL") or _ler_database_url(base / ".env.wa-servidor")).strip()
    if not url:
        raise SystemExit("Falta DATABASE_URL local (.env.wa-servidor)")
    parts = urlparse(url)
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k.lower() not in {"options", "search_path"}]
    query.append(("options", f"-csearch_path={TEST_SCHEMA}"))
    url = urlunparse(parts._replace(query=urlencode(query)))
    os.environ["DATABASE_URL"] = url
    os.environ["DJANGO_CONN_MAX_AGE"] = "0"
    os.environ["AGRO_WA_TESTE"] = "1"


bootstrap_ensaio_env()

import django


def _django_ready() -> bool:
    try:
        from django.apps import apps

        return apps.ready
    except Exception:
        return False


if not _django_ready():
    django.setup()

from django.contrib.auth import get_user_model
from django.test import Client

from produtos.models import WhatsAppConversaAgro

FAILS: list[str] = []


def ok(msg: str) -> None:
    print("OK", msg)


def fail(msg: str) -> None:
    FAILS.append(msg)
    print("FAIL", msg)


def main() -> int:
    user = get_user_model().objects.filter(is_active=True).order_by("pk").first()
    if not user:
        fail("nenhum usuario django ativo")
        return 1
    conv = WhatsAppConversaAgro.objects.order_by("-id").first()
    if not conv:
        fail("nenhuma conversa no schema atual")
        return 1

    c = Client(enforce_csrf_checks=True)
    c.force_login(user)
    home = c.get(
        "/atendimento-whatsapp/",
        HTTP_HOST="127.0.0.1:8011",
    )
    if home.status_code not in (200, 302):
        fail(f"GET atendimento status {home.status_code}")
        return 1
    tok = c.cookies.get("csrftoken")
    if not tok:
        fail("sem cookie csrftoken apos GET atendimento")
        return 1
    csrf = tok.value
    body = json.dumps({"conversa_id": int(conv.pk), "texto": "[verify ensaio enviar]"})
    r = c.post(
        "/api/atendimento-whatsapp/enviar/",
        data=body,
        content_type="application/json",
        HTTP_X_CSRFTOKEN=csrf,
        HTTP_HOST="127.0.0.1:8011",
        HTTP_ORIGIN="http://127.0.0.1:8011",
        HTTP_REFERER="http://127.0.0.1:8011/atendimento-whatsapp/",
    )
    try:
        j = r.json()
    except Exception as exc:
        fail(f"resposta nao-json status={r.status_code} exc={exc} body={r.content[:200]!r}")
        return 1
    if r.status_code == 302 or "entrar" in (r.get("Location") or ""):
        fail(f"redirect login status={r.status_code}")
        return 1
    if not j.get("ok"):
        fail(f"enviar falhou status={r.status_code} json={j}")
        return 1
    ok(f"enviar conversa={conv.pk} status={r.status_code} msg_id={(j.get('mensagem') or {}).get('id')}")
    body_pix = json.dumps({"acao": "pix", "conversa_id": int(conv.pk)})
    r_pix = c.post(
        "/api/atendimento-whatsapp/recurso-acao/",
        data=body_pix,
        content_type="application/json",
        HTTP_X_CSRFTOKEN=csrf,
        HTTP_HOST="127.0.0.1:8011",
        HTTP_ORIGIN="http://127.0.0.1:8011",
        HTTP_REFERER="http://127.0.0.1:8011/atendimento-whatsapp/",
    )
    try:
        j_pix = r_pix.json()
    except Exception as exc:
        fail(f"pix resposta nao-json status={r_pix.status_code} exc={exc} body={r_pix.content[:200]!r}")
        return 1
    if r_pix.status_code == 401 or j_pix.get("precisa_login"):
        fail(f"pix precisa_login status={r_pix.status_code} json={j_pix}")
        return 1
    if not j_pix.get("ok"):
        fail(f"pix falhou status={r_pix.status_code} json={j_pix}")
        return 1
    ok(f"recurso pix conversa={conv.pk} status={r_pix.status_code}")
    import time

    from produtos.models import WhatsAppMensagemAgro

    pix_row = None
    for _ in range(16):
        pix_row = (
            WhatsAppMensagemAgro.objects.filter(conversa_id=conv.pk, tipo_midia__iexact="pix_copy")
            .order_by("-id")
            .first()
        )
        if pix_row and not pix_row.pendente_envio and (pix_row.wa_id or "").strip():
            break
        time.sleep(1)
    if not pix_row:
        fail("pix sem linha no banco")
        return 1
    if pix_row.pendente_envio:
        fail(f"pix ainda pendente_envio id={pix_row.pk}")
        return 1
    if not (pix_row.wa_id or "").strip():
        fail(f"pix sem wa_id id={pix_row.pk}")
        return 1
    ack_alvo = 2
    for _ in range(15):
        pix_row.refresh_from_db()
        if int(pix_row.ack or 0) >= ack_alvo:
            break
        time.sleep(1)
    if int(pix_row.ack or 0) < ack_alvo:
        fail(
            f"pix ack={pix_row.ack} (esperado>={ack_alvo}) id={pix_row.pk} wa_id={pix_row.wa_id!r} "
            f"(ponte local deve usar texto, nao payment_info)"
        )
        return 1
    ok(f"pix entregue id={pix_row.pk} ack={pix_row.ack} wa_id={pix_row.wa_id[:12]}")
    rLista = c.get(
        "/api/atendimento-whatsapp/conversas/?loja=vila",
        HTTP_HOST="127.0.0.1:8011",
        HTTP_ACCEPT="application/json",
    )
    try:
        jl = rLista.json()
    except Exception as exc:
        fail(f"lista nao-json status={rLista.status_code} {exc}")
        return 1
    if rLista.status_code != 200 or not jl.get("ok"):
        fail(f"lista vila falhou status={rLista.status_code} {jl}")
        return 1
    ids = [int(x.get("id") or 0) for x in (jl.get("conversas") or [])]
    if int(conv.pk) not in ids:
        fail(f"lista vila sem conversa {conv.pk}: {ids}")
        return 1
    ok(f"lista vila contem conversa {conv.pk} ({len(ids)} itens)")
    anon = Client(enforce_csrf_checks=True)
    r401 = anon.get(
        "/api/atendimento-whatsapp/conversas/?loja=espera",
        HTTP_HOST="127.0.0.1:8011",
        HTTP_ACCEPT="application/json",
    )
    try:
        j401 = r401.json()
    except Exception:
        fail(f"anon conversas nao-json status={r401.status_code}")
        return 1
    if r401.status_code != 401 or not j401.get("precisa_login"):
        fail(f"anon conversas esperado 401 JSON precisa_login: status={r401.status_code} {j401}")
        return 1
    ok("conversas anon retorna 401 JSON (sem redirect /entrar/)")
    return 0 if not FAILS else 1


if __name__ == "__main__":
    raise SystemExit(main())