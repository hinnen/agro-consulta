#!/usr/bin/env python3
"""Prova WA-PIN-COMPOSER — Quem à esquerda do Off; Off layout loja intacto.

  python scripts/verify_wa_pin_composer_path.py
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

CHECKS = 0
PIN = "9973"
BASE = os.environ.get("AGRO_VERIFY_BASE", "http://127.0.0.1:8000").rstrip("/")


def fail(msg: str) -> None:
    print(f"VERIFY_FAIL: {msg}")
    sys.exit(1)


def ok(msg: str) -> None:
    global CHECKS
    CHECKS += 1
    print(f"OK {msg}")


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def prova_fonte() -> None:
    print("=== estatico ===")
    composer = _read("produtos/templates/produtos/_wa_composer.html")
    head = _read("produtos/templates/produtos/_wa_chat_head.html")
    skin = _read("produtos/templates/produtos/_wa_skin.html")
    page = _read("produtos/templates/produtos/atendimento_whatsapp.html")
    cel = _read("produtos/templates/produtos/atendimento_whatsapp_celular.html")
    js = _read("produtos/static/produtos/js/atendimento_whatsapp.js")
    sspin = _read("produtos/templates/produtos/_screensaver_pin.html")
    views = _read("produtos/views_atendimento_whatsapp.py")
    desk = _read("produtos/static/produtos/css/wa_desktop_v2.css")
    quem = _read("produtos/templates/produtos/_wa_quem_pin.html")

    for i, linha in enumerate(composer.splitlines(), 1):
        if "{#" in linha and "#}" not in linha:
            fail(f"composer L{i}: comentario Jinja multi-linha vaza no Digite")
    if 'id="wa-input"' not in composer or "Digite uma mensagem" not in composer:
        fail("composer sem campo Digite")
    if 'id="wa-operador-pin"' in head:
        fail("Quem nao pode ficar no cabecalho Anteriores")
    if 'id="wa-operador-pin"' not in quem:
        fail("partial Quem ausente")
    top = page.split("<header", 1)[-1].split("</header>", 1)[0]
    if 'id="wa-status"' not in top:
        fail("#wa-status precisa estar no wa-top (layout loja)")
    if "_wa_quem_pin.html" not in top and 'id="wa-operador-pin"' not in top:
        fail("Quem precisa estar no wa-top (mesma faixa do Off)")
    if "wa2-colhead-end" in page:
        fail("nao misturar Quem+Off no colhead (muda o Off)")
    if "_wa_quem_pin.html" not in page:
        fail("desktop sem include Quem")
    if "wa_quem_in_composer" not in cel:
        fail("celular precisa Quem no Digite")
    ok("Quem no wa-top; Off no wa-top; Digite limpo")

    # Off CSS = layout loja
    if ".wa-top #wa-status" not in desk:
        fail("desktop v2: Off precisa seletor .wa-top #wa-status (loja)")
    st = desk.split(".wa-top #wa-status", 1)[1][:350]
    if "position: absolute" not in st:
        fail("desktop v2: Off precisa position absolute (loja)")
    if "clamp(11rem, 13vw, 13rem) + var(--wa2-col) - 20px" not in st:
        fail("desktop v2: Off left calc fora do layout loja")
    if "translateX(-100%)" not in st:
        fail("desktop v2: Off transform fora do layout loja")
    if "height: 24px" not in st:
        fail("desktop v2: Off height 24px (loja)")
    ok("Off CSS igual loja")

    # Quem à esquerda do Off
    if ".wa-top .wa-op-pin" not in desk:
        fail("desktop v2: Quem precisa .wa-top .wa-op-pin")
    pin = desk.split(".wa-top .wa-op-pin", 1)[1][:400]
    if "position: absolute" not in pin:
        fail("desktop v2: Quem absolute na faixa do Off")
    if "var(--wa2-col) - 168px" not in pin:
        fail("desktop v2: Quem precisa ancora -168px (esquerda do Off)")
    if "position: relative" not in skin or "#wa-form" not in skin:
        fail("skin: #wa-form relative (figurinhas)")
    ok("Quem a esquerda do Off; form relative")

    if "_screensaver_pin.html" not in page or "_screensaver_pin.html" not in cel:
        fail("screensaver PIN ausente")
    if "_wa_composer.html" not in page:
        fail("pagina web sem composer")
    ok("paginas web/celular")

    for trecho in (
        "pintarOperadorPin",
        "nomeCurtoOperador",
        "gmSspinSairEAbrirPin",
        "gm-sspin-operador",
        "gm_sspin_operador",
        "nomeOperadorPin() || 'Você'",
        "trocarOperadorPin",
        "gmSspinGarantirOperador",
        "retomarEnvio",
        "aguardandoPinEnvio",
    ):
        if trecho not in js:
            fail(f"JS sem {trecho!r}")
    ok("JS PIN")
    if "ev.shiftKey" not in js or "dispararTextoComposer" not in js:
        fail("JS sem Enter/Shift+Enter")
    if "if (ev.shiftKey) return" not in js:
        fail("JS: Shift+Enter deve pular linha")
    ok("JS Enter/Shift+Enter")

    if "gmSspinSairEAbrirPin" not in sspin:
        fail("screensaver sem gmSspinSairEAbrirPin")
    ok("screensaver troca PIN")
    if "_autor_wa" not in views:
        fail("views sem _autor_wa")
    ok("views _autor_wa")


def prova_django() -> None:
    print("=== Django Client / PIN 9973 ===")
    import django

    django.setup()
    from django.contrib.auth import get_user_model
    from django.contrib.sessions.middleware import SessionMiddleware
    from django.test import Client, RequestFactory, override_settings
    from produtos.models import PerfilUsuario
    from produtos.views_atendimento_whatsapp import _autor_wa

    User = get_user_model()
    with override_settings(ALLOWED_HOSTS=["testserver", "127.0.0.1", "localhost"]):
        user, _ = User.objects.get_or_create(username="verify_wa_pin")
        perfil, _ = PerfilUsuario.objects.get_or_create(user=user)
        c = Client(HTTP_HOST="127.0.0.1")
        c.force_login(perfil.user)
        # session PIN
        s = c.session
        s["gm_sspin_operador"] = {"pin": PIN, "nome": "Verify"}
        s.save()
        rf = RequestFactory()
        req = rf.get("/atendimento-whatsapp/")
        req.user = perfil.user
        SessionMiddleware(lambda r: None).process_request(req)
        req.session = c.session
        req.session.save()
        autor = _autor_wa(req)
        if not autor:
            fail("prova Django: _autor_wa vazio com PIN na sessao")
        ok("Django _autor_wa com PIN")


def prova_http() -> None:
    print("=== HTTP opcional ===")
    try:
        with urlopen(f"{BASE}/healthz", timeout=3) as r:
            if r.status != 200:
                print("SKIP HTTP")
                return
    except (URLError, OSError):
        print("SKIP HTTP")
        return
    ok("HTTP healthz")


def main() -> None:
    print("WA-PIN-COMPOSER path")
    prova_fonte()
    try:
        prova_django()
    except Exception as e:
        fail(f"prova Django: {e}")
    prova_http()
    print(f"VERIFY_OK {CHECKS}/{CHECKS}")


if __name__ == "__main__":
    main()
