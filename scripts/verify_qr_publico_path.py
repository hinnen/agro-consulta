#!/usr/bin/env python3
"""Prova estática do path QR-PUBLICO (/qr/ = HTML aniversário intacto)."""
from __future__ import annotations

import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
fails = 0
EXPECTED_SHA = "61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087"


def check(nome: str, ok: bool, detalhe: str = "") -> None:
    global fails
    if ok:
        print(f"OK  {nome}" + (f" · {detalhe}" if detalhe else ""))
    else:
        fails += 1
        print(f"FAIL {nome}" + (f" · {detalhe}" if detalhe else ""))


def main() -> int:
    urls = (ROOT / "produtos" / "urls.py").read_text(encoding="utf-8")
    views = (ROOT / "produtos" / "views_qr_publico.py").read_text(encoding="utf-8")
    util = (ROOT / "produtos" / "qr_publico_util.py").read_text(encoding="utf-8")
    models = (ROOT / "produtos" / "models.py").read_text(encoding="utf-8")
    tpl = (ROOT / "produtos" / "templates" / "produtos" / "qr_publico.html").read_text(
        encoding="utf-8"
    )
    admin = (
        ROOT / "produtos" / "templates" / "produtos" / "qr_publico_admin.html"
    ).read_text(encoding="utf-8")
    mig = ROOT / "produtos" / "migrations" / "0162_qr_publico_conteudo_agro.py"
    seed = ROOT / "produtos" / "static" / "produtos" / "img" / "qr_publico_padrao.jpg"
    html = ROOT / "produtos" / "static" / "produtos" / "qr" / "aniversario-agro-mais.html"

    check("url_qr_permanente", 'path(\'qr/\'' in urls or 'path("qr/"' in urls)
    check("url_imagem", "qr/imagem/" in urls)
    check("url_admin", "qr/admin/" in urls)
    bloco_pagina = views.split("def qr_publico_pagina", 1)[0][-120:] if "def qr_publico_pagina" in views else ""
    check("view_sem_login", "def qr_publico_pagina" in views and "@login_required" not in bloco_pagina)
    check("view_admin_staff", "@login_required" in views and "user_passes_test" in views and "qr_publico_admin" in views)
    check("view_serve_html_kit", "ler_html_aniversario" in views and "text/html; charset=utf-8" in views)
    check("model_binary", "class QrPublicoConteudoAgro" in models and "BinaryField" in models)
    check("modo_redirect_futuro", "MODO_REDIRECT" in models and "definir_redirect" in util)
    check("seed_static", seed.is_file() and seed.stat().st_size > 10_000)
    check("html_kit_existe", html.is_file(), str(html))
    if html.is_file():
        raw = html.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        check("html_kit_sha256", sha == EXPECTED_SHA, sha)
        text = raw.decode("utf-8", errors="ignore")
        check("html_kit_12_12", "12/12" in text and "19/12" in text)
        check("html_kit_premio", "150,00" in text and "600,00" in text)
        check("html_kit_endereco", "Vila Elias" in text and "Joaquim Mauricio Grothe, 173" in text)
        check(
            "html_kit_links",
            "wa.me/5513997673389" in text
            and "maps/dir/" in text
            and "Gm%20Agro%20Mais" in text
            and "dir_action=navigate" in text
            and "Como chegar" in text,
        )
    check("util_html_helpers", "caminho_html_aniversario" in util and "HTML_ANIVERSARIO_SHA256" in util)
    check("migrate_0162", mig.is_file() and "QrPublicoConteudoAgro" in mig.read_text(encoding="utf-8"))
    check("tpl_zoom", "user-scalable=yes" in tpl and "touch-action: pinch-zoom" in tpl)
    check("tpl_full_width", "width: 100%" in tpl and "height: auto" in tpl)
    check("tpl_whatsapp_flyer", 'class="flyer"' in tpl and "whatsapp_url" in tpl)
    check("tpl_whatsapp_botao", "btn-zap" in tpl and "WhatsApp" in tpl)
    check("tpl_maps_botao", "btn-maps" in tpl and "Como chegar" in tpl and "maps_url" in tpl)
    check("util_wa_loja", "5513997673389" in util and "whatsapp_loja_url" in util)
    check(
        "util_maps_rota",
        "maps/dir/" in util
        and "destination=" in util
        and "Gm Agro Mais" in util
        and "dir_action=navigate" in util
        and "maps_como_chegar_url" in util
        and "13FdGDm6SGBfsto19" in util,
    )
    check("admin_upload", 'enctype="multipart/form-data"' in admin and 'name="imagem"' in admin)
    check("postgres_seed_util", "garantir_conteudo_padrao" in util and "BinaryField" not in util)
    # /centro e /vila permanecem (não mexer nesta entrega)
    check("url_centro", "name='link_curto_centro'" in urls or 'name="link_curto_centro"' in urls)
    check("url_vila", "name='link_curto_vila'" in urls or 'name="link_curto_vila"' in urls)

    print("---")
    if fails:
        print(f"VERIFY_FAIL {fails}")
        return 1
    print("VERIFY_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
