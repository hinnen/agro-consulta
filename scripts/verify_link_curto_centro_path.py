#!/usr/bin/env python3
"""Prova estática do path LINK-CURTO-CENTRO (/centro → Maps Centro)."""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
fails = 0


def check(nome: str, ok: bool, detalhe: str = "") -> None:
    global fails
    if ok:
        print(f"OK  {nome}" + (f" · {detalhe}" if detalhe else ""))
    else:
        fails += 1
        print(f"FAIL {nome}" + (f" · {detalhe}" if detalhe else ""))


def main() -> int:
    urls = (ROOT / "produtos" / "urls.py").read_text(encoding="utf-8")
    views = (ROOT / "produtos" / "views_link_curto_centro.py").read_text(
        encoding="utf-8"
    )
    util = (ROOT / "produtos" / "link_curto_centro_util.py").read_text(
        encoding="utf-8"
    )
    tpl = (
        ROOT / "produtos" / "templates" / "produtos" / "link_curto_centro.html"
    ).read_text(encoding="utf-8")
    logo = ROOT / "produtos" / "static" / "produtos" / "img" / "logo_agro_mais.png"
    # /qr/ maps (Vila) não pode ser alterado por este pacote.
    qr_util = (ROOT / "produtos" / "qr_publico_util.py").read_text(encoding="utf-8")

    check("url_centro_sem_barra", "path(\n        'centro'," in urls or "path('centro'" in urls or 'path("centro"' in urls or "path(\n        'centro'" in urls)
    check("url_centro_com_barra", "centro/" in urls and "link_curto_centro" in urls)
    check("view_publica", "def link_curto_centro" in views and "@login_required" not in views)
    check("view_render_200", "render(" in views and "HttpResponseRedirect" not in views)
    check(
        "maps_destino_coords",
        "destination=-24.6939103,-48.0030368" in util
        or ("-24.6939103" in util and "-48.0030368" in util and "destination=" in util),
    )
    check("maps_sem_origin", "origin=" not in util.split("MAPS_ROTA_URL", 1)[-1][:400])
    check("og_title", "GM Agro Mais | Centro" in util and "og:title" in tpl)
    check(
        "og_description",
        "Av. Adhemar de Barros, 230" in util and "og:description" in tpl,
    )
    check("og_url", "https://sistvale.com.br/centro" in util and "og:url" in tpl)
    check("og_type_website", 'og:type" content="website"' in tpl)
    check("og_image_logo", logo.is_file() and "logo_agro_mais.png" in util and "og:image" in tpl)
    check("meta_refresh", 'http-equiv="refresh"' in tpl and "maps_url" in tpl)
    check("js_location", "location.replace" in tpl)
    check("botao_fallback", "Abrir rota" in tpl)
    check("sem_geolocation_api", "geolocation" not in tpl.lower() and "getCurrentPosition" not in tpl)
    check(
        "qr_maps_intacta",
        "Vila Elias" in qr_util and "maps_como_chegar_url" in qr_util,
    )

    print("---")
    if fails:
        print(f"VERIFY_FAIL {fails}")
        return 1
    print("VERIFY_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
