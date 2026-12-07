"""Página pública permanente /centro — SSR 200 + Open Graph + auto Maps."""
from __future__ import annotations

from django.shortcuts import render
from django.views.decorators.http import require_GET

from produtos.link_curto_centro_util import contexto_pagina


@require_GET
def link_curto_centro(request):
    """
    Link curto da unidade Centro.
    HTTP 200 (não 301/302) para WhatsApp/OG lerem meta tags.
    Auto-encaminha ao Maps; botão fallback para WebView.
    Não pede geolocation no SistVale.
    """
    resp = render(
        request,
        "produtos/link_curto_centro.html",
        contexto_pagina(),
    )
    resp["Cache-Control"] = "public, max-age=300"
    return resp
