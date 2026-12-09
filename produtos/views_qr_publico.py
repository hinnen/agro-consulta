"""Página pública permanente /qr/ + painel admin para trocar a imagem."""
from __future__ import annotations

from django.contrib.auth.decorators import login_required, user_passes_test
from django.http import HttpResponse, HttpResponseNotModified, HttpResponseRedirect
from django.shortcuts import render
from django.urls import reverse
from django.views.decorators.http import require_GET, require_http_methods

from produtos.models import QrPublicoConteudoAgro
from produtos.qr_publico_util import (
    gravar_imagem,
    maps_como_chegar_url,
    obter_conteudo,
    ler_html_aniversario,
    resumo_admin,
    whatsapp_loja_url,
)


def _staff(u) -> bool:
    return bool(u and u.is_authenticated and u.is_staff)


@require_GET
def qr_publico_pagina(request):
    """URL impressa no banner — sem login, sem menu, sem chrome do sistema.

    Campanha aniversário: serve o HTML estático intacto do kit (SHA fixo).
    Redirect no Postgres ainda vale (emergência / campanha futura).
    """
    row = obter_conteudo()
    if row.modo == QrPublicoConteudoAgro.MODO_REDIRECT and (row.redirect_url or "").strip():
        return HttpResponseRedirect(row.redirect_url.strip())

    html = ler_html_aniversario()
    if html:
        resp = HttpResponse(html, content_type="text/html; charset=utf-8")
        resp["Cache-Control"] = "no-store"
        resp["X-Robots-Tag"] = "noindex"
        return resp

    # Fallback legado (só se o arquivo estático sumir do deploy).
    if row.modo == QrPublicoConteudoAgro.MODO_HTML and (row.html_corpo or "").strip():
        resp = HttpResponse(row.html_corpo, content_type="text/html; charset=utf-8")
        resp["Cache-Control"] = "no-store"
        resp["X-Robots-Tag"] = "noindex"
        return resp
    blob = bytes(row.imagem) if row.imagem else b""
    if not blob:
        return HttpResponse(
            "Conteúdo do QR ainda não disponível. Tente de novo em instantes.",
            status=503,
            content_type="text/plain; charset=utf-8",
        )
    versao = (row.imagem_hash or "")[:16]
    imagem_url = reverse("qr_publico_imagem")
    if versao:
        imagem_url = f"{imagem_url}?v={versao}"
    resp = render(
        request,
        "produtos/qr_publico.html",
        {
            "titulo": (row.titulo or "Aniversário da loja").strip(),
            "imagem_url": imagem_url,
            "versao": versao,
            "whatsapp_url": whatsapp_loja_url(),
            "maps_url": maps_como_chegar_url(),
        },
    )
    resp["Cache-Control"] = "no-store"
    resp["X-Robots-Tag"] = "noindex"
    return resp


@require_GET
def qr_publico_imagem(request):
    """Bytes da imagem — cache com ETag; URL ?v=hash evita cache velho após troca."""
    row = obter_conteudo()
    blob = bytes(row.imagem) if row.imagem else b""
    if not blob:
        return HttpResponse(status=404)
    etag = f'"{row.imagem_hash or "x"}"'
    if_none = (request.META.get("HTTP_IF_NONE_MATCH") or "").strip()
    if if_none and if_none == etag:
        resp = HttpResponseNotModified()
        resp["ETag"] = etag
        resp["Cache-Control"] = "public, max-age=300, must-revalidate"
        return resp
    resp = HttpResponse(blob, content_type=row.imagem_mime or "image/jpeg")
    resp["ETag"] = etag
    resp["Cache-Control"] = "public, max-age=300, must-revalidate"
    resp["Content-Length"] = str(len(blob))
    return resp


@login_required(login_url="/entrar/")
@user_passes_test(_staff, login_url="/entrar/")
@require_http_methods(["GET", "POST"])
def qr_publico_admin(request):
    """Troca a imagem do /qr/ sem novo deploy. Só staff."""
    aviso = ""
    erro = ""
    if request.method == "POST":
        arq = request.FILES.get("imagem")
        if arq is None:
            erro = "Escolha um arquivo de imagem."
        else:
            raw = arq.read()
            ok, msg = gravar_imagem(
                raw,
                getattr(arq, "content_type", "") or "",
                usuario=request.user,
            )
            if ok:
                aviso = "Imagem atualizada. O QR impresso continua o mesmo."
            else:
                erro = msg or "Não foi possível gravar."
    row = obter_conteudo()
    info = resumo_admin(row)
    versao = info.get("imagem_hash") or ""
    preview = reverse("qr_publico_imagem")
    if versao:
        preview = f"{preview}?v={versao}"
    return render(
        request,
        "produtos/qr_publico_admin.html",
        {
            "aviso": aviso,
            "erro": erro,
            "info": info,
            "preview_url": preview,
            "pagina_publica": reverse("qr_publico_pagina"),
        },
    )
