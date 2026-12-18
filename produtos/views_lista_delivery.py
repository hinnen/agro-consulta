"""Tela Lista do Delivery (Gestão de produtos)."""
from __future__ import annotations

import json

from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.shortcuts import render
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_http_methods, require_POST

from produtos.lista_delivery_util import gravar_delivery_patch, listar_lista_delivery


@ensure_csrf_cookie
@login_required(login_url="/entrar/")
def produtos_lista_delivery_view(request):
    return render(request, "produtos/produtos_lista_delivery.html")


@login_required(login_url="/entrar/")
@require_GET
def api_lista_delivery(request):
    q = str(request.GET.get("q") or "").strip()
    try:
        pagina = int(request.GET.get("pagina") or 1)
    except ValueError:
        pagina = 1
    try:
        por_pagina = int(request.GET.get("por_pagina") or 40)
    except ValueError:
        por_pagina = 40
    from produtos.cadastro_filtros_util import parse_filtros_cadastro

    filtros = parse_filtros_cadastro(request)
    somente_ativos = str(request.GET.get("somente_ativos") or "").strip().lower() in (
        "1",
        "true",
        "sim",
        "on",
    )
    try:
        data = listar_lista_delivery(
            q=q,
            pagina=pagina,
            por_pagina=por_pagina,
            filtros=filtros,
            somente_ativos=somente_ativos,
        )
    except Exception as exc:
        return JsonResponse({"ok": False, "erro": str(exc)[:200], "itens": []}, status=500)
    return JsonResponse(data)


@login_required(login_url="/entrar/")
@require_POST
def api_lista_delivery_patch(request):
    try:
        body = json.loads(request.body.decode("utf-8") or "{}")
    except (json.JSONDecodeError, UnicodeDecodeError):
        body = {}
    pid = str(body.get("produto_id") or body.get("id") or "").strip()[:64]
    if not pid:
        return JsonResponse({"ok": False, "erro": "Produto vazio."}, status=400)
    ativo_raw = body.get("ativo", None)
    titulo_raw = body.get("titulo", None)
    ativo = None
    if ativo_raw is not None:
        if isinstance(ativo_raw, bool):
            ativo = ativo_raw
        else:
            ativo = str(ativo_raw).strip().lower() in ("1", "true", "sim", "on")
    titulo = None if titulo_raw is None else str(titulo_raw)
    embalagens = body.get("embalagens", None)
    if embalagens is not None and not isinstance(embalagens, list):
        embalagens = None
    cfg_keys = (
        "ativo",
        "titulo",
        "descricao",
        "peso_texto",
        "ordem",
        "permitir_estoque_negativo",
        "categoria_id",
        "subcategoria_id",
        "subcategoria2_id",
        "subcategoria3_id",
        "subcategoria4_id",
        "imagem_base64",
        "imagem_mime",
        "foto_acao",
    )
    config = {k: body[k] for k in cfg_keys if k in body}
    inner = body.get("delivery") if isinstance(body.get("delivery"), dict) else None
    if inner:
        for k in cfg_keys:
            if k in inner and k not in config:
                config[k] = inner[k]
    try:
        linha = gravar_delivery_patch(
            pid,
            ativo=ativo,
            titulo=titulo,
            embalagens=embalagens,
            config=config or None,
            propagar_vinculados=bool(body.get("propagar_vinculados")),
            pesos_tamanhos=body.get("pesos_tamanhos")
            if isinstance(body.get("pesos_tamanhos"), list)
            else None,
        )
    except Exception as exc:
        return JsonResponse({"ok": False, "erro": str(exc)[:200]}, status=400)
    return JsonResponse({"ok": True, "item": linha})


@login_required(login_url="/entrar/")
@require_http_methods(["GET"])
def api_lista_delivery_grupo(request):
    pid = str(request.GET.get("produto_id") or request.GET.get("id") or "").strip()[:64]
    if not pid:
        return JsonResponse({"ok": False, "erro": "Produto vazio."}, status=400)
    data = listar_lista_delivery(q=pid, pagina=1, por_pagina=20)
    itens = data.get("itens") or []
    item = next((i for i in itens if str(i.get("id") or "") == pid), None)
    if item is None and itens:
        item = itens[0]
    if item is None:
        return JsonResponse({"ok": False, "erro": "Não achei este cadastro."}, status=404)
    return JsonResponse({"ok": True, "item": item, "tamanhos": item.get("tamanhos") or []})
