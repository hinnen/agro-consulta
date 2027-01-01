"""Tela Lista do Delivery (Gestão de produtos)."""
from __future__ import annotations

import json

from django.contrib.auth.decorators import login_required
from django.db import transaction
from django.http import JsonResponse
from django.shortcuts import render
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_http_methods, require_POST

from produtos.lista_delivery_util import (
    gravar_delivery_patch,
    listar_lista_delivery,
    mapa_pais_card_global,
    obter_card_delivery,
)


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
    # A Lista esconde inativo na busca. O parâmetro antigo continua aceito e não reabre inativo.
    somente_ativos = True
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
    if not isinstance(body, dict):
        body = {}
    pid = str(body.get("produto_id") or body.get("id") or "").strip()[:64]
    if not pid:
        return JsonResponse({"ok": False, "erro": "Produto vazio."}, status=400)
    from produtos.produto_id_alias_util import chave_overlay_canonica

    pid = chave_overlay_canonica(pid) or pid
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
        "vender_sem_estoque",
        "categoria_id",
        "subcategoria_id",
        "subcategoria2_id",
        "subcategoria3_id",
        "subcategoria4_id",
        "imagem_base64",
        "imagem_mime",
        "foto_acao",
        "imagens_extras",
    )
    config = {k: body[k] for k in cfg_keys if k in body}
    inner = body.get("delivery") if isinstance(body.get("delivery"), dict) else None
    if inner:
        for k in cfg_keys:
            if k in inner and k not in config:
                config[k] = inner[k]
    from .delivery_ficha import listas
    opcoes = listas() if 'ficha' in body else None
    try:
        with transaction.atomic():
            pais = mapa_pais_card_global()
            if pid in pais:
                return JsonResponse(
                    {"ok": False, "erro": "Este produto é um tamanho de outro card. Abra o card principal."},
                    status=409,
                )
            if embalagens is not None:
                from produtos.catalogo_delivery_util import id_card_delivery

                ids = {
                    id_card_delivery(e.get("produto_id") or e.get("id") or "")
                    for e in embalagens if isinstance(e, dict)
                } - {"", pid}
                if len(ids) > 5:
                    raise ValueError("O card pode ter até 6 tamanhos, incluindo o principal.")
                if any(pais.get(e, pid) != pid or e in pais.values() for e in ids):
                    raise ValueError("Um tamanho já faz parte de outro card. Desvincule-o lá primeiro.")
            if obter_card_delivery(pid, pais) is None:
                return JsonResponse({"ok": False, "erro": "Não achei este cadastro."}, status=404)
            gravar_delivery_patch(
                pid,
                ativo=ativo,
                titulo=titulo,
                embalagens=embalagens,
                config=config or None,
                propagar_vinculados=bool(body.get("propagar_vinculados")),
                pesos_tamanhos=body.get("pesos_tamanhos")
                if isinstance(body.get("pesos_tamanhos"), list)
                else None,
                pais=pais,
            )
            if embalagens is not None:
                from .delivery_ficha import conciliar
                conciliar(pid, pais, mapa_pais_card_global(), body.get('escolha_ficha') or {})
            if 'formas' in body:
                from .delivery_ficha import salvar_formas
                salvar_formas(obter_card_delivery(pid), body['formas'])
            if 'ficha' in body:
                from .delivery_ficha import salvar
                salvar(pid,body['ficha'],opcoes)
            linha = obter_card_delivery(pid)
    except Exception as exc:
        return JsonResponse({"ok": False, "erro": str(exc)[:200]}, status=400)
    return JsonResponse({"ok": True, "item": linha})


@login_required(login_url="/entrar/")
@require_http_methods(["GET"])
def api_lista_delivery_grupo(request):
    pid = str(request.GET.get("produto_id") or request.GET.get("id") or "").strip()[:64]
    if not pid:
        return JsonResponse({"ok": False, "erro": "Produto vazio."}, status=400)
    from produtos.produto_id_alias_util import chave_overlay_canonica

    pid = chave_overlay_canonica(pid) or pid
    item = obter_card_delivery(pid)
    if item is None:
        return JsonResponse({"ok": False, "erro": "Não achei este cadastro."}, status=404)
    from .models import DeliveryFicha
    from .delivery_ficha import carregar_editor
    carregar_editor(item)
    return JsonResponse({"ok": True, "item": item, "tamanhos": item.get("tamanhos") or []})
