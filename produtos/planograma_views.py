"""Página do planograma: só lê o cadastro e devolve nome, categoria e códigos."""

from __future__ import annotations

import json
import re
from pathlib import Path

from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.http import HttpResponse, JsonResponse
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_POST

from produtos.agro_codigo_barras_loja_util import normalizar_scan_ean_loja_bip
from produtos.catalogo_agro import buscar
from produtos.planograma_medidas import gravar_medidas_planograma, ler_planograma

_GM = re.compile(r"^GM\d{1,20}(?:-[A-Z0-9]{1,12})?$")
_DIGITOS = re.compile(r"^[\d -]{4,24}$")
_HTML = (
    Path(settings.BASE_DIR) / "produtos" / "static" / "produtos" / "planograma" / "index.html"
)


def _preco_lista(value) -> str:
    if isinstance(value, bool) or value in (None, ""):
        return ""
    try:
        numero = float(value)
    except (TypeError, ValueError):
        return ""
    return "R$ " + f"{numero:.2f}".replace(".", ",")


def _texto(value, max_len: int = 160) -> str:
    if isinstance(value, (str, int, float)) and not isinstance(value, bool):
        return str(value).strip()[:max_len]
    return ""


def normalizar_codigo_planograma(raw) -> str:
    bruto = _texto(raw, 100).upper()
    if _GM.match(bruto):
        return bruto
    if not _DIGITOS.match(bruto):
        return ""
    codigo = normalizar_scan_ean_loja_bip(bruto)
    if not re.fullmatch(r"\d{4,18}", codigo or ""):
        return ""
    return codigo


def termo_busca_planograma(raw) -> tuple[str, bool]:
    """Devolve o texto do mesmo motor do cadastro. O segundo valor diz se é nome."""
    bruto = _texto(raw, 80)
    if len(bruto) < 2:
        return "", False
    codigo = normalizar_codigo_planograma(bruto)
    if codigo:
        return codigo, False
    return bruto, True


def projetar_candidatos(rows, codigo: str, *, por_nome: bool = False) -> list[dict]:
    if not isinstance(rows, list):
        raise ValueError("formato")
    vistos: dict[str, dict] = {}
    ordem: list[str] = []
    for row in rows[:25]:
        if not isinstance(row, dict) or row.get("inativo"):
            continue
        pid = _texto(row.get("id"), 80)
        nome = _texto(row.get("nome"))
        if not pid or not nome:
            continue
        codigo_interno = _texto(row.get("codigo"), 40)
        codigo_nfe = _texto(row.get("codigo_nfe"), 40)
        codigo_barras = _texto(row.get("codigo_barras"), 40)
        principal = any(
            valor.upper() == codigo for valor in (codigo_interno, codigo_nfe, codigo_barras)
        )
        indice = isinstance(row.get("index_codigos"), list) and any(
            _texto(item, 40).upper() == codigo for item in row["index_codigos"]
        )
        if por_nome:
            principal = False
            indice = True
        if not principal and not indice:
            continue
        atual = vistos.get(pid)
        if atual and atual["correspondencia"] == "principal":
            continue
        if pid not in vistos:
            ordem.append(pid)
        extras = row.get("cadastro_extras") if isinstance(row.get("cadastro_extras"), dict) else {}
        vistos[pid] = {
            "id": pid,
            "nome": nome,
            "categoria": _texto(row.get("categoria_listagem") or row.get("categoria"), 80),
            "subcategoria": _texto(row.get("subcategoria"), 80),
            "marca": _texto(row.get("marca"), 80),
            "unidade": _texto(row.get("unidade"), 20),
            "peso": _texto(row.get("peso_etiqueta"), 40),
            "prateleira": _texto(row.get("prateleira") or extras.get("prateleira"), 80),
            "codigo": codigo_interno or codigo_nfe,
            "preco": _preco_lista(row.get("preco_venda")),
            "codigoBarras": codigo_barras,
            "correspondencia": "nome" if por_nome else ("principal" if principal else "indice"),
            "medidas": ler_planograma(extras),
        }
    return [vistos[pid] for pid in ordem]


def completar_medidas_do_cadastro(produtos: list[dict]) -> list[dict]:
    """A busca do catálogo não devolve o extra. As medidas ficam no overlay."""
    if not produtos:
        return produtos
    from produtos.models import ProdutoGestaoOverlayAgro

    ids = [str(item.get("id") or "")[:64] for item in produtos if item.get("id")]
    extras_por_id = {
        ov.produto_externo_id: ov.cadastro_extras
        for ov in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=ids).only(
            "produto_externo_id", "cadastro_extras"
        )
        if isinstance(ov.cadastro_extras, dict)
    }
    for item in produtos:
        extras = extras_por_id.get(str(item.get("id") or "")[:64]) or {}
        if item.get("medidas") is None:
            item["medidas"] = ler_planograma(extras)
        if not item.get("prateleira"):
            item["prateleira"] = _texto(extras.get("prateleira"), 80)
    return produtos


@login_required(login_url="/entrar/")
@ensure_csrf_cookie
@require_GET
def planograma_pagina(request):
    response = HttpResponse(_HTML.read_bytes(), content_type="text/html; charset=utf-8")
    response["Cache-Control"] = "no-store"
    return response


@login_required(login_url="/entrar/")
@require_GET
def api_planograma_produtos(request):
    termo, por_nome = termo_busca_planograma(request.GET.get("codigo"))
    if not termo:
        return JsonResponse({"erro": "Digite o nome ou o código do produto."}, status=400)
    try:
        rows = buscar(termo, limit=25, inativos=False)
        produtos = projetar_candidatos(rows, termo, por_nome=por_nome)
        try:
            produtos = completar_medidas_do_cadastro(produtos)
        except Exception:
            pass
    except Exception:
        return JsonResponse({"erro": "Não foi possível consultar o cadastro."}, status=502)
    return JsonResponse({"produtos": produtos})


@login_required(login_url="/entrar/")
@require_POST
def api_planograma_medidas(request):
    try:
        payload = json.loads(request.body.decode("utf-8") or "{}")
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JsonResponse({"erro": "Envio inválido."}, status=400)
    if not isinstance(payload, dict):
        return JsonResponse({"erro": "Envio inválido."}, status=400)
    erro = gravar_medidas_planograma(payload.get("id"), payload.get("medidas"))
    if erro:
        return JsonResponse({"erro": erro}, status=400)
    return JsonResponse({"ok": True})
