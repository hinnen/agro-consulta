"""Página do planograma: só lê o cadastro e devolve nome, categoria e códigos."""

from __future__ import annotations

import json
import re
from pathlib import Path

from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.db import transaction
from django.http import HttpResponse, JsonResponse
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_POST, require_http_methods

from produtos.agro_codigo_barras_loja_util import normalizar_scan_ean_loja_bip
from produtos.catalogo_agro import buscar
from produtos.models import PlanogramaExpositor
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


def _json_objeto(request):
    try:
        payload = json.loads(request.body)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _item_expositor(raw):
    if not isinstance(raw, dict):
        return None
    agro_id = raw.get("agroId")
    nome = _texto(raw.get("name"))
    codigo = _texto(raw.get("barcode"), 40)
    medidas = ler_planograma({"planograma": {
        "largura_cm": raw.get("width"),
        "altura_cm": raw.get("height"),
        "profundidade_cm": raw.get("depth"),
        "exposicao": raw.get("display"),
        "unidades": raw.get("quantity"),
    }})
    if not isinstance(agro_id, str) or not agro_id.strip() or len(agro_id.strip()) > 64:
        return None
    if not nome or not medidas or (codigo and not normalizar_codigo_planograma(codigo)):
        return None
    agro_id = agro_id.strip()
    return {
        "id": agro_id, "agroId": agro_id, "barcode": codigo, "name": nome,
        "category": _texto(raw.get("category"), 80) or "Sem categoria",
        "width": medidas["largura_cm"], "height": medidas["altura_cm"],
        "depth": medidas["profundidade_cm"], "display": medidas["exposicao"],
        "quantity": medidas["unidades"], "source": _texto(raw.get("source"), 160),
    }, medidas


def _resposta_expositor(expositor):
    return JsonResponse({
        "id": expositor.pk, "nome": expositor.nome, "produtos": expositor.produtos,
    }, headers={"Cache-Control": "no-store"})


@login_required(login_url="/entrar/")
@require_http_methods(["GET", "POST"])
def api_planograma_expositores(request):
    if request.method == "GET":
        expositores = PlanogramaExpositor.objects.filter(usuario=request.user)
        return JsonResponse({
            "expositores": list(expositores.order_by("nome").values("id", "nome")),
        }, headers={"Cache-Control": "no-store"})
    payload = _json_objeto(request)
    nome = payload.get("nome") if payload else None
    if not isinstance(nome, str) or not 1 <= len(nome.strip()) <= 80:
        return JsonResponse({"erro": "Informe o nome do expositor."}, status=400)
    expositor, _ = PlanogramaExpositor.objects.get_or_create(usuario=request.user, nome=nome.strip())
    return _resposta_expositor(expositor)


@login_required(login_url="/entrar/")
@require_http_methods(["GET", "POST"])
@transaction.atomic
def api_planograma_expositor(request, pk):
    expositores = PlanogramaExpositor.objects.filter(usuario=request.user)
    if request.method == "POST":
        expositores = expositores.select_for_update()
    expositor = expositores.filter(pk=pk).first()
    if expositor is None:
        return JsonResponse({"erro": "Expositor não encontrado."}, status=404)
    if request.method == "GET":
        return _resposta_expositor(expositor)

    payload = _json_objeto(request)
    itens = {item["agroId"]: item for item in expositor.produtos}
    if payload and isinstance(payload.get("produtos"), list):
        registros = payload["produtos"]
        if len(registros) > 1000:
            return JsonResponse({"erro": "Importe até 1.000 produtos por vez."}, status=400)
        for raw in registros:
            registro = _item_expositor(raw)
            if registro is None:
                return JsonResponse({"erro": "O arquivo contém uma ficha sem vínculo ou com dados inválidos."}, status=400)
            item, _ = registro
            itens.setdefault(item["agroId"], item)
    else:
        registro = _item_expositor(payload.get("produto") if payload else None)
        if registro is None:
            return JsonResponse({"erro": "Confira o produto, as medidas, a exposição e as unidades."}, status=400)
        item, medidas = registro
        erro = gravar_medidas_planograma(item["agroId"], medidas)
        if erro:
            transaction.set_rollback(True)
            return JsonResponse({"erro": erro}, status=400)
        itens[item["agroId"]] = item

    expositor.produtos = list(itens.values())
    expositor.save(update_fields=["produtos"])
    return _resposta_expositor(expositor)
