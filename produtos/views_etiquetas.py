"""Etiquetas de preço e lote de etiquetas — extraído de ``produtos/views.py``.

Movimentação mecânica (só branch ``teste``): mesmo comportamento, mesmas URLs
(``produtos/urls.py`` continua apontando para ``views.*`` via reexportação em
``produtos/views.py``). Presets e fila/progresso do lote continuam no Postgres
(modelos ``EtiquetaPresetAgro`` / ``EtiquetaLoteAgro``), sem mudança de tabela
nem de formato.
"""

from __future__ import annotations

import json
import logging
from datetime import timedelta

from django.contrib.auth.decorators import login_required
from django.db import transaction
from django.http import JsonResponse
from django.shortcuts import get_object_or_404, render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.csrf import ensure_csrf_cookie
from django.views.decorators.http import require_GET, require_http_methods, require_POST

from .models import (
    EtiquetaImpressaoHistoricoAgro,
    EtiquetaLoteAgro,
    EtiquetaPresetAgro,
)

logger = logging.getLogger(__name__)


@ensure_csrf_cookie
@login_required(login_url="/entrar/")
def produtos_etiquetas_view(request):
    """Impressão de etiquetas de preço (4×4 cm, térmica) a partir do cadastro de produtos."""
    return render(
        request,
        "produtos/produtos_etiquetas.html",
        {
            "api_facetas_url": reverse("api_produtos_gestao_facetas"),
            "api_presets_url": reverse("api_compras_folha_saldo_presets"),
            "api_etq_presets_url": reverse("api_etiquetas_presets"),
            "api_etq_resolver_url": reverse("api_etiquetas_resolver_codigos"),
            "api_etq_mais_vendidos_url": reverse("api_etiquetas_mais_vendidos"),
            "api_etq_bridge_download_url": reverse("api_etiquetas_print_bridge_download"),
            "api_etq_solicitacoes_url": reverse("api_etiquetas_solicitacoes_lista"),
        },
    )


@login_required(login_url="/entrar/")
@require_GET
def api_etiquetas_print_bridge_download(request):
    """ZIP da ponte Windows (Agro Etiqueta Print) para baixar na loja."""
    from django.http import HttpResponse

    from produtos.etiquetas_print_bridge_util import build_print_bridge_zip

    try:
        data = build_print_bridge_zip()
    except FileNotFoundError as exc:
        return JsonResponse({"ok": False, "erro": str(exc)}, status=404)
    except Exception as exc:
        logger.exception("api_etiquetas_print_bridge_download")
        return JsonResponse({"ok": False, "erro": str(exc)[:200]}, status=500)
    resp = HttpResponse(data, content_type="application/zip")
    resp["Content-Disposition"] = 'attachment; filename="Agro-Etiqueta-Print-Windows.zip"'
    resp["Content-Length"] = str(len(data))
    return resp


@login_required(login_url="/entrar/")
@require_http_methods(["POST"])
def api_etiquetas_resolver_codigos(request):
    """Resolve lista colada (GM / barras) → produtos para a fila de etiquetas."""
    from produtos.etiquetas_fila_util import resolver_produtos_por_codigos

    try:
        body = json.loads(request.body.decode("utf-8") or "{}")
    except Exception:
        body = {}
    texto = body.get("texto")
    if texto is None and isinstance(body.get("codigos"), list):
        texto = body.get("codigos")
    if texto is None:
        texto = str(request.POST.get("texto") or "")
    inativos = body.get("inativos") in (True, 1, "1", "true", "yes")
    if request.POST.get("inativos") in ("1", "true", "yes"):
        inativos = True
    try:
        data = resolver_produtos_por_codigos(texto, inativos=inativos)
    except Exception as exc:
        logger.exception("api_etiquetas_resolver_codigos")
        return JsonResponse({"ok": False, "erro": str(exc)[:200]}, status=500)
    return JsonResponse({"ok": True, **data})


@login_required(login_url="/entrar/")
@require_GET
def api_etiquetas_mais_vendidos(request):
    """Ranking do período (mesmo motor do relatório) → produtos p/ etiquetas."""
    from produtos import relatorios_vendas_util as ru
    from produtos.etiquetas_fila_util import produtos_mais_vendidos_para_etiquetas

    f = ru.parse_periodo_request(request, padrao="30d")
    try:
        limite = int(request.GET.get("limite") or 100)
    except (TypeError, ValueError):
        limite = 100
    ordenar = (request.GET.get("ordenar") or "valor").strip().lower()
    sentido = (request.GET.get("sentido") or "mais").strip().lower()
    inativos = request.GET.get("inativos") in ("1", "true", "yes")
    filtros = ru.filtros_catalogo_request(request)
    try:
        data = produtos_mais_vendidos_para_etiquetas(
            f["desde"],
            f["ate_dt"],
            limite=limite,
            ordenar=ordenar,
            sentido=sentido,
            inativos=inativos,
            **filtros,
        )
    except Exception as exc:
        logger.exception("api_etiquetas_mais_vendidos")
        return JsonResponse({"ok": False, "erro": str(exc)[:200]}, status=500)
    return JsonResponse(
        {
            "ok": True,
            "periodo": f.get("periodo"),
            "de": f.get("de"),
            "ate": f.get("ate"),
            "label": f.get("label"),
            "ordenar": ordenar,
            "sentido": sentido,
            "limite": max(1, min(200, limite)),
            **data,
        }
    )


def _serializar_etiqueta_preset(obj: EtiquetaPresetAgro) -> dict:
    payload = obj.payload if isinstance(obj.payload, dict) else {}
    out = dict(payload)
    out["id"] = obj.client_key
    out["nome"] = obj.nome or out.get("nome") or obj.client_key
    out["_pg_id"] = obj.pk
    out["_atualizado_em"] = obj.atualizado_em.isoformat() if obj.atualizado_em else ""
    return out


@login_required(login_url="/entrar/")
@require_http_methods(["GET", "POST"])
def api_etiquetas_presets(request):
    """Lista / cria presets de etiqueta (compartilhados na loja — Postgres)."""
    if request.method == "GET":
        rows = list(EtiquetaPresetAgro.objects.all()[:120])
        return JsonResponse(
            {
                "ok": True,
                "presets": [_serializar_etiqueta_preset(r) for r in rows],
            }
        )
    try:
        body = json.loads(request.body.decode("utf-8") or "{}")
    except Exception:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)
    payload = body.get("payload") if isinstance(body.get("payload"), dict) else body
    if not isinstance(payload, dict):
        return JsonResponse({"ok": False, "erro": "payload inválido"}, status=400)
    client_key = str(body.get("client_key") or payload.get("id") or "").strip()[:64]
    if not client_key:
        return JsonResponse({"ok": False, "erro": "Informe client_key / id do preset."}, status=400)
    nome = str(body.get("nome") or payload.get("nome") or client_key).strip()[:120]
    if not nome:
        nome = client_key
    # payload limpo: sem metadados internos
    clean = dict(payload)
    clean["id"] = client_key
    clean["nome"] = nome
    clean.pop("_pg_id", None)
    clean.pop("_atualizado_em", None)
    with transaction.atomic():
        obj = EtiquetaPresetAgro.objects.filter(client_key=client_key).first()
        created = False
        if obj:
            obj.nome = nome
            obj.payload = clean
            obj.save()
        else:
            created = True
            obj = EtiquetaPresetAgro.objects.create(
                client_key=client_key,
                nome=nome,
                payload=clean,
                criado_por=request.user if request.user.is_authenticated else None,
            )
    return JsonResponse(
        {"ok": True, "created": created, "preset": _serializar_etiqueta_preset(obj)}
    )


@login_required(login_url="/entrar/")
@require_http_methods(["POST", "DELETE", "PUT", "PATCH"])
def api_etiquetas_preset_detail(request, client_key: str):
    """Atualiza ou exclui preset por client_key."""
    key = str(client_key or "").strip()[:64]
    if not key:
        return JsonResponse({"ok": False, "erro": "chave inválida"}, status=400)
    try:
        obj = EtiquetaPresetAgro.objects.get(client_key=key)
    except EtiquetaPresetAgro.DoesNotExist:
        return JsonResponse({"ok": False, "erro": "Preset não encontrado"}, status=404)

    if request.method == "DELETE":
        obj.delete()
        return JsonResponse({"ok": True})

    try:
        body = json.loads(request.body.decode("utf-8") or "{}")
    except Exception:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)
    payload = body.get("payload") if isinstance(body.get("payload"), dict) else body
    if not isinstance(payload, dict):
        return JsonResponse({"ok": False, "erro": "payload inválido"}, status=400)
    nome = str(body.get("nome") or payload.get("nome") or obj.nome).strip()[:120] or obj.nome
    clean = dict(payload)
    clean["id"] = key
    clean["nome"] = nome
    clean.pop("_pg_id", None)
    clean.pop("_atualizado_em", None)
    obj.nome = nome
    obj.payload = clean
    obj.save()
    return JsonResponse({"ok": True, "preset": _serializar_etiqueta_preset(obj)})


def _etiquetas_historico_dias_param(request, default: int = 30) -> int:
    try:
        d = int(request.GET.get("dias") or default)
    except (TypeError, ValueError):
        d = default
    return max(1, min(d, 90))


def _etiquetas_normalizar_itens_json(raw) -> list[dict]:
    if not isinstance(raw, list):
        return []
    out: list[dict] = []
    for it in raw:
        if not isinstance(it, dict):
            continue
        try:
            qtd = int(it.get("qtd") or 1)
        except (TypeError, ValueError):
            qtd = 1
        try:
            preco = float(it.get("preco_venda") or 0)
        except (TypeError, ValueError):
            preco = 0.0
        out.append(
            {
                "id": str(it.get("id") or "")[:64],
                "nome": str(it.get("nome") or "")[:300],
                "codigo_gm": str(it.get("codigo_gm") or "")[:80],
                "codigo_barras": str(it.get("codigo_barras") or "")[:80],
                "preco_venda": preco,
                "peso_etiqueta": str(it.get("peso_etiqueta") or "")[:40],
                "qtd": max(1, min(qtd, 999)),
            }
        )
        if len(out) >= 200:
            break
    return out


def _etiquetas_resumo_nomes(itens: list[dict]) -> str:
    nomes = [str(x.get("nome") or "").strip() for x in itens if str(x.get("nome") or "").strip()]
    if not nomes:
        return "—"
    if len(nomes) == 1:
        return nomes[0][:400]
    extra = len(nomes) - 1
    base = nomes[0][:280]
    return f"{base} (+{extra} produto{'s' if extra != 1 else ''})"[:400]


def _etiquetas_historico_row(h: EtiquetaImpressaoHistoricoAgro, *, incluir_itens: bool = False) -> dict:
    row = {
        "id": h.pk,
        "criado_em": h.criado_em.isoformat() if h.criado_em else "",
        "criado_em_br": timezone.localtime(h.criado_em).strftime("%d/%m/%Y %H:%M")
        if h.criado_em
        else "",
        "usuario": h.usuario or "",
        "origem": h.origem or "",
        "preset_id": h.preset_id or "",
        "preset_nome": h.preset_nome or "",
        "texto_rodape": h.texto_rodape or "",
        "total_etiquetas": int(h.total_etiquetas or 0),
        "qtd_linhas": int(h.qtd_linhas or 0),
        "resumo_nomes": h.resumo_nomes or "",
    }
    if incluir_itens:
        row["itens"] = h.itens_json if isinstance(h.itens_json, list) else []
    return row


@login_required(login_url="/entrar/")
@require_GET
def api_etiquetas_historico_lista(request):
    """Lista jobs de impressão de etiquetas (padrão: últimos 30 dias)."""
    dias = _etiquetas_historico_dias_param(request, 30)
    try:
        lim = int(request.GET.get("limit") or 300)
    except (TypeError, ValueError):
        lim = 300
    lim = max(1, min(lim, 500))
    desde = timezone.now() - timedelta(days=dias)
    qs = (
        EtiquetaImpressaoHistoricoAgro.objects.filter(criado_em__gte=desde)
        .order_by("-criado_em")[:lim]
    )
    rows = [_etiquetas_historico_row(h) for h in qs]
    total = EtiquetaImpressaoHistoricoAgro.objects.filter(criado_em__gte=desde).count()
    return JsonResponse(
        {
            "ok": True,
            "dias": dias,
            "total": total,
            "mostrando": len(rows),
            "historico": rows,
        }
    )


@login_required(login_url="/entrar/")
@require_GET
def api_etiquetas_historico_detalhe(request, pk: int):
    """Detalhe de um job (itens completos para reimpressão)."""
    h = get_object_or_404(EtiquetaImpressaoHistoricoAgro, pk=pk)
    return JsonResponse({"ok": True, "job": _etiquetas_historico_row(h, incluir_itens=True)})


@login_required(login_url="/entrar/")
@require_POST
def api_etiquetas_historico_salvar(request):
    """Grava job após impressão bem-sucedida."""
    try:
        body = json.loads(request.body.decode("utf-8") or "{}")
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JsonResponse({"ok": False, "erro": "JSON inválido."}, status=400)
    itens = _etiquetas_normalizar_itens_json(body.get("itens"))
    if not itens:
        return JsonResponse({"ok": False, "erro": "Nenhum item."}, status=400)
    total_etq = sum(int(x.get("qtd") or 1) for x in itens)
    preset_id = str(body.get("preset_id") or "")[:64]
    preset_nome = str(body.get("preset_nome") or "")[:120]
    texto_rodape = str(body.get("texto_rodape") or "")[:120]
    origem = str(body.get("origem") or "fila")[:32]
    u = request.user
    usuario = (u.get_username() if u and u.is_authenticated else "")[:150]
    h = EtiquetaImpressaoHistoricoAgro.objects.create(
        usuario=usuario,
        origem=origem,
        preset_id=preset_id,
        preset_nome=preset_nome,
        texto_rodape=texto_rodape,
        total_etiquetas=total_etq,
        qtd_linhas=len(itens),
        resumo_nomes=_etiquetas_resumo_nomes(itens),
        itens_json=itens,
    )
    return JsonResponse({"ok": True, "id": h.pk, "job": _etiquetas_historico_row(h)})


# --- Lote etiquetas (fila ou loja · progresso Postgres) ----------------------

ETQ_LOTE_FOLHA_DEFAULT = 18  # A4 gôndola 2×9 (default)
ETQ_LOTE_PRESET_ID = "gondola"


def _etiquetas_lote_usuario(request) -> str:
    u = request.user
    if not u or not u.is_authenticated:
        return ""
    return (u.get_username() or getattr(u, "email", "") or str(u.pk))[:150]


def _etiquetas_lote_preco(raw) -> float:
    if raw is None or raw == "":
        return 0.0
    if isinstance(raw, (int, float)):
        try:
            return float(raw)
        except (TypeError, ValueError):
            return 0.0
    s = str(raw).strip().replace("R$", "").replace(" ", "")
    if not s:
        return 0.0
    if "," in s and "." in s:
        s = s.replace(".", "").replace(",", ".")
    elif "," in s:
        s = s.replace(",", ".")
    try:
        return float(s)
    except (TypeError, ValueError):
        return 0.0


def _etiquetas_lote_qtd(raw, default: int = 1) -> int:
    try:
        q = int(raw)
    except (TypeError, ValueError):
        q = default
    return max(1, min(q, 999))


def _etiquetas_lote_item_de_prod(p: dict, *, qtd: int | None = None) -> dict:
    qq = _etiquetas_lote_qtd(qtd if qtd is not None else p.get("qtd"), 1)
    return {
        "id": str(p.get("id") or "")[:64],
        "nome": str(p.get("nome") or "")[:300],
        "codigo_gm": str(
            p.get("codigo_gm") or p.get("codigo_nfe") or p.get("codigo_interno") or p.get("codigo") or ""
        )[:80],
        "codigo_barras": str(p.get("codigo_barras") or p.get("ean") or p.get("gtin") or "")[:80],
        "preco_venda": _etiquetas_lote_preco(p.get("preco_venda")),
        "peso_etiqueta": str(p.get("peso_etiqueta") or "")[:40],
        "qtd": qq,
    }


def _etiquetas_lote_normalizar_itens_entrada(raw) -> list[dict]:
    if not isinstance(raw, list):
        return []
    out: list[dict] = []
    for p in raw:
        if not isinstance(p, dict):
            continue
        it = _etiquetas_lote_item_de_prod(p)
        if not it["nome"] and not it["id"]:
            continue
        out.append(it)
    return out


def _etiquetas_lote_flat(itens: list) -> list[dict]:
    """Expande QTD → 1 etiqueta por slot (cursor)."""
    flat: list[dict] = []
    for it in itens or []:
        if not isinstance(it, dict):
            continue
        q = _etiquetas_lote_qtd(it.get("qtd"), 1)
        base = dict(it)
        base["qtd"] = 1
        for _ in range(q):
            flat.append(dict(base))
    return flat


def _etiquetas_lote_parse_config(raw: dict | None) -> dict:
    src = raw if isinstance(raw, dict) else {}
    nested = src.get("config") if isinstance(src.get("config"), dict) else {}
    merged = {**src, **nested}

    def _int(key, default, lo, hi):
        try:
            v = int(merged.get(key, default))
        except (TypeError, ValueError):
            v = default
        return max(lo, min(hi, v))

    modo = str(merged.get("modo") or "pausa").strip().lower()
    if modo not in ("pausa", "auto"):
        modo = "pausa"
    return {
        "etiquetas_por_folha": _int("etiquetas_por_folha", ETQ_LOTE_FOLHA_DEFAULT, 1, 54),
        "folhas_por_vez": _int("folhas_por_vez", 1, 1, 20),
        "intervalo_seg": _int("intervalo_seg", 3, 0, 120),
        "modo": modo,
    }


def _etiquetas_lote_config(lote: EtiquetaLoteAgro) -> dict:
    filtros = lote.filtros_json if isinstance(lote.filtros_json, dict) else {}
    return _etiquetas_lote_parse_config(filtros)


def _etiquetas_lote_set_config(lote: EtiquetaLoteAgro, cfg: dict) -> None:
    filtros = dict(lote.filtros_json) if isinstance(lote.filtros_json, dict) else {}
    parsed = _etiquetas_lote_parse_config({**(filtros.get("config") or {}), **(cfg or {})})
    filtros["config"] = parsed
    lote.filtros_json = filtros


def _etiquetas_lote_coletar_itens(
    *,
    loja: str,
    estoque_sinal: str,
    somente_ativos: bool,
    usuario,
) -> list[dict]:
    """Varre /api/produtos/cadastro/ em páginas (sem teto 80 na lista final)."""
    from django.test import RequestFactory

    from .views import api_produtos_cadastro

    rf = RequestFactory()
    out: list[dict] = []
    seen: set[str] = set()
    pagina = 1
    por_pagina = 80
    max_paginas = 100
    while pagina <= max_paginas:
        params = {
            "incluir_saldo": "1",
            "estoque_loja": loja,
            "pagina": str(pagina),
            "por_pagina": str(por_pagina),
            "sort": "nome",
            "dir": "asc",
        }
        if estoque_sinal:
            params["estoque_sinal"] = estoque_sinal
        if not somente_ativos:
            params["inativos"] = "1"
        req = rf.get("/api/produtos/cadastro/", params)
        req.user = usuario
        resp = api_produtos_cadastro(req)
        try:
            data = json.loads(resp.content.decode("utf-8") or "{}")
        except Exception:
            break
        if not data or data.get("ok") is False:
            break
        prods = data.get("produtos") or []
        if not isinstance(prods, list):
            break
        for p in prods:
            if not isinstance(p, dict):
                continue
            it = _etiquetas_lote_item_de_prod(p)
            pid = it["id"]
            if not pid or pid in seen:
                continue
            if not it["nome"]:
                continue
            seen.add(pid)
            out.append(it)
        if not data.get("has_more"):
            break
        if not prods:
            break
        pagina += 1
    return out


def _etiquetas_lote_totais(lote: EtiquetaLoteAgro) -> dict:
    cfg = _etiquetas_lote_config(lote)
    folha = cfg["etiquetas_por_folha"]
    folhas_vez = cfg["folhas_por_vez"]
    flat = _etiquetas_lote_flat(lote.itens_json if isinstance(lote.itens_json, list) else [])
    total = len(flat)
    cursor = max(0, min(int(lote.cursor or 0), total))
    impressos = cursor
    faltam = max(0, total - cursor)
    folhas_tot = (total + folha - 1) // folha if total else 0
    if faltam == 0:
        folhas_feitas = folhas_tot
        folha_atual = folhas_tot
    else:
        folhas_feitas = cursor // folha
        folha_atual = folhas_feitas + 1
    lote_max = folha * folhas_vez
    proxima_qtd = min(lote_max, faltam) if faltam else 0
    return {
        "total": total,
        "cursor": cursor,
        "impressos": impressos,
        "faltam": faltam,
        "folha_size": folha,
        "folhas_por_vez": folhas_vez,
        "intervalo_seg": cfg["intervalo_seg"],
        "modo": cfg["modo"],
        "folhas_tot": folhas_tot,
        "folhas_feitas": folhas_feitas,
        "folha_atual": folha_atual,
        "proxima_qtd": proxima_qtd,
        "ultima_folha_qtd": int(lote.ultima_folha_qtd or 0),
        "n_produtos": len(lote.itens_json) if isinstance(lote.itens_json, list) else 0,
    }


def _etiquetas_lote_row(lote: EtiquetaLoteAgro, *, incluir_itens: bool = False) -> dict:
    totais = _etiquetas_lote_totais(lote)
    cfg = _etiquetas_lote_config(lote)
    filtros = lote.filtros_json if isinstance(lote.filtros_json, dict) else {}
    row = {
        "id": lote.pk,
        "nome": lote.nome or "",
        "loja": lote.loja or "",
        "origem": str(filtros.get("origem") or "loja"),
        "filtros": filtros,
        "config": cfg,
        "preset_id": lote.preset_id or ETQ_LOTE_PRESET_ID,
        "status": lote.status,
        "usuario": lote.usuario or "",
        "criado_em": lote.criado_em.isoformat() if lote.criado_em else "",
        "criado_em_br": timezone.localtime(lote.criado_em).strftime("%d/%m/%Y %H:%M")
        if lote.criado_em
        else "",
        "atualizado_em": lote.atualizado_em.isoformat() if lote.atualizado_em else "",
        **totais,
    }
    if incluir_itens:
        itens = lote.itens_json if isinstance(lote.itens_json, list) else []
        flat = _etiquetas_lote_flat(itens)
        cur = totais["cursor"]
        folha = totais["folha_size"]
        row["itens"] = itens
        row["proximos"] = flat[cur : cur + folha]
        uq = totais["ultima_folha_qtd"]
        row["ultimos_impressos"] = flat[max(0, cur - uq) : cur] if uq else []
    return row


@ensure_csrf_cookie
@login_required(login_url="/entrar/")
def produtos_etiquetas_lote_view(request):
    """Lote de etiquetas: fila ou loja inteira, progresso no Postgres."""
    return render(
        request,
        "produtos/produtos_etiquetas_lote.html",
        {
            "api_lote_url": reverse("api_etiquetas_lote"),
            "api_etq_presets_url": reverse("api_etiquetas_presets"),
            "folha_size": ETQ_LOTE_FOLHA_DEFAULT,
            "preset_id": ETQ_LOTE_PRESET_ID,
        },
    )


@login_required(login_url="/entrar/")
@require_http_methods(["GET", "POST"])
def api_etiquetas_lote(request):
    """GET lista lotes · POST cria lote (origem=fila|loja)."""
    if request.method == "GET":
        status_f = str(request.GET.get("status") or "aberto").strip().lower()
        qs = EtiquetaLoteAgro.objects.all()
        if status_f and status_f != "todos":
            qs = qs.filter(status=status_f)
        try:
            lim = int(request.GET.get("limit") or 20)
        except (TypeError, ValueError):
            lim = 20
        lim = max(1, min(lim, 50))
        rows = [_etiquetas_lote_row(x) for x in qs.order_by("-criado_em")[:lim]]
        return JsonResponse({"ok": True, "lotes": rows, "folha_size": ETQ_LOTE_FOLHA_DEFAULT})

    try:
        body = json.loads(request.body.decode("utf-8") or "{}")
    except Exception:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)

    origem = str(body.get("origem") or "loja").strip().lower()
    if origem not in ("fila", "loja"):
        origem = "loja"

    loja = str(body.get("loja") or "vila").strip().lower()
    if loja not in ("vila", "centro", "total"):
        loja = "vila"
    estoque_sinal = str(body.get("estoque_sinal") or "positivo").strip().lower()
    if estoque_sinal not in ("", "positivo", "negativo", "zerado"):
        estoque_sinal = "positivo"
    somente_ativos = body.get("somente_ativos", True) is not False
    preset_id = str(body.get("preset_id") or ETQ_LOTE_PRESET_ID).strip()[:64] or ETQ_LOTE_PRESET_ID
    cfg = _etiquetas_lote_parse_config(body)
    nome = str(body.get("nome") or "").strip()[:160]

    if origem == "fila":
        itens = _etiquetas_lote_normalizar_itens_entrada(body.get("itens"))
        if not itens:
            return JsonResponse(
                {"ok": False, "erro": "Fila vazia. Adicione produtos na fila de impressão."},
                status=400,
            )
        if not nome:
            nome = f"Fila · {len(itens)} prod. · {timezone.now():%d/%m %H:%M}"
        filtros = {"origem": "fila", "config": cfg}
        loja_salva = "fila"
    else:
        itens = _etiquetas_lote_coletar_itens(
            loja=loja,
            estoque_sinal=estoque_sinal,
            somente_ativos=somente_ativos,
            usuario=request.user,
        )
        if not itens:
            return JsonResponse(
                {"ok": False, "erro": "Nenhum produto com esse filtro. Confira estoque / loja."},
                status=400,
            )
        if not nome:
            loja_lbl = {"vila": "Vila", "centro": "Centro", "total": "C+V"}.get(loja, loja)
            sinal_lbl = estoque_sinal or "todos"
            nome = f"Lote {loja_lbl} · {sinal_lbl} · {timezone.now():%d/%m %H:%M}"
        filtros = {
            "origem": "loja",
            "loja": loja,
            "estoque_sinal": estoque_sinal,
            "somente_ativos": somente_ativos,
            "config": cfg,
        }
        loja_salva = loja

    lote = EtiquetaLoteAgro.objects.create(
        nome=nome,
        loja=loja_salva,
        filtros_json=filtros,
        preset_id=preset_id,
        status=EtiquetaLoteAgro.Status.ABERTO,
        itens_json=itens,
        cursor=0,
        ultima_folha_qtd=0,
        usuario=_etiquetas_lote_usuario(request),
    )
    return JsonResponse({"ok": True, "lote": _etiquetas_lote_row(lote, incluir_itens=True)})


@login_required(login_url="/entrar/")
@require_GET
def api_etiquetas_lote_detalhe(request, pk: int):
    lote = get_object_or_404(EtiquetaLoteAgro, pk=pk)
    return JsonResponse({"ok": True, "lote": _etiquetas_lote_row(lote, incluir_itens=True)})


@login_required(login_url="/entrar/")
@require_POST
def api_etiquetas_lote_atualizar(request, pk: int):
    """Atualiza preset, config (folha/vez/intervalo/modo) e/ou QTDs dos itens."""
    lote = get_object_or_404(EtiquetaLoteAgro, pk=pk)
    if lote.status == EtiquetaLoteAgro.Status.CANCELADO:
        return JsonResponse({"ok": False, "erro": "Lote cancelado."}, status=400)
    try:
        body = json.loads(request.body.decode("utf-8") or "{}")
    except Exception:
        return JsonResponse({"ok": False, "erro": "JSON inválido"}, status=400)

    fields = ["atualizado_em"]
    if "preset_id" in body:
        pid = str(body.get("preset_id") or "").strip()[:64]
        if pid:
            lote.preset_id = pid
            fields.append("preset_id")

    cfg_keys = ("etiquetas_por_folha", "folhas_por_vez", "intervalo_seg", "modo")
    if any(k in body for k in cfg_keys) or isinstance(body.get("config"), dict):
        patch = dict(body.get("config") or {})
        for k in cfg_keys:
            if k in body:
                patch[k] = body[k]
        _etiquetas_lote_set_config(lote, patch)
        fields.append("filtros_json")

    itens = lote.itens_json if isinstance(lote.itens_json, list) else []
    mudou_itens = False

    if "qtd_massa" in body and body.get("qtd_massa") is not None:
        qq = _etiquetas_lote_qtd(body.get("qtd_massa"), 1)
        for it in itens:
            if isinstance(it, dict):
                it["qtd"] = qq
                mudou_itens = True

    if isinstance(body.get("itens"), list):
        novos = _etiquetas_lote_normalizar_itens_entrada(body.get("itens"))
        if novos:
            itens = novos
            mudou_itens = True

    if isinstance(body.get("qtds"), list):
        # [{index: 0, qtd: 2}] ou [{id: "...", qtd: 2}]
        by_idx = {}
        by_id = {}
        for row in body["qtds"]:
            if not isinstance(row, dict):
                continue
            qq = _etiquetas_lote_qtd(row.get("qtd"), 1)
            if "index" in row:
                try:
                    by_idx[int(row["index"])] = qq
                except (TypeError, ValueError):
                    pass
            elif row.get("id") is not None:
                by_id[str(row.get("id"))] = qq
        for i, it in enumerate(itens):
            if not isinstance(it, dict):
                continue
            if i in by_idx:
                it["qtd"] = by_idx[i]
                mudou_itens = True
            elif str(it.get("id") or "") in by_id:
                it["qtd"] = by_id[str(it.get("id"))]
                mudou_itens = True

    if mudou_itens:
        lote.itens_json = itens
        fields.append("itens_json")
        flat_n = len(_etiquetas_lote_flat(itens))
        if int(lote.cursor or 0) > flat_n:
            lote.cursor = flat_n
            fields.append("cursor")
        if lote.status == EtiquetaLoteAgro.Status.CONCLUIDO and int(lote.cursor or 0) < flat_n:
            lote.status = EtiquetaLoteAgro.Status.ABERTO
            fields.append("status")
        elif flat_n > 0 and int(lote.cursor or 0) >= flat_n:
            lote.status = EtiquetaLoteAgro.Status.CONCLUIDO
            if "status" not in fields:
                fields.append("status")

    # unique preserve order
    seen = set()
    uniq = []
    for f in fields:
        if f not in seen:
            seen.add(f)
            uniq.append(f)
    lote.save(update_fields=uniq)
    return JsonResponse({"ok": True, "lote": _etiquetas_lote_row(lote, incluir_itens=True)})


@login_required(login_url="/entrar/")
@require_POST
def api_etiquetas_lote_proxima_folha(request, pk: int):
    """Devolve próximos itens (folhas_por_vez × etiquetas_por_folha); não avança cursor."""
    lote = get_object_or_404(EtiquetaLoteAgro, pk=pk)
    if lote.status != EtiquetaLoteAgro.Status.ABERTO:
        return JsonResponse({"ok": False, "erro": "Lote não está aberto."}, status=400)
    totais = _etiquetas_lote_totais(lote)
    if totais["faltam"] <= 0:
        return JsonResponse({"ok": False, "erro": "Nada pendente.", "lote": _etiquetas_lote_row(lote)}, status=400)
    flat = _etiquetas_lote_flat(lote.itens_json if isinstance(lote.itens_json, list) else [])
    cur = totais["cursor"]
    n = totais["proxima_qtd"]
    fatia = flat[cur : cur + n]
    return JsonResponse(
        {
            "ok": True,
            "itens": fatia,
            "qtd": len(fatia),
            "folha_size": totais["folha_size"],
            "folhas_por_vez": totais["folhas_por_vez"],
            "preset_id": lote.preset_id or ETQ_LOTE_PRESET_ID,
            "lote": _etiquetas_lote_row(lote),
        }
    )


@login_required(login_url="/entrar/")
@require_POST
def api_etiquetas_lote_confirmar_folha(request, pk: int):
    """Avança o cursor após o operador confirmar (ou modo auto)."""
    lote = get_object_or_404(EtiquetaLoteAgro, pk=pk)
    if lote.status != EtiquetaLoteAgro.Status.ABERTO:
        return JsonResponse({"ok": False, "erro": "Lote não está aberto."}, status=400)
    try:
        body = json.loads(request.body.decode("utf-8") or "{}")
    except Exception:
        body = {}
    totais = _etiquetas_lote_totais(lote)
    if totais["faltam"] <= 0:
        return JsonResponse({"ok": False, "erro": "Nada pendente.", "lote": _etiquetas_lote_row(lote)}, status=400)
    try:
        qtd = int(body.get("qtd") or totais["proxima_qtd"] or totais["folha_size"])
    except (TypeError, ValueError):
        qtd = totais["proxima_qtd"]
    qtd = max(1, min(qtd, totais["proxima_qtd"]))
    flat = _etiquetas_lote_flat(lote.itens_json if isinstance(lote.itens_json, list) else [])
    cur = totais["cursor"]
    fatia = flat[cur : cur + qtd]
    novo_cursor = cur + len(fatia)
    lote.cursor = novo_cursor
    lote.ultima_folha_qtd = len(fatia)
    if novo_cursor >= len(flat):
        lote.status = EtiquetaLoteAgro.Status.CONCLUIDO
    lote.save(update_fields=["cursor", "ultima_folha_qtd", "status", "atualizado_em"])

    return JsonResponse({"ok": True, "lote": _etiquetas_lote_row(lote, incluir_itens=True)})


@login_required(login_url="/entrar/")
@require_POST
def api_etiquetas_lote_desfazer_folha(request, pk: int):
    """Recua o cursor do último lote confirmado."""
    lote = get_object_or_404(EtiquetaLoteAgro, pk=pk)
    if lote.status == EtiquetaLoteAgro.Status.CANCELADO:
        return JsonResponse({"ok": False, "erro": "Lote cancelado."}, status=400)
    cfg = _etiquetas_lote_config(lote)
    folha = cfg["etiquetas_por_folha"]
    qtd = int(lote.ultima_folha_qtd or 0)
    if qtd <= 0:
        cur = int(lote.cursor or 0)
        if cur <= 0:
            return JsonResponse({"ok": False, "erro": "Nada para desfazer."}, status=400)
        qtd = min(folha * cfg["folhas_por_vez"], cur)
    cur = int(lote.cursor or 0)
    novo = max(0, cur - qtd)
    lote.cursor = novo
    lote.ultima_folha_qtd = 0
    flat_n = len(_etiquetas_lote_flat(lote.itens_json if isinstance(lote.itens_json, list) else []))
    if lote.status == EtiquetaLoteAgro.Status.CONCLUIDO and novo < flat_n:
        lote.status = EtiquetaLoteAgro.Status.ABERTO
    lote.save(update_fields=["cursor", "ultima_folha_qtd", "status", "atualizado_em"])
    return JsonResponse({"ok": True, "lote": _etiquetas_lote_row(lote, incluir_itens=True)})


@login_required(login_url="/entrar/")
@require_POST
def api_etiquetas_lote_cancelar(request, pk: int):
    lote = get_object_or_404(EtiquetaLoteAgro, pk=pk)
    lote.status = EtiquetaLoteAgro.Status.CANCELADO
    lote.save(update_fields=["status", "atualizado_em"])
    return JsonResponse({"ok": True, "lote": _etiquetas_lote_row(lote)})
