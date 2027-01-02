"""Agregações e Excel da Central de Relatórios (fonte VendaAgro / ItemVendaAgro)."""
from __future__ import annotations

import logging
from collections import defaultdict
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from io import BytesIO
from typing import Any

from django.db.models import Max, Q, Sum
from django.http import HttpResponse
from django.utils import timezone
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

logger = logging.getLogger(__name__)


def _aware_bounds(desde: datetime, ate: datetime) -> tuple[datetime, datetime]:
    if timezone.is_naive(desde):
        desde = timezone.make_aware(desde, timezone.get_current_timezone())
    if timezone.is_naive(ate):
        ate = timezone.make_aware(ate, timezone.get_current_timezone())
    return desde, ate


def parse_periodo_request(
    request,
    *,
    padrao: str = "mes_atual",
) -> dict[str, Any]:
    """
    Lê GET: periodo (hoje|7d|30d|mes_atual|custom) + de/ate (YYYY-MM-DD).
    Se De/Até vierem e não baterem com o atalho do período, usa personalizado.
    """
    hoje = timezone.localdate()
    periodo = (request.GET.get("periodo") or padrao).strip().lower()
    de_s = (request.GET.get("de") or "").strip()
    ate_s = (request.GET.get("ate") or "").strip()

    def _parse_d(s: str) -> date | None:
        try:
            return date.fromisoformat(s[:10])
        except (TypeError, ValueError):
            return None

    d_de = _parse_d(de_s)
    d_ate = _parse_d(ate_s)

    if periodo == "hoje":
        d0, d1 = hoje, hoje
    elif periodo == "7d":
        d0, d1 = hoje - timedelta(days=6), hoje
    elif periodo == "30d":
        d0, d1 = hoje - timedelta(days=29), hoje
    elif periodo == "custom":
        d0 = d_de or (hoje - timedelta(days=29))
        d1 = d_ate or hoje
        if d0 > d1:
            d0, d1 = d1, d0
    else:
        periodo = "mes_atual"
        d0 = hoje.replace(day=1)
        d1 = hoje

    # Usuário mudou as datas sem trocar o select → respeita De/Até (vira personalizado)
    if d_de and d_ate and periodo != "custom" and (d_de != d0 or d_ate != d1):
        periodo = "custom"
        d0, d1 = d_de, d_ate
        if d0 > d1:
            d0, d1 = d1, d0

    desde = datetime.combine(d0, time.min)
    ate = datetime.combine(d1, time(23, 59, 59))
    desde, ate = _aware_bounds(desde, ate)
    return {
        "periodo": periodo,
        "de": d0.isoformat(),
        "ate": d1.isoformat(),
        "desde": desde,
        "ate_dt": ate,
        "label": f"{d0.strftime('%d/%m/%Y')} — {d1.strftime('%d/%m/%Y')}",
    }


def parse_periodo_b_request(request) -> dict[str, Any]:
    """Segundo período para comparativo (de_b / ate_b ou atalho mes_passado)."""
    hoje = timezone.localdate()
    modo = (request.GET.get("periodo_b") or "mes_passado").strip().lower()
    de_s = (request.GET.get("de_b") or "").strip()
    ate_s = (request.GET.get("ate_b") or "").strip()

    def _parse_d(s: str) -> date | None:
        try:
            return date.fromisoformat(s[:10])
        except (TypeError, ValueError):
            return None

    d_de = _parse_d(de_s)
    d_ate = _parse_d(ate_s)

    if modo == "custom":
        d0 = d_de
        d1 = d_ate
        if d0 is None or d1 is None:
            primeiro = hoje.replace(day=1)
            d1 = primeiro - timedelta(days=1)
            d0 = d1.replace(day=1)
    else:
        primeiro = hoje.replace(day=1)
        d1 = primeiro - timedelta(days=1)
        d0 = d1.replace(day=1)
        modo = "mes_passado"

    if d_de and d_ate and modo != "custom" and (d_de != d0 or d_ate != d1):
        modo = "custom"
        d0, d1 = d_de, d_ate

    if d0 > d1:
        d0, d1 = d1, d0
    desde = datetime.combine(d0, time.min)
    ate = datetime.combine(d1, time(23, 59, 59))
    desde, ate = _aware_bounds(desde, ate)
    return {
        "periodo_b": modo,
        "de_b": d0.isoformat(),
        "ate_b": d1.isoformat(),
        "desde": desde,
        "ate_dt": ate,
        "label": f"{d0.strftime('%d/%m/%Y')} — {d1.strftime('%d/%m/%Y')}",
    }


def _qs_itens(desde: datetime, ate: datetime, deposito: str | None = None):
    from produtos.models import ItemVendaAgro

    qs = ItemVendaAgro.objects.filter(
        venda__devolvida_em__isnull=True,
        venda__criado_em__gte=desde,
        venda__criado_em__lte=ate,
    ).exclude(produto_id_externo="")
    if deposito == "vila":
        qs = qs.filter(venda__deposito__iexact="vila")
    elif deposito == "centro":
        qs = qs.filter(
            Q(venda__deposito__iexact="centro")
            | Q(venda__deposito="")
            | Q(venda__deposito__isnull=True)
        )
    return qs


def _agg_itens_por_produto(
    desde: datetime, ate: datetime, deposito: str | None = None
) -> list[dict]:
    """
    Soma qtd/valor por produto — mesmo padrão do giro (Sum em colunas reais).
    """
    qs = (
        _qs_itens(desde, ate, deposito=deposito)
        .values("produto_id_externo")
        .annotate(
            qtd=Sum("quantidade"),
            valor=Sum("valor_total"),
        )
        .order_by()
    )
    juntos: dict[str, dict] = {}
    from produtos.produto_id_alias_util import (
        chave_overlay_canonica,
        memo_ids_loja,
        preparar_ids_loja,
    )

    linhas = list(qs)
    pids_agg = [str(r.get("produto_id_externo") or "").strip() for r in linhas]
    with memo_ids_loja():
        preparar_ids_loja(pids_agg)
        for r in linhas:
            pid = str(r.get("produto_id_externo") or "").strip()
            if not pid:
                continue
            try:
                qtd = float(r.get("qtd") or 0)
                valor = float(r.get("valor") or 0)
            except (TypeError, ValueError):
                continue
            if qtd <= 0:
                continue
            canon = chave_overlay_canonica(pid) or pid
            dest = juntos.setdefault(canon, {"produto_id_externo": canon, "qtd": 0.0, "valor": 0.0})
            dest["qtd"] += qtd
            dest["valor"] += valor
    return list(juntos.values())


def cmv_vendida_de_rows(rows, meta) -> tuple[Decimal, int, int]:
    """Custo cadastro × qtd. Retorna (total, skus_com_custo, skus_sem_custo)."""
    total = Decimal("0")
    skus_ok = 0
    skus_sem = 0
    for r in rows or []:
        pid = str(r.get("produto_id_externo") or "").strip()
        if not pid:
            continue
        try:
            qtd = Decimal(str(r.get("qtd") or 0))
        except Exception:
            continue
        if qtd <= 0:
            continue
        try:
            custo_u = Decimal(str((meta.get(pid) or {}).get("custo") or 0))
        except Exception:
            custo_u = Decimal("0")
        if custo_u <= 0:
            skus_sem += 1
            continue
        total += (custo_u * qtd).quantize(Decimal("0.01"))
        skus_ok += 1
    return total, skus_ok, skus_sem


def custo_mercadoria_vendida(
    data_ini: date,
    data_fim: date,
    *,
    deposito: str | None = None,
) -> dict[str, Any]:
    """Custo cadastro × quantidade vendida no período (todas as SKUs)."""
    por_dia = cmv_vendida_por_dia(data_ini, data_fim, deposito=deposito)
    total = sum(por_dia.values())
    desde = datetime.combine(data_ini, time.min)
    ate = datetime.combine(data_fim, time(23, 59, 59))
    desde, ate = _aware_bounds(desde, ate)
    rows = list(
        _qs_itens(desde, ate, deposito=deposito)
        .values("produto_id_externo")
        .annotate(qtd=Sum("quantidade"))
    )
    pids = [str(r.get("produto_id_externo") or "").strip() for r in rows]
    meta = mapa_produtos_meta(pids)
    _, skus_ok, skus_sem = cmv_vendida_de_rows(rows, meta)
    return {
        "ok": True,
        "total": Decimal(str(round(total, 2))),
        "por_dia": por_dia,
        "skus_com_custo": skus_ok,
        "skus_sem_custo": skus_sem,
        "deposito": deposito or "todas",
    }


def cmv_vendida_por_dia(
    data_ini: date,
    data_fim: date,
    *,
    deposito: str | None = None,
) -> dict[str, float]:
    """CMV vendida (cadastro × qtd) por dia — chave ``YYYY-MM-DD``."""
    from django.db.models.functions import TruncDate

    desde = datetime.combine(data_ini, time.min)
    ate = datetime.combine(data_fim, time(23, 59, 59))
    desde, ate = _aware_bounds(desde, ate)
    rows = list(
        _qs_itens(desde, ate, deposito=deposito)
        .annotate(dia=TruncDate("venda__criado_em"))
        .values("dia", "produto_id_externo")
        .annotate(qtd=Sum("quantidade"))
    )
    by_day: dict[str, list[dict]] = defaultdict(list)
    all_pids: set[str] = set()
    for r in rows:
        dia = r.get("dia")
        if dia is None:
            continue
        pid = str(r.get("produto_id_externo") or "").strip()
        if not pid:
            continue
        k = dia.isoformat() if hasattr(dia, "isoformat") else str(dia)[:10]
        by_day[k].append(r)
        all_pids.add(pid)
    meta = mapa_produtos_meta(list(all_pids))
    out: dict[str, float] = {}
    d = data_ini
    while d <= data_fim:
        k = d.isoformat()
        day_rows = by_day.get(k) or []
        if day_rows:
            total, _, _ = cmv_vendida_de_rows(day_rows, meta)
            out[k] = round(float(total), 2)
        else:
            out[k] = 0.0
        d += timedelta(days=1)
    return out



def _parece_id_mongo_ou_sistema(s: str) -> bool:
    """ObjectId hex (24) ou só dígitos longos do ERP — não é código GM da loja."""
    t = (s or "").strip()
    if not t:
        return False
    if len(t) == 24 and all(c in "0123456789abcdef" for c in t.lower()):
        return True
    if t.isdigit() and len(t) >= 6:
        return True
    return False


def _codigo_gm_preferido(*candidatos: object) -> str:
    """Prioriza código GM (NFe/GM); nunca devolve ObjectId Mongo na coluna Código."""
    humanos: list[str] = []
    for raw in candidatos:
        t = str(raw or "").strip()
        if not t or _parece_id_mongo_ou_sistema(t):
            continue
        if t.upper().startswith("GM"):
            return t
        humanos.append(t)
    return humanos[0] if humanos else ""


def _rotulo_sem(valor: object, vazio: str) -> str:
    t = str(valor or "").strip()
    return t if t else vazio


def _as_filtro_lista(filtro: object) -> list[str]:
    """Normaliza str/list/None; remove vazios e duplicados sem diferenciar caixa."""
    if filtro is None:
        return []
    valores = filtro if isinstance(filtro, (list, tuple, set)) else [filtro]
    out: list[str] = []
    vistos: set[str] = set()
    for valor in valores:
        for parte in str(valor or "").split(","):
            texto = parte.strip()
            chave = texto.casefold()
            if texto and chave not in vistos:
                vistos.add(chave)
                out.append(texto)
    return out


def _match_rotulos(valor: object, filtros: object) -> bool:
    """True se sem filtro, ou se valor está em qualquer item da lista (OR)."""
    lista = _as_filtro_lista(filtros)
    if not lista:
        return True
    v = _rotulo_sem(valor, "").casefold()
    return any(v == f.casefold() for f in lista)


def _escolher_rotulos(candidatos: list[str], filtros: object) -> list[str]:
    """Rótulos canônicos da lista que batem com o pedido (multi)."""
    out: list[str] = []
    for raw in _as_filtro_lista(filtros):
        for c in candidatos:
            if c.casefold() == raw.casefold():
                if c not in out:
                    out.append(c)
                break
    return out


# Dimensões de catálogo: AND entre níveis; OR dentro do mesmo nível (multi-select).
_DIMS_CATALOGO: tuple[tuple[str, str, str], ...] = (
    ("categoria", "categorias", "Sem categoria"),
    ("subcategoria", "subcategorias", "Sem subcategoria"),
    ("subcategoria_2", "subcategorias_2", "Sem subcategoria 2"),
    ("subcategoria_3", "subcategorias_3", "Sem subcategoria 3"),
    ("subcategoria_4", "subcategorias_4", "Sem subcategoria 4"),
)

_AGRUPAR_OK = frozenset(d[0] for d in _DIMS_CATALOGO)
_FORNECEDOR_VAZIO = "Sem fornecedor"


def _rotulo_fornecedor(valor: object) -> str:
    return _rotulo_sem(valor, _FORNECEDOR_VAZIO)


def _modo_agrupar(agrupar: str) -> str:
    modo = (agrupar or "categoria").strip().lower()
    if modo == "fornecedor" or modo in _AGRUPAR_OK:
        return modo
    return "categoria"


def _vazio_agrupar(modo: str) -> str:
    if modo == "fornecedor":
        return _FORNECEDOR_VAZIO
    return next(v for c, _l, v in _DIMS_CATALOGO if c == modo)


def filtros_fornecedor_request(request) -> list[str] | None:
    """GET multi: fornecedor=…&fornecedor=… (ou vírgula). Fora do filtro de catálogo."""
    brutos: list[str] = []
    for raw in request.GET.getlist("fornecedor"):
        brutos.extend(_as_filtro_lista(raw))
    vistos: list[str] = []
    chaves: set[str] = set()
    for b in brutos:
        chave = b.casefold()
        if chave not in chaves:
            chaves.add(chave)
            vistos.append(b)
    return vistos or None


def filtros_catalogo_request(request) -> dict[str, list[str] | None]:
    """Lê GET multi: categoria=…&categoria=… (ou vírgula)."""
    out: dict[str, list[str] | None] = {}
    for campo, _lista, _vazio in _DIMS_CATALOGO:
        brutos: list[str] = []
        for raw in request.GET.getlist(campo):
            brutos.extend(_as_filtro_lista(raw))
        # dedupe preservando ordem
        vistos: list[str] = []
        chaves: set[str] = set()
        for b in brutos:
            chave = b.casefold()
            if chave not in chaves:
                chaves.add(chave)
                vistos.append(b)
        out[campo] = vistos or None
    return out


def parse_deposito_relatorio(request) -> str | None:
    """GET deposito=ambos|centro|vila → None (ambas) ou 'centro'/'vila'."""
    raw = (getattr(request, "GET", None) or {}).get("deposito") or "ambos"
    dep = str(raw).strip().lower()
    if dep in ("centro", "vila"):
        return dep
    return None


def rotulo_deposito_relatorio(deposito: str | None) -> str:
    if deposito == "centro":
        return "Só Centro"
    if deposito == "vila":
        return "Só Vila"
    return "Centro + Vila"


def deposito_ui_value(deposito: str | None) -> str:
    """Valor do select na tela (ambos / centro / vila)."""
    if deposito in ("centro", "vila"):
        return deposito
    return "ambos"


def _meta_dims(m: dict) -> dict[str, str]:
    dims = {
        campo: (m.get(campo) or vazio)
        for campo, _lista, vazio in _DIMS_CATALOGO
    }
    dims["fornecedor"] = _rotulo_fornecedor(m.get("fornecedor"))
    return dims


def _passa_filtros(dims: dict[str, str], filtros: dict[str, object]) -> bool:
    for campo, _lista, _vazio in _DIMS_CATALOGO:
        if not _match_rotulos(dims.get(campo), filtros.get(campo)):
            return False
    if not _match_rotulos(dims.get("fornecedor"), filtros.get("fornecedor")):
        return False
    return True


def _label_agrupar(modo: str) -> str:
    return {
        "categoria": "Grupo / categoria",
        "subcategoria": "Subcategoria",
        "subcategoria_2": "Subcategoria 2",
        "subcategoria_3": "Subcategoria 3",
        "subcategoria_4": "Subcategoria 4",
        "fornecedor": "Fornecedor",
    }.get(modo, "Grupo")


def _norm_filtros_kwargs(**kwargs: object) -> dict[str, list[str] | None]:
    out: dict[str, list[str] | None] = {}
    for campo, _lista, _vazio in _DIMS_CATALOGO:
        lista = _as_filtro_lista(kwargs.get(campo))
        out[campo] = lista or None
    return out


def mapa_produtos_meta(pids: list[str]) -> dict[str, dict]:
    """nome, codigo (GM), categoria, marca, sub 1–4, custo, comissao_% e comissao_R$."""
    from produtos.catalogo_agro import produto_agro_para_row
    from produtos.models import ProdutoGestaoOverlayAgro

    out: dict[str, dict] = {}
    clean = [str(x).strip() for x in pids if str(x).strip()]
    from produtos.produto_id_alias_util import (
        memo_ids_loja,
        preparar_ids_loja,
        produto_por_id_loja,
    )

    def _meta_de_produto(p, ov_map):
        pid_gravado = str(p.produto_externo_id or "")[:64]
        pid = pid_gravado.strip()
        if not pid:
            return None, "", ""
        row = produto_agro_para_row(
            p,
            ov=ov_map.get(pid_gravado) or ov_map.get(pid),
            resolver_overlay_faltante=False,
        )
        meta_p = {
            "nome": (row.get("nome") or p.nome or pid).strip(),
            "codigo": _codigo_gm_preferido(
                row.get("codigo_nfe"),
                row.get("codigo_gm"),
                p.codigo_nfe,
                row.get("codigo"),
                p.codigo_interno,
            ),
            "categoria": _rotulo_sem(
                row.get("categoria") or p.categoria, "Sem categoria"
            ),
            "marca": _rotulo_sem(
                row.get("marca") or getattr(p, "marca", None),
                "Sem marca",
            ),
            "subcategoria": _rotulo_sem(
                row.get("subcategoria") or getattr(p, "subcategoria", None),
                "Sem subcategoria",
            ),
            "subcategoria_2": _rotulo_sem(
                row.get("subcategoria_2") or getattr(p, "subcategoria_2", None),
                "Sem subcategoria 2",
            ),
            "subcategoria_3": _rotulo_sem(
                row.get("subcategoria_3") or getattr(p, "subcategoria_3", None),
                "Sem subcategoria 3",
            ),
            "subcategoria_4": _rotulo_sem(
                row.get("subcategoria_4") or getattr(p, "subcategoria_4", None),
                "Sem subcategoria 4",
            ),
            "fornecedor": _rotulo_fornecedor(row.get("fornecedor")),
            "custo": float(row.get("preco_custo") or p.custo or 0),
            "comissao_pct": None,
            "comissao_rs": None,
        }
        return meta_p, pid, pid_gravado

    with memo_ids_loja():
        for i in range(0, len(clean), 500):
            slice_ids = clean[i : i + 500]
            preparar_ids_loja(slice_ids)
            pedido_prod = {}
            produtos = {}
            for pedido in slice_ids:
                p = produto_por_id_loja(pedido)
                if p is None:
                    continue
                pedido_prod[pedido] = p
                produtos[p.pk] = p
            ov_ids = {x[:64] for x in slice_ids}
            for p in produtos.values():
                grav = str(p.produto_externo_id or "")[:64]
                if grav:
                    ov_ids.add(grav)
                    ov_ids.add(grav.strip())
            ov_map = {
                str(o.produto_externo_id): o
                for o in ProdutoGestaoOverlayAgro.objects.filter(
                    produto_externo_id__in=list(ov_ids)
                )
            }
            meta_pk = {}
            for p in produtos.values():
                meta_p, pid, pid_gravado = _meta_de_produto(p, ov_map)
                if meta_p is None:
                    continue
                meta_pk[p.pk] = meta_p
                out[pid] = meta_p
                if pid_gravado:
                    out[pid_gravado] = meta_p
                erp = str(p.erp_produto_id or "").strip()
                if erp:
                    out[erp] = meta_p
            for pedido, p in pedido_prod.items():
                meta_p = meta_pk.get(p.pk)
                if meta_p is not None:
                    out[pedido] = meta_p
    missing = [x for x in clean if x not in out]
    if missing:
        out.update(_mapa_meta_mongo(missing[:800]))
    return out


def _mapa_meta_mongo(pids: list[str]) -> dict[str, dict]:
    try:
        from produtos.views import obter_conexao_mongo
    except Exception:
        return {}
    client, db = obter_conexao_mongo()
    if db is None or client is None:
        return {}
    out: dict[str, dict] = {}
    col = getattr(client, "col_p", "DtoProduto")
    for i in range(0, len(pids), 400):
        slice_ids = pids[i : i + 400]
        try:
            cur = db[col].find(
                {"_id": {"$in": slice_ids}},
                {
                    "Nome": 1,
                    "Codigo": 1,
                    "CodigoInterno": 1,
                    "CodigoNFe": 1,
                    "CodigoNfe": 1,
                    "CodigoGM": 1,
                    "Categoria": 1,
                    "NomeCategoria": 1,
                    "Marca": 1,
                    "NomeMarca": 1,
                    "SubGrupo": 1,
                    "Subcategoria": 1,
                    "NomeSubGrupo": 1,
                    "NomeFornecedor": 1,
                    "Fornecedor": 1,
                    "PrecoCusto": 1,
                    "ValorCusto": 1,
                    "ComissaoVendedor": 1,
                    "ComissaoVendedorPercentual": 1,
                    "PercentualComissao": 1,
                    "_id": 1,
                },
            )
        except Exception as exc:
            logger.warning("relatorios meta mongo: %s", exc)
            continue
        for doc in cur:
            pid = str(doc.get("_id") or "").strip()
            if not pid:
                continue
            try:
                custo = float(doc.get("PrecoCusto") or doc.get("ValorCusto") or 0)
            except (TypeError, ValueError):
                custo = 0.0
            pct = doc.get("ComissaoVendedorPercentual") or doc.get("PercentualComissao")
            rs = doc.get("ComissaoVendedor")
            try:
                pct_f = float(pct) if pct is not None else None
            except (TypeError, ValueError):
                pct_f = None
            try:
                rs_f = float(rs) if rs is not None else None
            except (TypeError, ValueError):
                rs_f = None
            out[pid] = {
                "nome": (doc.get("Nome") or pid).strip(),
                "codigo": _codigo_gm_preferido(
                    doc.get("CodigoNFe"),
                    doc.get("CodigoNfe"),
                    doc.get("CodigoGM"),
                    doc.get("Codigo"),
                    doc.get("CodigoInterno"),
                ),
                "categoria": _rotulo_sem(
                    doc.get("Categoria") or doc.get("NomeCategoria"),
                    "Sem categoria",
                ),
                "marca": _rotulo_sem(
                    doc.get("Marca") or doc.get("NomeMarca"),
                    "Sem marca",
                ),
                "subcategoria": _rotulo_sem(
                    doc.get("SubGrupo")
                    or doc.get("Subcategoria")
                    or doc.get("NomeSubGrupo"),
                    "Sem subcategoria",
                ),
                # Níveis 2–4 vivem no Postgres/overlay; Mongo legado não tem.
                "subcategoria_2": "Sem subcategoria 2",
                "subcategoria_3": "Sem subcategoria 3",
                "subcategoria_4": "Sem subcategoria 4",
                "fornecedor": _rotulo_fornecedor(
                    doc.get("NomeFornecedor") or doc.get("Fornecedor")
                ),
                "custo": custo,
                "comissao_pct": pct_f,
                "comissao_rs": rs_f,
            }
    return out


def ranking_produtos(
    desde: datetime,
    ate: datetime,
    *,
    ordenar: str = "valor",
    sentido: str = "mais",
    limite: int = 100,
    categoria: object = None,
    subcategoria: object = None,
    subcategoria_2: object = None,
    subcategoria_3: object = None,
    subcategoria_4: object = None,
    fornecedor: object = None,
    deposito: str | None = None,
    somar_familia: bool = False,
    visao_familia: str = "saco",
) -> list[dict]:
    filtros = _norm_filtros_kwargs(
        categoria=categoria,
        subcategoria=subcategoria,
        subcategoria_2=subcategoria_2,
        subcategoria_3=subcategoria_3,
        subcategoria_4=subcategoria_4,
    )
    filtros["fornecedor"] = _as_filtro_lista(fornecedor) or None
    rows = _agg_itens_por_produto(desde, ate, deposito=deposito)
    if somar_familia:
        from produtos.relatorios_familia_util import aplicar_visao_familia

        rows = aplicar_visao_familia(rows, visao_familia)
    reverse = sentido != "menos"
    key = "qtd" if ordenar == "qtd" else "valor"
    rows.sort(key=lambda x: x[key], reverse=reverse)
    pids = [str(r["produto_id_externo"]) for r in rows]
    meta = mapa_produtos_meta(pids)
    out: list[dict] = []
    for r in rows:
        pid = str(r["produto_id_externo"])
        m = meta.get(pid) or {}
        dims = _meta_dims(m)
        if not _passa_filtros(dims, filtros):
            continue
        qtd = float(r["qtd"] or 0)
        valor = float(r["valor"] or 0)
        qtd_base = float(r["qtd_custo"] if r.get("qtd_custo") is not None else qtd)
        qtd_saco = float(r["qtd_saco"] if r.get("qtd_saco") is not None else qtd)
        out.append(
            {
                "produto_id": pid,
                "codigo": m.get("codigo") or "",
                "nome": m.get("nome") or pid,
                **dims,
                "custo": float(m.get("custo") or 0),
                "qtd": round(qtd, 3),
                "qtd_saco": round(qtd_saco, 3),
                "valor": round(valor, 2),
                "ticket_medio": round(valor / qtd_base, 2) if qtd_base else 0.0,
            }
        )
    lim = int(limite or 0)
    if lim > 0:
        out = out[: max(1, min(50000, lim))]
    for i, r in enumerate(out, start=1):
        r["pos"] = i
    return out


def facetas_categoria_sub(
    desde: datetime,
    ate: datetime,
    *,
    categoria: object = None,
    subcategoria: object = None,
    subcategoria_2: object = None,
    subcategoria_3: object = None,
    subcategoria_4: object = None,
    fornecedor: object = None,
    ordenar: str = "valor",
    sentido: str = "mais",
    deposito: str | None = None,
    somar_familia: bool = False,
    visao_familia: str = "saco",
) -> tuple[dict[str, Any], list[dict]]:
    """
    Uma passagem: ranking do período + listas/rótulos ativos + linhas já filtradas.
    Multi-select = OR no nível; AND entre níveis. Fornecedor é outro recorte (OR).
    """
    rows = ranking_produtos(
        desde,
        ate,
        ordenar=ordenar,
        sentido=sentido,
        limite=0,
        deposito=deposito,
        somar_familia=somar_familia,
        visao_familia=visao_familia,
    )
    pedidos = _norm_filtros_kwargs(
        categoria=categoria,
        subcategoria=subcategoria,
        subcategoria_2=subcategoria_2,
        subcategoria_3=subcategoria_3,
        subcategoria_4=subcategoria_4,
    )
    ativos: dict[str, list[str]] = {}
    listas: dict[str, list[str]] = {}
    base = rows
    for campo, lista_key, vazio in _DIMS_CATALOGO:
        valores = sorted(
            {(r.get(campo) or vazio) for r in base},
            key=lambda x: x.casefold(),
        )
        listas[lista_key] = valores
        escolhidos = _escolher_rotulos(valores, pedidos.get(campo))
        ativos[campo] = escolhidos
        if escolhidos:
            base = [r for r in base if _match_rotulos(r.get(campo), escolhidos)]
    valores_forn = sorted(
        {(r.get("fornecedor") or _FORNECEDOR_VAZIO) for r in base},
        key=lambda x: x.casefold(),
    )
    listas["fornecedores"] = valores_forn
    escolhidos_forn = _escolher_rotulos(valores_forn, fornecedor)
    ativos["fornecedor"] = escolhidos_forn
    if escolhidos_forn:
        base = [r for r in base if _match_rotulos(r.get("fornecedor"), escolhidos_forn)]
    for i, r in enumerate(base, start=1):
        r["pos"] = i
    return {**listas, **ativos}, base


def limitar_ranking(rows: list[dict], limite: int) -> list[dict]:
    lim = int(limite or 0)
    if lim <= 0:
        return rows
    out = rows[: max(1, min(50000, lim))]
    for i, r in enumerate(out, start=1):
        r["pos"] = i
    return out


_ORDENAR_GRUPO_OK = frozenset(
    {"valor", "qtd", "margem_rs", "margem_pct", "ticket", "pct_margem"}
)


def _parse_float_get(val: object) -> float | None:
    s = str(val or "").strip().replace("R$", "").replace(" ", "").replace(",", ".")
    if not s:
        return None
    try:
        return float(s)
    except (TypeError, ValueError):
        return None


def parse_vendas_grupo_request(request) -> dict[str, Any]:
    """Visão período único vs comparativo mensal + filtros de investimento."""
    visao = (request.GET.get("visao") or "periodo").strip().lower()
    if visao not in ("periodo", "comparativo"):
        visao = "periodo"
    ordenar = (request.GET.get("ordenar") or "valor").strip().lower()
    if ordenar not in _ORDENAR_GRUPO_OK:
        ordenar = "valor"
    ord_dir = (request.GET.get("ord_dir") or "desc").strip().lower()
    if ord_dir not in ("asc", "desc"):
        ord_dir = "desc"
    n_meses = int(_parse_float_get(request.GET.get("n_meses")) or 3)
    n_meses = max(2, min(4, n_meses))
    mes_modo = (request.GET.get("mes_modo") or "ultimos").strip().lower()
    if mes_modo not in ("ultimos", "escolher"):
        mes_modo = "ultimos"
    meses_escolhidos: list[str] = []
    for key in ("mes_1", "mes_2", "mes_3", "mes_4"):
        raw = (request.GET.get(key) or "").strip()[:7]
        if raw and len(raw) >= 7:
            meses_escolhidos.append(raw)
    mes_fim = (request.GET.get("mes_fim") or "").strip()[:7]
    return {
        "visao": visao,
        "ordenar": ordenar,
        "ord_dir": ord_dir,
        "min_valor": _parse_float_get(request.GET.get("min_valor")),
        "margem_pct_min": _parse_float_get(request.GET.get("margem_pct_min")),
        "margem_pct_max": _parse_float_get(request.GET.get("margem_pct_max")),
        "so_sem_custo": (request.GET.get("so_sem_custo") or "").strip()
        in ("1", "sim", "true", "on"),
        "n_meses": n_meses,
        "mes_modo": mes_modo,
        "mes_fim": mes_fim,
        "meses_escolhidos": meses_escolhidos,
    }


def _add_months(d: date, delta: int) -> date:
    y, m = d.year, d.month + int(delta)
    while m < 1:
        m += 12
        y -= 1
    while m > 12:
        m -= 12
        y += 1
    return date(y, m, 1)


def _parse_ym(s: str) -> tuple[int, int] | None:
    try:
        parts = s.strip()[:7].split("-")
        return int(parts[0]), int(parts[1])
    except (IndexError, TypeError, ValueError):
        return None


def _month_bounds_ym(year: int, month: int) -> tuple[datetime, datetime]:
    d0 = date(year, month, 1)
    if month == 12:
        d1 = date(year + 1, 1, 1) - timedelta(days=1)
    else:
        d1 = date(year, month + 1, 1) - timedelta(days=1)
    desde = datetime.combine(d0, time.min)
    ate = datetime.combine(d1, time(23, 59, 59))
    return _aware_bounds(desde, ate)


def _label_mes_curto(year: int, month: int) -> str:
    nomes = ("Jan", "Fev", "Mar", "Abr", "Mai", "Jun", "Jul", "Ago", "Set", "Out", "Nov", "Dez")
    return f"{nomes[month - 1]}/{str(year)[-2:]}"


def meses_comparativo_grupo(opts: dict[str, Any]) -> list[dict[str, Any]]:
    """Lista de {year, month, label, desde, ate} em ordem cronológica."""
    if opts.get("mes_modo") == "escolher" and opts.get("meses_escolhidos"):
        pares: list[tuple[int, int]] = []
        for raw in opts["meses_escolhidos"][:4]:
            ym = _parse_ym(raw)
            if ym:
                pares.append(ym)
        pares = sorted(set(pares))[:4]
    else:
        n = int(opts.get("n_meses") or 3)
        anchor = timezone.localdate().replace(day=1)
        if opts.get("mes_fim"):
            ym = _parse_ym(opts["mes_fim"])
            if ym:
                anchor = date(ym[0], ym[1], 1)
        pares = []
        for i in range(n - 1, -1, -1):
            d = _add_months(anchor, -i)
            pares.append((d.year, d.month))
    out: list[dict[str, Any]] = []
    for y, m in pares:
        desde, ate = _month_bounds_ym(y, m)
        out.append(
            {
                "year": y,
                "month": m,
                "label": _label_mes_curto(y, m),
                "desde": desde,
                "ate": ate,
            }
        )
    return out


def _variacao_pct(atual: float, anterior: float) -> float | None:
    if anterior <= 0:
        return None if atual <= 0 else None  # tratado como "novo" na view
    return round(100.0 * (atual - anterior) / anterior, 1)


def _agrupa_buckets_com_margem(
    agg: list[dict],
    meta: dict[str, dict],
    itens_dims: list[dict[str, str]],
    ativos: dict[str, list[str]],
    modo: str,
    vazio_modo: str,
) -> dict[str, dict]:
    buckets: dict[str, dict] = {}
    for r, dims in zip(agg, itens_dims):
        if not _passa_filtros(dims, ativos):
            continue
        chave = dims.get(modo) or vazio_modo
        pid = str(r.get("produto_id_externo") or "")
        m = meta.get(pid) or {}
        qtd = float(r.get("qtd") or 0)
        qtd_saco = float(r.get("qtd_saco") if r.get("qtd_saco") is not None else qtd)
        qtd_custo = float(r.get("qtd_custo") if r.get("qtd_custo") is not None else qtd)
        valor = float(r.get("valor") or 0)
        custo_u = float(m.get("custo") or 0)
        custo_linha = round(custo_u * qtd_custo, 2)
        b = buckets.setdefault(
            chave,
            {
                "grupo": chave,
                "qtd": 0.0,
                "qtd_saco": 0.0,
                "qtd_custo": 0.0,
                "valor": 0.0,
                "custo": 0.0,
                "itens": 0,
                "skus_sem_custo": 0,
            },
        )
        b["qtd"] += qtd
        b["qtd_saco"] += qtd_saco
        b["qtd_custo"] += qtd_custo
        b["valor"] += valor
        b["custo"] += custo_linha
        b["itens"] += 1
        if custo_u <= 0:
            b["skus_sem_custo"] += 1
    return buckets


def _finalize_grupo_rows(
    buckets: dict[str, dict],
    *,
    ordenar: str = "valor",
    ord_dir: str = "desc",
    min_valor: float | None = None,
    margem_pct_min: float | None = None,
    margem_pct_max: float | None = None,
    so_sem_custo: bool = False,
    limiar_alerta_valor: float = 500.0,
    limiar_alerta_margem_pct: float = 15.0,
) -> tuple[list[dict], dict[str, float]]:
    raw_rows: list[dict] = []
    for b in buckets.values():
        valor = round(float(b["valor"]), 2)
        custo = round(float(b["custo"]), 2)
        margem_rs = round(valor - custo, 2)
        qtd = round(float(b["qtd"]), 3)
        qtd_ticket = float(b.get("qtd_custo") or b["qtd"] or 0)
        margem_pct = round(100.0 * margem_rs / valor, 1) if valor else 0.0
        ticket = round(valor / qtd_ticket, 2) if qtd_ticket else 0.0
        if min_valor is not None and valor < min_valor:
            continue
        if margem_pct_min is not None and margem_pct < margem_pct_min:
            continue
        if margem_pct_max is not None and margem_pct > margem_pct_max:
            continue
        if so_sem_custo and int(b.get("skus_sem_custo") or 0) <= 0:
            continue
        alerta = valor >= limiar_alerta_valor and margem_pct < limiar_alerta_margem_pct
        raw_rows.append(
            {
                "grupo": b["grupo"],
                "qtd": qtd,
                "qtd_saco": round(float(b.get("qtd_saco") or 0), 3),
                "valor": valor,
                "custo": custo,
                "margem_rs": margem_rs,
                "margem_pct": margem_pct,
                "ticket": ticket,
                "skus": int(b["itens"]),
                "skus_sem_custo": int(b.get("skus_sem_custo") or 0),
                "alerta": alerta,
            }
        )
    total_v = sum(r["valor"] for r in raw_rows) or 1.0
    total_m = sum(r["margem_rs"] for r in raw_rows) or 1.0
    skus_sem = sum(r["skus_sem_custo"] for r in raw_rows)
    for r in raw_rows:
        r["pct_margem"] = round(100.0 * r["margem_rs"] / total_m, 1) if total_m else 0.0

    rev = (ord_dir or "desc").strip().lower() != "asc"
    if ordenar == "pct_margem":
        raw_rows.sort(key=lambda x: x["pct_margem"], reverse=rev)
    elif ordenar == "margem_pct":
        raw_rows.sort(key=lambda x: x["margem_pct"], reverse=rev)
    elif ordenar == "margem_rs":
        raw_rows.sort(key=lambda x: x["margem_rs"], reverse=rev)
    elif ordenar == "ticket":
        raw_rows.sort(key=lambda x: x["ticket"], reverse=rev)
    elif ordenar == "qtd":
        raw_rows.sort(key=lambda x: x["qtd"], reverse=rev)
    elif ordenar == "grupo":
        raw_rows.sort(key=lambda x: (x["grupo"] or "").casefold(), reverse=rev)
    else:
        raw_rows.sort(key=lambda x: x["valor"], reverse=rev)

    out: list[dict] = []
    for i, r in enumerate(raw_rows, start=1):
        out.append(
            {
                "pos": i,
                "grupo": r["grupo"],
                "qtd": r["qtd"],
                "qtd_saco": r["qtd_saco"],
                "valor": r["valor"],
                "custo": r["custo"],
                "margem_rs": r["margem_rs"],
                "margem_pct": r["margem_pct"],
                "ticket": r["ticket"],
                "skus": r["skus"],
                "skus_sem_custo": r["skus_sem_custo"],
                "pct": round(100.0 * r["valor"] / total_v, 1),
                "pct_margem": r["pct_margem"],
                "alerta": r["alerta"],
            }
        )
    totais = {
        "valor": round(sum(r["valor"] for r in out), 2),
        "margem_rs": round(sum(r["margem_rs"] for r in out), 2),
        "custo": round(sum(r["custo"] for r in out), 2),
        "skus_sem_custo": skus_sem,
    }
    return out, totais


def vendas_por_grupo_relatorio(
    desde: datetime,
    ate: datetime,
    *,
    agrupar: str = "categoria",
    categoria: object = None,
    subcategoria: object = None,
    subcategoria_2: object = None,
    subcategoria_3: object = None,
    subcategoria_4: object = None,
    fornecedor: object = None,
    deposito: str | None = None,
    ordenar: str = "valor",
    ord_dir: str = "desc",
    min_valor: float | None = None,
    margem_pct_min: float | None = None,
    margem_pct_max: float | None = None,
    so_sem_custo: bool = False,
    visao_familia: str = "saco",
) -> tuple[list[dict], dict]:
    """Agrupa vendas por uma dimensão; filtros AND entre níveis (OR no nível)."""
    modo = _modo_agrupar(agrupar)
    filtros = _norm_filtros_kwargs(
        categoria=categoria,
        subcategoria=subcategoria,
        subcategoria_2=subcategoria_2,
        subcategoria_3=subcategoria_3,
        subcategoria_4=subcategoria_4,
    )
    agg = _agg_itens_por_produto(desde, ate, deposito=deposito)
    from produtos.relatorios_familia_util import aplicar_visao_familia

    agg = aplicar_visao_familia(agg, visao_familia)
    pids = [str(r["produto_id_externo"]) for r in agg]
    meta = mapa_produtos_meta(pids)

    itens_dims: list[dict[str, str]] = []
    for r in agg:
        m = meta.get(str(r["produto_id_externo"])) or {}
        itens_dims.append(_meta_dims(m))

    ativos: dict[str, list[str]] = {}
    listas: dict[str, list[str]] = {}
    base_dims = itens_dims
    for campo, lista_key, vazio in _DIMS_CATALOGO:
        valores = sorted({d.get(campo) or vazio for d in base_dims}, key=lambda x: x.casefold())
        listas[lista_key] = valores
        escolhidos = _escolher_rotulos(valores, filtros.get(campo))
        ativos[campo] = escolhidos
        if escolhidos:
            base_dims = [d for d in base_dims if _match_rotulos(d.get(campo), escolhidos)]

    valores_forn = sorted(
        {(d.get("fornecedor") or _FORNECEDOR_VAZIO) for d in base_dims},
        key=lambda x: x.casefold(),
    )
    listas["fornecedores"] = valores_forn
    escolhidos_forn = _escolher_rotulos(valores_forn, fornecedor)
    ativos["fornecedor"] = escolhidos_forn

    vazio_modo = _vazio_agrupar(modo)
    buckets = _agrupa_buckets_com_margem(agg, meta, itens_dims, ativos, modo, vazio_modo)
    rows, totais = _finalize_grupo_rows(
        buckets,
        ordenar=ordenar,
        ord_dir=ord_dir,
        min_valor=min_valor,
        margem_pct_min=margem_pct_min,
        margem_pct_max=margem_pct_max,
        so_sem_custo=so_sem_custo,
    )
    return rows, {
        "agrupar": modo,
        "col_grupo": _label_agrupar(modo),
        "ordenar": ordenar,
        "totais": totais,
        **listas,
        **ativos,
    }


def vendas_grupo_comparativo_meses(
    meses: list[dict[str, Any]],
    *,
    agrupar: str = "categoria",
    deposito: str | None = None,
    categoria: object = None,
    subcategoria: object = None,
    subcategoria_2: object = None,
    subcategoria_3: object = None,
    subcategoria_4: object = None,
    fornecedor: object = None,
    ordenar: str = "valor",
    ord_dir: str = "desc",
    min_valor: float | None = None,
    margem_pct_min: float | None = None,
    margem_pct_max: float | None = None,
    so_sem_custo: bool = False,
    visao_familia: str = "saco",
) -> tuple[list[dict], dict]:
    """Tabela larga: um registro por grupo com colunas por mês + variações %."""
    if not meses:
        return [], {"meses": [], "col_grupo": _label_agrupar(_modo_agrupar(agrupar))}
    por_mes: list[dict[str, dict]] = []
    listas_acum: dict[str, list[str]] = {}
    ativos_acum: dict[str, list[str]] = {}
    modo = _modo_agrupar(agrupar)

    for mes in meses:
        rows, meta = vendas_por_grupo_relatorio(
            mes["desde"],
            mes["ate"],
            agrupar=modo,
            deposito=deposito,
            categoria=categoria,
            subcategoria=subcategoria,
            subcategoria_2=subcategoria_2,
            subcategoria_3=subcategoria_3,
            subcategoria_4=subcategoria_4,
            fornecedor=fornecedor,
            ordenar="valor",
            min_valor=None,
            margem_pct_min=None,
            margem_pct_max=None,
            so_sem_custo=False,
            visao_familia=visao_familia,
        )
        por_mes.append({r["grupo"]: r for r in rows})
        for k, v in meta.items():
            if k.endswith("s") and isinstance(v, list) and k in (
                "categorias",
                "subcategorias",
                "subcategorias_2",
                "subcategorias_3",
                "subcategorias_4",
                "fornecedores",
            ):
                cur = set(listas_acum.get(k) or [])
                cur.update(v)
                listas_acum[k] = sorted(cur, key=lambda x: x.casefold())
        for c, _l, _v in _DIMS_CATALOGO:
            if meta.get(c):
                ativos_acum[c] = list(meta.get(c) or [])
        if meta.get("fornecedor"):
            ativos_acum["fornecedor"] = list(meta.get("fornecedor") or [])

    grupos = sorted(
        {g for m in por_mes for g in m.keys()},
        key=lambda x: x.casefold(),
    )
    out: list[dict] = []
    for grupo in grupos:
        celulas: list[dict[str, Any]] = []
        prev_v = prev_m = None
        for i, mes in enumerate(meses):
            r = por_mes[i].get(grupo)
            valor = float(r["valor"]) if r else 0.0
            margem = float(r["margem_rs"]) if r else 0.0
            var_v = _variacao_pct(valor, prev_v) if prev_v is not None else None
            var_m = _variacao_pct(margem, prev_m) if prev_m is not None else None
            celulas.append(
                {
                    "label": mes["label"],
                    "valor": round(valor, 2),
                    "margem_rs": round(margem, 2),
                    "margem_pct": r["margem_pct"] if r else 0.0,
                    "var_venda_pct": var_v,
                    "var_margem_pct": var_m,
                    "novo_venda": prev_v is not None and prev_v <= 0 and valor > 0,
                    "novo_margem": prev_m is not None and prev_m <= 0 and margem > 0,
                }
            )
            prev_v, prev_m = valor, margem
        v0 = celulas[0]["valor"] if celulas else 0.0
        vN = celulas[-1]["valor"] if celulas else 0.0
        m0 = celulas[0]["margem_rs"] if celulas else 0.0
        mN = celulas[-1]["margem_rs"] if celulas else 0.0
        row = {
            "grupo": grupo,
            "meses": celulas,
            "var_total_venda_pct": _variacao_pct(vN, v0) if len(celulas) >= 2 else None,
            "var_total_margem_pct": _variacao_pct(mN, m0) if len(celulas) >= 2 else None,
            "valor_ultimo": vN,
            "margem_ultimo": mN,
        }
        if min_valor is not None and vN < min_valor:
            continue
        ult = por_mes[-1].get(grupo)
        if ult:
            mp = ult["margem_pct"]
            if margem_pct_min is not None and mp < margem_pct_min:
                continue
            if margem_pct_max is not None and mp > margem_pct_max:
                continue
            if so_sem_custo and ult.get("skus_sem_custo", 0) <= 0:
                continue
        out.append(row)

    rev = (ord_dir or "desc").strip().lower() != "asc"
    if ordenar == "margem_rs":
        out.sort(key=lambda x: x["margem_ultimo"], reverse=rev)
    elif ordenar == "margem_pct":
        out.sort(
            key=lambda x: (por_mes[-1].get(x["grupo"]) or {}).get("margem_pct", 0),
            reverse=rev,
        )
    elif ordenar == "qtd":
        out.sort(
            key=lambda x: (por_mes[-1].get(x["grupo"]) or {}).get("qtd", 0),
            reverse=rev,
        )
    elif ordenar == "ticket":
        out.sort(
            key=lambda x: (por_mes[-1].get(x["grupo"]) or {}).get("ticket", 0),
            reverse=rev,
        )
    elif ordenar == "pct_margem":
        out.sort(
            key=lambda x: (por_mes[-1].get(x["grupo"]) or {}).get("pct_margem", 0),
            reverse=rev,
        )
    elif ordenar == "grupo":
        out.sort(key=lambda x: (x["grupo"] or "").casefold(), reverse=rev)
    else:
        out.sort(key=lambda x: x["valor_ultimo"], reverse=rev)
    for i, r in enumerate(out, start=1):
        r["pos"] = i
    labels = [m["label"] for m in meses]
    return out, {
        "agrupar": modo,
        "col_grupo": _label_agrupar(modo),
        "ordenar": ordenar,
        "meses": labels,
        **listas_acum,
        **ativos_acum,
    }


def vendas_por_grupo(
    desde: datetime, ate: datetime, deposito: str | None = None
) -> list[dict]:
    """Contrato legado: agrupamento por categoria devolve somente a lista."""
    rows, _meta = vendas_por_grupo_relatorio(
        desde, ate, agrupar="categoria", deposito=deposito
    )
    return rows


def receita_categorias_pdv(
    data_ini: date,
    data_fim: date,
    *,
    deposito: str | None = None,
    top: int = 6,
) -> dict[str, Any]:
    """Faturamento PDV por categoria do cadastro (top + Outros)."""
    desde = datetime.combine(data_ini, time.min)
    ate = datetime.combine(data_fim, time(23, 59, 59))
    desde, ate = _aware_bounds(desde, ate)
    raw = vendas_por_grupo(desde, ate, deposito=deposito)
    rows = list(raw[0] if isinstance(raw, tuple) else (raw or []))
    total = float(sum(float(r.get("valor") or 0) for r in rows))
    if total <= 0:
        return {"ok": True, "total": 0.0, "fatias": []}
    top_n = max(1, int(top or 6))
    head = rows[:top_n]
    resto = sum(float(r.get("valor") or 0) for r in rows[top_n:])
    fatias: list[dict[str, Any]] = []
    for r in head:
        val = round(float(r.get("valor") or 0), 2)
        if val <= 0:
            continue
        fatias.append(
            {
                "nome": str(r.get("grupo") or "Sem categoria"),
                "valor": val,
                "pct": round(100.0 * val / total, 1),
            }
        )
    if resto > 0.005:
        fatias.append(
            {
                "nome": "Outros",
                "valor": round(resto, 2),
                "pct": round(100.0 * resto / total, 1),
            }
        )
    return {"ok": True, "total": round(total, 2), "fatias": fatias}


def vendas_por_marca(
    desde: datetime,
    ate: datetime,
    *,
    ordenar: str = "valor",
    visao_familia: str = "saco",
) -> list[dict]:
    """Faturamento e quantidade agrupados pela marca do cadastro (Agro/overlay/Mongo)."""
    agg = _agg_itens_por_produto(desde, ate)
    from produtos.relatorios_familia_util import aplicar_visao_familia

    agg = aplicar_visao_familia(agg, visao_familia)
    pids = [str(r["produto_id_externo"]) for r in agg]
    meta = mapa_produtos_meta(pids)
    buckets: dict[str, dict] = {}
    for r in agg:
        pid = str(r["produto_id_externo"])
        marca_raw = (meta.get(pid) or {}).get("marca") or "Sem marca"
        marca = str(marca_raw).strip() or "Sem marca"
        key = marca.casefold()
        b = buckets.setdefault(
            key, {"marca": marca, "qtd": 0.0, "qtd_saco": 0.0, "valor": 0.0, "itens": 0}
        )
        b["qtd"] += float(r["qtd"] or 0)
        b["qtd_saco"] += float(r.get("qtd_saco") if r.get("qtd_saco") is not None else r.get("qtd") or 0)
        b["valor"] += float(r["valor"] or 0)
        b["itens"] += 1
    sort_key = "qtd" if ordenar == "qtd" else "valor"
    rows = sorted(buckets.values(), key=lambda x: x[sort_key], reverse=True)
    total_valor = sum(x["valor"] for x in rows) or 1.0
    out = []
    for i, r in enumerate(rows, start=1):
        out.append(
            {
                "pos": i,
                "marca": r["marca"],
                "qtd": round(r["qtd"], 3),
                "qtd_saco": round(r["qtd_saco"], 3),
                "valor": round(r["valor"], 2),
                "skus": r["itens"],
                "pct": round(100.0 * r["valor"] / total_valor, 1),
            }
        )
    return out


def curva_abc(
    desde: datetime,
    ate: datetime,
    *,
    todos: bool = False,
    lim_tela: int = 500,
    categoria: str | None = None,
    subcategoria: str | None = None,
    subcategoria_2: str | None = None,
    subcategoria_3: str | None = None,
    subcategoria_4: str | None = None,
    visao_familia: str = "saco",
) -> tuple[list[dict], dict]:
    """
    Classifica produtos do período (ou de um recorte cat/sub 1–4).
    Por padrão mostra só os primeiros ``lim_tela``; com ``todos=True`` lista inteira.
    % e classes usam o faturamento **total** do recorte.
    """
    facetas, rows = facetas_categoria_sub(
        desde,
        ate,
        categoria=categoria,
        subcategoria=subcategoria,
        subcategoria_2=subcategoria_2,
        subcategoria_3=subcategoria_3,
        subcategoria_4=subcategoria_4,
        ordenar="valor",
        sentido="mais",
        somar_familia=True,
        visao_familia=visao_familia,
    )
    total_bruto = sum(r["valor"] for r in rows)
    total = total_bruto or 1.0
    acum = 0.0
    out: list[dict] = []
    for i, r in enumerate(rows, start=1):
        acum += r["valor"]
        pct_acum = 100.0 * acum / total
        if pct_acum <= 80.0:
            classe = "A"
        elif pct_acum <= 95.0:
            classe = "B"
        else:
            classe = "C"
        out.append(
            {
                **r,
                "pos": i,
                "pct": round(100.0 * r["valor"] / total, 2),
                "pct_acum": round(pct_acum, 2),
                "classe": classe,
            }
        )
    n_total = len(out)
    lim = max(1, int(lim_tela or 500))
    truncado = (not todos) and n_total > lim
    mostrar = out if todos else out[:lim]
    ativos = [
        facetas.get(c)
        for c, _l, _v in _DIMS_CATALOGO
        if _as_filtro_lista(facetas.get(c))
    ]
    if len(ativos) >= 2:
        recorte = "filtros"
    elif ativos:
        recorte = "filtro"
    else:
        recorte = "período"
    return mostrar, {
        "total_periodo": round(total_bruto, 2),
        "n_total": n_total,
        "n_tela": len(mostrar),
        "truncado": truncado,
        "todos": bool(todos),
        "recorte": recorte,
        **facetas,
    }



def margem_produtos(
    desde: datetime,
    ate: datetime,
    *,
    ordenar: str = "margem_rs",
    limite: int = 100,
    categoria: str | None = None,
    subcategoria: str | None = None,
    subcategoria_2: str | None = None,
    subcategoria_3: str | None = None,
    subcategoria_4: str | None = None,
    rows: list[dict] | None = None,
) -> list[dict]:
    if rows is None:
        rows = ranking_produtos(
            desde,
            ate,
            ordenar="valor",
            sentido="mais",
            limite=limite,
            categoria=categoria,
            subcategoria=subcategoria,
            subcategoria_2=subcategoria_2,
            subcategoria_3=subcategoria_3,
            subcategoria_4=subcategoria_4,
        )
    else:
        rows = limitar_ranking(list(rows), limite)
    # custo já veio em mapa_produtos_meta no ranking; reaproveita se presente
    out = []
    for r in rows:
        custo_u = float(r.get("custo") or 0)
        if not custo_u:
            # fallback — ranking antigo sem custo no row
            custo_u = 0.0
        custo_tot = round(custo_u * r["qtd"], 2)
        margem_rs = round(r["valor"] - custo_tot, 2)
        margem_pct = round(100.0 * margem_rs / r["valor"], 1) if r["valor"] else 0.0
        out.append(
            {
                **r,
                "custo_unit": round(custo_u, 2),
                "custo_total": custo_tot,
                "margem_rs": margem_rs,
                "margem_pct": margem_pct,
            }
        )
    key = "margem_pct" if ordenar == "margem_pct" else "margem_rs"
    out.sort(key=lambda x: x[key], reverse=True)
    for i, r in enumerate(out, start=1):
        r["pos"] = i
    return out


def vendas_por_operador(desde: datetime, ate: datetime) -> list[dict]:
    from django.db.models import Count

    from produtos.models import VendaAgro

    qs = (
        VendaAgro.objects.filter(
            devolvida_em__isnull=True,
            criado_em__gte=desde,
            criado_em__lte=ate,
        )
        .values("usuario_registro")
        .annotate(total=Sum("total"), frete=Sum("frete"), n=Count("id"))
        .order_by("-total")
    )
    out = []
    for i, r in enumerate(qs, start=1):
        op = (r["usuario_registro"] or "").strip() or "(sem operador)"
        total = float(r["total"] or 0)
        frete = float(r["frete"] or 0)
        out.append(
            {
                "pos": i,
                "operador": op,
                "vendas": int(r["n"] or 0),
                "total": round(total, 2),
                "frete": round(frete, 2),
                "ticket": round(total / r["n"], 2) if r["n"] else 0.0,
            }
        )
    return out


def ranking_clientes(
    desde: datetime,
    ate: datetime,
    *,
    ordenar: str = "valor",
    limite: int = 100,
) -> list[dict]:
    from django.db.models import Count
    from produtos.models import VendaAgro

    qs = (
        VendaAgro.objects.filter(
            devolvida_em__isnull=True,
            criado_em__gte=desde,
            criado_em__lte=ate,
        )
        .exclude(Q(cliente_nome="") & Q(cliente_documento="") & Q(cliente_id_erp=""))
        .values("cliente_nome", "cliente_documento", "cliente_id_erp")
        .annotate(total=Sum("total"), n=Count("id"))
    )
    order = "-total" if ordenar != "qtd" else "-n"
    rows = list(qs.order_by(order)[: max(1, min(500, int(limite)))])
    out = []
    for i, r in enumerate(rows, start=1):
        nome = (r["cliente_nome"] or "").strip() or "(sem nome)"
        doc = (r["cliente_documento"] or "").strip()
        total = float(r["total"] or 0)
        n = int(r["n"] or 0)
        out.append(
            {
                "pos": i,
                "cliente": nome,
                "documento": doc,
                "vendas": n,
                "total": round(total, 2),
                "ticket": round(total / n, 2) if n else 0.0,
            }
        )
    return out


def formas_pagamento(desde: datetime, ate: datetime) -> list[dict]:
    from produtos.models import VendaAgro

    buckets: dict[str, float] = {}
    n_por: dict[str, int] = {}
    qs = VendaAgro.objects.filter(
        devolvida_em__isnull=True,
        criado_em__gte=desde,
        criado_em__lte=ate,
    ).only("forma_pagamento", "pagamentos_json", "total")
    for v in qs.iterator(chunk_size=800):
        pagos = v.pagamentos_json
        if isinstance(pagos, list) and pagos:
            for p in pagos:
                if not isinstance(p, dict):
                    continue
                forma = str(p.get("forma") or p.get("Forma") or "Outros").strip() or "Outros"
                try:
                    val = float(p.get("valor") or p.get("Valor") or 0)
                except (TypeError, ValueError):
                    val = 0.0
                buckets[forma] = buckets.get(forma, 0.0) + val
                n_por[forma] = n_por.get(forma, 0) + 1
        else:
            forma = (v.forma_pagamento or "").strip() or "Outros"
            try:
                val = float(v.total or 0)
            except (TypeError, ValueError):
                val = 0.0
            buckets[forma] = buckets.get(forma, 0.0) + val
            n_por[forma] = n_por.get(forma, 0) + 1
    total = sum(buckets.values()) or 1.0
    rows = sorted(buckets.items(), key=lambda x: x[1], reverse=True)
    out = []
    for i, (forma, valor) in enumerate(rows, start=1):
        out.append(
            {
                "pos": i,
                "forma": forma,
                "vendas": n_por.get(forma, 0),
                "total": round(valor, 2),
                "pct": round(100.0 * valor / total, 1),
            }
        )
    return out


def comparativo_periodos(
    desde_a: datetime,
    ate_a: datetime,
    desde_b: datetime,
    ate_b: datetime,
) -> dict[str, Any]:
    from django.db.models import Count
    from produtos.models import VendaAgro

    def _tot(d0, d1):
        agg = VendaAgro.objects.filter(
            devolvida_em__isnull=True,
            criado_em__gte=d0,
            criado_em__lte=d1,
        ).aggregate(total=Sum("total"), n=Count("id"))
        itens = _agg_itens_por_produto(d0, d1)
        qtd = sum(x["qtd"] for x in itens)
        valor = sum(x["valor"] for x in itens)
        return {
            "vendas": int(agg["n"] or 0),
            "faturamento": round(float(agg["total"] or 0), 2),
            "itens": round(float(qtd), 3),
            "itens_rs": round(float(valor), 2),
        }

    a = _tot(desde_a, ate_a)
    b = _tot(desde_b, ate_b)

    def _var(na, nb):
        if not nb:
            return None if not na else 100.0
        return round(100.0 * (na - nb) / nb, 1)

    return {
        "a": a,
        "b": b,
        "var": {
            "vendas": _var(a["vendas"], b["vendas"]),
            "faturamento": _var(a["faturamento"], b["faturamento"]),
            "itens": _var(a["itens"], b["itens"]),
            "itens_rs": _var(a["itens_rs"], b["itens_rs"]),
        },
    }


def comissao_estimada(desde: datetime, ate: datetime, *, limite: int = 200) -> list[dict]:
    rows = ranking_produtos(desde, ate, ordenar="valor", sentido="mais", limite=limite)
    meta = mapa_produtos_meta([r["produto_id"] for r in rows])
    # enriquecer comissão via mongo se faltou
    missing_comissao = [
        r["produto_id"]
        for r in rows
        if (meta.get(r["produto_id"]) or {}).get("comissao_pct") is None
        and (meta.get(r["produto_id"]) or {}).get("comissao_rs") is None
    ]
    if missing_comissao:
        meta.update(_mapa_meta_mongo(missing_comissao[:800]))
    out = []
    for r in rows:
        m = meta.get(r["produto_id"]) or {}
        pct = m.get("comissao_pct")
        rs_u = m.get("comissao_rs")
        com_pct = round(r["valor"] * (float(pct) / 100.0), 2) if pct else 0.0
        com_rs = round(r["qtd"] * float(rs_u), 2) if rs_u else 0.0
        total_com = round(com_pct + com_rs, 2)
        out.append(
            {
                **r,
                "comissao_pct": pct if pct is not None else "",
                "comissao_rs_unit": rs_u if rs_u is not None else "",
                "comissao_estimada": total_com,
            }
        )
    out.sort(key=lambda x: x["comissao_estimada"], reverse=True)
    for i, r in enumerate(out, start=1):
        r["pos"] = i
    return out


def giro_e_parado(*, dias_giro: int = 30, dias_parado: int = 90, limite: int = 150) -> dict:
    from produtos.dashboard_estoque_financeiro_util import (
        obter_estoque_parado_90d,
        obter_top_giro_30d,
    )
    from produtos.models import ItemVendaAgro

    # funções existentes usam 30/90 fixos — reutilizamos e documentamos
    giro = obter_top_giro_30d(limite)
    parado, total_parado = obter_estoque_parado_90d(limite)
    pids = {
        str(x.get("produto_id") or "").strip()
        for x in list(giro) + list(parado)
        if str(x.get("produto_id") or "").strip()
    }
    ultimas_vendas: dict[str, datetime] = {}
    if pids:
        qs_ult = (
            ItemVendaAgro.objects.filter(
                produto_id_externo__in=list(pids),
                venda__devolvida_em__isnull=True,
            )
            .values("produto_id_externo")
            .annotate(ultima_venda=Max("venda__criado_em"))
        )
        ultimas_vendas = {
            str(r["produto_id_externo"] or "").strip(): r["ultima_venda"]
            for r in qs_ult
            if str(r["produto_id_externo"] or "").strip()
        }
    return {
        "giro": [
            {
                "pos": i,
                "produto_id": g["produto_id"],
                "nome": g["nome"],
                "qtd": round(g["total_vendido"], 3),
                "valor": round(g["receita_gerada"], 2),
                "ultima_venda": ultimas_vendas.get(str(g["produto_id"] or "").strip()),
            }
            for i, g in enumerate(giro, start=1)
        ],
        "parado": [
            {
                "pos": i,
                "produto_id": p["produto_id"],
                "nome": p["nome"],
                "estoque": p["estoque_atual"],
                "custo": p["custo"],
                "valor_parado": p["valor_parado"],
                "ultima_venda": ultimas_vendas.get(str(p["produto_id"] or "").strip()),
            }
            for i, p in enumerate(parado, start=1)
        ],
        "total_parado": total_parado,
        "dias_giro": dias_giro,
        "dias_parado": dias_parado,
    }


def ruptura_estoque(*, dias_venda: int = 30, limite: int = 150) -> list[dict]:
    """Produtos com venda recente e saldo C+V zerado."""
    from produtos.dashboard_estoque_financeiro_util import _pids_vendidos_desde
    from produtos.estoque_saldo_agro_util import mapa_saldos_operacionais_agro
    from produtos.views import obter_conexao_mongo

    vendidos = list(_pids_vendidos_desde(dias_venda))
    if not vendidos:
        return []
    client, db = obter_conexao_mongo()
    meta = mapa_produtos_meta(vendidos[:2000])
    out: list[dict] = []
    for i in range(0, len(vendidos), 600):
        slice_ids = vendidos[i : i + 600]
        saldos = mapa_saldos_operacionais_agro(slice_ids, db=db, client=client)
        for pid in slice_ids:
            s = saldos.get(pid) or {}
            estoque = float(s.get("saldo_centro") or 0) + float(s.get("saldo_vila") or 0)
            if estoque > 0.0001:
                continue
            m = meta.get(pid) or {}
            out.append(
                {
                    "produto_id": pid,
                    "codigo": m.get("codigo") or "",
                    "nome": m.get("nome") or pid,
                    "categoria": m.get("categoria") or "Sem categoria",
                    "estoque": 0.0,
                }
            )
            if len(out) >= limite:
                break
        if len(out) >= limite:
            break
    for i, r in enumerate(out, start=1):
        r["pos"] = i
    return out


def montar_xlsx(
    titulo: str,
    headers: list[str],
    rows: list[list[Any]],
    *,
    subtitulo: str = "",
) -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = "Relatório"[:31]
    fill = PatternFill("solid", fgColor="1E293B")
    font_h = Font(bold=True, color="FFFFFF")
    ws.append([titulo])
    ws["A1"].font = Font(bold=True, size=14)
    if subtitulo:
        ws.append([subtitulo])
    ws.append([])
    start = ws.max_row + 1
    ws.append(headers)
    for col, _ in enumerate(headers, start=1):
        cell = ws.cell(row=start, column=col)
        cell.fill = fill
        cell.font = font_h
        cell.alignment = Alignment(horizontal="center")
    for row in rows:
        ws.append(list(row))
    for col in range(1, len(headers) + 1):
        ws.column_dimensions[get_column_letter(col)].width = 16
    ws.column_dimensions["A"].width = 8
    if len(headers) > 2:
        ws.column_dimensions["C"].width = 36
    bio = BytesIO()
    wb.save(bio)
    return bio.getvalue()


def xlsx_http_response(nome_arquivo: str, content: bytes) -> HttpResponse:
    resp = HttpResponse(
        content,
        content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
    resp["Content-Disposition"] = f'attachment; filename="{nome_arquivo}"'
    return resp


def fmt_brl(v: float | Decimal | None) -> str:
    try:
        n = float(v or 0)
    except (TypeError, ValueError):
        n = 0.0
    s = f"{n:,.2f}"
    return "R$ " + s.replace(",", "X").replace(".", ",").replace("X", ".")


def fmt_data_curta(v: datetime | date | None) -> str:
    if not v:
        return "-"
    if isinstance(v, datetime):
        try:
            v = timezone.localtime(v)
        except Exception:
            pass
        v = v.date()
    return v.strftime("%d/%m/%Y")


def _wa_url_digits(raw: str | None) -> tuple[str, str]:
    """Retorna (digitos_exibicao, url wa.me) ou ('', '')."""
    from produtos.cliente_whatsapp_util import extrair_whatsapp_digits

    d = extrair_whatsapp_digits(raw)
    if len(d) < 10:
        return "", ""
    if d.startswith("55") and len(d) >= 12:
        return d, f"https://wa.me/{d}"
    return d, f"https://wa.me/55{d}"


def _chave_cliente_venda(cid: str, doc: str, nome: str) -> str:
    cid = (cid or "").strip()
    doc = (doc or "").strip()
    nome = (nome or "").strip()
    if cid:
        return f"id:{cid}"
    if doc:
        return f"doc:{doc}"
    return f"nome:{(nome or '(sem nome)').casefold()}"


def _pids_filtrados_catalogo(
    pids: list[str],
    *,
    categoria: object = None,
    subcategoria: object = None,
    subcategoria_2: object = None,
    subcategoria_3: object = None,
    subcategoria_4: object = None,
) -> set[str]:
    filtros = _norm_filtros_kwargs(
        categoria=categoria,
        subcategoria=subcategoria,
        subcategoria_2=subcategoria_2,
        subcategoria_3=subcategoria_3,
        subcategoria_4=subcategoria_4,
    )
    if not any(filtros.values()):
        return {str(p).strip() for p in pids if str(p).strip()}
    meta = mapa_produtos_meta(pids)
    ok: set[str] = set()
    for pid in pids:
        pid_s = str(pid or "").strip()
        if not pid_s:
            continue
        dims = _meta_dims(meta.get(pid_s) or {})
        if _passa_filtros(dims, filtros):
            ok.add(pid_s)
    return ok


def _enrich_clientes_whatsapp(rows: list[dict]) -> None:
    """Preenche whatsapp / whatsapp_url / cliente_agro_pk nas linhas (in-place)."""
    from produtos.models import ClienteAgro

    erp_ids: list[str] = []
    local_pks: list[int] = []
    docs: list[str] = []
    for r in rows:
        cid = str(r.get("cliente_id_erp") or "").strip()
        doc = str(r.get("documento") or "").strip()
        if cid.startswith("local:") or cid.startswith("agro:"):
            try:
                local_pks.append(int(cid.split(":", 1)[1]))
            except (TypeError, ValueError):
                pass
        elif cid:
            erp_ids.append(cid)
        if doc:
            docs.append(doc)

    by_erp: dict[str, Any] = {}
    by_pk: dict[int, Any] = {}
    by_doc: dict[str, Any] = {}

    def _index_cli(cli: Any) -> None:
        eid = (cli.externo_id or "").strip()
        if eid and eid not in by_erp:
            by_erp[eid] = cli
        by_pk[cli.pk] = cli
        d = (cli.cpf or "").strip()
        if d and d not in by_doc:
            by_doc[d] = cli

    if erp_ids:
        for cli in ClienteAgro.objects.filter(externo_id__in=list(set(erp_ids))).only(
            "pk", "externo_id", "cpf", "whatsapp", "nome"
        ):
            _index_cli(cli)
    if local_pks:
        for cli in ClienteAgro.objects.filter(pk__in=list(set(local_pks))).only(
            "pk", "externo_id", "cpf", "whatsapp", "nome"
        ):
            _index_cli(cli)
    missing_docs = [d for d in set(docs) if d not in by_doc]
    if missing_docs:
        for cli in ClienteAgro.objects.filter(cpf__in=missing_docs).only(
            "pk", "externo_id", "cpf", "whatsapp", "nome"
        ):
            _index_cli(cli)

    for r in rows:
        cli = None
        cid = str(r.get("cliente_id_erp") or "").strip()
        if cid.startswith("local:") or cid.startswith("agro:"):
            try:
                cli = by_pk.get(int(cid.split(":", 1)[1]))
            except (TypeError, ValueError):
                cli = None
        elif cid:
            cli = by_erp.get(cid)
        if cli is None:
            doc = str(r.get("documento") or "").strip()
            if doc:
                cli = by_doc.get(doc)
        digits, url = ("", "")
        pk = None
        if cli is not None:
            digits, url = _wa_url_digits(cli.whatsapp)
            pk = cli.pk
            if not (r.get("cliente") or "").strip() or r.get("cliente") == "(sem nome)":
                nome_cli = (cli.nome or "").strip()
                if nome_cli:
                    r["cliente"] = nome_cli
        r["whatsapp"] = digits
        r["whatsapp_url"] = url
        r["cliente_agro_pk"] = pk
        r["tem_whatsapp"] = bool(url)


def clientes_quem_comprou(
    desde: datetime,
    ate: datetime,
    *,
    produto_id: str | None = None,
    categoria: object = None,
    subcategoria: object = None,
    subcategoria_2: object = None,
    subcategoria_3: object = None,
    subcategoria_4: object = None,
    so_whatsapp: bool = False,
    ordenar: str = "ultima",
    limite: int = 500,
    historico_por_cliente: int = 8,
) -> dict[str, Any]:
    """
    Clientes que compraram produto e/ou categoria no período (VendaAgro).
    Uma linha por cliente; histórico recente do filtro em cada linha.
    """
    pid = str(produto_id or "").strip()
    filtros = _norm_filtros_kwargs(
        categoria=categoria,
        subcategoria=subcategoria,
        subcategoria_2=subcategoria_2,
        subcategoria_3=subcategoria_3,
        subcategoria_4=subcategoria_4,
    )
    tem_cat = any(bool(v) for v in filtros.values())
    if not pid and not tem_cat:
        return {
            "filtro_ok": False,
            "rows": [],
            "resumo": {
                "clientes": 0,
                "com_whatsapp": 0,
                "qtd": 0.0,
                "total": 0.0,
            },
            "produto_label": "",
            "pids": [],
        }

    qs = (
        _qs_itens(desde, ate)
        .exclude(
            Q(venda__cliente_nome="")
            & Q(venda__cliente_documento="")
            & Q(venda__cliente_id_erp="")
        )
        .select_related("venda")
    )
    if pid:
        from produtos.produto_id_alias_util import aliases_do_produto

        qs = qs.filter(produto_id_externo__in=list(aliases_do_produto(pid)) or [pid])

    if tem_cat:
        if pid:
            pids_cand = [pid]
        else:
            pids_cand = [
                str(x).strip()
                for x in qs.values_list("produto_id_externo", flat=True).distinct()[:8000]
                if str(x or "").strip()
            ]
        pids_ok = _pids_filtrados_catalogo(
            pids_cand,
            categoria=categoria,
            subcategoria=subcategoria,
            subcategoria_2=subcategoria_2,
            subcategoria_3=subcategoria_3,
            subcategoria_4=subcategoria_4,
        )
        if not pids_ok:
            return {
                "filtro_ok": True,
                "rows": [],
                "resumo": {
                    "clientes": 0,
                    "com_whatsapp": 0,
                    "qtd": 0.0,
                    "total": 0.0,
                },
                "produto_label": "",
                "pids": [],
            }
        qs = qs.filter(produto_id_externo__in=list(pids_ok))
        pids_usados = sorted(pids_ok)
    else:
        pids_usados = [pid]

    meta = mapa_produtos_meta(pids_usados)
    if pid and pid in meta:
        produto_label = str(meta[pid].get("nome") or pid)
    elif tem_cat:
        partes: list[str] = []
        for campo, _lista, _vazio in _DIMS_CATALOGO:
            vals = filtros.get(campo)
            if vals:
                partes.append(" + ".join(vals))
        produto_label = " · ".join(partes) if partes else "Categoria"
    else:
        produto_label = pid or ""

    hist_lim = max(1, min(20, int(historico_por_cliente or 8)))
    buckets: dict[str, dict[str, Any]] = {}
    hoje = timezone.localdate()

    for item in qs.iterator(chunk_size=800):
        venda = item.venda
        if venda is None:
            continue
        cid = (venda.cliente_id_erp or "").strip()
        doc = (venda.cliente_documento or "").strip()
        nome = (venda.cliente_nome or "").strip() or "(sem nome)"
        chave = _chave_cliente_venda(cid, doc, nome)
        try:
            qtd = float(item.quantidade or 0)
            valor = float(item.valor_total or 0)
        except (TypeError, ValueError):
            continue
        if qtd <= 0 and valor <= 0:
            continue
        dt = venda.criado_em
        pid_item = str(item.produto_id_externo or "").strip()
        nome_prod = (meta.get(pid_item) or {}).get("nome") or (item.descricao or pid_item)
        b = buckets.get(chave)
        if b is None:
            b = {
                "chave": chave,
                "cliente": nome,
                "documento": doc,
                "cliente_id_erp": cid,
                "qtd": 0.0,
                "total": 0.0,
                "vendas": 0,
                "venda_ids": set(),
                "ultima_em": None,
                "compras": [],
            }
            buckets[chave] = b
        b["qtd"] += qtd
        b["total"] += valor
        if venda.pk not in b["venda_ids"]:
            b["venda_ids"].add(venda.pk)
            b["vendas"] += 1
        if b["ultima_em"] is None or (dt and dt > b["ultima_em"]):
            b["ultima_em"] = dt
            if nome and nome != "(sem nome)":
                b["cliente"] = nome
            if doc:
                b["documento"] = doc
            if cid:
                b["cliente_id_erp"] = cid
        if len(b["compras"]) < hist_lim * 3:
            b["compras"].append(
                {
                    "em": dt,
                    "qtd": round(qtd, 3),
                    "valor": round(valor, 2),
                    "produto": nome_prod,
                    "produto_id": pid_item,
                }
            )

    rows: list[dict] = []
    for b in buckets.values():
        compras = sorted(
            b["compras"],
            key=lambda x: x["em"] or datetime.min.replace(tzinfo=timezone.utc),
            reverse=True,
        )[:hist_lim]
        for c in compras:
            c["em_fmt"] = fmt_data_curta(c.get("em"))
            c["valor_fmt"] = fmt_brl(c.get("valor"))
        ultima = b["ultima_em"]
        dias = None
        if ultima is not None:
            try:
                d_ult = timezone.localtime(ultima).date() if isinstance(ultima, datetime) else ultima
                dias = max(0, (hoje - d_ult).days)
            except Exception:
                dias = None
        rows.append(
            {
                "cliente": b["cliente"],
                "documento": b["documento"],
                "cliente_id_erp": b["cliente_id_erp"],
                "qtd": round(float(b["qtd"]), 3),
                "total": round(float(b["total"]), 2),
                "vendas": int(b["vendas"]),
                "ultima_em": ultima,
                "ultima_fmt": fmt_data_curta(ultima),
                "dias_desde": dias,
                "compras": compras,
                "whatsapp": "",
                "whatsapp_url": "",
                "tem_whatsapp": False,
                "cliente_agro_pk": None,
                "total_fmt": fmt_brl(b["total"]),
            }
        )

    _enrich_clientes_whatsapp(rows)

    if so_whatsapp:
        rows = [r for r in rows if r.get("tem_whatsapp")]

    ordenar = (ordenar or "ultima").strip().lower()
    if ordenar == "qtd":
        rows.sort(key=lambda r: float(r.get("qtd") or 0), reverse=True)
    elif ordenar == "valor":
        rows.sort(key=lambda r: float(r.get("total") or 0), reverse=True)
    else:
        rows.sort(
            key=lambda r: r.get("ultima_em") or datetime.min.replace(tzinfo=timezone.utc),
            reverse=True,
        )

    lim = max(1, min(2000, int(limite or 500)))
    rows = rows[:lim]
    for i, r in enumerate(rows, start=1):
        r["pos"] = i

    com_wa = sum(1 for r in rows if r.get("tem_whatsapp"))
    return {
        "filtro_ok": True,
        "rows": rows,
        "resumo": {
            "clientes": len(rows),
            "com_whatsapp": com_wa,
            "qtd": round(sum(float(r.get("qtd") or 0) for r in rows), 3),
            "total": round(sum(float(r.get("total") or 0) for r in rows), 2),
        },
        "produto_label": produto_label,
        "pids": pids_usados,
    }
