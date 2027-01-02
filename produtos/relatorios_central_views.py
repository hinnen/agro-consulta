"""Views da Central de Relatórios (além de validade/etiquetas)."""
from __future__ import annotations

import logging

from django.shortcuts import render
from django.views.decorators.http import require_GET

from produtos import relatorios_vendas_util as ru
from produtos import vendas_grupo_table as vgt
from produtos.relatorios_familia_util import aviso_visao_familia, parse_visao_familia


def _familia_da_tela(request) -> tuple[str, str]:
    visao = parse_visao_familia(request.GET.get("familia"))
    return visao, aviso_visao_familia(visao)

logger = logging.getLogger(__name__)


def _qs_export(request) -> str:
    q = request.GET.copy()
    q["export"] = "xlsx"
    # QueryDict.urlencode() preserva multi (categoria=Gato&categoria=Cachorro)
    return "?" + q.urlencode()


def _qs_get(q) -> str:
    """Serializa QueryDict preservando valores repetidos."""
    if not q:
        return "?"
    return "?" + q.urlencode()


def _qs_limpar_catalogo(request) -> str:
    """Remove categoria/sub 1–4 da query; mantém período, loja, agrupar, etc."""
    q = request.GET.copy()
    for key in (
        "categoria",
        "subcategoria",
        "subcategoria_2",
        "subcategoria_3",
        "subcategoria_4",
        "fornecedor",
    ):
        while key in q:
            del q[key]
    return "?" + q.urlencode() if q else "?"


def _periodo_filtros(request, padrao: str = "mes_atual") -> dict:
    return ru.parse_periodo_request(request, padrao=padrao)


def _extra_filtros_catalogo(facetas: dict, **extra) -> dict:
    out = {
        "categoria": list(facetas.get("categoria") or []),
        "categorias": facetas.get("categorias") or [],
        "subcategoria": list(facetas.get("subcategoria") or []),
        "subcategorias": facetas.get("subcategorias") or [],
        "subcategoria_2": list(facetas.get("subcategoria_2") or []),
        "subcategorias_2": facetas.get("subcategorias_2") or [],
        "subcategoria_3": list(facetas.get("subcategoria_3") or []),
        "subcategorias_3": facetas.get("subcategorias_3") or [],
        "subcategoria_4": list(facetas.get("subcategoria_4") or []),
        "subcategorias_4": facetas.get("subcategorias_4") or [],
        "fornecedor": list(facetas.get("fornecedor") or []),
        "fornecedores": facetas.get("fornecedores") or [],
    }
    out.update(extra)
    resumo: list[tuple[str, str]] = []
    for campo, rotulo in (
        ("categoria", "Categoria"),
        ("subcategoria", "Sub"),
        ("subcategoria_2", "Sub 2"),
        ("subcategoria_3", "Sub 3"),
        ("subcategoria_4", "Sub 4"),
        ("fornecedor", "Fornecedor"),
    ):
        vals = out.get(campo) or []
        if vals:
            resumo.append((rotulo, " + ".join(vals)))
    out["resumo_filtros_catalogo"] = resumo
    out["tem_filtro_catalogo"] = bool(resumo)
    return out


def _subtitulo_catalogo(base: str, facetas: dict) -> str:
    partes = [base]
    for campo, rotulo in (
        ("categoria", None),
        ("subcategoria", "sub"),
        ("subcategoria_2", "sub2"),
        ("subcategoria_3", "sub3"),
        ("subcategoria_4", "sub4"),
        ("fornecedor", "forn"),
    ):
        vals = ru._as_filtro_lista(facetas.get(campo))
        if not vals:
            continue
        texto = " + ".join(vals)
        partes.append(f"{rotulo} {texto}" if rotulo else texto)
    return " · ".join(partes)


def _kw_filtros_catalogo(facetas: dict) -> dict:
    return {
        "categoria": list(facetas.get("categoria") or []) or None,
        "subcategoria": list(facetas.get("subcategoria") or []) or None,
        "subcategoria_2": list(facetas.get("subcategoria_2") or []) or None,
        "subcategoria_3": list(facetas.get("subcategoria_3") or []) or None,
        "subcategoria_4": list(facetas.get("subcategoria_4") or []) or None,
    }



@require_GET
def relatorios_mais_vendidos(request):
    try:
        return _relatorios_mais_vendidos_impl(request)
    except Exception as exc:
        logger.exception("relatorios_mais_vendidos")
        if (request.GET.get("diag") or "") == "1":
            from django.http import HttpResponse

            return HttpResponse(
                f"ERRO relatorios_mais_vendidos: {type(exc).__name__}: {exc}",
                status=500,
                content_type="text/plain; charset=utf-8",
            )
        raise


def _relatorios_mais_vendidos_impl(request):
    f = _periodo_filtros(request)
    deposito = ru.parse_deposito_relatorio(request)
    ordenar = (request.GET.get("ordenar") or "valor").strip().lower()
    if ordenar not in ("valor", "qtd"):
        ordenar = "valor"
    sentido = (request.GET.get("sentido") or "mais").strip().lower()
    if sentido not in ("mais", "menos"):
        sentido = "mais"
    visao_familia, aviso_familia = _familia_da_tela(request)
    facetas, rows_all = ru.facetas_categoria_sub(
        f["desde"],
        f["ate_dt"],
        ordenar=ordenar,
        sentido=sentido,
        deposito=deposito,
        fornecedor=ru.filtros_fornecedor_request(request),
        somar_familia=True,
        visao_familia=visao_familia,
        **ru.filtros_catalogo_request(request),
    )
    rows = ru.limitar_ranking(rows_all, 100)
    headers = [
        "#", "Código GM", "Produto", "Fornecedor", "Categoria", "Sub", "Sub 2", "Sub 3", "Sub 4",
        "Qtd saco", "Qtd", "Ticket médio", "Total R$",
    ]
    sub_periodo = _subtitulo_catalogo(
        f"{f['label']} · {ru.rotulo_deposito_relatorio(deposito)}", facetas
    ) + " · " + aviso_familia
    if request.GET.get("export") == "xlsx":
        export_rows = ru.limitar_ranking(rows_all, 0)
        data = [
            [
                r["pos"], r["codigo"], r["nome"],
                r.get("fornecedor") or "Sem fornecedor",
                r.get("categoria") or "", r.get("subcategoria") or "",
                r.get("subcategoria_2") or "", r.get("subcategoria_3") or "",
                r.get("subcategoria_4") or "",
                r.get("qtd_saco", r["qtd"]), r["qtd"], r["ticket_medio"], r["valor"],
            ]
            for r in export_rows
        ]
        return ru.xlsx_http_response(
            "mais-vendidos.xlsx",
            ru.montar_xlsx("Produtos mais/menos vendidos", headers, data, subtitulo=sub_periodo),
        )
    total_qtd = round(sum(r["qtd"] for r in rows), 3)
    total_rs = round(sum(r["valor"] for r in rows), 2)
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Produtos mais vendidos",
            "eyebrow": "Ranking",
            "subtitulo": "Loja · valor ou quantidade · categorias e fornecedor. Depois Atualizar. " + aviso_familia,
            "filtros": f,
            "extra_filtros": _extra_filtros_catalogo(
                facetas,
                ordenar=ordenar,
                sentido=sentido,
                deposito=ru.deposito_ui_value(deposito),
                familia=visao_familia,
            ),
            "limpar_catalogo_qs": _qs_limpar_catalogo(request),
            "filtro_parcial": "mais_vendidos",
            "rel_help": "mais_vendidos",
            "headers": headers,
            "rows": [
                [
                    r["pos"], r["codigo"], r["nome"],
                    r.get("fornecedor") or "Sem fornecedor",
                    r.get("categoria") or "Sem categoria",
                    r.get("subcategoria") or "—",
                    r.get("subcategoria_2") or "—",
                    r.get("subcategoria_3") or "—",
                    r.get("subcategoria_4") or "—",
                    f'{float(r.get("qtd_saco", r["qtd"])):.3f}'.rstrip("0").rstrip("."),
                    f'{r["qtd"]:.3f}'.rstrip("0").rstrip("."),
                    ru.fmt_brl(r["ticket_medio"]),
                    ru.fmt_brl(r["valor"]),
                ]
                for r in rows
            ],
            "totais": [f"Qtd {total_qtd}", ru.fmt_brl(total_rs)],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhuma venda neste período (ou nestes filtros).",
        },
    )


def _fmt_var_grupo(v: float | None, novo: bool = False) -> str:
    if novo:
        return "novo"
    if v is None:
        return "—"
    return f"{v:+.1f}%"


def _grupo_kw(request, deposito, agrupar, gopts: dict, *, com_fornecedor: bool = False) -> dict:
    kw = {
        "agrupar": agrupar,
        "deposito": deposito,
        "ordenar": gopts["ordenar"],
        "ord_dir": gopts.get("ord_dir") or "desc",
        "min_valor": gopts.get("min_valor"),
        "margem_pct_min": gopts.get("margem_pct_min"),
        "margem_pct_max": gopts.get("margem_pct_max"),
        "so_sem_custo": gopts.get("so_sem_custo"),
        "visao_familia": parse_visao_familia(request.GET.get("familia")),
        **ru.filtros_catalogo_request(request),
    }
    if com_fornecedor:
        kw["fornecedor"] = ru.filtros_fornecedor_request(request)
    return kw


@require_GET
def relatorios_vendas_grupo(request):
    return _relatorio_vendas_grupo(request, por_fornecedor=False)


@require_GET
def relatorios_vendas_fornecedor(request):
    return _relatorio_vendas_grupo(request, por_fornecedor=True)


def _relatorio_vendas_grupo(request, *, por_fornecedor: bool = False):
    gopts = ru.parse_vendas_grupo_request(request)
    deposito = ru.parse_deposito_relatorio(request)
    if por_fornecedor:
        agrupar = "fornecedor"
    else:
        agrupar = (request.GET.get("agrupar") or "categoria").strip().lower()
        if agrupar not in (
            "categoria", "subcategoria", "subcategoria_2", "subcategoria_3", "subcategoria_4"
        ):
            agrupar = "categoria"
    kw = _grupo_kw(request, deposito, agrupar, gopts, com_fornecedor=por_fornecedor)
    gopts["familia"] = kw.get("visao_familia") or "saco"
    visao = gopts["visao"]
    dep_label = ru.rotulo_deposito_relatorio(deposito)

    if visao == "comparativo":
        meses = ru.meses_comparativo_grupo(gopts)
        rows, meta = ru.vendas_grupo_comparativo_meses(meses, **kw)
        mes_labels = meta.get("meses") or []
        col_grupo = meta.get("col_grupo") or "Grupo"
        vg_columns, vg_rows = vgt.comparativo_table_from_rows(
            rows,
            mes_labels,
            col_grupo,
            lambda v, novo=False: _fmt_var_grupo(v, novo=novo),
        )
        headers = vgt.period_flat_headers(vg_columns)
        sub_periodo = _subtitulo_catalogo(
            f"Comparativo {len(mes_labels)} meses · {dep_label}", meta
        ) + " · " + aviso_visao_familia(kw.get("visao_familia"))
        display_rows: list[list] = [
            vgt.comparativo_flat_row(r["cells"], vg_columns) for r in vg_rows
        ]
        row_alertas: list[bool] = [bool(r.get("alerta")) for r in vg_rows]
        if request.GET.get("export") == "xlsx":
            nome_arq = (
                "vendas-por-fornecedor-comparativo.xlsx"
                if por_fornecedor
                else "vendas-grupo-comparativo.xlsx"
            )
            titulo_xlsx = (
                "Vendas por fornecedor — comparativo"
                if por_fornecedor
                else "Vendas por grupo — comparativo"
            )
            return ru.xlsx_http_response(
                nome_arq,
                ru.montar_xlsx(
                    titulo_xlsx,
                    headers,
                    display_rows,
                    subtitulo=sub_periodo,
                ),
            )
        f_stub = {"label": " · ".join(mes_labels), "periodo": "comparativo"}
        return render(
            request,
            "produtos/relatorios_generico.html",
            _ctx_vendas_grupo(
                request,
                f=f_stub,
                gopts=gopts,
                agrupar=agrupar,
                deposito=deposito,
                meta=meta,
                headers=headers,
                rows=display_rows,
                row_alertas=row_alertas,
                totais=[],
                aviso_sem_custo="",
                comparativo=True,
                vg_columns=vg_columns,
                vg_rows=vg_rows,
                por_fornecedor=por_fornecedor,
            ),
        )

    f = _periodo_filtros(request)
    rows, meta = ru.vendas_por_grupo_relatorio(f["desde"], f["ate_dt"], **kw)
    totais_num = meta.get("totais") or {}
    col_grupo = meta.get("col_grupo") or "Grupo"
    vg_columns, vg_rows = vgt.period_table_from_rows(rows, col_grupo)
    headers = vgt.period_flat_headers(vg_columns)
    sub_periodo = _subtitulo_catalogo(f"{f['label']} · {dep_label}", meta) + " · " + aviso_visao_familia(kw.get("visao_familia"))
    if agrupar != "categoria":
        sub_periodo = f"{sub_periodo} · por {col_grupo}"
    display_rows = [
        vgt.period_flat_row(r["cells"], vg_columns) for r in vg_rows
    ]
    row_alertas = [bool(r.get("alerta")) for r in vg_rows]
    if request.GET.get("export") == "xlsx":
        data = [
            [
                r["pos"],
                r["grupo"],
                r["skus"],
                r.get("qtd_saco", r["qtd"]),
                r["qtd"],
                r["ticket"],
                r["valor"],
                r["pct"],
                r["custo"],
                r["margem_rs"],
                r["margem_pct"],
                r["pct_margem"],
            ]
            for r in rows
        ]
        nome_arq = "vendas-por-fornecedor.xlsx" if por_fornecedor else "vendas-por-grupo.xlsx"
        titulo_xlsx = "Vendas por fornecedor" if por_fornecedor else "Vendas por grupo"
        return ru.xlsx_http_response(
            nome_arq,
            ru.montar_xlsx(titulo_xlsx, headers, data, subtitulo=sub_periodo),
        )
    sk = int(totais_num.get("skus_sem_custo") or 0)
    aviso = (
        f"{sk} SKU(s) no período sem custo no cadastro — margem pode estar errada."
        if sk
        else ""
    )
    totais_txt = [
        f"Venda {ru.fmt_brl(totais_num.get('valor', 0))}",
        f"Margem {ru.fmt_brl(totais_num.get('margem_rs', 0))}",
    ]
    return render(
        request,
        "produtos/relatorios_generico.html",
        _ctx_vendas_grupo(
            request,
            f=f,
            gopts=gopts,
            agrupar=agrupar,
            deposito=deposito,
            meta=meta,
            headers=headers,
            rows=display_rows,
            row_alertas=row_alertas,
            totais=totais_txt,
            aviso_sem_custo=aviso,
            comparativo=False,
            vg_columns=vg_columns,
            vg_rows=vg_rows,
            por_fornecedor=por_fornecedor,
        ),
    )


def _ctx_vendas_grupo(
    request,
    *,
    f,
    gopts,
    agrupar,
    deposito,
    meta,
    headers,
    rows,
    row_alertas,
    totais,
    aviso_sem_custo,
    comparativo,
    vg_columns=None,
    vg_rows=None,
    por_fornecedor=False,
) -> dict:
    mes_esc = list(gopts.get("meses_escolhidos") or [])
    while len(mes_esc) < 4:
        mes_esc.append("")
    if por_fornecedor:
        titulo = "Vendas por fornecedor"
        eyebrow = "Fornecedor"
        subtitulo = "Venda e lucro por fornecedor · marque um ou vários · comparativo mensal opcional. " + aviso_visao_familia(gopts.get("familia"))
        filtro_parcial = "vendas_fornecedor"
        rel_help = "vendas_fornecedor"
    else:
        titulo = "Vendas por grupo"
        eyebrow = "Categoria"
        subtitulo = "Venda e lucro · filtros cat/sub · comparativo mensal opcional. " + aviso_visao_familia(gopts.get("familia"))
        filtro_parcial = "vendas_grupo"
        rel_help = "vendas_grupo"
    return {
        "titulo": titulo,
        "eyebrow": eyebrow,
        "subtitulo": subtitulo,
        "filtros": f,
        "filtro_parcial": filtro_parcial,
        "rel_help": rel_help,
        "extra_filtros": _extra_filtros_catalogo(
            meta,
            agrupar=agrupar,
            deposito=ru.deposito_ui_value(deposito),
            visao=gopts["visao"],
            familia=gopts.get("familia") or "saco",
            ordenar=gopts["ordenar"],
            ord_dir=gopts.get("ord_dir") or "desc",
            min_valor=gopts.get("min_valor") or "",
            margem_pct_min=gopts.get("margem_pct_min") or "",
            margem_pct_max=gopts.get("margem_pct_max") or "",
            so_sem_custo=gopts.get("so_sem_custo"),
            n_meses=gopts["n_meses"],
            mes_modo=gopts["mes_modo"],
            mes_fim=gopts.get("mes_fim") or "",
            mes_1=mes_esc[0],
            mes_2=mes_esc[1],
            mes_3=mes_esc[2],
            mes_4=mes_esc[3],
        ),
        "limpar_catalogo_qs": _qs_limpar_catalogo(request),
        "headers": headers,
        "rows": rows,
        "row_alertas": row_alertas,
        "totais": totais,
        "aviso_sem_custo": aviso_sem_custo,
        "vendas_grupo_comparativo": comparativo,
        "vg_columns": vg_columns or [],
        "vg_rows": vg_rows or [],
        "vg_picker_groups": vgt.picker_groups_comparativo() if comparativo else [],
        "export_qs": _qs_export(request),
        "vazio_msg": "Nenhuma venda neste período (ou nestes filtros).",
    }


@require_GET
def relatorios_vendas_marca(request):
    f = _periodo_filtros(request)
    ordenar = (request.GET.get("ordenar") or "valor").strip().lower()
    if ordenar not in ("valor", "qtd"):
        ordenar = "valor"
    visao_familia, aviso_familia = _familia_da_tela(request)
    rows = ru.vendas_por_marca(f["desde"], f["ate_dt"], ordenar=ordenar, visao_familia=visao_familia)
    headers = ["#", "Marca", "SKUs", "Qtd saco", "Qtd", "Total R$", "%"]
    if request.GET.get("export") == "xlsx":
        data = [
            [r["pos"], r["marca"], r["skus"], r.get("qtd_saco", r["qtd"]), r["qtd"], r["valor"], r["pct"]]
            for r in rows
        ]
        return ru.xlsx_http_response(
            "vendas-por-marca.xlsx",
            ru.montar_xlsx("Vendas por marca", headers, data, subtitulo=f["label"] + " · " + aviso_familia),
        )
    total_qtd = round(sum(r["qtd"] for r in rows), 3)
    total_rs = round(sum(r["valor"] for r in rows), 2)
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Vendas por marca",
            "eyebrow": "Marcas",
            "subtitulo": "Ordene por valor total ou quantidade. Marca do cadastro Agro. " + aviso_familia,
            "filtros": f,
            "extra_filtros": {"ordenar": ordenar, "familia": visao_familia},
            "filtro_parcial": "vendas_marca",
            "rel_help": "vendas_marca",
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["marca"],
                    r["skus"],
                    f'{float(r.get("qtd_saco", r["qtd"])):.3f}'.rstrip("0").rstrip("."),
                    f'{r["qtd"]:.3f}'.rstrip("0").rstrip("."),
                    ru.fmt_brl(r["valor"]),
                    f'{r["pct"]}%',
                ]
                for r in rows
            ],
            "totais": [f"Qtd {total_qtd}", ru.fmt_brl(total_rs)],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhuma venda neste período.",
        },
    )


@require_GET
def relatorios_curva_abc(request):
    f = _periodo_filtros(request)
    todos = (request.GET.get("todos") or "").strip() in ("1", "sim", "true", "yes")
    filt = ru.filtros_catalogo_request(request)
    visao_familia, aviso_familia = _familia_da_tela(request)
    rows, meta = ru.curva_abc(f["desde"], f["ate_dt"], todos=todos, visao_familia=visao_familia, **filt)
    headers = [
        "#", "Classe", "Código GM", "Produto",
        "Categoria", "Sub", "Sub 2", "Sub 3", "Sub 4",
        "Qtd saco", "Qtd",
        "Total R$", "%", "% acum.",
    ]
    sub_periodo = _subtitulo_catalogo(f["label"], meta) + " · " + aviso_familia
    if request.GET.get("export") == "xlsx":
        if not todos:
            rows, meta = ru.curva_abc(f["desde"], f["ate_dt"], todos=True, visao_familia=visao_familia, **filt)
            sub_periodo = _subtitulo_catalogo(f["label"], meta) + " · " + aviso_familia
        data = [
            [
                r["pos"], r["classe"], r["codigo"], r["nome"],
                r.get("categoria") or "Sem categoria",
                r.get("subcategoria") or "",
                r.get("subcategoria_2") or "",
                r.get("subcategoria_3") or "",
                r.get("subcategoria_4") or "",
                r.get("qtd_saco", r.get("qtd") or 0), r.get("qtd") or 0,
                r["valor"], r["pct"], r["pct_acum"],
            ]
            for r in rows
        ]
        return ru.xlsx_http_response(
            "curva-abc.xlsx",
            ru.montar_xlsx("Curva ABC", headers, data, subtitulo=sub_periodo),
        )
    q = request.GET.copy()
    q["todos"] = "1"
    ver_todos_qs = _qs_get(q)
    q_menos = request.GET.copy()
    if "todos" in q_menos:
        del q_menos["todos"]
    ver_menos_qs = _qs_get(q_menos) if q_menos else "?"
    recorte = meta.get("recorte") or "período"
    totais = [
        f"{meta['n_tela']} de {meta['n_total']} produtos",
        f"Total {recorte} {ru.fmt_brl(meta['total_periodo'])}",
    ]
    ativos = [
        meta.get(c) for c in (
            "categoria", "subcategoria", "subcategoria_2",
            "subcategoria_3", "subcategoria_4",
        ) if meta.get(c)
    ]
    if ativos:
        pct_txt = "% sobre o total do recorte filtrado."
    else:
        pct_txt = "% sobre o total do período."
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Curva ABC",
            "eyebrow": "Classificação",
            "subtitulo": f"A ≈ 80% do faturamento · B ≈ 15% · C ≈ 5%. {pct_txt} {aviso_familia}",
            "filtros": f,
            "filtro_parcial": "curva_abc",
            "rel_help": "curva_abc",
            "extra_filtros": _extra_filtros_catalogo(meta, familia=visao_familia),
            "limpar_catalogo_qs": _qs_limpar_catalogo(request),
            "headers": headers,
            "rows": [
                [
                    r["pos"], r["classe"], r["codigo"], r["nome"],
                    r.get("categoria") or "Sem categoria",
                    r.get("subcategoria") or "—",
                    r.get("subcategoria_2") or "—",
                    r.get("subcategoria_3") or "—",
                    r.get("subcategoria_4") or "—",
                    f'{float(r.get("qtd_saco", r.get("qtd") or 0)):.3f}'.rstrip("0").rstrip("."),
                    f'{float(r.get("qtd") or 0):.3f}'.rstrip("0").rstrip("."),
                    ru.fmt_brl(r["valor"]),
                    f'{r["pct"]}%',
                    f'{r["pct_acum"]}%',
                ]
                for r in rows
            ],
            "totais": totais,
            "export_qs": _qs_export(request),
            "vazio_msg": (
                "Nenhuma venda com estes filtros no período."
                if ativos
                else "Nenhuma venda neste período."
            ),
            "ver_mais": {
                "truncado": meta["truncado"],
                "todos": meta["todos"],
                "ver_todos_qs": ver_todos_qs,
                "ver_menos_qs": ver_menos_qs,
                "n_total": meta["n_total"],
                "n_tela": meta["n_tela"],
            },
        },
    )


@require_GET
def relatorios_giro_estoque(request):
    pacote = ru.giro_e_parado(limite=150)
    aba = (request.GET.get("aba") or "parado").strip().lower()
    if aba not in ("parado", "giro"):
        aba = "parado"
    ordenar = (request.GET.get("ordenar") or "").strip().lower()
    validos = (
        ("ultima_venda_desc", "ultima_venda_asc")
        if aba == "parado"
        else ("ultima_venda_desc", "ultima_venda_asc", "receita_desc", "qtd_desc")
    )
    if ordenar not in validos:
        ordenar = "ultima_venda_asc" if aba == "parado" else "ultima_venda_desc"
    if aba == "giro":
        headers = ["#", "Produto", "Última venda", "Qtd 30d", "Receita 30d"]
        rows_raw = pacote["giro"]
        if ordenar == "ultima_venda_asc":
            rows_raw = sorted(
                rows_raw,
                key=lambda r: (
                    r.get("ultima_venda") is None,
                    r.get("ultima_venda") or ru.timezone.now(),
                ),
            )
        elif ordenar == "qtd_desc":
            rows_raw = sorted(rows_raw, key=lambda r: r.get("qtd") or 0, reverse=True)
        elif ordenar == "receita_desc":
            rows_raw = sorted(rows_raw, key=lambda r: r.get("valor") or 0, reverse=True)
        else:
            rows_raw = sorted(
                rows_raw,
                key=lambda r: (
                    r.get("ultima_venda") is not None,
                    r.get("ultima_venda") or ru.timezone.now(),
                ),
                reverse=True,
            )
        for i, r in enumerate(rows_raw, start=1):
            r["pos"] = i
        xlsx_rows = [
            [r["pos"], r["nome"], ru.fmt_data_curta(r.get("ultima_venda")), r["qtd"], r["valor"]]
            for r in rows_raw
        ]
        display = [
            [r["pos"], r["nome"], ru.fmt_data_curta(r.get("ultima_venda")), r["qtd"], ru.fmt_brl(r["valor"])]
            for r in rows_raw
        ]
        nome = "giro-30d.xlsx"
        titulo = "Top giro (30 dias)"
    else:
        headers = ["#", "Produto", "Última venda", "Estoque", "Custo", "Valor parado"]
        rows_raw = pacote["parado"]
        if ordenar == "ultima_venda_desc":
            rows_raw = sorted(
                rows_raw,
                key=lambda r: (
                    r.get("ultima_venda") is not None,
                    r.get("ultima_venda") or ru.timezone.now(),
                ),
                reverse=True,
            )
        else:
            rows_raw = sorted(
                rows_raw,
                key=lambda r: (
                    r.get("ultima_venda") is None,
                    r.get("ultima_venda") or ru.timezone.now(),
                ),
            )
        for i, r in enumerate(rows_raw, start=1):
            r["pos"] = i
        xlsx_rows = [
            [
                r["pos"],
                r["nome"],
                ru.fmt_data_curta(r.get("ultima_venda")),
                r["estoque"],
                r["custo"],
                r["valor_parado"],
            ]
            for r in rows_raw
        ]
        display = [
            [
                r["pos"],
                r["nome"],
                ru.fmt_data_curta(r.get("ultima_venda")),
                r["estoque"],
                ru.fmt_brl(r["custo"]),
                ru.fmt_brl(r["valor_parado"]),
            ]
            for r in rows_raw
        ]
        nome = "estoque-parado.xlsx"
        titulo = "Estoque parado (90 dias sem venda)"
    if request.GET.get("export") == "xlsx":
        return ru.xlsx_http_response(
            nome,
            ru.montar_xlsx(titulo, headers, xlsx_rows),
        )
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Giro e estoque parado",
            "eyebrow": "Estoque",
            "subtitulo": "Giro = mais vendidos em 30 dias. Parado = saldo com venda há mais de 90 dias.",
            "filtros": {"periodo": "", "de": "", "ate": "", "label": ""},
            "filtro_parcial": "giro",
            "rel_help": "giro",
            "extra_filtros": {"aba": aba, "ordenar": ordenar},
            "headers": headers,
            "rows": display,
            "totais": (
                [f"Valor parado {ru.fmt_brl(pacote['total_parado'])}"]
                if aba == "parado"
                else []
            ),
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhum item nesta lista.",
        },
    )


@require_GET
def relatorios_margem(request):
    f = _periodo_filtros(request)
    ordenar = (request.GET.get("ordenar") or "margem_rs").strip().lower()
    if ordenar not in ("margem_rs", "margem_pct"):
        ordenar = "margem_rs"
    facetas, rows_all = ru.facetas_categoria_sub(
        f["desde"], f["ate_dt"], **ru.filtros_catalogo_request(request)
    )
    rows = ru.margem_produtos(
        f["desde"], f["ate_dt"], ordenar=ordenar, limite=100, rows=rows_all
    )
    headers = [
        "#", "Código GM", "Produto", "Categoria", "Sub", "Sub 2", "Sub 3", "Sub 4",
        "Qtd", "Venda R$", "Custo R$", "Margem R$", "Margem %",
    ]
    sub_periodo = _subtitulo_catalogo(f["label"], facetas)
    if request.GET.get("export") == "xlsx":
        export_rows = ru.margem_produtos(
            f["desde"], f["ate_dt"], ordenar=ordenar, limite=0, rows=rows_all
        )
        data = [
            [
                r["pos"], r["codigo"], r["nome"],
                r.get("categoria") or "", r.get("subcategoria") or "",
                r.get("subcategoria_2") or "", r.get("subcategoria_3") or "",
                r.get("subcategoria_4") or "",
                r["qtd"], r["valor"], r["custo_total"], r["margem_rs"], r["margem_pct"],
            ]
            for r in export_rows
        ]
        return ru.xlsx_http_response(
            "margem-produtos.xlsx",
            ru.montar_xlsx("Margem por produto", headers, data, subtitulo=sub_periodo),
        )
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Margem por produto",
            "eyebrow": "Lucratividade",
            "subtitulo": "Venda líquida menos custo × quantidade. Combine categoria e sub 1–4.",
            "filtros": f,
            "filtro_parcial": "margem",
            "rel_help": "margem",
            "extra_filtros": _extra_filtros_catalogo(facetas, ordenar=ordenar),
            "limpar_catalogo_qs": _qs_limpar_catalogo(request),
            "headers": headers,
            "rows": [
                [
                    r["pos"], r["codigo"], r["nome"],
                    r.get("categoria") or "Sem categoria",
                    r.get("subcategoria") or "—",
                    r.get("subcategoria_2") or "—",
                    r.get("subcategoria_3") or "—",
                    r.get("subcategoria_4") or "—",
                    r["qtd"],
                    ru.fmt_brl(r["valor"]),
                    ru.fmt_brl(r["custo_total"]),
                    ru.fmt_brl(r["margem_rs"]),
                    f'{r["margem_pct"]}%',
                ]
                for r in rows
            ],
            "totais": [
                ru.fmt_brl(sum(r["valor"] for r in rows)),
                ru.fmt_brl(sum(r["margem_rs"] for r in rows)),
            ],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhuma venda neste período (ou nestes filtros).",
        },
    )


@require_GET
def relatorios_vendas_operador(request):
    f = _periodo_filtros(request)
    rows = ru.vendas_por_operador(f["desde"], f["ate_dt"])
    headers = ["#", "Operador", "Vendas", "Ticket médio", "Frete", "Total R$"]
    if request.GET.get("export") == "xlsx":
        data = [
            [r["pos"], r["operador"], r["vendas"], r["ticket"], r["frete"], r["total"]]
            for r in rows
        ]
        return ru.xlsx_http_response(
            "vendas-operador.xlsx",
            ru.montar_xlsx("Vendas por operador", headers, data, subtitulo=f["label"]),
        )
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Vendas por operador",
            "eyebrow": "Equipe",
            "subtitulo": "Totais por quem registrou a venda no PDV.",
            "filtros": f,
            "filtro_parcial": "periodo",
            "rel_help": "operador",
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["operador"],
                    r["vendas"],
                    ru.fmt_brl(r["ticket"]),
                    ru.fmt_brl(r["frete"]),
                    ru.fmt_brl(r["total"]),
                ]
                for r in rows
            ],
            "totais": [ru.fmt_brl(sum(r["total"] for r in rows))],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhuma venda neste período.",
        },
    )


@require_GET
def relatorios_ranking_clientes(request):
    f = _periodo_filtros(request)
    ordenar = (request.GET.get("ordenar") or "valor").strip().lower()
    if ordenar not in ("valor", "qtd"):
        ordenar = "valor"
    rows = ru.ranking_clientes(f["desde"], f["ate_dt"], ordenar=ordenar, limite=100)
    headers = ["#", "Cliente", "Documento", "Vendas", "Ticket", "Total R$"]
    if request.GET.get("export") == "xlsx":
        data = [
            [r["pos"], r["cliente"], r["documento"], r["vendas"], r["ticket"], r["total"]]
            for r in rows
        ]
        return ru.xlsx_http_response(
            "ranking-clientes.xlsx",
            ru.montar_xlsx("Ranking de clientes", headers, data, subtitulo=f["label"]),
        )
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Ranking de clientes",
            "eyebrow": "Relacionamento",
            "subtitulo": "Quem mais comprou no período (valor ou nº de vendas).",
            "filtros": f,
            "filtro_parcial": "clientes",
            "rel_help": "clientes",
            "extra_filtros": {"ordenar": ordenar},
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["cliente"],
                    r["documento"],
                    r["vendas"],
                    ru.fmt_brl(r["ticket"]),
                    ru.fmt_brl(r["total"]),
                ]
                for r in rows
            ],
            "totais": [ru.fmt_brl(sum(r["total"] for r in rows))],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhuma venda com cliente neste período.",
        },
    )


@require_GET
def relatorios_comparativo(request):
    fa = _periodo_filtros(request, padrao="mes_atual")
    fb = ru.parse_periodo_b_request(request)
    dados = ru.comparativo_periodos(fa["desde"], fa["ate_dt"], fb["desde"], fb["ate_dt"])
    headers = ["Indicador", "Período A", "Período B", "Variação %"]
    labels = [
        ("Vendas (cupons)", "vendas", False),
        ("Faturamento", "faturamento", True),
        ("Itens (qtd)", "itens", False),
        ("Itens (R$)", "itens_rs", True),
    ]
    rows_disp = []
    rows_xlsx = []
    for label, key, money in labels:
        va = dados["a"][key]
        vb = dados["b"][key]
        var = dados["var"][key]
        var_s = "—" if var is None else f"{var}%"
        rows_disp.append(
            [
                label,
                ru.fmt_brl(va) if money else va,
                ru.fmt_brl(vb) if money else vb,
                var_s,
            ]
        )
        rows_xlsx.append([label, va, vb, var if var is not None else ""])
    if request.GET.get("export") == "xlsx":
        return ru.xlsx_http_response(
            "comparativo.xlsx",
            ru.montar_xlsx(
                "Comparativo de períodos",
                headers,
                rows_xlsx,
                subtitulo=f"A: {fa['label']} | B: {fb['label']}",
            ),
        )
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Comparativo de períodos",
            "eyebrow": "Tendência",
            "subtitulo": "Período A (filtro de cima) versus período B (mês passado ou custom).",
            "filtros": fa,
            "filtro_parcial": "comparativo",
            "rel_help": "comparativo",
            "extra_filtros": fb,
            "headers": headers,
            "rows": rows_disp,
            "totais": [],
            "export_qs": _qs_export(request),
            "vazio_msg": "",
        },
    )


@require_GET
def relatorios_formas_pagamento(request):
    f = _periodo_filtros(request)
    rows = ru.formas_pagamento(f["desde"], f["ate_dt"])
    headers = ["#", "Forma", "Lançamentos", "Total R$", "%"]
    if request.GET.get("export") == "xlsx":
        data = [
            [r["pos"], r["forma"], r["vendas"], r["total"], r["pct"]] for r in rows
        ]
        return ru.xlsx_http_response(
            "formas-pagamento.xlsx",
            ru.montar_xlsx("Formas de pagamento", headers, data, subtitulo=f["label"]),
        )
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Formas de pagamento",
            "eyebrow": "Caixa",
            "subtitulo": "Soma por forma (inclui vendas com mais de um pagamento).",
            "filtros": f,
            "filtro_parcial": "periodo",
            "rel_help": "formas_pagamento",
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["forma"],
                    r["vendas"],
                    ru.fmt_brl(r["total"]),
                    f'{r["pct"]}%',
                ]
                for r in rows
            ],
            "totais": [ru.fmt_brl(sum(r["total"] for r in rows))],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhuma venda neste período.",
        },
    )


@require_GET
def relatorios_ruptura(request):
    dias = request.GET.get("dias") or "30"
    try:
        dias_i = max(7, min(180, int(dias)))
    except (TypeError, ValueError):
        dias_i = 30
    rows = ru.ruptura_estoque(dias_venda=dias_i, limite=150)
    headers = ["#", "Código GM", "Produto", "Categoria", "Estoque C+V"]
    if request.GET.get("export") == "xlsx":
        data = [
            [r["pos"], r["codigo"], r["nome"], r["categoria"], r["estoque"]]
            for r in rows
        ]
        return ru.xlsx_http_response(
            "ruptura.xlsx",
            ru.montar_xlsx(
                "Ruptura de estoque",
                headers,
                data,
                subtitulo=f"Venda nos últimos {dias_i} dias e saldo zerado",
            ),
        )
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Ruptura de estoque",
            "eyebrow": "Perdas / falta",
            "subtitulo": "Vendeu recentemente e estoque C+V está zerado. Validade: use o relatório de validade.",
            "filtros": {"periodo": "", "de": "", "ate": "", "label": f"{dias_i} dias"},
            "filtro_parcial": "ruptura",
            "rel_help": "ruptura",
            "extra_filtros": {"dias": str(dias_i)},
            "headers": headers,
            "rows": [
                [r["pos"], r["codigo"], r["nome"], r["categoria"], r["estoque"]]
                for r in rows
            ],
            "totais": [f"{len(rows)} produtos"],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhuma ruptura encontrada.",
            "link_extra": {"url_name": "relatorios_validade", "label": "Abrir validade"},
        },
    )


@require_GET
def relatorios_comissao(request):
    f = _periodo_filtros(request)
    rows = ru.comissao_estimada(f["desde"], f["ate_dt"], limite=200)
    headers = [
        "#",
        "Código GM",
        "Produto",
        "Qtd",
        "Venda R$",
        "Comissão %",
        "Comissão R$/un",
        "Estimada R$",
    ]
    if request.GET.get("export") == "xlsx":
        data = [
            [
                r["pos"],
                r["codigo"],
                r["nome"],
                r["qtd"],
                r["valor"],
                r["comissao_pct"],
                r["comissao_rs_unit"],
                r["comissao_estimada"],
            ]
            for r in rows
        ]
        return ru.xlsx_http_response(
            "comissao.xlsx",
            ru.montar_xlsx("Comissão estimada", headers, data, subtitulo=f["label"]),
        )
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Comissão estimada",
            "eyebrow": "Equipe",
            "subtitulo": "Usa % e R$ de comissão do cadastro (quando existir). Sem meta de vendedor.",
            "filtros": f,
            "filtro_parcial": "periodo",
            "rel_help": "comissao",
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["codigo"],
                    r["nome"],
                    r["qtd"],
                    ru.fmt_brl(r["valor"]),
                    r["comissao_pct"] if r["comissao_pct"] != "" else "—",
                    r["comissao_rs_unit"] if r["comissao_rs_unit"] != "" else "—",
                    ru.fmt_brl(r["comissao_estimada"]),
                ]
                for r in rows
            ],
            "totais": [ru.fmt_brl(sum(r["comissao_estimada"] for r in rows))],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhuma venda neste período.",
        },
    )


def _filtros_inv_label(f: dict) -> str:
    partes = []
    dep = f.get("deposito") or "ambos"
    if dep == "centro":
        partes.append("Depósito Centro")
    elif dep == "vila":
        partes.append("Depósito Vila")
    else:
        partes.append("Centro + Vila")
    if f.get("categoria"):
        partes.append(f"Cat. {f['categoria']}")
    if f.get("marca"):
        partes.append(f"Marca {f['marca']}")
    if f.get("q"):
        partes.append(f"Busca «{f['q']}»")
    ativos = f.get("ativos") or "ativos"
    if ativos == "inativos":
        partes.append("Só inativos")
    elif ativos == "todos":
        partes.append("Ativos e inativos")
    if f.get("so_saldo"):
        partes.append("Só com saldo")
    else:
        partes.append("Com e sem saldo")
    return " · ".join(partes)


def _pacote_inventario(request, *, so_saldo_override: bool | None = None):
    from produtos import relatorios_estoque_util as reu

    f = reu.parse_filtros_inventario(request.GET)
    if so_saldo_override is not None:
        f["so_saldo"] = so_saldo_override
    pacote = reu.coletar_linhas_inventario(
        deposito=f["deposito"],
        categoria=f["categoria"],
        marca=f["marca"],
        ativos=f["ativos"],
        so_saldo=f["so_saldo"],
        q=f["q"],
    )
    return f, pacote


def _ver_mais_inv(request, n_total: int, n_tela: int):
    from urllib.parse import urlencode

    from produtos.relatorios_estoque_util import TELA_LIMITE

    if n_total <= TELA_LIMITE:
        return None
    q = request.GET.copy()
    todos = (request.GET.get("todos") or "") == "1"
    if not todos:
        q["todos"] = "1"
        return {
            "truncado": True,
            "n_total": n_total,
            "n_tela": n_tela,
            "ver_todos_qs": "?" + urlencode(q, doseq=True),
        }
    q.pop("todos", None)
    return {
        "truncado": False,
        "todos": True,
        "n_total": n_total,
        "n_tela": n_tela,
        "ver_menos_qs": "?" + urlencode(q, doseq=True),
    }


def _slice_tela(request, linhas: list) -> tuple[list, dict | None]:
    from produtos.relatorios_estoque_util import TELA_LIMITE

    todos = (request.GET.get("todos") or "") == "1"
    n = len(linhas)
    if todos or n <= TELA_LIMITE:
        return linhas, _ver_mais_inv(request, n, n)
    slice_rows = linhas[:TELA_LIMITE]
    return slice_rows, _ver_mais_inv(request, n, len(slice_rows))


@require_GET
def relatorios_inventario(request):
    from produtos import relatorios_estoque_util as reu

    f, pacote = _pacote_inventario(request)
    linhas = pacote["linhas"]
    t = pacote["totais"]
    headers = [
        "#",
        "Código GM",
        "Produto",
        "Cód. sistema",
        "Barras",
        "Categoria",
        "Marca",
        "UN",
        "Saldo C",
        "Saldo V",
        "Total",
        "Mín C",
        "Mín V",
        "Custo",
        "Valor custo",
        "P.venda",
        "Valor venda",
        "Ativo",
    ]

    def _row_data(r):
        return [
            r["pos"],
            r["codigo_gm"],
            r["nome"],
            r["codigo_sistema"],
            r["codigo_barras"],
            r["categoria"],
            r["marca"],
            r["unidade"],
            r["saldo_centro"],
            r["saldo_vila"],
            r["saldo_total"],
            r["estoque_min_centro"] if r["estoque_min_centro"] is not None else "",
            r["estoque_min_vila"] if r["estoque_min_vila"] is not None else "",
            r["custo"],
            r["valor_custo"],
            r["preco_venda"],
            r["valor_venda"],
            "Sim" if r["ativo"] else "Não",
        ]

    if request.GET.get("export") == "xlsx":
        return ru.xlsx_http_response(
            "inventario-valorizado.xlsx",
            ru.montar_xlsx(
                "Inventário valorizado",
                headers,
                [_row_data(r) for r in linhas],
                subtitulo=_filtros_inv_label(f),
            ),
        )

    tela, ver_mais = _slice_tela(request, linhas)
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Inventário valorizado",
            "eyebrow": "Estoque · cadastro",
            "subtitulo": "Saldo Agro + valor no custo e no preço de venda. Excel traz todas as linhas do filtro.",
            "filtros": {"periodo": "", "de": "", "ate": "", "label": _filtros_inv_label(f)},
            "filtro_parcial": "inventario",
            "rel_help": "inventario",
            "extra_filtros": {
                **f,
                "categorias": pacote["categorias"],
                "marcas": pacote["marcas"],
                "so_saldo": "1" if f["so_saldo"] else "0",
            },
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["codigo_gm"],
                    r["nome"],
                    r["codigo_sistema"],
                    r["codigo_barras"] or "—",
                    r["categoria"],
                    r["marca"],
                    r["unidade"],
                    reu.fmt_num(r["saldo_centro"], 3),
                    reu.fmt_num(r["saldo_vila"], 3),
                    reu.fmt_num(r["saldo_total"], 3),
                    reu.fmt_num(r["estoque_min_centro"], 3),
                    reu.fmt_num(r["estoque_min_vila"], 3),
                    ru.fmt_brl(r["custo"]),
                    ru.fmt_brl(r["valor_custo"]),
                    ru.fmt_brl(r["preco_venda"]),
                    ru.fmt_brl(r["valor_venda"]),
                    "Sim" if r["ativo"] else "Não",
                ]
                for r in tela
            ],
            "totais": [
                f"{t['skus']} SKUs",
                f"{t['com_saldo']} com saldo",
                f"Estoque (custo) {ru.fmt_brl(t['valor_custo'])}",
                f"Potencial (venda) {ru.fmt_brl(t['valor_venda'])}",
                f"Margem pot. {ru.fmt_brl(t['margem_rs'])} ({t['margem_pct']}%)",
            ],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhum produto no filtro.",
            "ver_mais": ver_mais,
        },
    )


@require_GET
def relatorios_estoque_min_max(request):
    from produtos import relatorios_estoque_util as reu

    f, pacote = _pacote_inventario(request, so_saldo_override=False)
    modo = (request.GET.get("modo") or "abaixo").strip().lower()
    if modo not in ("abaixo", "acima", "ambos"):
        modo = "abaixo"
    linhas = reu.inventario_min_max(pacote, modo=modo)
    headers = [
        "#",
        "Código GM",
        "Produto",
        "Saldo C",
        "Mín C",
        "Máx C",
        "Saldo V",
        "Mín V",
        "Máx V",
        "Alerta",
        "Valor custo",
    ]
    if request.GET.get("export") == "xlsx":
        data = [
            [
                r["pos"],
                r["codigo_gm"],
                r["nome"],
                r["saldo_centro"],
                r.get("min_centro") if r.get("min_centro") is not None else "",
                r.get("max_centro") if r.get("max_centro") is not None else "",
                r["saldo_vila"],
                r.get("min_vila") if r.get("min_vila") is not None else "",
                r.get("max_vila") if r.get("max_vila") is not None else "",
                r["alerta"],
                r["valor_custo"],
            ]
            for r in linhas
        ]
        return ru.xlsx_http_response(
            "estoque-min-max.xlsx",
            ru.montar_xlsx(
                "Estoque mínimo / máximo",
                headers,
                data,
                subtitulo=_filtros_inv_label(f) + f" · modo {modo}",
            ),
        )
    tela, ver_mais = _slice_tela(request, linhas)
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Estoque mínimo / máximo",
            "eyebrow": "Estoque · meta",
            "subtitulo": "Itens fora da meta cadastrada (mínimo ou máximo) no Centro e/ou Vila.",
            "filtros": {
                "periodo": "",
                "de": "",
                "ate": "",
                "label": _filtros_inv_label(f) + f" · {modo}",
            },
            "filtro_parcial": "estoque_min_max",
            "rel_help": "estoque_min_max",
            "extra_filtros": {
                **f,
                "modo": modo,
                "categorias": pacote["categorias"],
                "marcas": pacote["marcas"],
                "so_saldo": "0",
            },
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["codigo_gm"],
                    r["nome"],
                    reu.fmt_num(r["saldo_centro"], 3),
                    reu.fmt_num(r.get("min_centro"), 3),
                    reu.fmt_num(r.get("max_centro"), 3),
                    reu.fmt_num(r["saldo_vila"], 3),
                    reu.fmt_num(r.get("min_vila"), 3),
                    reu.fmt_num(r.get("max_vila"), 3),
                    r["alerta"],
                    ru.fmt_brl(r["valor_custo"]),
                ]
                for r in tela
            ],
            "totais": [f"{len(linhas)} produtos fora da meta"],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhum produto fora da meta (ou meta não cadastrada).",
            "ver_mais": ver_mais,
        },
    )


@require_GET
def relatorios_estoque_resumo(request):
    from produtos import relatorios_estoque_util as reu

    f, pacote = _pacote_inventario(request)
    agrupar = (request.GET.get("agrupar") or "categoria").strip().lower()
    if agrupar not in ("categoria", "marca", "unidade"):
        agrupar = "categoria"
    linhas = reu.inventario_resumo(pacote, agrupar=agrupar)
    label_g = {"categoria": "Categoria", "marca": "Marca", "unidade": "Unidade"}[agrupar]
    headers = ["#", label_g, "SKUs", "Saldo", "Valor custo", "Valor venda", "% venda"]
    if request.GET.get("export") == "xlsx":
        data = [
            [
                r["pos"],
                r["grupo"],
                r["skus"],
                r["saldo"],
                r["valor_custo"],
                r["valor_venda"],
                r["pct"],
            ]
            for r in linhas
        ]
        return ru.xlsx_http_response(
            "estoque-resumo.xlsx",
            ru.montar_xlsx(
                f"Resumo estoque por {label_g.lower()}",
                headers,
                data,
                subtitulo=_filtros_inv_label(f),
            ),
        )
    t = pacote["totais"]
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Resumo do estoque",
            "eyebrow": "Estoque · agregado",
            "subtitulo": "Totais de saldo e valor agrupados por categoria, marca ou unidade.",
            "filtros": {"periodo": "", "de": "", "ate": "", "label": _filtros_inv_label(f)},
            "filtro_parcial": "estoque_resumo",
            "rel_help": "estoque_resumo",
            "extra_filtros": {
                **f,
                "agrupar": agrupar,
                "categorias": pacote["categorias"],
                "marcas": pacote["marcas"],
                "so_saldo": "1" if f["so_saldo"] else "0",
            },
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["grupo"],
                    r["skus"],
                    reu.fmt_num(r["saldo"], 3),
                    ru.fmt_brl(r["valor_custo"]),
                    ru.fmt_brl(r["valor_venda"]),
                    f'{r["pct"]}%',
                ]
                for r in linhas
            ],
            "totais": [
                f"{len(linhas)} grupos",
                f"Estoque (custo) {ru.fmt_brl(t['valor_custo'])}",
                f"Potencial (venda) {ru.fmt_brl(t['valor_venda'])}",
            ],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nada para agregar no filtro.",
        },
    )


@require_GET
def relatorios_estoque_sem_custo(request):
    from produtos import relatorios_estoque_util as reu

    f, pacote = _pacote_inventario(request, so_saldo_override=True)
    linhas = reu.inventario_sem_custo(pacote)
    headers = [
        "#",
        "Código GM",
        "Produto",
        "Categoria",
        "Saldo C",
        "Saldo V",
        "Total",
        "P.venda",
        "Valor venda",
    ]
    if request.GET.get("export") == "xlsx":
        data = [
            [
                r["pos"],
                r["codigo_gm"],
                r["nome"],
                r["categoria"],
                r["saldo_centro"],
                r["saldo_vila"],
                r["saldo_total"],
                r["preco_venda"],
                r["valor_venda"],
            ]
            for r in linhas
        ]
        return ru.xlsx_http_response(
            "estoque-sem-custo.xlsx",
            ru.montar_xlsx(
                "Estoque sem custo cadastrado",
                headers,
                data,
                subtitulo=_filtros_inv_label(f),
            ),
        )
    tela, ver_mais = _slice_tela(request, linhas)
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Estoque sem custo",
            "eyebrow": "Cadastro · buracos",
            "subtitulo": "Tem saldo na loja e o custo está zerado — inventário a custo fica incompleto.",
            "filtros": {"periodo": "", "de": "", "ate": "", "label": _filtros_inv_label(f)},
            "filtro_parcial": "estoque_sem_custo",
            "rel_help": "estoque_sem_custo",
            "extra_filtros": {
                **f,
                "categorias": pacote["categorias"],
                "marcas": pacote["marcas"],
                "so_saldo": "1",
            },
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["codigo_gm"],
                    r["nome"],
                    r["categoria"],
                    reu.fmt_num(r["saldo_centro"], 3),
                    reu.fmt_num(r["saldo_vila"], 3),
                    reu.fmt_num(r["saldo_total"], 3),
                    ru.fmt_brl(r["preco_venda"]),
                    ru.fmt_brl(r["valor_venda"]),
                ]
                for r in tela
            ],
            "totais": [f"{len(linhas)} produtos com saldo e sem custo"],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhum buraco de custo com saldo.",
            "ver_mais": ver_mais,
        },
    )


@require_GET
def relatorios_estoque_zerados(request):
    from produtos import relatorios_estoque_util as reu

    f, pacote = _pacote_inventario(request, so_saldo_override=False)
    modo = (request.GET.get("modo") or "zerados").strip().lower()
    if modo not in ("zerados", "negativos", "ambos"):
        modo = "zerados"
    linhas = reu.inventario_zerados(pacote, modo=modo)
    headers = [
        "#",
        "Código GM",
        "Produto",
        "Categoria",
        "Saldo C",
        "Saldo V",
        "Total",
        "Custo",
        "P.venda",
        "Ativo",
    ]
    if request.GET.get("export") == "xlsx":
        data = [
            [
                r["pos"],
                r["codigo_gm"],
                r["nome"],
                r["categoria"],
                r["saldo_centro"],
                r["saldo_vila"],
                r["saldo_relevante"],
                r["custo"],
                r["preco_venda"],
                "Sim" if r["ativo"] else "Não",
            ]
            for r in linhas
        ]
        return ru.xlsx_http_response(
            "estoque-zerados.xlsx",
            ru.montar_xlsx(
                "Estoque zerado / negativo",
                headers,
                data,
                subtitulo=_filtros_inv_label(f) + f" · {modo}",
            ),
        )
    tela, ver_mais = _slice_tela(request, linhas)
    return render(
        request,
        "produtos/relatorios_generico.html",
        {
            "titulo": "Zerados e negativos",
            "eyebrow": "Estoque · conferência",
            "subtitulo": "Saldo do depósito filtrado zerado ou negativo (Centro, Vila ou C+V).",
            "filtros": {
                "periodo": "",
                "de": "",
                "ate": "",
                "label": _filtros_inv_label(f) + f" · {modo}",
            },
            "filtro_parcial": "estoque_zerados",
            "rel_help": "estoque_zerados",
            "extra_filtros": {
                **f,
                "modo": modo,
                "categorias": pacote["categorias"],
                "marcas": pacote["marcas"],
                "so_saldo": "0",
            },
            "headers": headers,
            "rows": [
                [
                    r["pos"],
                    r["codigo_gm"],
                    r["nome"],
                    r["categoria"],
                    reu.fmt_num(r["saldo_centro"], 3),
                    reu.fmt_num(r["saldo_vila"], 3),
                    reu.fmt_num(r["saldo_relevante"], 3),
                    ru.fmt_brl(r["custo"]),
                    ru.fmt_brl(r["preco_venda"]),
                    "Sim" if r["ativo"] else "Não",
                ]
                for r in tela
            ],
            "totais": [f"{len(linhas)} produtos"],
            "export_qs": _qs_export(request),
            "vazio_msg": "Nenhum zerado/negativo no filtro.",
            "ver_mais": ver_mais,
        },
    )


@require_GET
def relatorios_quem_comprou(request):
    """Clientes que compraram um produto ou categoria — oferta com WhatsApp 1 a 1."""
    f = _periodo_filtros(request, padrao="30d")
    produto_id = (request.GET.get("produto_id") or "").strip()
    produto_q = (request.GET.get("produto_q") or "").strip()
    ordenar = (request.GET.get("ordenar") or "ultima").strip().lower()
    if ordenar not in ("ultima", "valor", "qtd"):
        ordenar = "ultima"
    so_whatsapp = (request.GET.get("so_whatsapp") or "").strip() in ("1", "true", "on", "sim")
    msg_modelo = (request.GET.get("msg") or "").strip()
    if not msg_modelo:
        msg_modelo = (
            "Oi {nome}! Aqui é da GM Agro. Temos {produto} na loja — "
            "quer que eu separe o seu?"
        )

    cat_req = ru.filtros_catalogo_request(request)
    tem_filtro = bool(produto_id) or any(cat_req.values())

    facetas, _rows_fac = ru.facetas_categoria_sub(
        f["desde"],
        f["ate_dt"],
        ordenar="valor",
        sentido="mais",
        **cat_req,
    )

    dados = {
        "filtro_ok": False,
        "rows": [],
        "resumo": {"clientes": 0, "com_whatsapp": 0, "qtd": 0.0, "total": 0.0},
        "produto_label": "",
        "pids": [],
    }
    if tem_filtro:
        dados = ru.clientes_quem_comprou(
            f["desde"],
            f["ate_dt"],
            produto_id=produto_id or None,
            so_whatsapp=so_whatsapp,
            ordenar=ordenar,
            **_kw_filtros_catalogo(facetas),
        )

    produto_label = dados.get("produto_label") or produto_q or produto_id or ""
    sub_periodo = _subtitulo_catalogo(f["label"], facetas)
    if produto_label:
        sub_periodo = f"{sub_periodo} · {produto_label}"

    resumo = dados.get("resumo") or {}
    resumo_fmt = {
        "clientes": int(resumo.get("clientes") or 0),
        "com_whatsapp": int(resumo.get("com_whatsapp") or 0),
        "qtd": resumo.get("qtd") or 0,
        "total": float(resumo.get("total") or 0),
        "total_fmt": ru.fmt_brl(resumo.get("total")),
    }

    headers = [
        "#",
        "Cliente",
        "Documento",
        "WhatsApp",
        "Última compra",
        "Dias",
        "Vendas",
        "Qtd",
        "Total R$",
    ]
    if request.GET.get("export") == "xlsx":
        if not dados.get("filtro_ok"):
            data = []
        else:
            data = [
                [
                    r["pos"],
                    r["cliente"],
                    r.get("documento") or "",
                    r.get("whatsapp") or "",
                    r.get("ultima_fmt") or "",
                    r.get("dias_desde") if r.get("dias_desde") is not None else "",
                    r.get("vendas") or 0,
                    r.get("qtd") or 0,
                    r.get("total") or 0,
                ]
                for r in dados.get("rows") or []
            ]
        return ru.xlsx_http_response(
            "quem-comprou.xlsx",
            ru.montar_xlsx(
                "Quem já comprou",
                headers,
                data,
                subtitulo=sub_periodo or f["label"],
            ),
        )

    return render(
        request,
        "produtos/relatorios_quem_comprou.html",
        {
            "titulo": "Quem já comprou",
            "eyebrow": "Oferta · Relacionamento",
            "subtitulo": "Clientes que levaram o produto ou a categoria — Zap um a um.",
            "filtros": f,
            "rel_help": "quem_comprou",
            "extra_filtros": _extra_filtros_catalogo(
                facetas,
                ordenar=ordenar,
                so_whatsapp=so_whatsapp,
                produto_id=produto_id,
                produto_q=produto_q,
                msg_modelo=msg_modelo,
            ),
            "dados": dados,
            "produto_label": produto_label,
            "resumo": resumo_fmt,
            "rows": dados.get("rows") or [],
            "filtro_ok": bool(dados.get("filtro_ok")),
            "tem_filtro": tem_filtro,
            "export_qs": _qs_export(request) if tem_filtro else "",
            "periodo_label": sub_periodo or f["label"],
        },
    )


def _href_hora(request, **override) -> str:
    q = request.GET.copy()
    q.pop("export", None)
    for chave, valor in override.items():
        if valor is None:
            q.pop(chave, None)
        else:
            q[chave] = str(valor)
    encoded = q.urlencode()
    return "?" + encoded if encoded else "?"


@require_GET
def relatorios_hora(request):
    from produtos import relatorios_hora_util as hu

    filtros, grade = hu.montar_relatorio(request)
    loja_txt = {"centro": "Só Centro", "vila": "Só Vila"}.get(filtros["loja"], "Centro + Vila")
    canal_txt = {"balcao": "Só balcão", "entrega": "Só entrega"}.get(filtros["canal"], "Balcão + entrega")
    subtitulo = f"{filtros['label']} · {loja_txt} · {canal_txt}"
    if request.GET.get("export") == "xlsx":
        return hu.xlsx_hora_response(grade, subtitulo)
    for ln in (grade.get("expediente") or []) + (grade.get("fora") or []):
        ln["href"] = _href_hora(request, hora=ln["hora"], wd=None)
    for linha in grade.get("mapa") or []:
        for cel in linha["celulas"]:
            cel["href"] = _href_hora(request, hora=cel["hora"], wd=linha["wd"])
    return render(
        request,
        "produtos/relatorios_hora.html",
        {
            "titulo": "Venda hora a hora",
            "eyebrow": "Vendas",
            "subtitulo": "Quanto entrou em cada hora, nas duas lojas.",
            "filtros": filtros,
            "grade": grade,
            "rel_help": "hora",
            "export_qs": _qs_export(request),
            "limpar_href": _href_hora(request, hora=None, wd=None),
            "loja_txt": loja_txt,
            "canal_txt": canal_txt,
            "periodo_label": subtitulo,
        },
    )
