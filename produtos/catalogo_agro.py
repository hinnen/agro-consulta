"""Catálogo PostgreSQL (``Produto``) — ``AGRO_FONTE_CATALOGO=agro_pg``."""
from __future__ import annotations

import json
import re
import secrets
from decimal import Decimal

from django.db.models import Q

from produtos.models import Produto, ProdutoCadastroAlteracaoAgro, ProdutoGestaoOverlayAgro

_SORT_MAP = {
    "nome": "nome",
    "marca": "marca",
    "unidade": "unidade",
    "categoria": "categoria",
    "subcategoria": "subcategoria",
    "preco_custo": "custo",
    "preco_venda": "preco_venda",
}

# Cache da API de facetas (gestão/cadastro). Sempre invalidar TODAS as chaves ao mudar dims.
FACETAS_GESTAO_CACHE_KEY = "agro_gestao_facetas_v6"
FACETAS_GESTAO_CACHE_KEYS = (
    "agro_gestao_facetas_v1",
    "agro_gestao_facetas_v2",
    "agro_gestao_facetas_v3",
    "agro_gestao_facetas_v4",
    "agro_gestao_facetas_v5",
    FACETAS_GESTAO_CACHE_KEY,
)


def invalidar_cache_facetas_gestao() -> None:
    """Apaga cache de marcas/categorias/unidades (todas as versões de chave)."""
    from django.core.cache import cache as cache_delivery
    cache_delivery.delete('delivery_marcas_v2')
    cache_delivery.delete('delivery_equivalencias_v2')
    try:
        from django.core.cache import cache

        for k in FACETAS_GESTAO_CACHE_KEYS:
            try:
                cache.delete(k)
            except Exception:
                pass
    except Exception:
        pass




def _dec(v) -> float:
    try:
        return round(float(v or 0), 2)
    except (TypeError, ValueError):
        return 0.0


def _dec_opt(v) -> Decimal | None:
    if v is None or str(v).strip() == "":
        return None
    try:
        return Decimal(str(v).replace(",", ".").strip()).quantize(Decimal("0.01"))
    except Exception:
        return None


def _overlay_mapa_por_ids(ids: list[str]) -> dict[str, ProdutoGestaoOverlayAgro]:
    """Overlay por ``produto_externo_id`` do overlay, com alias ERP/PK da linha ``Produto``."""
    ids_u: list[str] = []
    seen: set[str] = set()
    for x in ids or []:
        s = str(x or "").strip()[:64]
        if s and s not in seen:
            seen.add(s)
            ids_u.append(s)
    if not ids_u:
        return {}

    pk_cand: list[int] = []
    for s in ids_u:
        if s.isdigit():
            try:
                pk_cand.append(int(s))
            except ValueError:
                pass
    prod_q = Q(produto_externo_id__in=ids_u) | Q(erp_produto_id__in=ids_u)
    if pk_cand:
        prod_q |= Q(pk__in=pk_cand)
    produtos = list(
        Produto.objects.filter(prod_q).only("pk", "produto_externo_id", "erp_produto_id")
    )
    overlay_keys: set[str] = set(ids_u)
    for p in produtos:
        for v in (p.produto_externo_id, p.erp_produto_id, str(p.pk)):
            vs = str(v or "").strip()[:64]
            if vs:
                overlay_keys.add(vs)

    by_ext: dict[str, ProdutoGestaoOverlayAgro] = {
        o.produto_externo_id: o
        for o in ProdutoGestaoOverlayAgro.objects.filter(
            produto_externo_id__in=list(overlay_keys)
        )
    }
    omap: dict[str, ProdutoGestaoOverlayAgro] = dict(by_ext)
    for p in produtos:
        ov = None
        for key in (
            str(p.produto_externo_id or "").strip()[:64],
            str(p.erp_produto_id or "").strip()[:64],
        ):
            if key and key in by_ext:
                ov = by_ext[key]
                break
        if not ov:
            continue
        for alias in (
            str(p.produto_externo_id or p.erp_produto_id or p.pk).strip()[:64],
            str(p.produto_externo_id or "").strip()[:64],
            str(p.erp_produto_id or "").strip()[:64],
            str(p.pk),
        ):
            if alias:
                omap[alias] = ov
    for uid in ids_u:
        if uid in by_ext:
            omap[uid] = by_ext[uid]
    return omap


def _aplicar_overlay_em_row(row: dict, ov: ProdutoGestaoOverlayAgro | None) -> dict:
    if not ov:
        return row
    from produtos.views import _aplicar_produto_gestao_overlay_em_dict

    _aplicar_produto_gestao_overlay_em_dict(row, ov)
    modelo = str(row.get("modelo") or "").strip()
    if modelo:
        busca_txt = str(row.get("busca_texto") or "").strip()
        if modelo.lower() not in busca_txt.lower():
            row["busca_texto"] = f"{busca_txt} {modelo}".strip()
    return row


def overlays_foto_por_ids_erp(ids: list[str]) -> dict[str, ProdutoGestaoOverlayAgro]:
    """Resolve em lote o ID ERP de exibição para o overlay usado pelo salvar cadastro.

    Não usa nome, GM ou PK como aproximação. Um ID ERP ambíguo não empresta foto
    de outro cadastro, e a chave de venda continua a mesma.
    """
    ids = list(dict.fromkeys(pid for pid in ids if pid))
    out = {}
    for inicio in range(0, len(ids), 400):
        chaves = ids[inicio:inicio + 400]
        candidatos: dict[str, set[str]] = {}
        for externo, erp in Produto.objects.filter(
            Q(erp_produto_id__in=chaves) | Q(produto_externo_id__in=chaves)
        ).values_list("produto_externo_id", "erp_produto_id"):
            for alias in {externo, erp}.intersection(chaves):
                candidatos.setdefault(alias, set()).add(externo or erp)
        canonicos = {
            alias: next(iter(pids)) for alias, pids in candidatos.items()
            if len(pids) == 1 and alias not in pids
        }
        por_id = {
            ov.produto_externo_id: ov for ov in ProdutoGestaoOverlayAgro.objects.filter(
                produto_externo_id__in=set(canonicos.values())
            ).only("produto_externo_id", "cadastro_extras", "atualizado_em")
        }
        out.update({alias: por_id[pid] for alias, pid in canonicos.items() if pid in por_id})
    return out


def produto_agro_para_row(
    p: Produto,
    ov: ProdutoGestaoOverlayAgro | None = None,
    *,
    resolver_overlay_faltante: bool = True,
) -> dict:
    from produtos.cadastro_planilha_util import _id_produto_planilha_valido

    pid = (p.produto_externo_id or p.erp_produto_id or str(p.pk)).strip()
    if not _id_produto_planilha_valido(pid):
        alt = (p.erp_produto_id or "").strip()
        if _id_produto_planilha_valido(alt):
            pid = alt
        else:
            from produtos.cadastro_planilha_util import _recuperar_id_planilha_texto_erp

            fixed, _ = _recuperar_id_planilha_texto_erp(
                pid,
                codigo_gm=(p.codigo_nfe or p.codigo_interno or "").strip(),
                nome=(p.nome or "").strip(),
            )
            if _id_produto_planilha_valido(fixed):
                pid = fixed
    row = {
        "id": pid,
        "nome": (p.nome or "").strip(),
        "marca": (p.marca or "").strip(),
        "modelo": (getattr(p, "modelo", None) or "").strip(),
        "codigo": (p.codigo_interno or "").strip(),
        "codigo_nfe": (p.codigo_nfe or p.codigo_interno or "").strip(),
        "codigo_barras": (p.codigo_barras or "").strip(),
        "preco_venda": _dec(p.preco_venda),
        "preco_custo": _dec(p.custo),
        "preco_custo_com_acrescimos": _dec(p.custo),
        "categoria": (p.categoria or "").strip(),
        "subcategoria": (p.subcategoria or "").strip(),
        "subcategoria_2": (p.subcategoria_2 or "").strip(),
        "subcategoria_3": (p.subcategoria_3 or "").strip(),
        "subcategoria_4": (p.subcategoria_4 or "").strip(),
        "categoria_listagem": "",
        "prateleira": "",
        "fornecedor": (p.fornecedor_texto or "").strip(),
        "imagem": "",
        "inativo": bool(p.cadastro_inativo or not p.ativo),
        "unidade": (p.unidade or "UN").strip() or "UN",
        "peso_etiqueta": "",
        "descricao": (p.descricao or "").strip(),
        "ncm": (p.ncm or "").strip(),
        "cadastro_somente_agro": bool(p.cadastro_somente_agro),
        "criado_em": p.criado_em.isoformat() if getattr(p, "criado_em", None) else "",
        "fonte": "agro_pg",
    }
    from produtos.cadastro_busca_codigo_util import index_codigos_de_campos

    # Batch (_rows_de_produtos) já monta ov_map: NÃO reconsultar overlay por produto
    # (N+1 derruba /api/todos-produtos/delta/ e trava o PDV).
    if resolver_overlay_faltante and ov is None and pid:
        chave_overlay = str(p.produto_externo_id or p.erp_produto_id or pid).strip()[:64]
        ov = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=chave_overlay).first()
    row = _aplicar_overlay_em_row(row, ov)
    # index/busca_texto depois do overlay — GM da loja costuma estar só no overlay;
    # inclui 2º código (EAN/cProd da NF) gravado em cadastro_extras.
    ce = ov.cadastro_extras if ov and isinstance(getattr(ov, "cadastro_extras", None), dict) else None
    row["index_codigos"] = index_codigos_de_campos(
        codigo=row.get("codigo"),
        codigo_nfe=row.get("codigo_nfe"),
        codigo_barras=row.get("codigo_barras"),
        cadastro_extras=ce,
    )
    ix_extra = " ".join(str(x) for x in (row.get("index_codigos") or []) if x)
    row["busca_texto"] = " ".join(
        x
        for x in (
            row.get("nome"),
            row.get("marca"),
            row.get("modelo"),
            row.get("codigo"),
            row.get("codigo_nfe"),
            row.get("codigo_barras"),
            row.get("categoria"),
            row.get("subcategoria"),
            row.get("fornecedor"),
            ix_extra,
        )
        if x
    ).strip()
    from produtos.medicamento_vet_taxonomia import anexar_texto_busca_extras

    row["busca_texto"] = anexar_texto_busca_extras(row.get("busca_texto") or "", ce)
    from produtos.catalogo_nome_util import aplicar_nome_resolvido_em_row

    return aplicar_nome_resolvido_em_row(row, p, ov)


# v9: URL da foto do overlay (sem base64). v8: inativo sai da lista.
PDV_CATALOGO_SLIM_VERSAO = 11


def invalidar_cache_catalogo_slim_pdv() -> None:
    """Apaga o pacote leve do PDV (hoje). Sem isso o caixa reabre com produto já inativo."""
    from django.core.cache import cache
    from django.utils import timezone

    hoje = timezone.localdate().isoformat()
    for n in range(1, PDV_CATALOGO_SLIM_VERSAO + 1):
        cache.delete(f"pdv_catalogo_slim_v{n}:{hoje}")


def chave_cache_catalogo_slim_pdv(hoje: str | None = None) -> str:
    from django.utils import timezone

    dia = hoje or timezone.localdate().isoformat()
    return f"pdv_catalogo_slim_v{PDV_CATALOGO_SLIM_VERSAO}:{dia}"


def _ids_overlay_fora_da_listagem():
    """Cadastro «Somente ativos» olha o overlay. O PDV tem que usar a mesma regra."""
    return (
        ProdutoGestaoOverlayAgro.objects.filter(ativo_exibicao=False)
        .exclude(produto_externo_id="")
        .values("produto_externo_id")
    )


AVISO_PRODUTO_INATIVO = "Produto inativo. Reative na Gestão."


def ids_produto_inativo(pids) -> set[str]:
    """IDs que a Gestão trata como inativos: produto ou «Somente ativos» desligado."""
    clean = [str(p or "").strip()[:64] for p in (pids or []) if str(p or "").strip()]
    if not clean:
        return set()
    fora: set[str] = set()
    for pid, erp, ativo, cad_inativo in Produto.objects.filter(
        Q(produto_externo_id__in=clean) | Q(erp_produto_id__in=clean)
    ).values_list("produto_externo_id", "erp_produto_id", "ativo", "cadastro_inativo"):
        if cad_inativo or not ativo:
            if pid:
                fora.add(str(pid).strip()[:64])
            if erp:
                fora.add(str(erp).strip()[:64])
    for pid in ProdutoGestaoOverlayAgro.objects.filter(
        produto_externo_id__in=clean, ativo_exibicao=False
    ).values_list("produto_externo_id", flat=True):
        s = str(pid or "").strip()[:64]
        if s:
            fora.add(s)
    return fora


def filtrar_rows_sem_inativos(rows: list[dict]) -> list[dict]:
    ids = [str(r.get("id") or r.get("Id") or r.get("_id") or "").strip() for r in (rows or [])]
    fora = ids_produto_inativo(ids)
    if not fora:
        return list(rows or [])
    out = []
    for r in rows or []:
        pid = str(r.get("id") or r.get("Id") or r.get("_id") or "").strip()[:64]
        if pid and pid in fora:
            continue
        if r.get("inativo") is True or r.get("cadastro_inativo") is True:
            continue
        out.append(r)
    return out


def aviso_se_codigo_so_inativo(termo: str) -> str:
    """Código exato de item inativo: aviso, sem devolver o produto."""
    from produtos.cadastro_busca_codigo_util import parece_codigo_cadastro

    t = str(termo or "").strip()
    if not t or not parece_codigo_cadastro(t):
        return ""
    achou_ativo = buscar(t, limit=8, inativos=False)
    if achou_ativo:
        return ""
    achou = buscar(t, limit=8, inativos=True)
    if achou:
        return AVISO_PRODUTO_INATIVO
    return ""


def queryset_catalogo_ativos(*, inativos: bool = False):
    from produtos.cadastro_overlay_orfao_util import queryset_produto_sem_fantasmas_agro_vn

    qs = Produto.objects.all()
    if not inativos:
        qs = qs.filter(cadastro_inativo=False, ativo=True)
        fora = _ids_overlay_fora_da_listagem()
        qs = qs.exclude(Q(produto_externo_id__in=fora) | Q(erp_produto_id__in=fora))
    return queryset_produto_sem_fantasmas_agro_vn(qs)


def _rows_de_produtos(produtos: list[Produto]) -> list[dict]:
    if not produtos:
        return []
    ids = [
        str(p.produto_externo_id or p.erp_produto_id or p.pk).strip()[:64] for p in produtos
    ]
    ov_map = _overlay_mapa_por_ids(ids)
    out: list[dict] = []
    for p in produtos:
        pid = str(p.produto_externo_id or p.erp_produto_id or p.pk).strip()[:64]
        out.append(
            produto_agro_para_row(
                p, ov=ov_map.get(pid), resolver_overlay_faltante=False
            )
        )
    return out


def listar_paginado(
    *,
    pagina: int = 1,
    por_pagina: int = 72,
    sort_key: str = "nome",
    sort_direction: int = 1,
    inativos: bool = False,
    marca: str = "",
    categoria: str = "",
    fornecedor: str = "",
    filtros: dict | None = None,
) -> tuple[list[dict], bool]:
    qs = queryset_catalogo_ativos(inativos=inativos)
    if filtros:
        from produtos.cadastro_filtros_util import aplicar_filtros_cadastro_qs

        qs = aplicar_filtros_cadastro_qs(qs, filtros)
    else:
        qs = _gestao_aplicar_filtros_qs(qs, marca=marca, categoria=categoria, fornecedor=fornecedor)
    field = _SORT_MAP.get(sort_key, "nome")
    order = field if sort_direction >= 0 else f"-{field}"
    skip = max(0, (pagina - 1) * por_pagina)
    chunk = list(qs.order_by(order, "pk")[skip : skip + por_pagina + 1])
    has_more = len(chunk) > por_pagina
    return _rows_de_produtos(chunk[:por_pagina]), has_more


def _q_tokens_todos_cadastro(termo: str):
    from produtos.cadastro_busca_codigo_util import q_icontains_cadastro

    parts = [p.strip() for p in (termo or "").split() if len(p.strip()) >= 2]
    if len(parts) < 2:
        return None
    q = Q()
    for pl in parts:
        q &= q_icontains_cadastro(pl)
    return q


def _cadastro_pg_append_unicos(found: list, seen: set, items, lim: int) -> None:
    for p in items:
        if p.pk in seen:
            continue
        seen.add(p.pk)
        found.append(p)
        if len(found) >= lim:
            return


def buscar(q: str, *, limit: int = 80, inativos: bool = False) -> list[dict]:
    from produtos.cadastro_busca_codigo_util import (
        overlay_pids_por_codigo,
        overlay_pids_por_palavras_busca,
        parece_codigo_cadastro,
        q_codigo_exato_cadastro,
        q_familia_gm_cadastro,
        q_icontains_cadastro,
        q_nome_tokens_cadastro,
        qs_produtos_catalogo_por_ids_externos,
        termo_bate_codigos_produto,
        termo_eh_codigo_gm,
        termo_gm_etiqueta_completa,
    )

    termo = (q or "").strip()
    if not termo:
        return []
    qs = queryset_catalogo_ativos(inativos=inativos)
    lim = max(1, min(int(limit or 80), 160))
    found: list[Produto] = []
    seen_pk: set[int] = set()

    def _append_overlay_palavras_chave_matches(raw_termo: str) -> None:
        from produtos.cadastro_busca_codigo_util import (
            overlay_pids_por_palavras_busca,
            overlay_pids_union_por_tokens_apelido,
            tokens_termo_busca_cadastro,
        )

        termo_txt = str(raw_termo or "").strip()
        if not termo_txt or len(found) >= lim:
            return
        pids = overlay_pids_por_palavras_busca(termo_txt, lim)
        if not pids and len(tokens_termo_busca_cadastro(termo_txt)) >= 2:
            pids = overlay_pids_union_por_tokens_apelido(termo_txt, lim)
        if not pids:
            return
        _cadastro_pg_append_unicos(
            found,
            seen_pk,
            qs_produtos_catalogo_por_ids_externos(qs, pids).order_by("nome", "pk")[:lim],
            lim,
        )

    def _append_overlay_modelo_matches(raw_termo: str) -> None:
        from produtos.cadastro_busca_codigo_util import tokens_termo_busca_cadastro

        termo_txt = str(raw_termo or "").strip()
        if not termo_txt or len(found) >= lim:
            return
        partes = tokens_termo_busca_cadastro(termo_txt)
        if not partes:
            partes = [termo_txt]
        try:
            from produtos.cadastro_busca_codigo_util import overlay_pids_por_modelo

            pids = overlay_pids_por_modelo(partes, lim)
            if not pids:
                return
            _cadastro_pg_append_unicos(
                found,
                seen_pk,
                qs_produtos_catalogo_por_ids_externos(qs, pids).order_by("nome", "pk")[:lim],
                lim,
            )
        except Exception:
            return

    _dig_plu = re.sub(r"\D", "", termo)
    # Só PLU 4 dígitos (etiqueta balança) — não reabrir path código p/ qualquer 5 dígitos.
    _plu_balanca_curto = _dig_plu.isdigit() and len(_dig_plu) == 4
    if " " not in termo:
        from produtos.cadastro_busca_codigo_util import overlay_pids_por_codigo_fornecedor

        pids_forn = overlay_pids_por_codigo_fornecedor(termo, limit=lim)
        if pids_forn:
            _cadastro_pg_append_unicos(
                found,
                seen_pk,
                qs_produtos_catalogo_por_ids_externos(qs, pids_forn).order_by("nome", "pk")[:lim],
                lim,
            )
    if parece_codigo_cadastro(termo) or _plu_balanca_curto:
        pids = overlay_pids_por_codigo(termo, limit=lim)
        if pids:
            _cadastro_pg_append_unicos(
                found,
                seen_pk,
                qs_produtos_catalogo_por_ids_externos(qs, pids).order_by("nome", "pk")[:lim],
                lim,
            )
        fam = q_familia_gm_cadastro(termo)
        if fam is not None and len(found) < lim:
            _cadastro_pg_append_unicos(
                found,
                seen_pk,
                qs.filter(fam).order_by("nome", "pk")[:lim],
                lim,
            )
        q_ex = q_codigo_exato_cadastro(termo)
        if q_ex is not None and len(found) < lim:
            _cadastro_pg_append_unicos(
                found,
                seen_pk,
                qs.filter(q_ex).order_by("nome", "pk")[:lim],
                lim,
            )
        digits_only = re.sub(r"\D", "", termo)
        # GM com variante (GM0037-1): não usar icontains — dígitos soltos (00371) colidem com barras.
        if len(found) < lim and not termo_gm_etiqueta_completa(termo):
            _cadastro_pg_append_unicos(
                found,
                seen_pk,
                qs.filter(q_icontains_cadastro(termo)).order_by("nome", "pk")[:lim],
                lim,
            )
    else:
        from produtos.agro_fonte_config import agro_busca_leve_cpu

        leve = agro_busca_leve_cpu()
        # Palavras-chave no overlay antes do nome — evita lotar o limite só com homônimos.
        _append_overlay_palavras_chave_matches(termo)
        q_nome = q_nome_tokens_cadastro(termo)
        if q_nome is not None:
            _cadastro_pg_append_unicos(
                found,
                seen_pk,
                qs.filter(q_nome).order_by("nome", "pk")[:lim],
                lim,
            )
        # «oleo 2tempo»: nome não tem apelido — candidatos por qualquer token no nome/marca.
        if len(found) < lim and " " in termo.strip():
            from produtos.cadastro_busca_codigo_util import tokens_termo_busca_cadastro

            partes_m = tokens_termo_busca_cadastro(termo)
            if len(partes_m) >= 2:
                from produtos.cadastro_busca_codigo_util import q_campos_texto_token_busca

                q_or = Q()
                for pl in partes_m:
                    q_or |= q_campos_texto_token_busca("nome", "marca", "modelo", token=pl)
                _cadastro_pg_append_unicos(
                    found,
                    seen_pk,
                    qs.filter(q_or).order_by("nome", "pk")[: min(lim * 4, 160)],
                    min(lim * 4, 160),
                )
        # Frase longa (ex. "ração estima carne"): AND de todos os tokens pode zerar.
        # Fallback: token que identifica o produto (estima, milho) — não «grande»/cor.
        if not found:
            from produtos.busca_filtro_pdv_util import token_fallback_frase

            best = token_fallback_frase(termo)
            if best:
                q_fb = q_nome_tokens_cadastro(best)
                if q_fb is not None:
                    _cadastro_pg_append_unicos(
                        found,
                        seen_pk,
                        qs.filter(q_fb).order_by("nome", "pk")[:lim],
                        lim,
                    )
        # Com AGRO_BUSCA_LEVE_CPU: se nome/marca/modelo já achou, não varre overlay+OR 9 colunas.
        # false no .env = comportamento antigo (overlay se <3 + OR se <min(8,lim)).
        if leve:
            if len(found) == 0:
                _append_overlay_modelo_matches(termo)
            limiar_or = 1
        else:
            if len(found) < 3:
                _append_overlay_modelo_matches(termo)
            limiar_or = min(8, lim)
        # Frase com espaço: OR em 9 colunas traz ruído (ex. «ibiuna 5kg» → 500g). Mongo no cadastro.
        if len(found) < limiar_or and " " not in termo.strip():
            _cadastro_pg_append_unicos(
                found,
                seen_pk,
                qs.filter(q_icontains_cadastro(termo)).order_by("nome", "pk")[:lim],
                lim,
            )

    if found and termo_eh_codigo_gm(termo):
        found = [
            p
            for p in found
            if termo_bate_codigos_produto(
                termo,
                codigo_interno=p.codigo_interno,
                codigo_nfe=p.codigo_nfe,
                codigo_barras=p.codigo_barras,
                extras=(p.produto_externo_id, p.erp_produto_id),
            )
        ]

    if found:
        rows = _rows_de_produtos(found[: lim * 2 if lim < 80 else lim])
        if termo_eh_codigo_gm(termo):
            # Filtrar depois do overlay: código GM costuma estar no overlay, não só em Produto.
            rows = [
                r
                for r in rows
                if termo_bate_codigos_produto(
                    termo,
                    codigo_interno=r.get("codigo"),
                    codigo_nfe=r.get("codigo_nfe") or r.get("codigo_gm"),
                    codigo_barras=r.get("codigo_barras"),
                    extras=(r.get("id"),),
                )
            ]
        if rows:
            from produtos.busca_filtro_pdv_util import (
                filtrar_rows_api_estilo_pdv,
                ordenar_rows_api_estilo_pdv,
            )

            rows = filtrar_rows_api_estilo_pdv(rows, termo)
            rows = ordenar_rows_api_estilo_pdv(rows, termo)
            if rows:
                if not inativos:
                    rows = filtrar_rows_sem_inativos(rows)
                if rows:
                    return rows[:lim]
            from produtos.cadastro_busca_codigo_util import (
                overlay_pids_por_palavras_busca,
                overlay_pids_union_por_tokens_apelido,
                tokens_termo_busca_cadastro,
            )

            pids_pk = overlay_pids_por_palavras_busca(termo, lim)
            if not pids_pk and len(tokens_termo_busca_cadastro(termo)) >= 2:
                pids_pk = overlay_pids_union_por_tokens_apelido(termo, lim)
            if pids_pk:
                chunk_pk = list(
                    qs_produtos_catalogo_por_ids_externos(qs, pids_pk).order_by(
                        "nome", "pk"
                    )[: lim * 2 if lim < 80 else lim]
                )
                if chunk_pk:
                    rows_pk = _rows_de_produtos(chunk_pk)
                    rows_pk = filtrar_rows_api_estilo_pdv(rows_pk, termo)
                    rows_pk = ordenar_rows_api_estilo_pdv(rows_pk, termo)
                    if rows_pk:
                        if not inativos:
                            rows_pk = filtrar_rows_sem_inativos(rows_pk)
                        if rows_pk:
                            return rows_pk[:lim]

    if parece_codigo_cadastro(termo):
        try:
            from produtos.views import obter_conexao_mongo

            client, db = obter_conexao_mongo()
            if db is not None and client is not None:
                from produtos.cadastro_busca_codigo_util import cadastro_mongo_busca_por_codigo

                docs = cadastro_mongo_busca_por_codigo(
                    db,
                    client,
                    termo,
                    limit=lim,
                    include_inactive=inativos,
                    projection={"Id": 1, "_id": 1},
                )
                ext_ids = [str(d.get("Id") or d.get("_id") or "").strip() for d in docs]
                ext_ids = [x for x in ext_ids if x]
                if ext_ids:
                    chunk = list(
                        qs_produtos_catalogo_por_ids_externos(qs, ext_ids).order_by(
                            "nome", "pk"
                        )[:lim]
                    )
                    if chunk:
                        rows = _rows_de_produtos(chunk)
                        if termo_eh_codigo_gm(termo):
                            rows = [
                                r
                                for r in rows
                                if termo_bate_codigos_produto(
                                    termo,
                                    codigo_interno=r.get("codigo"),
                                    codigo_nfe=r.get("codigo_nfe") or r.get("codigo_gm"),
                                    codigo_barras=r.get("codigo_barras"),
                                    extras=(r.get("id"),),
                                )
                            ]
                        if rows:
                            from produtos.busca_filtro_pdv_util import (
                                filtrar_rows_api_estilo_pdv,
                                ordenar_rows_api_estilo_pdv,
                            )

                            rows = filtrar_rows_api_estilo_pdv(rows, termo)
                            rows = ordenar_rows_api_estilo_pdv(rows, termo)
                            if not inativos:
                                rows = filtrar_rows_sem_inativos(rows)
                            if rows:
                                return rows[:lim]
        except Exception:
            pass

    if not found:
        from produtos.cadastro_busca_codigo_util import (
            overlay_pids_por_palavras_busca,
            overlay_pids_union_por_tokens_apelido,
            tokens_termo_busca_cadastro,
        )

        pids_solo = overlay_pids_por_palavras_busca(termo, lim)
        if not pids_solo and len(tokens_termo_busca_cadastro(termo)) >= 2:
            pids_solo = overlay_pids_union_por_tokens_apelido(termo, lim)
        if pids_solo:
            chunk_solo = list(
                qs_produtos_catalogo_por_ids_externos(qs, pids_solo).order_by("nome", "pk")[
                    : lim * 2 if lim < 80 else lim
                ]
            )
            if chunk_solo:
                rows_solo = _rows_de_produtos(chunk_solo)
                from produtos.busca_filtro_pdv_util import (
                    filtrar_rows_api_estilo_pdv,
                    ordenar_rows_api_estilo_pdv,
                )

                rows_solo = filtrar_rows_api_estilo_pdv(rows_solo, termo)
                rows_solo = ordenar_rows_api_estilo_pdv(rows_solo, termo)
                if rows_solo:
                    if not inativos:
                        rows_solo = filtrar_rows_sem_inativos(rows_solo)
                    if rows_solo:
                        return rows_solo[:lim]
                rows_fb = _rows_de_produtos(chunk_solo)[:lim]
                if not inativos:
                    rows_fb = filtrar_rows_sem_inativos(rows_fb)
                return rows_fb

    return []


def obter_produto_model(produto_id: str) -> Produto | None:
    pid = (produto_id or "").strip()
    if not pid:
        return None
    p = (
        Produto.objects.filter(
            Q(produto_externo_id=pid) | Q(erp_produto_id=pid) | Q(codigo_interno=pid)
        )
        .order_by("pk")
        .first()
    )
    if p is None and pid.isdigit():
        try:
            p = Produto.objects.filter(pk=int(pid)).first()
        except (TypeError, ValueError):
            p = None
    return p


def produto_por_externo_id(produto_id: str) -> dict | None:
    p = obter_produto_model(produto_id)
    if p is None:
        return None
    return produto_agro_para_row(p)


def produto_model_para_detalhe(p: Produto) -> dict:
    chave_overlay = str(p.produto_externo_id or p.erp_produto_id or p.pk or "").strip()[:64]
    ov = (
        ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=chave_overlay).first()
        if chave_overlay else None
    )
    row = produto_agro_para_row(p, ov=ov, resolver_overlay_faltante=False)
    pv = float(row.get("preco_venda") or 0)
    pc = float(row.get("preco_custo") or 0)
    mva_rs = round(pv - pc, 2) if pv and pc else 0.0
    mva_pct = round((mva_rs / pc) * 100, 2) if pc > 0 else 0.0
    pid = str(row.get("id") or "").strip()[:64]
    # Coluna Produto.modelo + overlay — nunca sumir ao reabrir o modal
    if not str(row.get("modelo") or "").strip():
        if ov and isinstance(ov.cadastro_extras, dict):
            row["modelo"] = str(ov.cadastro_extras.get("modelo") or "").strip()[:200]
    row["modelo"] = str(row.get("modelo") or "").strip()[:200]
    # Fiscal do overlay (NFC-e) + padrão SP/SN se ainda vazio (modal não fica em branco).
    try:
        from produtos.views import _merge_fiscal_overlay_sobre_row_cadastro

        _merge_fiscal_overlay_sobre_row_cadastro(row, ov)
    except Exception:
        pass
    from produtos.agro_produto_fiscal_defaults import aplicar_fiscal_padrao_em_row_detalhe

    aplicar_fiscal_padrao_em_row_detalhe(row)
    ce = ov.cadastro_extras if ov and isinstance(ov.cadastro_extras, dict) else {}
    ce = dict(ce) if ce else {}
    if isinstance(ce.get("delivery"), dict):
        from produtos.catalogo_delivery_util import anexar_nomes_embalagens_delivery

        ce["delivery"] = anexar_nomes_embalagens_delivery(ce.get("delivery"))
    row["cadastro_extras"] = ce
    if "prateleira" in ce:
        row["prateleira"] = str(ce.get("prateleira") or "").strip()[:80]
    if "comissao_vendedor_reais" in ce:
        row["comissao_vendedor_reais"] = ce.get("comissao_vendedor_reais")
    if "comissao_vendedor_percentual" in ce:
        row["comissao_vendedor_percentual"] = ce.get("comissao_vendedor_percentual")
    # Leitura segura 100% Agro: se PG/overlay estiverem em branco, completa do histórico local.
    # Código antigo do histórico entra como opcional para não perder o novo.
    try:
        from produtos.mongo_index_codigos import normalizar_codigos_barras_opcionais
        hist_rows = list(
            ProdutoCadastroAlteracaoAgro.objects.filter(
                produto_externo_id=pid,
                campo__in=[
                    "marca",
                    "categoria",
                    "subcategoria",
                    "unidade",
                    "codigo_barras",
                    "codigos_barras_opcionais",
                ],
            ).order_by("-id")[:80]
        )
        hist_por_campo: dict[str, ProdutoCadastroAlteracaoAgro] = {}
        for h in hist_rows:
            if h.campo not in hist_por_campo:
                hist_por_campo[h.campo] = h

        def _hist_text(campo: str) -> str:
            h = hist_por_campo.get(campo)
            if h is None:
                return ""
            for raw in (h.valor_depois, h.valor_antes):
                s = str(raw or "").strip()
                if s and s not in ("[]", "{}", "—", "-", "–"):
                    return s
            return ""

        def _hist_codigos_opcionais() -> list[str]:
            vals: list[str] = []
            h = hist_por_campo.get("codigos_barras_opcionais")
            if h is not None:
                for raw in (h.valor_depois, h.valor_antes):
                    txt = str(raw or "").strip()
                    if not txt:
                        continue
                    try:
                        parsed = json.loads(txt)
                    except Exception:
                        parsed = txt
                    vals.extend(normalizar_codigos_barras_opcionais(parsed))
            hcb = hist_por_campo.get("codigo_barras")
            if hcb is not None:
                vals.extend(
                    normalizar_codigos_barras_opcionais(
                        [hcb.valor_antes, hcb.valor_depois],
                        excluir=str(row.get("codigo_barras") or "").strip() or None,
                    )
                )
            return normalizar_codigos_barras_opcionais(
                vals,
                excluir=str(row.get("codigo_barras") or "").strip() or None,
            )

        if hist_por_campo:
            for field in ("marca", "categoria", "subcategoria", "unidade"):
                if not str(row.get(field) or "").strip():
                    val = _hist_text(field)
                    if val:
                        row[field] = val
            cb_hist = _hist_text("codigo_barras")
            cb_atual = str(row.get("codigo_barras") or "").strip()
            if cb_hist and not cb_atual:
                row["codigo_barras"] = cb_hist
                cb_atual = cb_hist
            ce_row = row.get("cadastro_extras") if isinstance(row.get("cadastro_extras"), dict) else {}
            lista_atual = ce_row.get("codigos_barras_opcionais") if isinstance(ce_row.get("codigos_barras_opcionais"), list) else []
            lista_hist = _hist_codigos_opcionais()
            if lista_hist:
                ce_row["codigos_barras_opcionais"] = normalizar_codigos_barras_opcionais(
                    list(lista_atual) + list(lista_hist),
                    excluir=cb_atual or None,
                )
                row["cadastro_extras"] = ce_row
    except Exception:
        pass

    # Custo família (saco) + composição (kit) — sem isso o Salvar apaga o vínculo ao reabrir (agro_pg).
    try:
        from produtos.composicao_kit_util import extrair_composicao_overlay
        from produtos.custo_familia_util import (
            calcular_custo_filho,
            extrair_custo_familia,
            ler_custo_produto,
            resumo_filhos_do_pai,
        )

        cf = extrair_custo_familia(ce)
        if cf:
            row["custo_familia"] = dict(cf)
            cp_pai = ler_custo_produto(cf.get("pai_produto_id") or "")
            if cp_pai is not None:
                row["custo_familia"]["custo_pai_atual"] = float(cp_pai)
                calc = calcular_custo_filho(cp_pai, cf.get("kg_pai"), cf.get("kg_filho"))
                if calc is not None:
                    row["custo_familia"]["custo_calculado"] = float(calc)
        else:
            row["custo_familia"] = None
        row["custo_familia_filhos"] = resumo_filhos_do_pai(pid) if pid else []

        comp = extrair_composicao_overlay(ce) if "composicao" in ce else []
        for it in comp:
            if not isinstance(it, dict):
                continue
            spid = str(it.get("produto_id") or "").strip()
            if not spid:
                it["custo_unitario_agro"] = None
                continue
            cdec = ler_custo_produto(spid)
            it["custo_unitario_agro"] = round(float(cdec), 4) if cdec is not None else None
        row["composicao"] = comp
        # eh_kit só se houver insumos manuais (não só linha automática do saco)
        manuais = [x for x in comp if str(x.get("origem") or "") != "custo_familia"]
        row["eh_kit"] = bool(manuais)
    except Exception:
        row.setdefault("custo_familia", None)
        row.setdefault("custo_familia_filhos", [])
        row.setdefault("composicao", [])
        row.setdefault("eh_kit", False)

    from produtos.medicamento_vet_taxonomia import anexar_campos_busca_em_row_cadastro

    anexar_campos_busca_em_row_cadastro(
        row,
        ce,
        descricao_overlay=str(getattr(ov, "descricao", None) or "") if ov else "",
    )
    from produtos.fotos_produto_util import versao_galeria

    raw_galeria = ce.get("delivery") if isinstance(ce.get("delivery"), dict) else {}
    row["galeria_versao"] = versao_galeria(raw_galeria)

    return {
        **row,
        "preco_custo_com_acrescimos": pc,
        "preco_custo_final": pc,
        "mva_lucro_reais": mva_rs,
        "mva_lucro_percentual": mva_pct,
        "cadastro_somente_agro": bool(p.cadastro_somente_agro),
        "fonte": "agro_pg",
    }


def produto_model_para_resposta_salvar(p: Produto, ov: ProdutoGestaoOverlayAgro | None = None) -> dict:
    """JSON compatível com ``agroCadastroMergeProdutoCacheLocal`` após salvar overlay."""
    row = produto_agro_para_row(p, ov=ov)
    row["codigo_gm"] = row.get("codigo_nfe") or row.get("codigo") or ""
    row["preco_custo_final"] = row.get("preco_custo")
    row["tem_overlay"] = ov is not None
    if not str(row.get("modelo") or "").strip() and ov and isinstance(ov.cadastro_extras, dict):
        row["modelo"] = str(ov.cadastro_extras.get("modelo") or "").strip()[:200]
    if not str(row.get("modelo") or "").strip():
        row["modelo"] = str(getattr(p, "modelo", None) or "").strip()[:200]
    ce = ov.cadastro_extras if ov and isinstance(ov.cadastro_extras, dict) else {}
    from produtos.medicamento_vet_taxonomia import anexar_campos_busca_em_row_cadastro

    anexar_campos_busca_em_row_cadastro(
        row,
        ce,
        descricao_overlay=str(getattr(ov, "descricao", None) or "") if ov else "",
    )
    return row


# Overlay parcial (vínculo NF: cProd / EAN embalagem) NÃO é edição de cadastro.
_PAYLOAD_KEYS_SYNC_PRODUTO = frozenset(
    {
        "nome",
        "marca",
        "categoria",
        "subcategoria",
        "subcategoria_2",
        "subcategoria_3",
        "subcategoria_4",
        "fornecedor_texto",
        "unidade",
        "peso_etiqueta",
        "codigo_barras",
        "codigo_nfe",
        "codigo",
        "descricao",
        "preco_venda",
        "preco_custo",
        "modelo",
        "ativo_exibicao",
        "inativar_erp",
        "codigo_barras_bip_entrada_nf",
        "codigos_barras_opcionais",
        "codigos_barras_opcionais_adicionar",
        "pdv_edicao_rapida",
    }
)


def payload_overlay_deve_sincronizar_produto(
    payload: dict | None,
    custo_payload: Decimal | None = None,
) -> bool:
    """True se o POST mexe em cadastro. Vínculo NF (só cProd/EAN) = False.

    Payload vazio segue o comportamento da loja (cópia do overlay), para não
    quebrar lápis PDV, planilha e custo família.
    """
    if custo_payload is not None:
        return True
    if not isinstance(payload, dict) or not payload:
        return True
    if _PAYLOAD_KEYS_SYNC_PRODUTO.intersection(payload.keys()):
        return True
    if payload.get("origem_entrada_nf") or payload.get("entrada_nfe"):
        return False
    if payload.keys() & {"c_prod_nf", "ean_embalagem_nf"}:
        return False
    return True


def sincronizar_modelo_produto_de_overlay(
    pid: str,
    ov: ProdutoGestaoOverlayAgro,
    *,
    custo_payload: Decimal | None = None,
    payload: dict | None = None,
) -> Produto | None:
    """Espelha overlay + payload no modelo ``Produto`` (fonte cadastro ``agro_pg``).

    Com ``pdv_edicao_rapida``: nunca sobrescreve campo bom com vazio / «—» / ObjectId
    (bug do lápis PDV). Cadastro modal completo continua podendo limpar campo de propósito.
    Overlay vazio não apaga cadastro existente.
    Vínculo NF (cProd/EAN) não apaga nome/marca/preço.
    """
    import re

    pid64 = str(pid or "").strip()[:64]
    payload = payload or {}
    from produtos.cadastro_overlay_orfao_util import (
        eh_id_overlay_sintetico_validade,
        fundir_overlay_agro_vn_no_canonico,
        overlay_produto_externo_id_canonico,
    )

    if eh_id_overlay_sintetico_validade(pid64):
        canon = overlay_produto_externo_id_canonico(
            codigo=(ov.codigo_nfe or "").strip(), nome=(ov.nome or "").strip()
        )
        if canon and canon != pid64:
            fundir_overlay_agro_vn_no_canonico(pid64, canon, nome=ov.nome or "")
            pid64 = canon
            ov = (
                ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=canon).first()
                or ov
            )
        elif not canon:
            return None
    p = obter_produto_model(pid64)
    if p is not None and not payload_overlay_deve_sincronizar_produto(payload, custo_payload):
        return p
    if p is None and not payload_overlay_deve_sincronizar_produto(payload, custo_payload):
        return None
    _re_oid = re.compile(r"^[0-9a-f]{24}$", re.I)
    pdv_rapida = str(payload.get("pdv_edicao_rapida") or "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
        "sim",
        "s",
    )

    def _txt(key: str, mx: int = 300) -> str:
        return str(payload.get(key) or "").strip()[:mx]

    def _parece_oid(s: str) -> bool:
        return bool(_re_oid.fullmatch(str(s or "").strip()))

    def _vazio_ou_traco(s: str | None) -> bool:
        t = str(s or "").strip()
        return (not t) or t in ("—", "-", "–", "---", "...")

    def _manter(novo, antigo, *, mx: int | None = None, rejeitar_oid: bool = False):
        """No lápis PDV: prefere manter o Produto se o novo vier vazio/ruim."""
        ns = str(novo if novo is not None else "").strip()
        ant = str(antigo if antigo is not None else "").strip()
        if mx is not None:
            ns = ns[:mx]
            ant = ant[:mx]
        if not pdv_rapida:
            if rejeitar_oid and _parece_oid(ns) and ant and not _parece_oid(ant):
                return ant
            return ns if ns or not rejeitar_oid else (ant or ns)
        if _vazio_ou_traco(ns):
            return ant if ant else (ns or None)
        if rejeitar_oid and _parece_oid(ns):
            if ant and not _parece_oid(ant):
                return ant
            return ant or ""
        return ns

    from produtos.cadastro_codigo_sequencial_util import gm_sugerido_de_codigo_sistema

    cod_sys = _txt("codigo", 50)
    # Nunca usar o Id Mongo (pid) como codigo_interno se o Produto já tem código bom.
    cod_interno_cand = cod_sys[:50] if cod_sys else (_txt("codigo_nfe", 64)[:50] or "")
    if not cod_interno_cand and p is not None:
        cod_interno_cand = str(p.codigo_interno or "").strip()[:50]
    if not cod_interno_cand and not _parece_oid(pid64):
        cod_interno_cand = pid64[:50]
    if pdv_rapida:
        codigo_interno = (
            _manter(
                cod_interno_cand,
                p.codigo_interno if p is not None else "",
                mx=50,
                rejeitar_oid=True,
            )
            or ""
        )
    else:
        codigo_interno = (
            cod_sys[:50]
            if cod_sys
            else (
                _txt("codigo_nfe", 64)[:50]
                or (str(p.codigo_interno or "").strip()[:50] if p is not None else "")
                or ("" if _parece_oid(pid64) else pid64[:50])
            )
        )

    codigo_nfe_cand = (
        ov.codigo_nfe.strip()
        or _txt("codigo_nfe", 64)
        or gm_sugerido_de_codigo_sistema(cod_sys)
        or ""
    )
    if pdv_rapida:
        codigo_nfe_val = (
            _manter(
                codigo_nfe_cand,
                p.codigo_nfe if p is not None else "",
                mx=64,
                rejeitar_oid=True,
            )
            or ""
        )
    else:
        codigo_nfe_val = (
            codigo_nfe_cand
            or (str(p.codigo_nfe or "").strip() if p is not None else "")
            or codigo_interno
        )[:64]

    nome_cand = (ov.nome.strip() if ov.nome.strip() else _txt("nome", 300)) or ""
    keys = set(payload.keys())
    if pdv_rapida:
        nome = (
            _manter(
                nome_cand,
                p.nome if p is not None else "",
                mx=300,
                rejeitar_oid=True,
            )
            or "—"
        )
    else:
        nome = nome_cand or (str(p.nome or "").strip() if p is not None else "") or "—"
    if p is not None and _vazio_ou_traco(nome_cand):
        if "nome" in keys:
            nome = str(p.nome or "").strip() or nome
        else:
            nome = str(p.nome or "").strip() or nome
        nome = (
            _manter(
                nome_cand,
                p.nome if p is not None else "",
                mx=300,
                rejeitar_oid=True,
            )
            or "—"
        )
    else:
        nome = nome_cand or (str(p.nome or "").strip() if p is not None else "") or "—"

    custo = custo_payload
    if custo is None and ov.cadastro_extras and isinstance(ov.cadastro_extras, dict):
        raw_ce = ov.cadastro_extras.get("preco_custo_overlay")
        if raw_ce is not None:
            custo = _dec_opt(raw_ce)
    if custo is None and p is not None:
        custo = p.custo
    if custo is None:
        custo = Decimal("0")

    pv = ov.preco_venda if ov.preco_venda is not None else (p.preco_venda if p else Decimal("0"))
    ativo = True
    cad_inativo = False
    if ov.ativo_exibicao is not None:
        ativo = bool(ov.ativo_exibicao)
        cad_inativo = not ativo

    modelo_val = ""
    if "modelo" in payload:
        modelo_val = _txt("modelo", 200)
    elif ov.cadastro_extras and isinstance(ov.cadastro_extras, dict):
        modelo_val = str(ov.cadastro_extras.get("modelo") or "").strip()[:200]
    elif p is not None:
        modelo_val = str(getattr(p, "modelo", None) or "").strip()[:200]

    cb_cand = ov.codigo_barras.strip() or None
    # Custo/preço da nota não mandam o código. Overlay vazio não pode apagar o que já está no produto.
    if (
        not cb_cand
        and "codigo_barras" not in payload
        and p is not None
        and str(p.codigo_barras or "").strip()
    ):
        cb_cand = str(p.codigo_barras).strip()[:50]

    def _sem_apagar(novo, antigo, chave: str, mx: int) -> str:
        ns = str(novo or "").strip()[:mx]
        if ns:
            return ns
        if chave in payload:
            return ""
        return str(antigo or "").strip()[:mx]

    if pdv_rapida:
        defaults = {
            "codigo_interno": codigo_interno[:50],
            "codigo_nfe": codigo_nfe_val[:64],
            "codigo_barras": _manter(
                cb_cand,
                p.codigo_barras if p is not None else None,
                mx=50,
                rejeitar_oid=True,
            ),
            "nome": nome[:300],
            "marca": _manter(ov.marca.strip(), p.marca if p is not None else "", mx=120) or "",
            "modelo": _manter(
                modelo_val, getattr(p, "modelo", None) if p is not None else "", mx=200
            )
            or "",
            "categoria": _manter(
                ov.categoria.strip() or None,
                p.categoria if p is not None else None,
                mx=200,
            ),
            "subcategoria": _manter(
                ov.subcategoria.strip(),
                p.subcategoria if p is not None else "",
                mx=200,
            )
            or "",
            "subcategoria_2": _manter(
                ov.subcategoria_2.strip(),
                p.subcategoria_2 if p is not None else "",
                mx=200,
            )
            or "",
            "subcategoria_3": _manter(
                ov.subcategoria_3.strip(),
                p.subcategoria_3 if p is not None else "",
                mx=200,
            )
            or "",
            "subcategoria_4": _manter(
                ov.subcategoria_4.strip(),
                p.subcategoria_4 if p is not None else "",
                mx=200,
            )
            or "",
            "fornecedor_texto": _manter(
                ov.fornecedor_texto.strip(),
                p.fornecedor_texto if p is not None else "",
                mx=300,
            )
            or "",
            "unidade": (
                _manter(ov.unidade.strip(), p.unidade if p is not None else "UN", mx=20) or "UN"
            )[:20],
            "descricao": _manter(
                ov.descricao.strip(),
                p.descricao if p is not None else "",
                mx=16000,
            )
            or "",
            "custo": custo,
            "preco_venda": pv,
            "ativo": ativo,
            "cadastro_inativo": cad_inativo,
        }
    else:
        ant = p
        defaults = {
            "codigo_interno": (codigo_interno or "")[:50],
            "codigo_nfe": (codigo_nfe_val or "")[:64],
            "codigo_barras": cb_cand,
            "nome": nome[:300],
            "marca": _sem_apagar(ov.marca, ant.marca if ant else "", "marca", 120),
            "modelo": _sem_apagar(modelo_val, getattr(ant, "modelo", "") if ant else "", "modelo", 200),
            "categoria": _sem_apagar(ov.categoria, ant.categoria if ant else "", "categoria", 200) or None,
            "subcategoria": _sem_apagar(ov.subcategoria, ant.subcategoria if ant else "", "subcategoria", 200),
            "subcategoria_2": _sem_apagar(
                ov.subcategoria_2, ant.subcategoria_2 if ant else "", "subcategoria_2", 200
            ),
            "subcategoria_3": _sem_apagar(
                ov.subcategoria_3, ant.subcategoria_3 if ant else "", "subcategoria_3", 200
            ),
            "subcategoria_4": _sem_apagar(
                ov.subcategoria_4, ant.subcategoria_4 if ant else "", "subcategoria_4", 200
            ),
            "fornecedor_texto": _sem_apagar(
                ov.fornecedor_texto, ant.fornecedor_texto if ant else "", "fornecedor_texto", 300
            ),
            "unidade": (
                _sem_apagar(ov.unidade, ant.unidade if ant else "UN", "unidade", 20) or "UN"
            )[:20],
            "descricao": _sem_apagar(ov.descricao, ant.descricao if ant else "", "descricao", 16000),
            "custo": custo,
            "preco_venda": pv,
            "ativo": ativo,
            "cadastro_inativo": cad_inativo,
        }
    if p is None:
        if eh_id_overlay_sintetico_validade(pid64):
            return None
        p = Produto.objects.create(produto_externo_id=pid64, **defaults)
    else:
        for k, v in defaults.items():
            setattr(p, k, v)
        p.save()
    return p


def try_criar_produto_postgres_somente_agro(payload: dict) -> tuple[dict | None, str | None]:
    """Cria ``Produto`` mínimo (somente SisVale). Retorna (erro_json, None) ou (None, novo_id)."""
    from django.http import JsonResponse

    def pt(key: str, mx: int = 300) -> str:
        return str(payload.get(key) or "").strip()[:mx]

    nome = pt("nome", 300)
    if len(nome) < 2:
        return (
            JsonResponse(
                {"ok": False, "erro": "Informe o nome do produto (mínimo 2 caracteres)."},
                status=400,
            ),
            None,
        )

    cod_int = pt("codigo", 80)
    cod_nfe = pt("codigo_nfe", 64)
    cod_cb = pt("codigo_barras", 80)
    if cod_int.lower() == "__novo__":
        cod_int = ""
    if cod_nfe.lower() == "__novo__":
        cod_nfe = ""

    from produtos.cadastro_codigo_sequencial_util import (
        alocar_codigo_sequencial_novo_cadastro,
        erro_codigo_sistema_4_digitos,
        gm_sugerido_de_codigo_sistema,
    )

    if not cod_int and not cod_nfe:
        err_al, c_sys, c_gm = alocar_codigo_sequencial_novo_cadastro(None, None)
        if err_al is not None:
            return (
                JsonResponse(
                    {"ok": False, "erro": err_al.get("erro", "Erro ao gerar código.")},
                    status=int(err_al.get("status") or 400),
                ),
                None,
            )
        cod_int = str(c_sys or "").strip()
        cod_nfe = str(c_gm or "").strip()
    else:
        err_cod = erro_codigo_sistema_4_digitos(cod_int, obrigatorio=True)
        if err_cod:
            return JsonResponse({"ok": False, "erro": err_cod}, status=400), None
        if not cod_nfe:
            cod_nfe = gm_sugerido_de_codigo_sistema(cod_int)

    from produtos.cadastro_codigos_unicos_util import erro_codigos_cadastro_novo

    err_unicos = erro_codigos_cadastro_novo(
        codigo_nfe=cod_nfe,
        codigo_interno=cod_int,
        codigo_barras=cod_cb,
    )
    if err_unicos:
        return JsonResponse({"ok": False, "erro": err_unicos}, status=409), None

    if not cod_int and not cod_nfe and not cod_cb:
        return (
            JsonResponse(
                {
                    "ok": False,
                    "erro": "Informe código interno, código NFe/GM ou código de barras.",
                },
                status=400,
            ),
            None,
        )

    try:
        pv = _dec_opt(payload.get("preco_venda")) or Decimal("0")
        pc = _dec_opt(payload.get("preco_custo")) or Decimal("0")
    except Exception:
        return JsonResponse({"ok": False, "erro": "Preço inválido."}, status=400), None

    from django.db import transaction

    from produtos.agro_codigo_barras_loja_util import (
        bloquear_alocacao_codigo_barras_loja,
        validar_codigo_barras_loja_para_salvar,
    )

    with transaction.atomic():
        bloquear_alocacao_codigo_barras_loja()
        erro_cb = validar_codigo_barras_loja_para_salvar(cod_cb)
        if erro_cb:
            return JsonResponse({"ok": False, "erro": erro_cb}, status=409), None
        for _ in range(16):
            cand = "AGRO" + secrets.token_hex(12).upper()
            if not Produto.objects.filter(produto_externo_id=cand).exists():
                novo_id = cand
                break
        else:
            return JsonResponse({"ok": False, "erro": "Não foi possível gerar Id único."}, status=500), None

        codigo_interno_salvar = (cod_int or novo_id)[:50]
        codigo_nfe_salvar = (cod_nfe or cod_int or novo_id)[:64]

        Produto.objects.create(
            produto_externo_id=novo_id,
            codigo_interno=codigo_interno_salvar,
            codigo_nfe=codigo_nfe_salvar,
            codigo_barras=cod_cb[:50] if cod_cb else None,
            nome=nome,
            marca=pt("marca", 120),
            categoria=pt("categoria", 200) or None,
            subcategoria=pt("subcategoria", 200),
            fornecedor_texto=pt("fornecedor_texto", 300),
            unidade=pt("unidade", 20) or "UN",
            descricao=str(payload.get("descricao") or "")[:16000],
            custo=pc,
            preco_venda=pv,
            cadastro_somente_agro=True,
            cadastro_inativo=False,
            ativo=True,
        )
    return None, novo_id


def defaults_import_com_overlay(pid: str, defaults: dict) -> dict:
    from .models import DeliveryTermo
    from django.core.cache import cache
    out = _defaults_import_sem_equivalencia(pid, defaults)
    atual = str(out.get('marca') or '').strip()
    if not atual:
        return out
    mapa = cache.get('delivery_equivalencias_v2')
    if mapa is None:
        mapa = dict(DeliveryTermo.objects.filter(tipo='anterior').values_list('chave','valor'))
        cache.set('delivery_equivalencias_v2',mapa,60)
    vistos=set()
    while atual in mapa and atual not in vistos:
        vistos.add(atual)
        atual=mapa[atual]
    return dict(out,marca=atual) if vistos else out


def _defaults_import_sem_equivalencia(pid: str, defaults: dict) -> dict:
    """Mescla overlay local no dict de import Mongo→PG (preço da loja prevalece)."""
    ov = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=pid[:64]).first()
    if not ov:
        return defaults
    out = dict(defaults)
    if ov.nome.strip():
        out["nome"] = ov.nome.strip()[:300]
    if ov.marca.strip():
        out["marca"] = ov.marca.strip()[:120]
    if ov.categoria.strip():
        out["categoria"] = ov.categoria.strip()[:200]
    if ov.subcategoria.strip():
        out["subcategoria"] = ov.subcategoria.strip()[:200]
    if ov.fornecedor_texto.strip():
        out["fornecedor_texto"] = ov.fornecedor_texto.strip()[:300]
    if ov.unidade.strip():
        out["unidade"] = ov.unidade.strip()[:20]
    if ov.codigo_barras.strip():
        out["codigo_barras"] = ov.codigo_barras.strip()[:50]
    if ov.codigo_nfe.strip():
        out["codigo_nfe"] = ov.codigo_nfe.strip()[:64]
        out["codigo_interno"] = ov.codigo_nfe.strip()[:50]
    if ov.preco_venda is not None:
        out["preco_venda"] = ov.preco_venda
    if ov.ativo_exibicao is not None:
        out["ativo"] = bool(ov.ativo_exibicao)
        out["cadastro_inativo"] = not bool(ov.ativo_exibicao)
    ce = ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else {}
    if ce.get("preco_custo_overlay") is not None:
        try:
            out["custo"] = Decimal(str(ce["preco_custo_overlay"])).quantize(Decimal("0.01"))
        except Exception:
            pass
    return out


def _queryset_gestao_status(status_q: str):
    """Queryset ``Produto`` conforme filtro status da gestão operacional."""
    status_q = (status_q or "ativos").strip().lower()
    if status_q == "inativos":
        return Produto.objects.filter(Q(cadastro_inativo=True) | Q(ativo=False))
    if status_q == "todos":
        return Produto.objects.all()
    return queryset_catalogo_ativos(inativos=False)


def row_para_doc_gestao_lista(row: dict) -> dict:
    """Documento estilo Mongo para ``_linha_gestao_produto_json``."""
    inativo = bool(row.get("inativo"))
    cat = str(row.get("categoria") or "").strip()
    sub = str(row.get("subcategoria") or "").strip()
    forn = str(row.get("fornecedor") or "").strip()
    cod = str(row.get("codigo") or "").strip()
    cnfe = str(row.get("codigo_nfe") or cod).strip()
    pid = str(row.get("id") or "").strip()
    return {
        "Id": pid,
        "_id": pid,
        "CadastroInativo": inativo,
        "Nome": str(row.get("nome") or "").strip(),
        "Marca": str(row.get("marca") or "").strip(),
        "NomeCategoria": cat,
        "Categoria": cat,
        "Grupo": cat,
        "NomeFornecedor": forn,
        "Fornecedor": forn,
        "SubGrupo": sub,
        "Subcategoria": sub,
        "NomeSubcategoria": sub,
        "CodigoNFe": cnfe,
        "Codigo": cod,
        "CodigoBarras": str(row.get("codigo_barras") or "").strip(),
        "Unidade": str(row.get("unidade") or "UN").strip() or "UN",
        "ValorVenda": row.get("preco_venda"),
        "PrecoVenda": row.get("preco_venda"),
        "PrecoCusto": row.get("preco_custo"),
        "ValorCusto": row.get("preco_custo"),
        "Descricao": str(row.get("descricao") or "").strip(),
    }


def _gestao_aplicar_filtros_qs(qs, *, marca: str, categoria: str, fornecedor: str):
    marca = (marca or "").strip()
    categoria = (categoria or "").strip()
    fornecedor = (fornecedor or "").strip()
    if marca:
        qs = qs.filter(marca=marca)
    if categoria:
        qs = qs.filter(categoria=categoria)
    if fornecedor:
        qs = qs.filter(fornecedor_texto__icontains=fornecedor)
    return qs


def listar_gestao_paginado(
    *,
    pagina: int = 1,
    por_pagina: int = 40,
    status_q: str = "ativos",
    marca: str = "",
    categoria: str = "",
    fornecedor: str = "",
) -> tuple[list[dict], bool, int | None]:
    """Lista paginada gestão operacional (Postgres + overlay)."""
    qs = _queryset_gestao_status(status_q)
    qs = _gestao_aplicar_filtros_qs(qs, marca=marca, categoria=categoria, fornecedor=fornecedor)
    skip = max(0, (pagina - 1) * por_pagina)
    chunk = list(qs.order_by("nome", "pk")[skip : skip + por_pagina + 1])
    has_more = len(chunk) > por_pagina
    rows = _rows_de_produtos(chunk[:por_pagina])
    return rows, has_more, None


def _gestao_row_passa_status(row: dict, status_q: str) -> bool:
    inativo = bool(row.get("inativo"))
    if status_q == "inativos":
        return inativo
    if status_q == "todos":
        return True
    return not inativo


def _gestao_row_passa_filtros(row: dict, marca: str, categoria: str, fornecedor: str) -> bool:
    if marca and str(row.get("marca") or "").strip() != marca:
        return False
    if categoria and str(row.get("categoria") or "").strip() != categoria:
        return False
    if fornecedor:
        f = str(row.get("fornecedor") or "").strip().lower()
        if fornecedor.strip().lower() not in f:
            return False
    return True


def buscar_gestao(
    q: str,
    *,
    limit: int = 120,
    status_q: str = "ativos",
    marca: str = "",
    categoria: str = "",
    fornecedor: str = "",
    filtros: dict | None = None,
) -> list[dict]:
    """Busca gestão com filtros (Postgres)."""
    include_inactive = status_q in ("todos", "inativos")
    # Com filtros avançados (estoque/data/multi), amplia o pool da busca e filtra depois.
    lim_busca = limit
    if filtros:
        from produtos.cadastro_filtros_util import filtros_cadastro_ativos

        if filtros_cadastro_ativos(filtros):
            lim_busca = max(int(limit or 120), 400)
    rows = buscar(q, limit=lim_busca, inativos=include_inactive)
    out: list[dict] = []
    for row in rows:
        if not _gestao_row_passa_status(row, status_q):
            continue
        if filtros:
            from produtos.cadastro_filtros_util import row_passa_filtros_cadastro

            # Estoque precisa de saldo — aplica dims sem estoque aqui; estoque depois do enrich.
            f_sem_est = dict(filtros)
            f_sem_est["estoque_sinal"] = ""
            if not row_passa_filtros_cadastro(row, f_sem_est):
                continue
        elif not _gestao_row_passa_filtros(row, marca, categoria, fornecedor):
            continue
        out.append(row)
    return out[: max(1, int(limit or 120))]


def _faceta_valores_distintos(valores, *, limite: int = 200) -> list[str]:
    seen: set[str] = set()
    uniq: list[str] = []
    for raw in valores:
        s = str(raw or "").strip()
        if not s:
            continue
        key = s.lower()
        if key in seen:
            continue
        seen.add(key)
        uniq.append(s)
    uniq.sort(key=lambda x: x.lower())
    lim = int(limite or 0)
    if lim > 0:
        return uniq[:lim]
    return uniq


def compras_dimensoes_relatorio(
    tipo: str,
    q: str = "",
    *,
    completa: bool = False,
    limit: int = 40,
) -> list[str]:
    """Categorias ou unidades distintas (Postgres + overlay) — relatórios Compras sem Mongo."""
    tipo = (tipo or "").strip().lower()
    if tipo not in ("categoria", "unidade"):
        return []
    lim = min(max(int(limit or 40), 1), 500 if completa else 80)
    qtxt = (q or "").strip()[:120]
    seen: set[str] = set()
    out: list[str] = []

    def _add(val: object) -> None:
        s = str(val or "").strip()
        if not s:
            return
        if qtxt and qtxt.lower() not in s.lower():
            return
        k = s.lower()
        if k in seen:
            return
        seen.add(k)
        out.append(s)

    qs = queryset_catalogo_ativos(inativos=False)
    if tipo == "categoria":
        for fld in ("categoria", "subcategoria"):
            qv = qs.exclude(**{fld: ""})
            if qtxt:
                qv = qv.filter(**{f"{fld}__icontains": qtxt})
            cap = 5000 if completa else 400
            for v in qv.values_list(fld, flat=True).distinct()[:cap]:
                _add(v)
                if not completa and len(out) >= lim:
                    break
        oqs = ProdutoGestaoOverlayAgro.objects.exclude(categoria="")
        if qtxt:
            oqs = oqs.filter(categoria__icontains=qtxt)
        for v in oqs.values_list("categoria", flat=True).distinct()[:2400 if completa else 240]:
            _add(v)
    else:
        for v in qs.exclude(unidade="").values_list("unidade", flat=True).distinct()[
            :5000 if completa else 400
        ]:
            _add(v)
        oqs = ProdutoGestaoOverlayAgro.objects.exclude(unidade="")
        if qtxt:
            oqs = oqs.filter(unidade__icontains=qtxt)
        for v in oqs.values_list("unidade", flat=True).distinct()[:2400 if completa else 240]:
            _add(v)

    out.sort(key=lambda x: x.lower())
    return out[:lim]


def lista_produto_externo_ids_por_categoria(categoria: str, *, limit: int = 800) -> list[str]:
    cat = str(categoria or "").strip()
    if not cat:
        return []
    lim = max(1, min(int(limit or 800), 1200))
    esc = cat[:200]
    qs = queryset_catalogo_ativos(inativos=False).filter(
        Q(categoria__icontains=esc) | Q(subcategoria__icontains=esc)
    )
    ids: list[str] = []
    seen: set[str] = set()
    for p in qs.order_by("nome")[: lim + 200]:
        pid = str(p.produto_externo_id or p.pk).strip()
        if not pid or pid in seen:
            continue
        seen.add(pid)
        ids.append(pid)
        if len(ids) >= lim:
            break
    for oid in _produto_overlay_ids_categoria_agro(cat):
        if oid not in seen and len(ids) < lim:
            seen.add(oid)
            ids.append(oid)
    return ids[:lim]


def doc_pedido_erp_por_externo_id(pid: str) -> dict | None:
    """Documento estilo Mongo para ``_linha_item_pedido_erp`` sem espelho ERP."""
    esc = str(pid or "").strip()
    if not esc:
        return None
    q = Q(produto_externo_id=esc) | Q(erp_produto_id=esc)
    if esc.isdigit():
        try:
            q |= Q(pk=int(esc))
        except ValueError:
            pass
    p = Produto.objects.filter(q).first()
    if p:
        pid_key = str(p.produto_externo_id or p.erp_produto_id or p.pk).strip()[:64]
        ov_map = _overlay_mapa_por_ids([pid_key])
        return row_para_doc_gestao_lista(
            produto_agro_para_row(
                p, ov=ov_map.get(pid_key), resolver_overlay_faltante=False
            )
        )
    ov = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=esc[:64]).first()
    if not ov:
        return None
    row = {
        "id": esc,
        "nome": (ov.nome or "").strip() or esc,
        "codigo": (ov.codigo_nfe or ov.codigo_barras or esc).strip(),
        "codigo_nfe": (ov.codigo_nfe or esc).strip(),
        "codigo_barras": (ov.codigo_barras or "").strip(),
        "inativo": False,
    }
    return row_para_doc_gestao_lista(row)


def produtos_docs_relatorio_por_externo_ids(p_ids: list[str]) -> list[dict]:
    """Documentos estilo Mongo para planilhas Compras (categoria/unidade) sem catálogo Mongo."""
    ids: list[str] = []
    seen: set[str] = set()
    pk_cand: list[int] = []
    for raw in p_ids or []:
        s = str(raw or "").strip()
        if not s or s in seen:
            continue
        seen.add(s)
        ids.append(s[:64])
        if s.isdigit():
            try:
                pk_cand.append(int(s))
            except ValueError:
                pass
    if not ids:
        return []
    q = Q(produto_externo_id__in=ids[:900]) | Q(erp_produto_id__in=ids[:900])
    if pk_cand:
        q |= Q(pk__in=pk_cand[:900])
    produtos = list(Produto.objects.filter(q).distinct()[:1200])
    return [row_para_doc_gestao_lista(r) for r in _rows_de_produtos(produtos)]


def lista_produto_externo_ids_por_unidade(unidade: str, *, limit: int = 800) -> list[str]:
    uni = str(unidade or "").strip()
    if not uni:
        return []
    lim = max(1, min(int(limit or 800), 1200))
    qs = queryset_catalogo_ativos(inativos=False).filter(unidade__iexact=uni[:20])
    ids: list[str] = []
    seen: set[str] = set()
    for p in qs.order_by("nome")[:lim]:
        pid = str(p.produto_externo_id or p.pk).strip()
        if pid and pid not in seen:
            seen.add(pid)
            ids.append(pid)
    for oid in _produto_overlay_ids_unidade_agro(uni):
        if oid not in seen and len(ids) < lim:
            seen.add(oid)
            ids.append(oid)
    return ids[:lim]


def lista_produto_externo_ids_por_fornecedor(
    fornecedor_nome: str,
    fornecedor_id: str | None = None,
    *,
    limit: int = 800,
) -> tuple[list[str], dict[str, str]]:
    """IDs ativos cujo fornecedor no catálogo/overlay casa com nome (folha Compras sem Mongo)."""
    fn = str(fornecedor_nome or "").strip()
    _fid = str(fornecedor_id or "").strip()  # reservado — catálogo PG não tem id ERP de fornecedor
    if not fn and not _fid:
        return [], {}
    lim = max(1, min(int(limit or 800), 1200))
    ids: list[str] = []
    nomes: dict[str, str] = {}
    seen: set[str] = set()

    def _add(pid: str, nome: str = "") -> None:
        p = str(pid or "").strip()
        if not p or p in seen:
            return
        seen.add(p)
        ids.append(p)
        nm = str(nome or "").strip()
        if nm:
            nomes[p] = nm
            if p.isdigit():
                nomes[str(int(p))] = nm

    # Termos: nome completo + 1º token (ex. «ADIMAX» dentro de razão social longa do autocomplete).
    termos: list[str] = []
    if fn:
        termos.append(fn[:120])
        tok = fn.split()[0][:40]
        if tok and tok.casefold() != fn.casefold() and len(tok) >= 3:
            termos.append(tok)

    qs = queryset_catalogo_ativos(inativos=False)
    if termos:
        from django.db.models import Q

        q_forn = Q()
        for t in termos:
            q_forn |= Q(fornecedor_texto__icontains=t)
        qs = qs.filter(q_forn)
    else:
        qs = qs.none()
    for p in qs.order_by("nome")[: lim + 200]:
        pid = str(p.produto_externo_id or p.pk).strip()
        _add(pid, (p.nome or "").strip())
        if len(ids) >= lim:
            break
    if fn:
        for termo in termos or [fn]:
            for oid in _produto_overlay_ids_fornecedor_agro(termo):
                if len(ids) >= lim:
                    break
                if oid not in seen:
                    _add(oid)
            if len(ids) >= lim:
                break
    return ids[:lim], nomes


def _produto_overlay_ids_categoria_agro(termo: str) -> list[str]:
    t = str(termo or "").strip()
    if not t:
        return []
    try:
        return [
            str(x).strip()
            for x in ProdutoGestaoOverlayAgro.objects.filter(categoria__iexact=t[:200]).values_list(
                "produto_externo_id", flat=True
            )[:1600]
            if x
        ]
    except Exception:
        return []


def _produto_overlay_ids_unidade_agro(termo: str) -> list[str]:
    t = str(termo or "").strip()
    if not t:
        return []
    try:
        return [
            str(x).strip()
            for x in ProdutoGestaoOverlayAgro.objects.filter(unidade__iexact=t[:20]).values_list(
                "produto_externo_id", flat=True
            )[:1600]
            if x
        ]
    except Exception:
        return []


def _produto_overlay_ids_fornecedor_agro(termo: str) -> list[str]:
    t = str(termo or "").strip()
    if not t:
        return []
    try:
        return [
            str(x).strip()
            for x in ProdutoGestaoOverlayAgro.objects.filter(
                fornecedor_texto__icontains=t[:120]
            ).values_list("produto_externo_id", flat=True)[:1600]
            if x
        ]
    except Exception:
        return []


def facetas_gestao(*, limite: int = 500) -> dict[str, list[str]]:
    """Marcas, categorias, subcategorias e fornecedores (Postgres + overlay + PIN)."""
    lim_cat = max(1, min(int(limite or 500), 2000))
    qs = queryset_catalogo_ativos(inativos=False)
    marcas = _faceta_valores_distintos(qs.exclude(marca="").values_list("marca", flat=True).distinct(), limite=0)
    categorias = _faceta_valores_distintos(
        qs.exclude(categoria="").values_list("categoria", flat=True).distinct(), limite=lim_cat
    )
    subcategorias = _faceta_valores_distintos(
        qs.exclude(subcategoria="").values_list("subcategoria", flat=True).distinct(), limite=lim_cat
    )
    fornecedores = _faceta_valores_distintos(
        qs.exclude(fornecedor_texto="").values_list("fornecedor_texto", flat=True).distinct(), limite=lim_cat + 200
    )

    ov_qs = ProdutoGestaoOverlayAgro.objects.all()
    marcas = _faceta_valores_distintos(
        list(marcas)
        + [x for x in ov_qs.exclude(marca="").values_list("marca", flat=True).distinct()],
        limite=0,
    )
    categorias = _faceta_valores_distintos(
        list(categorias)
        + [x for x in ov_qs.exclude(categoria="").values_list("categoria", flat=True).distinct()],
        limite=lim_cat,
    )
    subcategorias = _faceta_valores_distintos(
        list(subcategorias)
        + [x for x in ov_qs.exclude(subcategoria="").values_list("subcategoria", flat=True).distinct()],
        limite=lim_cat,
    )
    fornecedores = _faceta_valores_distintos(
        list(fornecedores)
        + [x for x in ov_qs.exclude(fornecedor_texto="").values_list("fornecedor_texto", flat=True).distinct()],
        limite=lim_cat + 200,
    )
    unidades = _faceta_valores_distintos(
        list(qs.exclude(unidade="").values_list("unidade", flat=True).distinct())
        + [x for x in ov_qs.exclude(unidade="").values_list("unidade", flat=True).distinct()],
        limite=lim_cat,
    )
    subcategorias_2 = _faceta_valores_distintos(
        list(qs.exclude(subcategoria_2="").values_list("subcategoria_2", flat=True).distinct())
        + [x for x in ov_qs.exclude(subcategoria_2="").values_list("subcategoria_2", flat=True).distinct()],
        limite=lim_cat,
    )
    subcategorias_3 = _faceta_valores_distintos(
        list(qs.exclude(subcategoria_3="").values_list("subcategoria_3", flat=True).distinct())
        + [x for x in ov_qs.exclude(subcategoria_3="").values_list("subcategoria_3", flat=True).distinct()],
        limite=lim_cat,
    )
    subcategorias_4 = _faceta_valores_distintos(
        list(qs.exclude(subcategoria_4="").values_list("subcategoria_4", flat=True).distinct())
        + [x for x in ov_qs.exclude(subcategoria_4="").values_list("subcategoria_4", flat=True).distinct()],
        limite=lim_cat,
    )
    modelos = _faceta_valores_distintos(
        list(qs.exclude(modelo="").values_list("modelo", flat=True).distinct()),
        limite=lim_cat,
    )
    
    # Valores autorizados com PIN (faceta-nova) — entram na lista mesmo antes de gravar no produto.
    pin_extra = _facetas_autorizadas_por_pin()
    marcas = _faceta_valores_distintos(list(marcas) + pin_extra.get("marcas", []), limite=0)
    categorias = _faceta_valores_distintos(list(categorias) + pin_extra.get("categorias", []), limite=lim_cat)
    subcategorias = _faceta_valores_distintos(
        list(subcategorias) + pin_extra.get("subcategorias", []), limite=lim_cat
    )
    fornecedores = _faceta_valores_distintos(
        list(fornecedores) + pin_extra.get("fornecedores", []), limite=lim_cat + 200
    )
    unidades = _faceta_valores_distintos(list(unidades) + pin_extra.get("unidades", []), limite=lim_cat)

    from .models import DeliveryTermo
    antigas = set(DeliveryTermo.objects.filter(tipo='anterior').values_list('chave',flat=True))
    return {
        "marcas": [m for m in marcas if m not in antigas],
        "categorias": categorias,
        "subcategorias": subcategorias,
        "subcategorias_2": subcategorias_2,
        "subcategorias_3": subcategorias_3,
        "subcategorias_4": subcategorias_4,
        "fornecedores": fornecedores,
        "unidades": unidades,
        "modelos": modelos,
    }



def _facetas_autorizadas_por_pin(*, limite_por_tipo: int = 400) -> dict[str, list[str]]:
    """Lê logs ``faceta_*`` (PIN +) e devolve valores limpos por tipo de lista."""
    out: dict[str, list[str]] = {
        "marcas": [],
        "categorias": [],
        "subcategorias": [],
        "fornecedores": [],
        "unidades": [],
    }
    mapa = {
        "faceta_marca": "marcas",
        "faceta_categoria": "categorias",
        "faceta_subcategoria": "subcategorias",
        "faceta_fornecedor": "fornecedores",
        "faceta_unidade": "unidades",
    }
    try:
        from produtos.models import ProdutoCadastroAlteracaoAgro

        qs = (
            ProdutoCadastroAlteracaoAgro.objects.filter(campo__in=list(mapa.keys()))
            .order_by("-id")
            .values_list("campo", "valor_depois")[: limite_por_tipo * len(mapa)]
        )
        buckets: dict[str, list[str]] = {k: [] for k in out}
        for campo, raw in qs:
            key = mapa.get(str(campo or ""))
            if not key:
                continue
            s = str(raw or "").strip()
            if " · PIN " in s:
                s = s.split(" · PIN ", 1)[0].strip()
            if s:
                buckets[key].append(s)
        for k, vals in buckets.items():
            out[k] = _faceta_valores_distintos(vals, limite=limite_por_tipo)
    except Exception:
        pass
    return out

def listar_todos_rows_ativos() -> list[dict]:
    """Todos os produtos ativos do Postgres (catálogo ``agro_pg``).

    Uma query (sem OFFSET paginado) — montar o cache diário do PDV com N páginas
    ``ORDER BY … OFFSET`` sobrecarregava o agro-db na 1ª abertura do dia.
    """
    qs = queryset_catalogo_ativos(inativos=False).order_by("nome", "pk")
    return _rows_de_produtos(list(qs))


def _url_foto_slim_do_overlay(pid: str, ce: dict | None) -> str:
    """URL HTTP da foto do overlay — sem base64 no pacote do caixa."""
    if not isinstance(ce, dict):
        return ""
    d = ce.get("delivery") if isinstance(ce.get("delivery"), dict) else {}
    if not str(d.get("imagem_base64") or "").strip():
        return ""
    try:
        from produtos.fotos_produto_util import url_foto_produto, versao_galeria

        v = versao_galeria(d, None)
        return url_foto_produto(str(pid or "").strip()[:64], 0, v=v, w=64)
    except Exception:
        return ""


def listar_slim_rows_pdv() -> list[dict]:
    """Catálogo SLIM só Postgres p/ busca local do PDV (Plano B).

    Campos: id, nome, codigo, codigo_nfe, codigo_barras, preco_venda, index_codigos,
    busca_texto, marca, categoria, fornecedor, preco_custo* (Compras).
    Sem saldo, sem Mongo, sem N+1, sem hidratar modelos — ``values()`` + 1 batch de overlay.
    """
    from produtos.cadastro_busca_codigo_util import index_codigos_de_campos

    qs = (
        queryset_catalogo_ativos(inativos=False)
        .order_by("nome", "pk")
        .values(
            "pk",
            "produto_externo_id",
            "erp_produto_id",
            "nome",
            "marca",
            "modelo",
            "codigo_interno",
            "codigo_nfe",
            "codigo_barras",
            "preco_venda",
            "categoria",
            "subcategoria",
            "subcategoria_2",
            "fornecedor_texto",
            "custo",
        )
    )
    rows_raw = list(qs)
    if not rows_raw:
        return []

    ids = [
        str(r.get("produto_externo_id") or r.get("erp_produto_id") or r.get("pk") or "").strip()[:64]
        for r in rows_raw
    ]
    ids = [i for i in ids if i]
    ov_map: dict[str, dict] = {}
    if ids:
        # batch em fatias (evita IN gigante)
        for i in range(0, len(ids), 900):
            fatia = ids[i : i + 900]
            for o in ProdutoGestaoOverlayAgro.objects.filter(
                produto_externo_id__in=fatia
            ).values(
                "produto_externo_id",
                "nome",
                "marca",
                "codigo_nfe",
                "codigo_barras",
                "preco_venda",
                "categoria",
                "subcategoria",
                "subcategoria_2",
                "fornecedor_texto",
                "peso_etiqueta",
                "cadastro_extras",
                "ativo_exibicao",
            ):
                pid = str(o.get("produto_externo_id") or "").strip()[:64]
                if pid:
                    ov_map[pid] = o

    out: list[dict] = []
    for r in rows_raw:
        pid = str(r.get("produto_externo_id") or r.get("erp_produto_id") or r.get("pk") or "").strip()
        if not pid:
            continue
        ov = ov_map.get(pid[:64]) or {}
        # Overlay manda na listagem: inativo não entra no pacote do caixa.
        if ov.get("ativo_exibicao") is False:
            continue
        nome = (ov.get("nome") or r.get("nome") or "").strip() or pid
        codigo = (r.get("codigo_interno") or "").strip()
        codigo_nfe = (ov.get("codigo_nfe") or r.get("codigo_nfe") or codigo or "").strip()
        codigo_barras = (ov.get("codigo_barras") or r.get("codigo_barras") or "").strip()
        preco = ov.get("preco_venda")
        if preco is None:
            preco = r.get("preco_venda")
        marca = (str(ov.get("marca") or "").strip() or (r.get("marca") or "").strip())
        modelo = (r.get("modelo") or "").strip()
        categoria = (str(ov.get("categoria") or "").strip() or (r.get("categoria") or "").strip())
        subcategoria = (
            str(ov.get("subcategoria") or "").strip() or (r.get("subcategoria") or "").strip()
        )
        subcategoria_2 = (
            str(ov.get("subcategoria_2") or "").strip() or (r.get("subcategoria_2") or "").strip()
        )
        # Overlay prevalece (mesmo critério da gestão); chave ``fornecedor`` = Compras/PDV.
        fornecedor = (
            str(ov.get("fornecedor_texto") or "").strip()
            or str(r.get("fornecedor_texto") or "").strip()
        )
        ce = ov.get("cadastro_extras") if isinstance(ov.get("cadastro_extras"), dict) else None
        # Custo: overlay (cadastro_extras) prevalece; sen??o custo do cat??logo PG.
        custo_ov = None
        if isinstance(ce, dict) and ce.get("preco_custo_overlay") is not None:
            try:
                custo_ov = float(ce.get("preco_custo_overlay"))
            except (TypeError, ValueError):
                custo_ov = None
        try:
            custo_cat = float(r.get("custo") or 0)
        except (TypeError, ValueError):
            custo_cat = 0.0
        custo_n = float(custo_ov) if custo_ov is not None and custo_ov > 0 else custo_cat
        if custo_n < 0:
            custo_n = 0.0
        peso_etiqueta = str(ov.get("peso_etiqueta") or "").strip()
        from produtos.mongo_index_codigos import (
            _eans_embalagem_nf_de_cadastro_extras,
            codigos_barras_opcionais_de_cadastro_extras,
        )

        extras_ix = list(codigos_barras_opcionais_de_cadastro_extras(ce)) + list(
            _eans_embalagem_nf_de_cadastro_extras(ce)
        )
        ix = index_codigos_de_campos(
            codigo=codigo,
            codigo_nfe=codigo_nfe,
            codigo_barras=codigo_barras,
            extras=extras_ix,
        )
        busca = " ".join(
            x
            for x in (
                nome,
                marca,
                modelo,
                fornecedor,
                codigo,
                codigo_nfe,
                codigo_barras,
                *extras_ix,
            )
            if x
        ).strip()
        # Palavras-chave curtas e já sem acento. A busca local do caixa lê busca_texto.
        pk_txt = ""
        if isinstance(ce, dict):
            pk_txt = str(ce.get("busca_palavras_agro") or ce.get("palavras_chave") or "").strip()
        if pk_txt:
            from integracoes.texto import normalizar

            pk_norm = normalizar(pk_txt)[:240]
            if pk_norm and pk_norm not in busca.lower():
                busca = (busca + " " + pk_norm).strip()
        # PreÃ§os A/B / por forma â€” sem isso o PDV adiciona do cache slim e a forma nÃ£o muda o valor.
        from produtos.precos_forma_pagamento_util import (
            extrair_precos_grupos_cadastro_extras,
            extrair_precos_modo_cadastro_extras,
            extrair_precos_por_forma_cadastro_extras,
        )

        modo = extrair_precos_modo_cadastro_extras(ce)
        pg = extrair_precos_grupos_cadastro_extras(ce)
        ppf = extrair_precos_por_forma_cadastro_extras(ce)
        # Chave ausente (save antigo de «por forma» apagava o modo): se tem mapa por forma,
        # NÃO promover para grupos por lixo A/B. Só A/B puro (legado) → grupos.
        raw_modo = ce.get("precos_modo") if isinstance(ce, dict) else None
        if raw_modo is None or str(raw_modo).strip() == "":
            if pg and not ppf:
                modo = "grupos"
            else:
                modo = "por_forma"
        # Evita modo=grupos sem tabela A/B no slim (PDV trava no preço de lista / crédito).
        if modo == "grupos" and not pg:
            modo = "por_forma"
        row_slim: dict = {
            "id": pid,
            "nome": nome,
            "codigo": codigo,
            "codigo_nfe": codigo_nfe,
            "codigo_barras": codigo_barras,
            "preco_venda": _dec(preco),
            "index_codigos": ix if isinstance(ix, list) else [],
            "busca_texto": busca,
            # campos mÃ­nimos que o PDV espera em normalize
            "marca": marca,
            "categoria": categoria,
            "subcategoria": subcategoria,
            "subcategoria_2": subcategoria_2,
            "fornecedor": fornecedor,
            "peso_etiqueta": peso_etiqueta,
            "preco_custo": _dec(custo_n),
            "preco_custo_final": _dec(custo_n),
            "preco_custo_acrescimo": _dec(custo_n),
            "saldo_centro": 0.0,
            "saldo_vila": 0.0,
            "precos_modo": modo,
        }
        img_ov = _url_foto_slim_do_overlay(pid, ce)
        if img_ov:
            row_slim["imagem"] = img_ov
        if modo == "grupos" and pg:
            row_slim["precos_grupos"] = pg
        if ppf:
            row_slim["precos_por_forma"] = ppf
        out.append(row_slim)
    return out


def row_para_doc_busca_pdv(row: dict) -> dict:
    """Documento estilo Mongo para o loop ``api_buscar_produtos``."""
    from produtos.mongo_index_codigos import INDEX_CODIGOS_CAMPO

    ix = row.get("index_codigos") or []
    return {
        "Id": row.get("id"),
        "_id": row.get("id"),
        "Nome": row.get("nome") or "",
        "Marca": row.get("marca") or "",
        "Codigo": row.get("codigo") or "",
        "CodigoNFe": row.get("codigo_nfe") or row.get("codigo") or "",
        "CodigoBarras": row.get("codigo_barras") or "",
        "EAN_NFe": row.get("codigo_barras") or "",
        "ValorVenda": row.get("preco_venda"),
        "PrecoVenda": row.get("preco_venda"),
        "NomeCategoria": row.get("categoria") or "",
        "Categoria": row.get("categoria") or "",
        "SubGrupo": row.get("subcategoria") or "",
        "NomeFornecedor": row.get("fornecedor") or "",
        INDEX_CODIGOS_CAMPO: ix if isinstance(ix, list) else [],
        "BuscaTexto": row.get("busca_texto") or "",
        # Só a Gestão lê: em "Unidade" o caixa passaria a perguntar o valor em R$ em mais itens.
        "UnidadeFicha": row.get("unidade") or "",
    }


def _alnum_codigo_cmp(val: object) -> str:
    import re

    return re.sub(r"[^a-z0-9]", "", str(val or "").strip().lower())


def _nome_doc_busca_pdv(doc: dict) -> str:
    return str(doc.get("Nome") or doc.get("nome") or "").strip()


def _chaves_codigo_doc_busca_pdv(doc: dict) -> set[str]:
    keys: set[str] = set()
    for k in ("CodigoNFe", "Codigo", "codigo_nfe", "codigo", "CodigoBarras", "codigo_barras"):
        al = _alnum_codigo_cmp(doc.get(k))
        if al and len(al) >= 4:
            keys.add(al)
    ix = doc.get("index_codigos") or doc.get("IndexCodigos")
    if isinstance(ix, list):
        for x in ix:
            al = _alnum_codigo_cmp(x)
            if al and len(al) >= 4:
                keys.add(al)
    return keys


def _dedupe_prods_busca_preferir_com_nome(prods: list) -> list:
    """Remove fantasma Mongo (sem nome) quando Postgres trouxe o mesmo GM/código.

    Dois produtos **com nome** e mesmo GM (ex. GM9503 shampoo + teste) **permanecem**.
    """
    if not prods or len(prods) < 2:
        return prods
    grupos: dict[str, list[int]] = {}
    for i, p in enumerate(prods):
        for k in _chaves_codigo_doc_busca_pdv(p):
            grupos.setdefault(k, []).append(i)
    drop: set[int] = set()
    for idxs in grupos.values():
        if len(idxs) < 2:
            continue
        uniq = sorted(set(idxs))
        if len(uniq) < 2:
            continue

        def _tem_nome(i: int) -> bool:
            return len(_nome_doc_busca_pdv(prods[i]).strip()) >= 2

        com_nome = [i for i in uniq if _tem_nome(i)]
        if len(com_nome) >= 2:
            continue

        def _rank(i: int) -> tuple:
            nome = _nome_doc_busca_pdv(prods[i])
            return (1 if nome else 0, len(nome), i)

        best = max(uniq, key=_rank)
        for i in uniq:
            if i != best and not _tem_nome(i):
                drop.add(i)
    if not drop:
        return prods
    return [p for i, p in enumerate(prods) if i not in drop]


def fundir_doc_mongo_com_row_pg(doc: dict, row: dict) -> dict:
    from produtos.mongo_index_codigos import INDEX_CODIGOS_CAMPO

    out = dict(doc)
    nome_pg = str(row.get("nome") or "").strip()
    if nome_pg:
        out["Nome"] = nome_pg
    if row.get("marca") is not None:
        out["Marca"] = row["marca"]
    cod = row.get("codigo") or ""
    if cod:
        out["Codigo"] = cod
    cnfe = row.get("codigo_nfe") or cod
    if cnfe:
        out["CodigoNFe"] = cnfe
    cb = row.get("codigo_barras")
    if cb:
        out["CodigoBarras"] = cb
        out["EAN_NFe"] = cb
    if row.get("preco_venda") is not None:
        pv = float(row["preco_venda"])
        out["ValorVenda"] = pv
        out["PrecoVenda"] = pv
    if row.get("categoria"):
        out["NomeCategoria"] = row["categoria"]
        out["Categoria"] = row["categoria"]
    if row.get("subcategoria"):
        out["SubGrupo"] = row["subcategoria"]
    if row.get("fornecedor"):
        out["NomeFornecedor"] = row["fornecedor"]
    ix = row.get("index_codigos")
    if isinstance(ix, list) and ix:
        out[INDEX_CODIGOS_CAMPO] = ix
    if row.get("busca_texto"):
        out["BuscaTexto"] = row["busca_texto"]
    return out


def prods_mongo_style_busca_pdv(
    *,
    q: str = "",
    wizard_catalog: bool = False,
    limit: int = 80,
) -> list[dict]:
    """Documentos estilo Mongo a partir do catálogo Postgres (PDV sem espelho)."""
    if wizard_catalog:
        rows = listar_todos_rows_ativos()
    else:
        termo = (q or "").strip()
        rows = list(buscar(termo, limit=limit)) if termo else []
    return [row_para_doc_busca_pdv(r) for r in rows]


def mesclar_prods_busca_pdv(
    prods: list,
    *,
    q: str = "",
    wizard_catalog: bool = False,
    limit: int = 80,
) -> list:
    """Inclui/atualiza produtos do Postgres no resultado de busca do PDV."""
    from produtos.agro_fonte_config import agro_pdv_merge_catalogo_postgres

    if not agro_pdv_merge_catalogo_postgres():
        return prods

    ids_vistos: set[str] = set()
    idx_por_id: dict[str, int] = {}
    for i, p in enumerate(prods):
        pid = str(p.get("Id") or p.get("_id") or "").strip()
        if pid:
            ids_vistos.add(pid)
            idx_por_id[pid] = i

    if wizard_catalog:
        pg_rows = listar_todos_rows_ativos()
    else:
        termo = (q or "").strip()
        pg_rows = buscar(termo, limit=limit) if termo else []

    for row in pg_rows:
        pid = str(row.get("id") or "").strip()
        if not pid:
            continue
        if pid in ids_vistos:
            prods[idx_por_id[pid]] = fundir_doc_mongo_com_row_pg(prods[idx_por_id[pid]], row)
        else:
            prods.append(row_para_doc_busca_pdv(row))
            ids_vistos.add(pid)
            idx_por_id[pid] = len(prods) - 1
    return _dedupe_prods_busca_preferir_com_nome(prods)


def mesclar_catalogo_pdv_cache(itens: list[dict]) -> list[dict]:
    """Mescla catálogo local do PDV (``api_todos_produtos_local``) com Postgres."""
    from produtos.agro_fonte_config import agro_pdv_merge_catalogo_postgres

    if not agro_pdv_merge_catalogo_postgres():
        return itens

    from integracoes.texto import normalizar

    por_id = {str(x.get("id") or ""): x for x in itens if x.get("id") is not None}
    for row in listar_todos_rows_ativos():
        pid = str(row.get("id") or "")
        if not pid:
            continue
        pv = float(row.get("preco_venda") or 0)
        pc = float(row.get("preco_custo") or 0)
        if pid in por_id:
            ex = por_id[pid]
            ex["nome"] = row.get("nome") or ex.get("nome")
            ex["marca"] = row.get("marca") or ex.get("marca")
            ex["preco_venda"] = pv
            ex["preco_custo"] = pc
            ex["preco_custo_final"] = pc
            ex["preco_custo_acrescimo"] = pc
            ex["codigo_nfe"] = row.get("codigo_nfe") or ex.get("codigo_nfe")
            ex["codigo_barras"] = row.get("codigo_barras") or ex.get("codigo_barras")
            ex["categoria"] = row.get("categoria") or ex.get("categoria")
            ex["subcategoria"] = row.get("subcategoria") or ex.get("subcategoria")
            ex["subcategoria_2"] = row.get("subcategoria_2") or ex.get("subcategoria_2") or ""
            ex["subcategoria_3"] = row.get("subcategoria_3") or ex.get("subcategoria_3") or ""
            ex["subcategoria_4"] = row.get("subcategoria_4") or ex.get("subcategoria_4") or ""
            ex["peso_etiqueta"] = row.get("peso_etiqueta") or ex.get("peso_etiqueta") or ""
            ex["fornecedor"] = row.get("fornecedor") or ex.get("fornecedor")
            ix = row.get("index_codigos") or []
            if isinstance(ix, list):
                ex["index_codigos"] = [str(x) for x in ix[:260] if x is not None and str(x).strip()]
            if row.get("precos_modo"):
                ex["precos_modo"] = row.get("precos_modo")
            if isinstance(row.get("precos_grupos"), dict):
                ex["precos_grupos"] = row["precos_grupos"]
            if isinstance(row.get("precos_por_forma"), dict):
                ex["precos_por_forma"] = row["precos_por_forma"]
            partes = [
                row.get("nome"),
                row.get("marca"),
                row.get("codigo_nfe"),
                row.get("codigo_barras"),
                row.get("categoria"),
            ]
            busca = normalizar(" ".join(str(x) for x in partes if x)).strip()
            if busca:
                ex["busca_texto"] = busca
        else:
            ix = row.get("index_codigos") or []
            ix_list = [str(x) for x in ix[:260] if x is not None and str(x).strip()] if isinstance(ix, list) else []
            partes = [
                row.get("nome"),
                row.get("marca"),
                row.get("categoria"),
                row.get("codigo_nfe"),
                row.get("codigo"),
                row.get("codigo_barras"),
            ]
            busca = normalizar(" ".join(str(x) for x in partes if x)).strip()
            novo = {
                "id": pid,
                "nome": row.get("nome"),
                "marca": row.get("marca"),
                "prateleira": "",
                "fornecedor": row.get("fornecedor") or "",
                "categoria": row.get("categoria") or "",
                "subcategoria": row.get("subcategoria") or "",
                "subcategoria_2": row.get("subcategoria_2") or "",
                "subcategoria_3": row.get("subcategoria_3") or "",
                "subcategoria_4": row.get("subcategoria_4") or "",
                "peso_etiqueta": row.get("peso_etiqueta") or "",
                "codigo_nfe": row.get("codigo_nfe") or row.get("codigo"),
                "codigo_barras": row.get("codigo_barras") or "",
                "referencia": "",
                "sku": "",
                "codigo_interno": row.get("codigo") or "",
                "codigo_fornecedor": "",
                "preco_venda": pv,
                "preco_custo": pc,
                "preco_custo_acrescimo": pc,
                "preco_custo_final": pc,
                "saldo_centro": 0.0,
                "saldo_vila": 0.0,
                "saldo_erp_centro": 0.0,
                "saldo_erp_vila": 0.0,
                "busca_texto": busca,
                "media_venda_diaria_30d": 0.0,
                "index_codigos": ix_list,
            }
            if row.get("precos_modo"):
                novo["precos_modo"] = row.get("precos_modo")
            if isinstance(row.get("precos_grupos"), dict):
                novo["precos_grupos"] = row["precos_grupos"]
            if isinstance(row.get("precos_por_forma"), dict):
                novo["precos_por_forma"] = row["precos_por_forma"]
            itens.append(novo)
            por_id[pid] = novo
    return itens
