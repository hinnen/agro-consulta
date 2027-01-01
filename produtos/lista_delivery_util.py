"""Lista do Delivery (Gestão) — conferência do que está / pode estar no celular."""
from __future__ import annotations

from urllib.parse import quote

from typing import Any

from produtos.catalogo_delivery_util import (
    _urls_imagem_produto_catalogo,
    cadastro_permite_vitrine_delivery,
    delivery_de_extras,
    embalagens_canonicas_delivery,
    embalagens_do_card_delivery,
    id_card_delivery,
    item_teste_vitrine,
    mapa_pais_overlays_delivery,
    normalizar_delivery,
    ordenar_tamanhos_delivery,
    ordem_tamanho_delivery,
    peso_e_rotulo_tamanho_delivery,
)
from produtos.estoque_saldo_agro_util import mapa_saldos_operacionais_agro
from produtos.models import CatalogoDeliveryCategoria, Produto, ProdutoGestaoOverlayAgro
from produtos.produto_id_alias_util import com_memo_ids_loja, preparar_ids_loja


def _pid(raw: Any) -> str:
    return str(raw or "").strip()[:64]


def url_abrir_cadastro_erp(pid: str, *, aba: str = "") -> str:
    """Modal do cadastro do dia a dia; ao fechar volta para a Lista do Delivery."""
    ident = quote(_pid(pid), safe="")
    nxt = quote("/produtos/gestao/delivery/?foco=" + ident, safe="")
    u = f"/produtos/cadastro-erp/?abrir={ident}&next={nxt}"
    if aba:
        u += "&aba=" + quote(str(aba).strip(), safe="")
    return u


def _int_safe(v: Any) -> int:
    try:
        return int(v or 0)
    except (TypeError, ValueError):
        return 0


def _bool(v: Any) -> bool:
    if isinstance(v, bool):
        return v
    s = str(v or "").strip().lower()
    return s in ("1", "true", "sim", "on", "yes")


def _cats_map() -> dict[int, CatalogoDeliveryCategoria]:
    return {
        c.pk: c
        for c in CatalogoDeliveryCategoria.objects.filter(ativo=True).only("pk", "nome", "parent_id")
    }


def _label_categoria(d: dict, cats: dict[int, CatalogoDeliveryCategoria]) -> str:
    ids = [
        int(d.get("categoria_id") or 0),
        int(d.get("subcategoria_id") or 0),
        int(d.get("subcategoria2_id") or 0),
        int(d.get("subcategoria3_id") or 0),
        int(d.get("subcategoria4_id") or 0),
    ]
    parts: list[str] = []
    for i in ids:
        cat = cats.get(i) if i else None
        if cat is not None:
            nome = str(getattr(cat, "nome", "") or "").strip()
            if nome:
                parts.append(nome)
    return " › ".join(parts)


def _saldo_total(info: dict | None) -> float:
    info = info or {}
    try:
        c = float(info.get("saldo_centro", info.get("centro", 0)) or 0)
    except (TypeError, ValueError):
        c = 0.0
    try:
        v = float(info.get("saldo_vila", info.get("vila", 0)) or 0)
    except (TypeError, ValueError):
        v = 0.0
    return round(c + v, 3)


def _tamanhos_do_card(
    pid: str,
    d: dict,
    overlays: dict[str, ProdutoGestaoOverlayAgro],
    produtos: dict[str, Produto],
    pais: dict[str, str] | None = None,
) -> list[dict]:
    pid = id_card_delivery(pid) or pid
    emb_raw = embalagens_canonicas_delivery(pid, d)
    out: list[dict] = []
    seen: set[str] = set()
    for e in emb_raw[:8]:
        if not isinstance(e, dict):
            continue
        eid = id_card_delivery(e.get("produto_id") or e.get("id")) or _pid(e.get("produto_id") or e.get("id"))
        if not eid or eid in seen:
            continue
        if pais and eid != pid and pais.get(eid, pid) != pid:
            continue
        seen.add(eid)
        ov = overlays.get(eid)
        pg = produtos.get(eid)
        d_e = delivery_de_extras(getattr(ov, "cadastro_extras", None) or {})
        nome = (
            (ov.nome if ov else "") or (pg.nome if pg else "") or ""
        ).strip()
        codigo = (
            (ov.codigo_nfe if ov else "")
            or (getattr(pg, "codigo_nfe", "") if pg else "")
            or ""
        ).strip()
        rotulo_vinculo = str(e.get("rotulo") or "")
        peso, rotulo = peso_e_rotulo_tamanho_delivery(
            d_e if eid != pid else d,
            rotulo=rotulo_vinculo,
            peso_etiqueta=(ov.peso_etiqueta if ov else "") or "",
            nome=nome,
            codigo=codigo,
            unidade=(ov.unidade if ov else "") or (pg.unidade if pg else "") or "UN",
        )
        out.append(
            {
                "id": eid,
                "rotulo": rotulo,
                "rotulo_vinculo": rotulo_vinculo,
                "unidade": (ov.unidade if ov else "") or (pg.unidade if pg else "") or "UN",
                "marca": (ov.marca if ov else "") or (pg.marca if pg else "") or "",
                "preco": float(ov.preco_venda if ov and ov.preco_venda is not None else (getattr(pg,'preco_venda',0) or 0)),
                "nome": nome,
                "codigo": codigo,
                "e_este": eid == pid,
                "cadastro_inativo": not cadastro_permite_vitrine_delivery(ov=ov, pg=pg),
                "peso_texto": peso,
                "peso_manual": str((d_e if eid != pid else d).get("peso_texto") or ""),
                "ordem": ordem_tamanho_delivery(d_e if eid != pid else d),
            }
        )
    return ordenar_tamanhos_delivery(out)


def montar_linha_lista_delivery(
    *,
    pid: str,
    ov: ProdutoGestaoOverlayAgro | None,
    pg: Produto | None,
    d: dict,
    cats: dict[int, CatalogoDeliveryCategoria],
    saldo_total: float,
    parent_id: str = "",
    parent_nome: str = "",
    tamanhos: list[dict] | None = None,
) -> dict:
    nome_cad = (
        (ov.nome if ov else "") or (pg.nome if pg else "") or ""
    ).strip()
    titulo = str(d.get("titulo") or "").strip()
    nome_vitrine = titulo or nome_cad or "Produto"
    codigo = (
        (ov.codigo_nfe if ov else "")
        or (getattr(pg, "codigo_nfe", "") if pg else "")
        or ""
    ).strip()
    from produtos.catalogo_delivery_util import vender_sem_estoque

    forcar = vender_sem_estoque(d)
    ligado = bool(d.get("ativo"))
    cadastro_ok = cadastro_permite_vitrine_delivery(ov=ov, pg=pg)
    esgotado = (not forcar) and float(saldo_total or 0) <= 0
    thumb, _full = _urls_imagem_produto_catalogo(pid, d, ov)
    from produtos.catalogo_delivery_util import urls_galeria_catalogo

    fotos = urls_galeria_catalogo(pid, d, ov)
    extras = d.get("imagens_extras") if isinstance(d.get("imagens_extras"), list) else []
    fotos_extras = []
    try:
        from produtos.fotos_produto_util import url_foto_produto, versao_galeria

        v = versao_galeria(d, getattr(ov, "atualizado_em", None) if ov else None)
        for i, item in enumerate(extras[:3], start=1):
            tem = isinstance(item, dict) and str(item.get("imagem_base64") or "").strip()
            fotos_extras.append(url_foto_produto(pid, i, v=v, w=192) if tem else "")
    except Exception:
        fotos_extras = ["", "", ""]
    while len(fotos_extras) < 3:
        fotos_extras.append("")
    return {
        "id": pid,
        "foto": thumb,
        "fotos": fotos,
        "fotos_extras": fotos_extras[:3],
        "nome_vitrine": nome_vitrine,
        "titulo": titulo,
        "nome_cadastro": nome_cad,
        "nome_cadastro_diferente": bool(titulo) and titulo.strip().lower() != nome_cad.strip().lower(),
        "codigo": codigo,
        "categoria": _label_categoria(d, cats),
        "descricao": str(d.get("descricao") or "").strip(),
        "peso_texto": str(d.get("peso_texto") or "").strip(),
        "ordem": _int_safe(d.get("ordem")),
        "permitir_estoque_negativo": forcar,
        "vender_sem_estoque": forcar,
        "categoria_id": int(d.get("categoria_id") or 0),
        "subcategoria_id": int(d.get("subcategoria_id") or 0),
        "subcategoria2_id": int(d.get("subcategoria2_id") or 0),
        "subcategoria3_id": int(d.get("subcategoria3_id") or 0),
        "subcategoria4_id": int(d.get("subcategoria4_id") or 0),
        "ligado": ligado,
        "esgotado": esgotado,
        "cadastro_inativo": not cadastro_ok,
        "some_da_lista": bool(parent_id) and parent_id != pid,
        "card_pai_id": parent_id if parent_id != pid else "",
        "card_pai_nome": parent_nome,
        "tamanhos": tamanhos or [],
        "url_cadastro": url_abrir_cadastro_erp(pid),
    }


_MAPA_PAIS_CACHE: dict = {"chave": None, "pais": {}}


def _chave_mapa_pais() -> tuple:
    """Selo barato: muda quando alguém grava um overlay. Não abre o JSON da foto."""
    from django.db.models import Count, Max

    agg = ProdutoGestaoOverlayAgro.objects.aggregate(
        n=Count("pk"), m=Max("atualizado_em"), mx=Max("pk")
    )
    return (agg["n"], agg["m"], agg["mx"])


def invalidar_mapa_pais_card() -> None:
    _MAPA_PAIS_CACHE["chave"] = None


def mapa_pais_card_global() -> dict[str, str]:
    """Família dos tamanhos. A busca lê o mapa da memória.

    A consulta que abre o JSON (e a foto) só roda de novo quando um overlay foi gravado.
    Não espera 60 s.
    """
    chave = _chave_mapa_pais()
    if _MAPA_PAIS_CACHE["chave"] == chave and isinstance(_MAPA_PAIS_CACHE["pais"], dict):
        return dict(_MAPA_PAIS_CACHE["pais"])
    pais = _mapa_pais_card_do_banco()
    _MAPA_PAIS_CACHE["chave"] = chave
    _MAPA_PAIS_CACHE["pais"] = pais
    return dict(pais)


def _mapa_pais_card_do_banco() -> dict[str, str]:
    # A busca pode devolver só o tamanho. Consulta a família inteira sem carregar fotos.
    campos = ("ativo", "titulo", "ordem", "destaque", "embalagens")
    prefixo = "cadastro_extras__delivery__"
    ovs = {}
    candidatos = []
    ids = set()
    rows = ProdutoGestaoOverlayAgro.objects.filter(cadastro_extras__delivery__has_key="embalagens")
    for pid, nome, marca, ativo, *valores in rows.values_list(
        "produto_externo_id", "nome", "marca", "ativo_exibicao", *(prefixo + k for k in campos),
    ):
        d = normalizar_delivery(dict(zip(campos, valores)))
        if not d["ativo"] or not d["embalagens"]:
            continue
        ov = ProdutoGestaoOverlayAgro(produto_externo_id=pid, nome=nome, marca=marca, ativo_exibicao=ativo)
        ovs[pid] = ov
        candidatos.append((ov, d))
        ids.add(pid)
        ids.update(e["produto_id"] for e in d["embalagens"])
    faltando = [x for x in ids if x not in ovs]
    if faltando:
        ovs.update(_carregar_overlays(faltando))
    pais = mapa_pais_overlays_delivery(candidatos, ovs, _carregar_produtos(list(ids)))
    return _pais_com_apelidos(pais)


def _carregar_produtos(pids: list[str]) -> dict[str, Produto]:
    if not pids:
        return {}
    from produtos.produto_id_alias_util import produtos_e_overlays_por_ids

    produtos, _overlays = produtos_e_overlays_por_ids(pids, com_overlays=False)
    return produtos


def _carregar_overlays(pids: list[str]) -> dict[str, ProdutoGestaoOverlayAgro]:
    from produtos.produto_id_alias_util import produtos_e_overlays_por_ids

    _produtos, overlays = produtos_e_overlays_por_ids(pids)
    return overlays


def _chave_gravacao(pid: str) -> str:
    from produtos.produto_id_alias_util import chave_overlay_canonica

    return chave_overlay_canonica(pid) or _pid(pid)


def _pais_com_apelidos(pais: dict[str, str]) -> dict[str, str]:
    """A busca chega com o número ERP; o mapa do card usa a chave da ficha."""
    from produtos.produto_id_alias_util import aliases_do_produto

    preparar_ids_loja(pais)
    out = dict(pais)
    for filho, pai in pais.items():
        for alias in aliases_do_produto(filho):
            out.setdefault(alias, pai)
    return out


@com_memo_ids_loja
def listar_lista_delivery(
    *,
    q: str = "",
    pagina: int = 1,
    por_pagina: int = 40,
    filtros: dict | None = None,
    somente_ativos: bool = False,
) -> dict:
    """Sem busca/filtro: o que está ligado. Com busca ou filtro: mesmo motor do Cadastro produtos."""
    qtxt = str(q or "").strip()
    pagina = max(1, int(pagina or 1))
    por_pagina = max(10, min(int(por_pagina or 40), 80))
    cats = _cats_map()
    from produtos.cadastro_filtros_util import filtros_cadastro_ativos

    usar_motor = bool(qtxt) or filtros_cadastro_ativos(filtros or {})

    if usar_motor:
        from produtos.catalogo_agro import buscar_gestao, listar_paginado

        _hm = False
        # Busca e filtro da Lista escondem inativo, como a vitrine. somente_ativos continua valendo no vínculo.
        status_q = "ativos"
        if qtxt:
            rows = buscar_gestao(qtxt, limit=120, status_q=status_q, filtros=filtros)
        else:
            chunk_rows, _hm = listar_paginado(
                pagina=pagina,
                por_pagina=min(por_pagina, 80),
                inativos=False,
                filtros=filtros,
            )
            rows = chunk_rows
        pids = [_pid(r.get("id")) for r in rows if _pid(r.get("id"))]
        preparar_ids_loja(pids)
        ovs = _carregar_overlays(pids)
        produtos = _carregar_produtos(pids)
        vistos_ov = set()
        overlays_all = []
        for o in ovs.values():
            if o.pk in vistos_ov:
                continue
            vistos_ov.add(o.pk)
            overlays_all.append(o)
        parent_of = mapa_pais_card_global()
        extra_ids = set()
        for ov in overlays_all:
            d = delivery_de_extras(getattr(ov, "cadastro_extras", None) or {})
            for e in d.get("embalagens") or []:
                eid = _pid((e or {}).get("produto_id") if isinstance(e, dict) else "")
                if eid:
                    extra_ids.add(eid)
        extra_ids.update(parent_of[pid] for pid in pids if pid in parent_of)
        if extra_ids:
            missing = [x for x in extra_ids if x not in ovs]
            if missing:
                ovs.update(_carregar_overlays(missing))
            miss_pg = [x for x in extra_ids if x not in produtos]
            if miss_pg:
                produtos.update(_carregar_produtos(miss_pg))
        try:
            saldos = mapa_saldos_operacionais_agro(list({*pids, *extra_ids}))
        except Exception:
            saldos = {}
        linhas_all: list[dict] = []
        for r in rows:
            pid = _pid(r.get("id"))
            if not pid:
                continue
            ov = ovs.get(pid)
            pg = produtos.get(pid)
            d = delivery_de_extras(getattr(ov, "cadastro_extras", None) or {})
            if not cadastro_permite_vitrine_delivery(ov=ov, pg=pg):
                continue
            pai = parent_of.get(pid, "") or parent_of.get(id_card_delivery(pid), "")
            ov_pai = ovs.get(pai)
            pg_pai = produtos.get(pai)
            d_pai = delivery_de_extras(ov_pai.cadastro_extras) if ov_pai else {}
            nome_pai = d_pai.get("titulo") or (ov_pai.nome if ov_pai else "") or (pg_pai.nome if pg_pai else "")
            codigo_pai = (ov_pai.codigo_nfe if ov_pai else "") or (pg_pai.codigo_nfe if pg_pai else "")
            tamanhos = [] if pai else _tamanhos_do_card(pid, d, ovs, produtos, parent_of)
            linhas_all.append(
                montar_linha_lista_delivery(
                    pid=pid,
                    ov=ov,
                    pg=pg,
                    d=d,
                    cats=cats,
                    saldo_total=_saldo_total(saldos.get(pid)),
                    parent_id=pai,
                    parent_nome=" · ".join(filter(None, (nome_pai, codigo_pai))),
                    tamanhos=tamanhos,
                )
            )
        total = len(linhas_all)
        if qtxt:
            skip = (pagina - 1) * por_pagina
            chunk = linhas_all[skip : skip + por_pagina]
            has_more = skip + por_pagina < total
        else:
            chunk = linhas_all
            has_more = bool(_hm)
        return {
            "ok": True,
            "modo": "busca",
            "pagina": pagina,
            "por_pagina": por_pagina,
            "has_more": has_more,
            "total": total,
            "itens": chunk,
        }

    overlays = list(
        ProdutoGestaoOverlayAgro.objects.exclude(cadastro_extras={}).filter(
            cadastro_extras__has_key="delivery"
        )
    )
    ligados = []
    extra_ids: set[str] = set()
    for ov in overlays:
        d = delivery_de_extras(getattr(ov, "cadastro_extras", None) or {})
        if not d.get("ativo"):
            continue
        ligados.append(ov)
        for e in d.get("embalagens") or []:
            eid = _pid((e or {}).get("produto_id") if isinstance(e, dict) else "")
            if eid:
                extra_ids.add(eid)
    pids = [_pid(o.produto_externo_id) for o in ligados]
    ovs = {str(o.produto_externo_id): o for o in ligados}
    missing = [x for x in extra_ids if x not in ovs]
    if missing:
        ovs.update(_carregar_overlays(missing))
    produtos = _carregar_produtos(list({*pids, *extra_ids}))
    parent_of = _pais_com_apelidos(mapa_pais_overlays_delivery(
        [(o, delivery_de_extras(o.cadastro_extras)) for o in ligados], ovs, produtos,
    ))
    try:
        saldos = mapa_saldos_operacionais_agro(list({*pids, *extra_ids}))
    except Exception:
        saldos = {}

    linhas_all: list[dict] = []
    for ov in ligados:
        pid = _pid(ov.produto_externo_id)
        if parent_of.get(pid):
            continue
        d = delivery_de_extras(getattr(ov, "cadastro_extras", None) or {})
        pg = produtos.get(pid)
        if not cadastro_permite_vitrine_delivery(ov=ov, pg=pg) or item_teste_vitrine(
            d["titulo"] or ov.nome or (pg.nome if pg else ""), ov.marca or (pg.marca if pg else ""),
        ):
            continue
        tamanhos = _tamanhos_do_card(pid, d, ovs, produtos, parent_of)
        linhas_all.append(
            montar_linha_lista_delivery(
                pid=pid,
                ov=ov,
                pg=pg,
                d=d,
                cats=cats,
                saldo_total=_saldo_total(saldos.get(pid)),
                parent_id="",
                tamanhos=tamanhos,
            )
        )
    linhas_all.sort(key=lambda x: ((x.get("nome_vitrine") or "").lower(), x.get("id") or ""))
    total = len(linhas_all)
    skip = (pagina - 1) * por_pagina
    chunk = linhas_all[skip : skip + por_pagina]
    return {
        "ok": True,
        "modo": "lista",
        "pagina": pagina,
        "por_pagina": por_pagina,
        "has_more": skip + por_pagina < total,
        "total": total,
        "itens": chunk,
    }


def obter_card_delivery(pid: str, pais: dict[str, str] | None = None) -> dict | None:
    pais = mapa_pais_card_global() if pais is None else pais
    pid = _chave_gravacao(pid)
    pid = pais.get(pid, pid)
    pid = _chave_gravacao(pid)
    ovs = _carregar_overlays([pid])
    ov = ovs.get(pid)
    d = delivery_de_extras(ov.cadastro_extras if ov else {})
    ids = {e["produto_id"] for e in embalagens_do_card_delivery(pid, d)} - {pid}
    ovs.update(_carregar_overlays(list(ids)))
    produtos = _carregar_produtos(list(ids | {pid}))
    pg = produtos.get(pid)
    if pg is None:
        from produtos.catalogo_agro import obter_produto_model

        pg = obter_produto_model(pid)
        if pg is not None:
            produtos[pid] = pg
    if ov is None and pg is None:
        return None
    try:
        saldo = _saldo_total(mapa_saldos_operacionais_agro([pid]).get(pid))
    except Exception:
        saldo = 0.0
    return montar_linha_lista_delivery(
        pid=pid, ov=ov, pg=pg, d=d, cats=_cats_map(),
        saldo_total=saldo,
        tamanhos=_tamanhos_do_card(pid, d, ovs, produtos, pais),
    )


def obter_overlay_para_patch(pid: str) -> ProdutoGestaoOverlayAgro:
    pid = _chave_gravacao(pid)
    if not pid:
        raise ValueError("produto_id vazio")
    ov, created = ProdutoGestaoOverlayAgro.objects.get_or_create(produto_externo_id=pid)
    if created:
        from produtos.catalogo_agro import obter_produto_model

        pg = obter_produto_model(pid)
        if pg is not None:
            ov.nome = pg.nome or ""
            ov.marca = pg.marca or ""
            ov.codigo_nfe = pg.codigo_nfe or ""
            ov.unidade = pg.unidade or ""
            ov.save(update_fields=["nome", "marca", "codigo_nfe", "unidade", "atualizado_em"])
    return ov


_CAT_KEYS = (
    "categoria_id",
    "subcategoria_id",
    "subcategoria2_id",
    "subcategoria3_id",
    "subcategoria4_id",
)
_FOTO_KEYS = ("imagem_base64", "imagem_mime", "imagem_url", "imagens_extras")


def _ids_embalagens_irmas(d: dict, dono: str) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for row in d.get("embalagens") or []:
        if not isinstance(row, dict):
            continue
        eid = _pid(row.get("produto_id") or row.get("id"))
        if not eid or eid == dono or eid in seen:
            continue
        seen.add(eid)
        out.append(eid)
    return out


def _copiar_foto_delivery(destino: dict, origem: dict, *, foto_acao: str) -> None:
    """MANTER = não mexe na foto do tamanho. REMOVER/SUBSTITUIR = card inteiro."""
    acao = str(foto_acao or "").strip().upper()
    if acao in ("", "MANTER"):
        return
    if acao == "REMOVER":
        destino["imagem_base64"] = ""
        destino["imagem_mime"] = ""
        destino.pop("imagem_url", None)
        return
    for k in _FOTO_KEYS:
        if k in origem:
            destino[k] = origem.get(k) or ""


def propagar_config_delivery_aos_vinculados(
    dono_pid: str,
    dono_delivery: dict,
    *,
    foto_acao: str = "MANTER",
) -> int:
    """Copia ligado/categoria/estoque/descrição/foto para os tamanhos. Não copia peso nem ordem."""
    dono = _pid(dono_pid)
    irmas = _ids_embalagens_irmas(dono_delivery or {}, dono)
    n = 0
    titulo_dono = str((dono_delivery or {}).get("titulo") or "").strip()[:200]
    for eid in irmas:
        ov = obter_overlay_para_patch(eid)
        extras = dict(ov.cadastro_extras) if isinstance(ov.cadastro_extras, dict) else {}
        prev = extras.get("delivery") if isinstance(extras.get("delivery"), dict) else {}
        d = dict(prev)
        d["ativo"] = bool((dono_delivery or {}).get("ativo"))
        from produtos.catalogo_delivery_util import vender_sem_estoque

        d["vender_sem_estoque"] = vender_sem_estoque(dono_delivery or {})
        d["permitir_estoque_negativo"] = d["vender_sem_estoque"]
        d["descricao"] = str((dono_delivery or {}).get("descricao") or "").strip()[:2000]
        for ck in _CAT_KEYS:
            try:
                d[ck] = max(0, int((dono_delivery or {}).get(ck) or 0))
            except (TypeError, ValueError):
                d[ck] = 0
        if not str(d.get("titulo") or "").strip() and titulo_dono:
            d["titulo"] = titulo_dono
        peso_keep = prev.get("peso_texto")
        ordem_keep = prev.get("ordem")
        embs_keep = prev.get("embalagens")
        _copiar_foto_delivery(d, dono_delivery or {}, foto_acao=foto_acao)
        norm = normalizar_delivery(d, processar_imagem=False)
        merged = dict(prev)
        merged.update(norm)
        if peso_keep is not None:
            merged["peso_texto"] = peso_keep
        if ordem_keep is not None:
            merged["ordem"] = ordem_keep
        if embs_keep is not None:
            merged["embalagens"] = embs_keep
        extras["delivery"] = merged
        ov.cadastro_extras = extras
        ov.save(update_fields=["cadastro_extras", "atualizado_em"])
        n += 1
    return n


def gravar_pesos_tamanhos(rows: list | None, *, ids_permitidos: set[str]) -> int:
    """Grava peso e ordem só no overlay de cada tamanho. Não mexe no nome do cadastro."""
    n = 0
    if not isinstance(rows, list):
        return 0
    for row in rows:
        if not isinstance(row, dict):
            continue
        eid = _pid(row.get("produto_id") or row.get("id"))
        if not eid:
            continue
        if eid not in ids_permitidos:
            raise ValueError("Os tamanhos deste card mudaram. Reabra a configuração e tente novamente.")
        ov = obter_overlay_para_patch(eid)
        extras = dict(ov.cadastro_extras) if isinstance(ov.cadastro_extras, dict) else {}
        prev = extras.get("delivery") if isinstance(extras.get("delivery"), dict) else {}
        d = dict(prev)
        if "peso_texto" in row:
            d["peso_texto"] = str(row.get("peso_texto") or "").strip()[:40]
        if "ordem" in row:
            try:
                d["ordem_tamanho"] = max(0, min(int(row.get("ordem") or 0), 9999))
            except (TypeError, ValueError):
                d["ordem_tamanho"] = 0
        norm = normalizar_delivery(d, processar_imagem=False)
        merged = dict(prev)
        merged.update(norm)
        if not str(merged.get("imagem_base64") or "").strip() and str(prev.get("imagem_base64") or "").strip():
            merged["imagem_base64"] = prev.get("imagem_base64")
            merged["imagem_mime"] = prev.get("imagem_mime")
        extras["delivery"] = merged
        ov.cadastro_extras = extras
        ov.save(update_fields=["cadastro_extras", "atualizado_em"])
        n += 1
    return n


def gravar_delivery_patch(
    pid: str,
    *,
    ativo: bool | None = None,
    titulo: str | None = None,
    embalagens: list | None = None,
    config: dict | None = None,
    propagar_vinculados: bool = False,
    pesos_tamanhos: list | None = None,
    pais: dict[str, str] | None = None,
) -> dict:
    """Grava só o bloco Delivery. Nunca altera o nome do cadastro (overlay/PG)."""
    ov = obter_overlay_para_patch(pid)
    extras = dict(ov.cadastro_extras) if isinstance(ov.cadastro_extras, dict) else {}
    prev = extras.get("delivery") if isinstance(extras.get("delivery"), dict) else {}
    d = dict(prev)
    cfg = config if isinstance(config, dict) else {}
    processar_img = False

    def _set_txt(chave: str, val: Any, lim: int) -> None:
        d[chave] = str(val or "").strip()[:lim]

    if ativo is not None:
        d["ativo"] = bool(ativo)
    elif "ativo" in cfg and cfg.get("ativo") is not None:
        raw_a = cfg.get("ativo")
        d["ativo"] = raw_a if isinstance(raw_a, bool) else str(raw_a).strip().lower() in (
            "1",
            "true",
            "sim",
            "on",
            "yes",
        )
    if titulo is not None:
        d["titulo"] = str(titulo or "").strip()[:200]
    elif "titulo" in cfg:
        d["titulo"] = str(cfg.get("titulo") or "").strip()[:200]
    if "descricao" in cfg:
        _set_txt("descricao", cfg.get("descricao"), 2000)
    if "peso_texto" in cfg:
        _set_txt("peso_texto", cfg.get("peso_texto"), 40)
    if "ordem" in cfg:
        try:
            d["ordem"] = max(0, min(int(cfg.get("ordem") or 0), 9999))
        except (TypeError, ValueError):
            d["ordem"] = 0
    if "vender_sem_estoque" in cfg or "permitir_estoque_negativo" in cfg:
        raw_v = cfg["vender_sem_estoque"] if "vender_sem_estoque" in cfg else cfg.get("permitir_estoque_negativo")
        d["vender_sem_estoque"] = (
            raw_v
            if isinstance(raw_v, bool)
            else str(raw_v or "").strip().lower() in ("1", "true", "sim", "on", "yes", "forcar")
        )
    for ck in _CAT_KEYS:
        if ck in cfg:
            try:
                d[ck] = max(0, int(cfg.get(ck) or 0))
            except (TypeError, ValueError):
                d[ck] = 0
    foto_acao = str(cfg.get("foto_acao") or "").strip().upper()
    if foto_acao == "REMOVER":
        d["imagem_base64"] = ""
        d["imagem_mime"] = ""
        d.pop("imagem_url", None)
        processar_img = True
    elif str(cfg.get("imagem_base64") or "").strip():
        d["imagem_base64"] = str(cfg.get("imagem_base64") or "").strip()
        d["imagem_mime"] = str(cfg.get("imagem_mime") or "image/jpeg").strip()[:40] or "image/jpeg"
        processar_img = True
    if "imagens_extras" in cfg:
        incoming = cfg.get("imagens_extras") if isinstance(cfg.get("imagens_extras"), list) else []
        prev_extras = prev.get("imagens_extras") if isinstance(prev.get("imagens_extras"), list) else []
        juntos = []
        for i in range(3):
            item = incoming[i] if i < len(incoming) and isinstance(incoming[i], dict) else {}
            if item.get("manter"):
                juntos.append(prev_extras[i] if i < len(prev_extras) and isinstance(prev_extras[i], dict) else {"imagem_base64": "", "imagem_mime": "image/jpeg"})
            else:
                juntos.append(item)
        d["imagens_extras"] = juntos
        processar_img = True
    if embalagens is not None:
        dono = _pid(pid)
        limpos = []
        for row in embalagens if isinstance(embalagens, list) else []:
            if not isinstance(row, dict):
                continue
            eid = id_card_delivery(row.get("produto_id") or row.get("id")) or _pid(row.get("produto_id") or row.get("id"))
            dono_canon = id_card_delivery(dono) or dono
            if not eid or eid == dono or eid == dono_canon:
                continue
            limpos.append({"produto_id": eid, "rotulo": str(row.get("rotulo") or "")[:40]})
        d["embalagens"] = limpos
    norm = normalizar_delivery(d, processar_imagem=processar_img)
    if foto_acao == "SUBSTITUIR" and (not processar_img or not norm["imagem_base64"]):
        raise ValueError("Não foi possível gravar essa foto. Anexe outra imagem.")
    merged = dict(prev)
    merged.update(norm)
    if not processar_img:
        if not str(merged.get("imagem_base64") or "").strip() and str(prev.get("imagem_base64") or "").strip():
            merged["imagem_base64"] = prev.get("imagem_base64")
            merged["imagem_mime"] = prev.get("imagem_mime") or merged.get("imagem_mime")
        if not str(merged.get("imagem_url") or "").strip() and str(prev.get("imagem_url") or "").strip():
            merged["imagem_url"] = prev.get("imagem_url")
    extras["delivery"] = merged
    ov.cadastro_extras = extras
    ov.save(update_fields=["cadastro_extras", "atualizado_em"])
    invalidar_mapa_pais_card()
    if embalagens is not None:
        removidos = set(_ids_embalagens_irmas(prev, pid)) - set(_ids_embalagens_irmas(merged, pid))
        if removidos:
            # Vínculo antigo em duas mãos não pode recriar a família ao desvincular.
            chaves_irmas = {_chave_gravacao(x) for x in removidos}
            for outro in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=chaves_irmas):
                outro_ex = dict(outro.cadastro_extras or {})
                outro_d = outro_ex.get("delivery")
                if not isinstance(outro_d, dict) or not isinstance(outro_d.get("embalagens"), list):
                    continue
                antigo = outro_d["embalagens"]
                from produtos.produto_id_alias_util import aliases_do_produto

                alvos = aliases_do_produto(pid) | {pid}
                novo = [
                    e for e in antigo
                    if not isinstance(e, dict) or _pid(e.get("produto_id") or e.get("id")) not in alvos
                ]
                if len(novo) != len(antigo):
                    outro_ex["delivery"] = {**outro_d, "embalagens": novo}
                    outro.cadastro_extras = outro_ex
                    outro.save(update_fields=["cadastro_extras", "atualizado_em"])
        # Um tamanho não pode apontar de volta para o card que o contém.
        from produtos.produto_id_alias_util import aliases_do_produto

        dono_canon = id_card_delivery(pid) or _pid(pid)
        alvos_dono = aliases_do_produto(dono_canon) | {dono_canon, _pid(pid)}
        for eid in _ids_embalagens_irmas(merged, pid):
            chave = id_card_delivery(eid) or eid
            outro = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=chave).first()
            if outro is None:
                continue
            outro_ex = dict(outro.cadastro_extras or {})
            outro_d = outro_ex.get("delivery")
            if not isinstance(outro_d, dict) or not isinstance(outro_d.get("embalagens"), list):
                continue
            antigo = outro_d["embalagens"]
            novo = [
                e for e in antigo
                if not isinstance(e, dict) or _pid(e.get("produto_id") or e.get("id")) not in alvos_dono
            ]
            if len(novo) != len(antigo):
                outro_ex["delivery"] = {**outro_d, "embalagens": novo}
                outro.cadastro_extras = outro_ex
                outro.save(update_fields=["cadastro_extras", "atualizado_em"])
    embs_do_card = [
        e for e in embalagens_do_card_delivery(pid, merged)
        if (pais or {}).get(e["produto_id"], pid) == pid
    ]
    if propagar_vinculados:
        propagar_config_delivery_aos_vinculados(
            _pid(pid),
            {**merged, "embalagens": embs_do_card},
            foto_acao=str((cfg or {}).get("foto_acao") or "").strip().upper() or "MANTER",
        )
    if pesos_tamanhos is not None:
        ids = {e["produto_id"] for e in embs_do_card}
        gravar_pesos_tamanhos(pesos_tamanhos, ids_permitidos=ids)
    return montar_linha_lista_delivery(
        pid=_pid(pid),
        ov=ov,
        pg=Produto.objects.filter(produto_externo_id=_pid(pid)).first(),
        d=delivery_de_extras(ov.cadastro_extras),
        cats=_cats_map(),
        saldo_total=0.0,
        parent_id="",
        tamanhos=_tamanhos_do_card(
            _pid(pid),
            delivery_de_extras(ov.cadastro_extras),
            {_pid(pid): ov},
            {},
        ),
    )
