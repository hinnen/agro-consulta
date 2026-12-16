"""Histórico de alteração do cadastro do produto (não é movimentação de estoque)."""
from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

from produtos.models import ProdutoCadastroAlteracaoAgro

# Campos do overlay + extras de cadastro (rótulos para a loja).
_CAMPOS_OVERLAY: list[tuple[str, str]] = [
    ("nome", "Nome"),
    ("descricao", "Descrição"),
    ("marca", "Marca"),
    ("categoria", "Categoria"),
    ("subcategoria", "Subcategoria"),
    ("subcategoria_2", "Subcategoria 2"),
    ("subcategoria_3", "Subcategoria 3"),
    ("subcategoria_4", "Subcategoria 4"),
    ("fornecedor_texto", "Fornecedor"),
    ("unidade", "Unidade"),
    ("peso_etiqueta", "Peso (etiqueta)"),
    ("prateleira", "Prateleira"),
    ("comissao_reais", "Comissão (R$)"),
    ("comissao_percentual", "Comissão (%)"),
    ("codigo_barras", "Código de barras"),
    ("codigo_nfe", "Código GM / NFe"),
    ("preco_venda", "Preço venda"),
    ("cashback_percentual", "Cashback %"),
    ("ativo_exibicao", "Ativo na listagem"),
    ("estoque_min_centro", "Estoque mín. Centro"),
    ("estoque_max_centro", "Estoque máx. Centro"),
    ("estoque_min_vila", "Estoque mín. Vila"),
    ("estoque_max_vila", "Estoque máx. Vila"),
]

_CAMPOS_EXTRAS: list[tuple[str, str]] = [
    ("preco_custo", "Preço custo"),
    ("modelo", "Modelo"),
    ("permite_venda_estoque_negativo", "Venda com estoque negativo"),
    ("validade", "Validade"),
    ("lote", "Lote"),
    ("fiscal_ncm", "NCM"),
    ("fiscal_cest", "CEST"),
    ("fiscal_cfop", "CFOP"),
    ("fiscal_csosn", "CSOSN"),
    ("fiscal_origem", "Origem mercadoria"),
    ("fiscal_cst_pis_cofins", "CST PIS/COFINS"),
    ("fiscal_cst_ibs_cbs", "Código IBS/CBS"),
    ("fiscal_c_class_trib", "Classificação tributária"),
    ("fiscal_c_ativ_sn", "Atividade Simples"),
    ("kit_baixa_componentes", "Kit: baixar componentes"),
    ("kit_deposito", "Kit: depósito"),
    ("composicao", "Kit: componentes"),
    ("precos_modo", "Modo preços"),
    ("precos_por_forma", "Preços por forma"),
    ("precos_grupos", "Preços grupos A/B"),
    ("palavras_chave", "Palavras de busca"),
    ("classes_vet", "Classes"),
    ("especies_vet", "Espécies"),
    ("ean_embalagem_nf", "EAN embalagem NF"),
    ("c_prods_nf", "Cód. produto na NF"),
    ("codigo_fornecedor_manual", "Cód. fornecedor (manual)"),
    ("c_prod_nf", "Cód. produto na NF"),
    ("codigos_barras_opcionais", "Barras opcionais"),
    ("custo_familia", "Custo do saco (família)"),
    ("variacoes", "Marcas / códigos"),
    ("delivery_resumo", "Catálogo delivery"),
]

_LABELS = {k: lab for k, lab in _CAMPOS_OVERLAY + _CAMPOS_EXTRAS}


def moeda_br_para_decimal(raw: Any) -> Decimal:
    """Aceita 23.8, 23,80 e 1.234,56."""
    s = str(raw or "").strip().replace("R$", "").replace(" ", "")
    if not s:
        raise ValueError("vazio")
    if "," in s:
        s = s.replace(".", "").replace(",", ".")
    return Decimal(s)


def _fmt(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, bool):
        return "Sim" if val else "Não"
    if isinstance(val, Decimal):
        s = format(val, "f")
        if "." in s:
            s = s.rstrip("0").rstrip(".")
        return s
    if isinstance(val, (dict, list)):
        try:
            return json.dumps(val, ensure_ascii=False, sort_keys=True)[:500]
        except Exception:
            return str(val)[:500]
    return str(val).strip()[:500]


def _norm_cmp(val: Any) -> str:
    """Normaliza para comparação (ignora ruído de formatação)."""
    if val is None:
        return ""
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, Decimal):
        try:
            return str(val.normalize())
        except Exception:
            return str(val)
    if isinstance(val, (int, float)):
        try:
            return str(Decimal(str(val)).normalize())
        except Exception:
            return str(val)
    if isinstance(val, (dict, list)):
        try:
            return json.dumps(val, ensure_ascii=False, sort_keys=True)
        except Exception:
            return str(val)
    return str(val).strip()


def snapshot_overlay(ov) -> dict[str, Any]:
    """Estado atual do overlay (cadastro) — sem saldo/estoque operacional."""
    out: dict[str, Any] = {}
    for key, _lab in _CAMPOS_OVERLAY:
        out[key] = getattr(ov, key, None)
    ex = ov.cadastro_extras if isinstance(getattr(ov, "cadastro_extras", None), dict) else {}
    fiscal = ex.get("fiscal") if isinstance(ex.get("fiscal"), dict) else {}
    kit = ex.get("kit") if isinstance(ex.get("kit"), dict) else {}
    out["preco_custo"] = ex.get("preco_custo_overlay")
    out["modelo"] = ex.get("modelo") or ""
    out["prateleira"] = str(ex.get("prateleira") or "").strip()
    out["comissao_reais"] = ex.get("comissao_vendedor_reais")
    out["comissao_percentual"] = ex.get("comissao_vendedor_percentual")
    out["permite_venda_estoque_negativo"] = ex.get("permite_venda_estoque_negativo")
    out["validade"] = ex.get("validade") or ""
    out["lote"] = ex.get("lote") or ""
    out["fiscal_ncm"] = fiscal.get("ncm") or ""
    out["fiscal_cest"] = fiscal.get("cest") or ""
    out["fiscal_cfop"] = fiscal.get("cfop") or ""
    out["fiscal_csosn"] = fiscal.get("csosn") or ""
    out["fiscal_origem"] = fiscal.get("origem") or ""
    out["fiscal_cst_pis_cofins"] = fiscal.get("cst_pis_cofins") or ""
    out["fiscal_cst_ibs_cbs"] = fiscal.get("cst_ibs_cbs") or ""
    out["fiscal_c_class_trib"] = fiscal.get("c_class_trib") or ""
    out["fiscal_c_ativ_sn"] = fiscal.get("c_ativ_sn") or ""
    out["kit_baixa_componentes"] = kit.get("baixa_componentes")
    out["kit_deposito"] = kit.get("deposito") or ""
    out["composicao"] = ex.get("composicao") if isinstance(ex.get("composicao"), list) else None
    out["precos_modo"] = ex.get("precos_modo") or ""
    out["precos_por_forma"] = ex.get("precos_por_forma")
    out["precos_grupos"] = ex.get("precos_grupos")
    out["palavras_chave"] = ex.get("palavras_chave") or ""
    out["classes_vet"] = ex.get("classes_vet") if isinstance(ex.get("classes_vet"), list) else None
    out["especies_vet"] = ex.get("especies_vet") if isinstance(ex.get("especies_vet"), list) else None
    out["ean_embalagem_nf"] = ex.get("entrada_nfe_ean_embalagem") or ""
    from produtos.mongo_index_codigos import (
        _c_prods_nf_de_cadastro_extras,
        texto_codigos_fornecedor_manual,
    )

    out["codigo_fornecedor_manual"] = texto_codigos_fornecedor_manual(
        ex.get("codigo_fornecedor_manual")
    )
    out["c_prod_nf"] = ", ".join(_c_prods_nf_de_cadastro_extras(ex))
    _cps = ex.get("entrada_nfe_c_prods")
    if isinstance(_cps, list) and _cps:
        out["c_prods_nf"] = ", ".join(str(x).strip() for x in _cps if str(x or "").strip())
    else:
        out["c_prods_nf"] = str(ex.get("entrada_nfe_c_prod") or "").strip()
    if not out["c_prods_nf"] and out["c_prod_nf"]:
        out["c_prods_nf"] = out["c_prod_nf"]
    out["codigos_barras_opcionais"] = ex.get("codigos_barras_opcionais") or []
    out["custo_familia"] = ex.get("custo_familia") if isinstance(ex.get("custo_familia"), dict) else None
    d = ex.get("delivery") if isinstance(ex.get("delivery"), dict) else {}
    if d.get("ativo"):
        out["delivery_resumo"] = "Sim · " + str(d.get("titulo") or "").strip()
    else:
        out["delivery_resumo"] = ""
    return out


def snapshot_efetivo_catalogo(produto_id: str) -> dict[str, Any]:
    """
    Valores que a loja já via (Produto PG), mesmo com overlay vazio.
    Usado no «antes» do histórico para não gravar — → valor em todo campo no 1º save PDV.
    """
    pid = str(produto_id or "").strip()[:64]
    if not pid:
        return {}
    out: dict[str, Any] = {}
    try:
        from produtos.catalogo_agro import obter_produto_model, produto_agro_para_row

        p = obter_produto_model(pid)
        if p is None:
            return out
        row = produto_agro_para_row(p) or {}
    except Exception:
        return out

    def _pick(*keys):
        for k in keys:
            v = row.get(k)
            if v is None:
                continue
            if isinstance(v, str) and not v.strip():
                continue
            return v
        return None

    out["nome"] = _pick("nome")
    out["unidade"] = _pick("unidade")
    out["codigo_barras"] = _pick("codigo_barras")
    out["codigo_nfe"] = _pick("codigo_nfe", "codigo_gm")
    out["marca"] = _pick("marca")
    out["categoria"] = _pick("categoria")
    out["subcategoria"] = _pick("subcategoria")
    out["subcategoria_2"] = _pick("subcategoria_2")
    out["subcategoria_3"] = _pick("subcategoria_3")
    out["subcategoria_4"] = _pick("subcategoria_4")
    out["fornecedor_texto"] = _pick("fornecedor", "fornecedor_texto")
    out["descricao"] = _pick("descricao")
    ncm = _pick("ncm")
    if ncm is not None:
        out["fiscal_ncm"] = ncm
    if "inativo" in row:
        out["ativo_exibicao"] = not bool(row.get("inativo"))
    pv = _pick("preco_venda")
    if pv is not None:
        try:
            out["preco_venda"] = Decimal(str(pv))
        except Exception:
            out["preco_venda"] = pv
    pc = _pick("preco_custo", "preco_custo_final", "custo")
    if pc is not None:
        try:
            out["preco_custo"] = Decimal(str(pc))
        except Exception:
            out["preco_custo"] = pc
    return out


def enriquecer_snapshot_antes_com_catalogo(produto_id: str, snap: dict[str, Any]) -> dict[str, Any]:
    """
    Onde o overlay ainda está vazio, usa o valor efetivo do catálogo como «antes».
    Assim o lápis PDV só registra o que de fato mudou (ex. 28 → 28,01).
    """
    if not isinstance(snap, dict):
        return {}
    efetivo = snapshot_efetivo_catalogo(produto_id) or {}
    out = dict(snap)
    for k, v in list(out.items()):
        if _norm_cmp(v) != "":
            continue
        ev = efetivo.get(k)
        if _norm_cmp(ev) != "":
            out[k] = ev
    # O modal já mostra estes valores quando o cadastro não gravou o campo.
    # Salvar sem mexer não pode virar «— → 5102».
    from produtos.agro_produto_fiscal_defaults import fiscal_padrao_ui_cadastro

    padrao = fiscal_padrao_ui_cadastro()
    tela = {
        "fiscal_ncm": padrao.get("ncm") or "",
        "fiscal_cfop": padrao.get("cfop") or "",
        "fiscal_csosn": padrao.get("csosn") or "",
        "fiscal_origem": padrao.get("origem") or "",
        "fiscal_cst_pis_cofins": padrao.get("cst_pis_cofins") or "",
        "fiscal_cst_ibs_cbs": padrao.get("cst_ibs_cbs") or "",
        "fiscal_c_class_trib": padrao.get("c_class_trib") or "",
        "fiscal_c_ativ_sn": padrao.get("c_ativ_sn") or "",
    }
    for k, v in tela.items():
        if _norm_cmp(out.get(k)) == "" and _norm_cmp(v) != "":
            out[k] = v
    if out.get("kit_baixa_componentes") is None:
        out["kit_baixa_componentes"] = False
    if out.get("permite_venda_estoque_negativo") is None:
        out["permite_venda_estoque_negativo"] = True
    if out.get("classes_vet") is None:
        out["classes_vet"] = []
    if out.get("especies_vet") is None:
        out["especies_vet"] = []
    if out.get("composicao") is None:
        out["composicao"] = []
    if _norm_cmp(out.get("precos_modo")) == "":
        out["precos_modo"] = "por_forma"
    return out


def snapshot_variacoes_resumo(rows) -> str:
    """Resumo texto das variações marca/código (cadastro, não saldo)."""
    if not rows:
        return ""
    partes = []
    for r in rows:
        if hasattr(r, "marca"):
            marca = getattr(r, "marca", "") or ""
            cb = getattr(r, "codigo_barras", "") or ""
            cf = getattr(r, "codigo_fornecedor", "") or ""
            ci = getattr(r, "codigo_interno", "") or ""
        elif isinstance(r, dict):
            marca = str(r.get("marca") or "")
            cb = str(r.get("codigo_barras") or "")
            cf = str(r.get("codigo_fornecedor") or "")
            ci = str(r.get("codigo_interno") or "")
        else:
            continue
        partes.append(f"{marca}|{cb}|{cf}|{ci}")
    return " · ".join(partes)[:500]


def inferir_origem_payload(payload: dict | None) -> str:
    p = payload or {}
    raw = str(p.get("origem_historico") or p.get("historico_origem") or "").strip().lower()
    if raw in {c.value for c in ProdutoCadastroAlteracaoAgro.Origem}:
        return raw
    if p.get("pdv_edicao_rapida") or p.get("origem_pdv"):
        return ProdutoCadastroAlteracaoAgro.Origem.PDV
    if p.get("validar_cadastro_minimo"):
        return ProdutoCadastroAlteracaoAgro.Origem.MODAL
    if p.get("entrada_nfe") or p.get("origem_entrada_nf"):
        return ProdutoCadastroAlteracaoAgro.Origem.NF
    return ProdutoCadastroAlteracaoAgro.Origem.GESTAO


def _payload_e_origem_pdv(payload: dict | None, origem: str = "") -> bool:
    p = payload if isinstance(payload, dict) else {}
    origem_eff = (origem or inferir_origem_payload(p) or "").strip().lower()
    return bool(
        origem_eff == ProdutoCadastroAlteracaoAgro.Origem.PDV
        or p.get("pdv_edicao_rapida")
        or p.get("origem_pdv")
    )


def usuario_auditoria_cadastro_request(
    request, payload: dict | None = None, origem: str = ""
) -> object | None:
    """
    Usuário gravado na aba 10 (histórico de alterações).

    Origem PDV: operador do PIN fresco na sessão — **não** o login do Chrome.
    Demais origens: ``request.user`` autenticado.
    """
    if request is None:
        return None
    p = payload if isinstance(payload, dict) else {}
    if _payload_e_origem_pdv(p, origem):
        pin = str(p.get("pin") or p.get("pin_operador") or "").strip()
        try:
            from produtos.pdv_transf_loja_util import resolver_operador_pdv

            ok, _label, user, _err = resolver_operador_pdv(request, pin)
            if ok and user is not None and getattr(user, "is_authenticated", False):
                return user
        except Exception:
            pass
        return None
    user = getattr(request, "user", None)
    if user is not None and getattr(user, "is_authenticated", False):
        return user
    return None


def registrar_diffs_cadastro(
    *,
    produto_id: str,
    antes: dict[str, Any],
    depois: dict[str, Any],
    usuario=None,
    origem: str = "outro",
) -> int:
    """Grava uma linha por campo alterado. Retorna quantidade criada."""
    pid = str(produto_id or "").strip()[:64]
    if not pid or not isinstance(antes, dict) or not isinstance(depois, dict):
        return 0
    origem_ok = origem if origem in {c.value for c in ProdutoCadastroAlteracaoAgro.Origem} else "outro"
    rows = []
    keys = set(antes.keys()) | set(depois.keys())
    for campo in keys:
        if campo not in _LABELS:
            continue
        a = antes.get(campo)
        b = depois.get(campo)
        if _norm_cmp(a) == _norm_cmp(b):
            continue
        rows.append(
            ProdutoCadastroAlteracaoAgro(
                produto_externo_id=pid,
                campo=campo[:64],
                campo_label=(_LABELS.get(campo) or campo)[:80],
                valor_antes=_fmt(a),
                valor_depois=_fmt(b),
                usuario=usuario if getattr(usuario, "is_authenticated", False) else None,
                origem=origem_ok,
            )
        )
    if not rows:
        return 0
    ProdutoCadastroAlteracaoAgro.objects.bulk_create(rows)
    for row in rows:
        if row.campo != "preco_venda":
            continue
        from produtos.etiqueta_preco_pendente_util import avisar_mudanca_preco_venda

        avisar_mudanca_preco_venda(
            produto_id=pid,
            antes=row.valor_antes,
            depois=row.valor_depois,
            nome=str(depois.get("nome") or "")[:300],
            codigo=str(depois.get("codigo_nfe") or depois.get("codigo_barras") or "")[:80],
        )
    return len(rows)


def ids_historico_produto(produto_id: str) -> list[str]:
    """Id da tela e a chave estável do cadastro, para a aba 10 achar a linha."""
    pid = str(produto_id or "").strip()[:64]
    if not pid:
        return []
    ids = [pid]
    try:
        from produtos.cadastro_busca_codigo_util import canonical_overlay_produto_externo_id

        canon = str(canonical_overlay_produto_externo_id(pid) or "").strip()[:64]
        if canon and canon not in ids:
            ids.append(canon)
    except Exception:
        pass
    return ids


def aplicar_preco_venda_com_historico(
    ov,
    *,
    produto_id: str,
    preco_novo,
    usuario=None,
    origem: str = "nf",
) -> int:
    """Grava o preço de venda no overlay e uma linha na aba 10 se o valor mudou."""
    pid = str(produto_id or "").strip()[:64]
    if not pid or ov is None or preco_novo is None:
        return 0
    try:
        novo = Decimal(str(preco_novo)).quantize(Decimal("0.01"))
    except Exception:
        return 0
    antes = enriquecer_snapshot_antes_com_catalogo(pid, snapshot_overlay(ov))
    ov.preco_venda = novo
    ov.save(update_fields=["preco_venda", "atualizado_em"])
    return registrar_diffs_cadastro(
        produto_id=pid,
        antes=antes,
        depois=snapshot_overlay(ov),
        usuario=usuario,
        origem=origem,
    )


def listar_alteracoes_cadastro(
    *,
    produto_id: str,
    limit: int = 40,
    offset: int = 0,
    completo: bool = False,
) -> dict[str, Any]:
    ids = ids_historico_produto(produto_id)
    pid = ids[0] if ids else ""
    if not pid:
        return {"ok": True, "linhas": [], "tem_mais": False, "total_estimado": 0}

    if completo:
        limit = min(max(int(limit or 500), 1), 500)
        offset = 0
        teto = 500
    else:
        limit = min(max(int(limit or 40), 1), 40)
        offset = max(0, min(int(offset or 0), 80))
        teto = 120
        if offset + limit > teto:
            limit = max(0, teto - offset)
        if limit <= 0:
            return {"ok": True, "linhas": [], "tem_mais": False, "total_estimado": teto}

    qs = (
        ProdutoCadastroAlteracaoAgro.objects.filter(produto_externo_id__in=ids)
        .select_related("usuario")
        .order_by("-criado_em", "-id")
    )
    total = qs.count()
    page = list(qs[offset : offset + limit])
    linhas = []
    for row in page:
        user = row.usuario
        if user is not None:
            quem = (user.get_full_name() or "").strip() or (user.username or "")
        else:
            quem = "—"
        quando = row.criado_em
        from django.utils import timezone

        if quando and timezone.is_aware(quando):
            quando = timezone.localtime(quando)
        linhas.append(
            {
                "id": row.pk,
                "quando": quando.strftime("%d/%m/%Y %H:%M") if quando else "",
                "campo": row.campo,
                "campo_label": row.campo_label or row.campo,
                "valor_antes": row.valor_antes or "—",
                "valor_depois": row.valor_depois or "—",
                "operador": quem[:120] or "—",
                "origem": row.origem,
                "origem_label": row.get_origem_display(),
            }
        )
    tem_mais = (offset + limit) < min(total, teto) if not completo else False
    return {
        "ok": True,
        "linhas": linhas,
        "tem_mais": tem_mais,
        "total_estimado": min(total, 500 if completo else teto),
        "offset": offset,
        "limit": limit,
        "completo": bool(completo),
    }
