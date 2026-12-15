"""Prévia e gravação fiscal (CSOSN/CFOP/origem) pelo PDF contador — separado do import NCM."""
from __future__ import annotations

import re
from typing import Any, Iterable

from django.db import transaction

from produtos.agro_produto_fiscal_defaults import merge_fiscal_padrao_cadastro_manual_sp_sn
from produtos.fiscal_pdf_contador_regras import (
    FONTE_PDF,
    resolver_fiscal_pdf,
)
from produtos.models import Produto, ProdutoGestaoOverlayAgro
from produtos.ncm_classificacao_util import NCM_LEGADO, digitos_ncm

_CAMPO_FISCAL = ("csosn", "cfop", "origem")


def _extras(ov: ProdutoGestaoOverlayAgro | None) -> dict:
    if ov is None:
        return {}
    ex = ov.cadastro_extras
    return dict(ex) if isinstance(ex, dict) else {}


def _fiscal(ex: dict) -> dict:
    fis = ex.get("fiscal")
    return dict(fis) if isinstance(fis, dict) else {}


def ncm_efetivo_produto(p: Produto, ex: dict) -> str:
    fis = _fiscal(ex)
    for raw in (p.ncm, fis.get("ncm"), ex.get("ncm_aprovado")):
        d = digitos_ncm(raw)
        if len(d) == 8:
            return d
    return digitos_ncm(p.ncm)


def ncm_aprovado_ok(p: Produto, ex: dict) -> tuple[bool, str]:
    if not ex.get("ncm_comprovacao"):
        return False, "NCM sem comprovação"
    ncm = ncm_efetivo_produto(p, ex)
    if len(ncm) != 8:
        return False, "NCM inválido"
    aprovado = digitos_ncm(ex.get("ncm_aprovado"))
    if aprovado != ncm:
        return False, "NCM aprovado diverge da ficha"
    if digitos_ncm(p.ncm) != ncm:
        return False, "NCM da ficha diverge do aprovado"
    return True, ""


def _valor_campo(fis: dict, campo: str) -> str:
    return re.sub(r"\D", "", str(fis.get(campo) or "")) if campo == "csosn" else str(fis.get(campo) or "").strip()


def _precisa_gravar(
    fis: dict,
    destino: dict[str, str],
    *,
    somente_vazio: bool,
    forcar: bool,
) -> dict[str, str]:
    mudar: dict[str, str] = {}
    for campo in _CAMPO_FISCAL:
        novo = str(destino.get(campo) or "").strip()
        atual = _valor_campo(fis, campo)
        if not novo:
            continue
        if forcar:
            if _norm_cmp_fiscal(campo, atual) != _norm_cmp_fiscal(campo, novo):
                mudar[campo] = novo
            continue
        if somente_vazio and atual:
            continue
        if _norm_cmp_fiscal(campo, atual) != _norm_cmp_fiscal(campo, novo):
            mudar[campo] = novo
    return mudar


def _norm_cmp_fiscal(campo: str, val: str) -> str:
    if campo == "csosn":
        return re.sub(r"\D", "", val)[:3].zfill(3) if val else ""
    if campo == "origem":
        return re.sub(r"\D", "", val)[:1] if val else ""
    return re.sub(r"\D", "", val)[:4] if campo == "cfop" else val.strip()


def julgar_produto(
    p: Produto,
    ov: ProdutoGestaoOverlayAgro | None,
    *,
    exigir_ncm_aprovado: bool,
    incluir_legado: bool,
    somente_vazio: bool,
    forcar: bool,
    ambiguo_modo: str,
) -> dict[str, Any]:
    ex = _extras(ov)
    fis = _fiscal(ex)
    pid = p.produto_externo_id
    ncm = ncm_efetivo_produto(p, ex)
    base = {
        "id_interno": pid,
        "nome": (p.nome or "")[:120],
        "ncm": ncm,
        "csosn_atual": fis.get("csosn") or "",
        "cfop_atual": fis.get("cfop") or "",
        "origem_atual": fis.get("origem") or "",
    }
    if len(ncm) != 8:
        return {**base, "acao": "pular", "motivo": "NCM sem 8 dígitos"}
    if not incluir_legado and ncm == NCM_LEGADO:
        return {**base, "acao": "pular", "motivo": "NCM genérico legado 23099020"}
    if exigir_ncm_aprovado:
        ok, motivo = ncm_aprovado_ok(p, ex)
        if not ok:
            return {**base, "acao": "pular", "motivo": motivo}
    regra = resolver_fiscal_pdf(ncm, ambiguo_modo=ambiguo_modo)
    if regra is None:
        return {**base, "acao": "pular", "motivo": "sem regra para NCM"}
    dest = {"csosn": regra.csosn, "cfop": regra.cfop, "origem": regra.origem}
    mudar = _precisa_gravar(fis, dest, somente_vazio=somente_vazio, forcar=forcar)
    if not mudar:
        return {
            **base,
            "acao": "igual",
            "motivo": "já conforme" if not forcar else "sem mudança",
            "regra": regra.como_dict(),
        }
    return {
        **base,
        "acao": "aplicar",
        "motivo": "",
        "regra": regra.como_dict(),
        "depois": {**{k: fis.get(k) or "" for k in _CAMPO_FISCAL}, **mudar},
        "mudar": mudar,
    }


def previa_fiscal_pdf_em_massa(
    produtos: Iterable[tuple[Produto, ProdutoGestaoOverlayAgro | None]],
    **kwargs: Any,
) -> list[dict[str, Any]]:
    return [julgar_produto(p, ov, **kwargs) for p, ov in produtos]


def aplicar_julgamento_em_produto(
    p: Produto,
    ov: ProdutoGestaoOverlayAgro | None,
    julgamento: dict[str, Any],
    *,
    lote: str,
    usuario=None,
) -> tuple[bool, str]:
    if julgamento.get("acao") != "aplicar":
        return False, str(julgamento.get("motivo") or julgamento.get("acao") or "nada")
    mudar = dict(julgamento.get("mudar") or {})
    if not mudar:
        return False, "sem campos"
    pid = p.produto_externo_id
    with transaction.atomic():
        p_lock = Produto.objects.select_for_update().filter(produto_externo_id=pid).first()
        if p_lock is None:
            return False, "produto sumiu"
        ov_lock, _ = ProdutoGestaoOverlayAgro.objects.select_for_update().get_or_create(
            produto_externo_id=pid
        )
        from produtos.cadastro_alteracao_historico_util import (
            registrar_diffs_cadastro,
            snapshot_overlay,
        )

        antes_snap = snapshot_overlay(ov_lock)
        ex = _extras(ov_lock)
        fis = _fiscal(ex)
        preco = p_lock.preco_venda
        ncm_antes = p_lock.ncm
        for campo, valor in mudar.items():
            fis[campo] = valor
        mf = merge_fiscal_padrao_cadastro_manual_sp_sn(fis)
        ex["fiscal"] = {
            "ncm": str(mf.get("ncm") or fis.get("ncm") or digitos_ncm(p_lock.ncm)),
            "cest": str(mf.get("cest") or fis.get("cest") or "")[:10],
            "cfop": mf["cfop"][:7],
            "csosn": mf["csosn"][:7],
            "origem": mf["origem"][:4],
            "cst_pis_cofins": str(mf.get("cst_pis_cofins") or fis.get("cst_pis_cofins") or "")[:8],
            "cst_ibs_cbs": str(mf.get("cst_ibs_cbs") or fis.get("cst_ibs_cbs") or "")[:3],
            "c_class_trib": str(mf.get("c_class_trib") or fis.get("c_class_trib") or "")[:6],
            "c_ativ_sn": str(mf.get("c_ativ_sn") or fis.get("c_ativ_sn") or "")[:2],
        }
        hist = list(ex.get("fiscal_pdf_historico") or [])
        hist.append(
            {
                "lote": lote,
                "fonte": FONTE_PDF,
                "regra_id": (julgamento.get("regra") or {}).get("regra_id"),
                "mudar": mudar,
                "ncm": digitos_ncm(ncm_antes),
            }
        )
        ex["fiscal_pdf_historico"] = hist[-30:]
        ov_lock.cadastro_extras = ex
        ov_lock.save(update_fields=["cadastro_extras", "atualizado_em"])
        p_lock.refresh_from_db()
        if p_lock.preco_venda != preco or digitos_ncm(p_lock.ncm) != digitos_ncm(ncm_antes):
            transaction.set_rollback(True)
            return False, "campo protegido (preço ou NCM)"
        depois_snap = snapshot_overlay(ov_lock)
        registrar_diffs_cadastro(
            produto_id=pid,
            antes=antes_snap,
            depois=depois_snap,
            usuario=usuario,
            origem="outro",
        )
    return True, "ok"


def carregar_produtos_com_overlay(
    *,
    pid: str = "",
    limit: int = 50000,
) -> list[tuple[Produto, ProdutoGestaoOverlayAgro | None]]:
    qs = Produto.objects.all().order_by("produto_externo_id")
    if pid:
        qs = qs.filter(produto_externo_id=pid.strip()[:64])
    if limit > 0:
        qs = qs[:limit]
    produtos = list(qs)
    ids = [p.produto_externo_id for p in produtos]
    ovs = {
        o.produto_externo_id: o
        for o in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=ids)
    }
    return [(p, ovs.get(p.produto_externo_id)) for p in produtos]