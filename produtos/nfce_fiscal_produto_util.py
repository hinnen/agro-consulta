"""Dados fiscais por produto para montagem da NFC-e."""
from __future__ import annotations

import re
from typing import Any

from produtos.agro_produto_fiscal_defaults import merge_fiscal_padrao_cadastro_manual_sp_sn
from produtos.models import ProdutoGestaoOverlayAgro


def _so_digitos(val: Any, n: int) -> str:
    return re.sub(r"\D", "", str(val or ""))[:n]


def _fiscal_de_mongo_doc(doc: dict | None) -> dict[str, str]:
    if not isinstance(doc, dict):
        return {}
    out: dict[str, str] = {}
    for k_m, k_out in (
        ("NCM", "ncm"),
        ("CEST", "cest"),
        ("CFOP", "cfop"),
        ("CfopPadrao", "cfop"),
        ("CSOSN", "csosn"),
        ("OrigemMercadoria", "origem"),
        ("CstPisCofins", "cst_pis_cofins"),
        ("CstIbsCbs", "cst_ibs_cbs"),
        ("CClassTrib", "c_class_trib"),
        ("CAtivSN", "c_ativ_sn"),
    ):
        v = str(doc.get(k_m) or "").strip()
        if v and not out.get(k_out):
            out[k_out] = v
    return out


def fiscal_por_produto_id(
    produto_id_externo: str,
    *,
    db=None,
    col_p: str | None = None,
    aplicar_defaults_sn: bool = True,
) -> dict[str, str]:
    pid = str(produto_id_externo or "").strip()
    overlay_fis: dict[str, Any] = {}
    overlay_ex: dict[str, Any] = {}
    if pid:
        ov = (
            ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=pid)
            .only("cadastro_extras")
            .first()
        )
        if ov and isinstance(ov.cadastro_extras, dict):
            overlay_ex = ov.cadastro_extras
            fis = overlay_ex.get("fiscal")
            if isinstance(fis, dict):
                overlay_fis = fis
    mongo_fis: dict[str, str] = {}
    if db is not None and col_p and pid:
        try:
            from bson import ObjectId

            filt: dict = {}
            if ObjectId.is_valid(pid):
                filt = {"_id": ObjectId(pid)}
            elif pid.isdigit():
                filt = {"Id": int(pid)}
            else:
                filt = {"Id": pid}
            doc = db[col_p].find_one(
                filt,
                {
                    "NCM": 1,
                    "CEST": 1,
                    "CFOP": 1,
                    "CfopPadrao": 1,
                    "CSOSN": 1,
                    "OrigemMercadoria": 1,
                    "CstPisCofins": 1,
                    "CstIbsCbs": 1,
                    "CClassTrib": 1,
                    "CAtivSN": 1,
                },
            )
            mongo_fis = _fiscal_de_mongo_doc(doc)
        except Exception:
            mongo_fis = {}
    bruto = {**mongo_fis, **overlay_fis}
    merged = merge_fiscal_padrao_cadastro_manual_sp_sn(bruto) if aplicar_defaults_sn else bruto
    fonte = merged if aplicar_defaults_sn else bruto
    # Só dígitos no XML — ponto/traço no CFOP/CEST/NCM → SEFAZ 225 (schema).
    ncm = ""
    ficha_ncm = ""
    if pid:
        try:
            from produtos.catalogo_agro import obter_produto_model

            p = obter_produto_model(pid)
            ficha_ncm = re.sub(r"\D", "", str(getattr(p, "ncm", "") or "")) if p is not None else ""
        except Exception:
            ficha_ncm = ""
    comp = re.sub(r"\D", "", str(overlay_fis.get("ncm") or ""))
    aprovado = re.sub(r"\D", "", str(overlay_ex.get("ncm_aprovado") or ""))
    if (
        len(ficha_ncm) == 8
        and ficha_ncm == comp
        and ficha_ncm == aprovado
        and bool(overlay_ex.get("ncm_comprovacao"))
    ):
        ncm = ficha_ncm
    cfop = _so_digitos(fonte.get("cfop"), 4) or ("5102" if aplicar_defaults_sn else "")
    csosn = _so_digitos(fonte.get("csosn"), 3) or ("102" if aplicar_defaults_sn else "")
    origem = _so_digitos(fonte.get("origem"), 1) or "0"
    cest = _so_digitos(fonte.get("cest"), 7)
    cst = _so_digitos(merged.get("cst_pis_cofins"), 2) or (
        "49" if aplicar_defaults_sn else _so_digitos(bruto.get("cst_pis_cofins"), 2)
    )
    # Reforma Tributária SN (opcional no cadastro; motor aplica defaults se vazio).
    cst_ibs = _so_digitos(fonte.get("cst_ibs_cbs") or bruto.get("cst_ibs_cbs"), 3)
    c_class = _so_digitos(fonte.get("c_class_trib") or bruto.get("c_class_trib"), 6)
    c_ativ = _so_digitos(fonte.get("c_ativ_sn") or bruto.get("c_ativ_sn"), 2)
    out: dict[str, str] = {
        "ncm": ncm,
        "cfop": cfop,
        "csosn": csosn,
        "origem": origem,
        "cest": cest if len(cest) == 7 else "",
        "cst_pis_cofins": cst,
        "cst_ibs_cbs": cst_ibs,
        "c_class_trib": c_class,
        "c_ativ_sn": c_ativ,
    }
    # Parâmetros opcionais ICMS-SN (overlay fiscal / manual) — CSOSN 500/900 na NFC-e e NF-e.
    for k in (
        "mod_bc",
        "v_bc",
        "p_red_bc",
        "p_icms",
        "v_icms",
        "mod_bc_st",
        "p_mvast",
        "p_red_bc_st",
        "v_bc_st",
        "p_icms_st",
        "v_icms_st",
        "p_cred_sn",
        "v_cred_icms_sn",
        "v_bc_st_ret",
        "p_st",
        "v_icms_st_ret",
    ):
        v = str(overlay_fis.get(k) or bruto.get(k) or "").strip()
        if v:
            out[k] = v
    return out
