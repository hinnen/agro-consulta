"""
Padrões fiscais paliativos para produto cadastrado só no Agro (espelho Mongo),
alinhados a: Simples Nacional, venda ao consumidor final, operação interna em SP.

NCM não é preenchido sozinho. Vazio permanece vazio. 23099020 só permanece
quando já está gravado. Código não é cortado nem completado com zero.
"""

from __future__ import annotations

import re
from typing import Any

# CFOP 5102: venda de mercadoria adquirida de terceiros, não contribuinte, mesma UF.
# (5405 seria cenário com ST específica — não assumimos aqui.)
_DEFAULTS_SP_SN_CONSUMIDOR: dict[str, str] = {
    "ncm": "",
    "cest": "",
    "cfop": "5102",
    "csosn": "102",
    "origem": "0",
    "cst_pis_cofins": "49",
    # Reforma Tributária SN (NT 2026.005) — classificação padrão comércio interno.
    # Contador pode sobrescrever no cadastro (overlay fiscal).
    "cst_ibs_cbs": "000",
    "c_class_trib": "000001",
    "c_ativ_sn": "01",
}


def fiscal_padrao_ui_cadastro() -> dict[str, str]:
    """Valores exibidos no modal de cadastro (novo produto / campos vazios)."""
    return dict(_DEFAULTS_SP_SN_CONSUMIDOR)


def normalizar_ncm_somente_digitos(ncm_raw: Any) -> str:
    """Só os dígitos, na ordem. Não corta, não completa e não tira zero à esquerda."""
    return re.sub(r"\D", "", str(ncm_raw or ""))


def cfop_venda_de_cfop_nf_entrada(cfop_raw: Any) -> str:
    """
    CFOP na NF de **entrada** (compra) → CFOP padrão de **venda** no catálogo.
    Entrada estadual 1xxx → saída 5xxx; interestadual 2xxx → 6xxx (mesmos 3 últimos dígitos).
    Se o XML já trouxer CFOP de saída (5–8), mantém.
    """
    d = re.sub(r"\D", "", str(cfop_raw or ""))[:4]
    if len(d) != 4:
        return ""
    first = d[0]
    if first in "1234":
        return f"{int(first) + 4}{d[1:]}"
    return d


def merge_fiscal_padrao_cadastro_manual_sp_sn(fiscal: dict[str, Any] | None) -> dict[str, str]:
    """
    Preenche chaves vazias com ``_DEFAULTS_SP_SN_CONSUMIDOR``.
    Mantém valores já informados pelo usuário.
    """
    fin = dict(fiscal) if isinstance(fiscal, dict) else {}
    out: dict[str, str] = {}
    for k, defv in _DEFAULTS_SP_SN_CONSUMIDOR.items():
        raw = fin.get(k)
        usr = str(raw).strip() if raw is not None else ""
        if k == "ncm":
            # Vazio fica vazio. Não inventa 23099020 e não corta o que foi digitado.
            out[k] = normalizar_ncm_somente_digitos(usr)
        elif k == "cst_pis_cofins":
            digits_cst = re.sub(r"\D", "", usr)
            out[k] = digits_cst[:4] if digits_cst else defv
        elif k == "cst_ibs_cbs":
            digits_cst = re.sub(r"\D", "", usr)
            out[k] = digits_cst[:3].zfill(3) if digits_cst else defv
        elif k == "c_class_trib":
            digits_c = re.sub(r"\D", "", usr)
            out[k] = digits_c[:6].zfill(6) if digits_c else defv
        elif k == "c_ativ_sn":
            digits_a = re.sub(r"\D", "", usr)
            out[k] = digits_a[:2].zfill(2) if digits_a else defv
        elif usr:
            out[k] = usr
        else:
            out[k] = defv
    return out


def aplicar_fiscal_padrao_em_row_detalhe(row: dict[str, Any] | None) -> None:
    """
    Na abertura do modal: se NCM/CSOSN/CFOP/origem/CST vazios, preenche o padrão SP/SN.
    Não apaga valor já gravado no produto/overlay.
    """
    if not isinstance(row, dict):
        return
    fis = {
        "ncm": row.get("ncm"),
        "cest": row.get("cest"),
        "cfop": row.get("cfop_padrao") or row.get("cfop"),
        "csosn": row.get("csosn"),
        "origem": row.get("origem_mercadoria") if row.get("origem_mercadoria") is not None else row.get("origem"),
        "cst_pis_cofins": row.get("cst_pis_cofins"),
        "cst_ibs_cbs": row.get("cst_ibs_cbs"),
        "c_class_trib": row.get("c_class_trib"),
        "c_ativ_sn": row.get("c_ativ_sn"),
    }
    mf = merge_fiscal_padrao_cadastro_manual_sp_sn(fis)
    row["ncm"] = mf["ncm"]
    row["cest"] = str(mf.get("cest") or row.get("cest") or "").strip()
    row["cfop_padrao"] = mf["cfop"]
    row["csosn"] = mf["csosn"]
    row["origem_mercadoria"] = mf["origem"]
    row["cst_pis_cofins"] = mf["cst_pis_cofins"]
    row["cst_ibs_cbs"] = mf.get("cst_ibs_cbs") or ""
    row["c_class_trib"] = mf.get("c_class_trib") or ""
    row["c_ativ_sn"] = mf.get("c_ativ_sn") or ""
