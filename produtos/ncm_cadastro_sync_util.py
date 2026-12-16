"""Alinha ficha NCM + comprovação ao gravar fiscal no cadastro (cupom NFC-e)."""
from __future__ import annotations

from typing import Any

from produtos.agro_produto_fiscal_defaults import normalizar_ncm_somente_digitos


def sincronizar_ncm_comprovacao_cadastro(
    ex: dict[str, Any],
    *,
    ncm_fiscal: str,
    ficha_ncm_atual: str = "",
) -> str | None:
    """
    Quando o operador grava NCM fiscal de 8 dígitos no modal de cadastro, espelha
    ``ncm_aprovado`` / ``ncm_comprovacao`` e indica o valor para ``Produto.ncm``.

    Não substitui ficha já comprovada com outro código (import NCM / contador).
    """
    ncm = normalizar_ncm_somente_digitos(ncm_fiscal)
    if len(ncm) != 8:
        return None
    ficha = normalizar_ncm_somente_digitos(ficha_ncm_atual)
    aprovado = normalizar_ncm_somente_digitos(ex.get("ncm_aprovado"))
    if (
        ficha
        and len(ficha) == 8
        and ficha != ncm
        and bool(ex.get("ncm_comprovacao"))
        and aprovado == ficha
    ):
        return None
    ex["ncm_aprovado"] = ncm
    ex["ncm_comprovacao"] = True
    fis = ex.get("fiscal")
    if isinstance(fis, dict):
        fis = dict(fis)
        fis["ncm"] = ncm
        ex["fiscal"] = fis
    return ncm