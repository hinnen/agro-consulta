"""Tarifas do catálogo escolhidas pela loja, em centavos por localidade."""
import re
from decimal import Decimal

from produtos.entrega_bairros_data import BAIRROS_JACUPI_RURAIS, BAIRROS_JACUPI_URBANOS


def ler_fretes_bairro_campos(campos):
    tarifas = {}
    for bairro in BAIRROS_JACUPI_URBANOS + BAIRROS_JACUPI_RURAIS:
        modo = campos.get(f"modo_{bairro}", "")
        if modo == "combinar":
            continue
        if modo == "gratis":
            tarifas[bairro] = 0
            continue
        bruto = campos.get(f"valor_{bairro}", "").strip().replace(",", ".")
        if modo != "fixo" or not re.fullmatch(r"[0-9]{1,8}(?:\.[0-9]{1,2})?", bruto) or Decimal(bruto) <= 0:
            raise ValueError(f"Confira o valor do frete de {bairro}. Para valor zero, escolha Grátis.")
        tarifas[bairro] = int(Decimal(bruto) * 100)
    return tarifas


def frete_catalogo_do_bairro(tarifas, bairro):
    centavos = tarifas.get(bairro) if isinstance(tarifas, dict) else None
    return Decimal(centavos) / 100 if centavos is not None else None


def linhas_fretes_bairro(bairros, tarifas):
    for bairro in bairros:
        valor = frete_catalogo_do_bairro(tarifas, bairro)
        yield {
            "bairro": bairro,
            "modo": "combinar" if valor is None else ("fixo" if valor else "gratis"),
            "valor": format(valor, ".2f").replace(".", ",") if valor else "",
        }
