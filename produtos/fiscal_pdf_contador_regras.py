"""Regras CSOSN/CFOP do PDF «COMUNICADO DIVERGENCIAS NCM» (contador, out/2026).

Somente leitura de negócio — não grava cadastro. CFOP padrão 5102 e origem 0 (SP / SN).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from produtos.agro_produto_fiscal_defaults import normalizar_ncm_somente_digitos

CFOP_PADRAO = "5102"
ORIGEM_PADRAO = "0"
CSOSN_PADRAO = "102"

FONTE_PDF = "contador_pdf_out2026"


@dataclass(frozen=True)
class RegraFiscalPdf:
    csosn: str
    cfop: str
    origem: str
    familia: str
    regra_id: str
    ambiguo: bool = False
    csosn_alternativo: str = ""
    nota: str = ""

    def como_dict(self) -> dict[str, Any]:
        return {
            "csosn": self.csosn,
            "cfop": self.cfop,
            "origem": self.origem,
            "familia": self.familia,
            "regra_id": self.regra_id,
            "ambiguo": self.ambiguo,
            "csosn_alternativo": self.csosn_alternativo,
            "nota": self.nota,
            "fonte": FONTE_PDF,
        }


# (prefixo exato 4–8 dígitos, csosn, familia, id, ambiguo, csosn_alt, nota)
_LINHAS: list[tuple[str, str, str, str, bool, str, str]] = [
    # —— 900 isento SP (tabela PDF) ——
    ("23099010", "900", "Rações criação", "r900-23099010", False, "", ""),
    ("23099090", "900", "Rações criação", "r900-23099090", True, "102", "Pássaros pet podem ser 102 — conferir"),
    ("10059010", "900", "Milho grão", "r900-10059010", False, "", ""),
    ("11042300", "900", "Milho moído", "r900-11042300", False, "", ""),
    ("23040090", "900", "Farelo soja", "r900-23040090", False, "", ""),
    ("23023010", "900", "Farelo trigo / sal mineral", "r900-23023010", False, "", ""),
    ("12099100", "900", "Sementes horta", "r900-12099100", False, "", ""),
    ("10051000", "900", "Milho semente", "r900-10051000", False, "", ""),
    ("31052000", "900", "Adubos NPK", "r900-31052000", False, "", ""),
    ("31021010", "900", "Ureia / potássio", "r900-31021010", False, "", ""),
    ("27030000", "900", "Terra vegetal", "r900-27030000", False, "", ""),
    ("31010000", "900", "Substrato / húmus", "r900-31010000", False, "", ""),
    ("30042099", "900", "Medicamento pecuário rural", "r900-30042099", False, "", ""),
    ("38089199", "900", "Defensivo / inseticida rural", "r900-38089199", False, "", ""),
    # —— 500 ST explícito ——
    ("24031900", "500", "Fumo", "r500-24031900", False, "", "ST na tabela PDF"),
    ("96131000", "500", "Isqueiros", "r500-96131000", False, "", "ST na tabela PDF"),
    ("2403", "500", "Fumo (família)", "r500-2403", False, "", "Prefixo fumo — ST"),
    ("9613", "500", "Isqueiros (família)", "r500-9613", False, "", "Prefixo isqueiro — ST"),
    # —— 500 ou 102 (ambiguo → default 102; alternativa 500) ——
    ("23091000", "102", "Ração pet cães/gatos", "ramb-23091000", True, "500", "PDF: 500 se ST na compra"),
    ("30049099", "102", "Medicamento pet", "ramb-30049099", True, "500", ""),
    ("25084090", "102", "Areia sanitária", "ramb-25084090", True, "500", ""),
    ("82013000", "102", "Ferramentas manuais", "ramb-82013000", True, "500", ""),
    ("73181500", "102", "Parafusos / ferragens", "ramb-73181500", True, "500", ""),
    ("64019200", "102", "Botas / calçados", "ramb-64019200", True, "500", ""),
    ("42032900", "102", "Vestuário / EPI", "ramb-42032900", True, "500", ""),
    ("95071000", "102", "Artigos de pesca", "ramb-95071000", True, "500", ""),
    ("95079000", "102", "Artigos de pesca", "ramb-95079000", True, "500", ""),
    ("02102000", "102", "Carnes salgadas", "ramb-02102000", True, "", "PDF: pode ser isento"),
    ("04072100", "102", "Ovos", "ramb-04072100", True, "", ""),
]


def _ordenar_regras() -> list[tuple[str, str, str, str, bool, str, str]]:
    return sorted(_LINHAS, key=lambda r: (-len(r[0]), r[3]))


_REGRAS_ORDENADAS = _ordenar_regras()


def resolver_fiscal_pdf(ncm: Any, *, ambiguo_modo: str = "conservador") -> RegraFiscalPdf | None:
    """Retorna regra para NCM de 8 dígitos; None se inválido."""
    d = normalizar_ncm_somente_digitos(ncm)
    if len(d) != 8:
        return None
    modo = str(ambiguo_modo or "conservador").strip().lower()
    for prefix, csosn, familia, rid, ambiguo, alt, nota in _REGRAS_ORDENADAS:
        if len(prefix) == 8:
            if d != prefix:
                continue
        elif not d.startswith(prefix):
            continue
        cs = csosn
        if ambiguo and modo == "st" and alt:
            cs = alt
        return RegraFiscalPdf(
            csosn=cs,
            cfop=CFOP_PADRAO,
            origem=ORIGEM_PADRAO,
            familia=familia,
            regra_id=rid,
            ambiguo=ambiguo,
            csosn_alternativo=alt,
            nota=nota,
        )
    return RegraFiscalPdf(
        csosn=CSOSN_PADRAO,
        cfop=CFOP_PADRAO,
        origem=ORIGEM_PADRAO,
        familia="Demais (Simples 102)",
        regra_id="r102-default",
        ambiguo=False,
    )


def listar_regras_resumo() -> list[dict[str, str]]:
    """Tabela curta para documentação / prévia do comando."""
    out: list[dict[str, str]] = []
    vistos: set[str] = set()
    for prefix, csosn, familia, rid, ambiguo, alt, nota in _REGRAS_ORDENADAS:
        if rid in vistos:
            continue
        vistos.add(rid)
        cs_txt = f"{csosn} (ou {alt})" if ambiguo and alt else csosn
        out.append(
            {
                "prefixo_ncm": prefix,
                "csosn": cs_txt,
                "familia": familia,
                "ambiguo": "sim" if ambiguo else "não",
                "nota": nota,
            }
        )
    out.append(
        {
            "prefixo_ncm": "*",
            "csosn": CSOSN_PADRAO,
            "familia": "Demais mercadorias",
            "ambiguo": "não",
            "nota": "",
        }
    )
    return out