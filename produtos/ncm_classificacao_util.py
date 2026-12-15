"""Classificação de NCM nesta cópia isolada.

Não preenche código genérico, não corta, não completa e não copia imposto da compra.
23099020 só vale quando a ficha, o complemento e a aprovação dizem o mesmo código,
com comprovação, e o código está na tabela vigente fornecida.
"""
from __future__ import annotations

import os
import re
from typing import Any

NCM_LEGADO = "23099020"


def emitentes_loja() -> dict[str, dict[str, str]]:
    """CNPJs fiscais Centro/Vila (defaults da loja; .env NFC_E_* sobrescreve)."""
    centro = re.sub(r"\D", "", os.environ.get("NFC_E_CNPJ", "48900774000103"))[:14]
    vila = re.sub(r"\D", "", os.environ.get("NFC_E_VILA_CNPJ", "48900774000286"))[:14]
    return {
        "centro": {"cnpj": centro, "nome": "GM Agro Centro", "bairro": "Centro"},
        "vila": {"cnpj": vila, "nome": "Agro Mais Vila Elias", "bairro": "Vila Elias"},
    }


def bloqueio_cobranca_ligado() -> bool:
    """Desligado por omissão. A loja não liga isto. A prova liga só no teste."""
    return os.environ.get("NCM_PROVA_BLOQUEIO_COBRANCA", "").strip() == "1"


def digitos_ncm(raw: Any) -> str:
    return re.sub(r"\D", "", str(raw or ""))


def carregar_tabela_vigente(path: str) -> set[str]:
    codigos: set[str] = set()
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if not s or s.startswith("#") or s.lower() == "codigo":
                continue
            codigos.add(digitos_ncm(s))
    return {c for c in codigos if len(c) == 8}


def classificacao_efetiva(ficha: dict[str, Any], tabela: set[str] | None = None) -> dict[str, Any]:
    ficha_ncm = digitos_ncm(ficha.get("ncm_ficha"))
    comp = digitos_ncm(ficha.get("ncm_complemento"))
    aprovado = digitos_ncm(ficha.get("ncm_aprovado"))
    comprovado = bool(ficha.get("comprovacao"))
    if ficha_ncm != comp:
        return _pendente("ficha e complemento divergem", ficha_ncm)
    if len(ficha_ncm) != 8:
        return _pendente("código sem 8 dígitos", ficha_ncm)
    if tabela is not None and ficha_ncm not in tabela:
        return _pendente("código fora da tabela vigente", ficha_ncm)
    if not comprovado:
        return _pendente("sem comprovação", ficha_ncm)
    if aprovado != ficha_ncm:
        return _pendente("aprovação antiga ou ausente", ficha_ncm)
    csosn = re.sub(r"\D", "", str(ficha.get("csosn") or ""))
    if csosn != "102":
        return _pendente("CSOSN sem grupo de cupom 102", ficha_ncm)
    return {"liberada": True, "motivo": "", "ncm": ficha_ncm}


def _pendente(motivo: str, ncm: str) -> dict[str, Any]:
    return {"liberada": False, "motivo": motivo, "ncm": ncm}


def sugestao_de_xml(linha: dict[str, Any]) -> dict[str, Any]:
    """A nota de compra vira sugestão. Imposto da nota não entra na ficha."""
    bruto = digitos_ncm(linha.get("ncm"))
    excedeu = bool(linha.get("ncm_excedeu")) or len(bruto) > 32
    digits = "" if excedeu else bruto
    forma_ok = (not excedeu) and len(digits) == 8
    return {
        "ncm": digits,
        "status": "pendente" if forma_ok else "invalida",
        "forma_ok": forma_ok,
        "chave": str(linha.get("chave") or "")[:44],
        "n_item": str(linha.get("n_item") or linha.get("nItem") or ""),
        "tributos_nao_aplicar": {
            "csosn": str(linha.get("csosn") or ""),
            "cfop": str(linha.get("cfop") or ""),
            "origem": str(linha.get("origem") or ""),
        },
    }


def aplicar_sugestao_na_ficha(ficha: dict[str, Any], sugestao: dict[str, Any]) -> dict[str, Any]:
    """Grava a sugestão ao lado. Não mexe em NCM aprovado, preço, estoque nem tributo."""
    out = dict(ficha)
    chave = f"{sugestao.get('chave')}|{sugestao.get('n_item')}"
    sugestoes = dict(out.get("sugestoes") or {})
    sugestoes[chave] = {
        "ncm": sugestao.get("ncm") or "",
        "status": sugestao.get("status") or "pendente",
        "tributos_nao_aplicar": dict(sugestao.get("tributos_nao_aplicar") or {}),
    }
    out["sugestoes"] = sugestoes
    return out


def validar_antes_de_cobrar(
    itens: list[dict[str, Any]],
    fichas: dict[str, dict[str, Any]],
    *,
    emitente_efetivo: str,
    emitente_pedido: str | None,
    bloqueio_ligado: bool,
    tabela: set[str],
    cnpj_pedido: str | None = None,
) -> dict[str, Any]:
    if not bloqueio_ligado:
        return {
            "ok": True,
            "validou": False,
            "bloqueio_geral": False,
            "cobrou": False,
            "xml": None,
            "motivo": "bloqueio geral desligado",
        }
    emitentes = emitentes_loja()
    efetivo = str(emitente_efetivo or "").strip().lower()
    if efetivo not in emitentes:
        return _recusa("emitente efetivo desconhecido")
    pedido = str(emitente_pedido or "").strip().lower()
    if pedido in ("2", "vila elias", "vila_elias"):
        pedido = "vila"
    elif pedido in ("1",):
        pedido = "centro"
    if pedido and pedido != efetivo:
        return _recusa("o pedido trouxe outra loja; vale o caixa aberto")
    cnpj = re.sub(r"\D", "", str(cnpj_pedido or ""))
    if cnpj and cnpj != emitentes[efetivo]["cnpj"]:
        return _recusa("o pedido trouxe outro emitente")
    pendencias = []
    linhas = []
    for item in itens:
        pid = str(item.get("id") or "").strip()
        ficha = fichas.get(pid)
        if not ficha:
            pendencias.append({"id": pid, "motivo": "sem vínculo"})
            continue
        eff = classificacao_efetiva(ficha, tabela)
        if not eff["liberada"]:
            pendencias.append({"id": pid, "nome": ficha.get("nome") or "", "motivo": eff["motivo"]})
            continue
        linhas.append({"id": pid, "ncm": eff["ncm"], "nome": ficha.get("nome") or ""})
    if pendencias:
        return _recusa("classificação pendente", pendencias=pendencias)
    return {
        "ok": True,
        "validou": True,
        "bloqueio_geral": False,
        "cobrou": False,
        "xml": None,
        "emitente": dict(emitentes[efetivo]),
        "linhas": linhas,
        "motivo": "",
    }


def emitir_cupom_local(decisao: dict[str, Any], *, rede=None) -> dict[str, Any]:
    """Monta o cupom só depois da decisão. Não chama rede."""
    if rede is not None:
        raise RuntimeError("emissão local não aceita saída externa")
    if not decisao.get("ok") or not decisao.get("validou"):
        return {"ok": False, "xml": None, "cobrou": False, "motivo": decisao.get("motivo") or "sem liberação"}
    emit = decisao["emitente"]
    partes = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<nfeProc versao="4.00"><NFe><infNFe versao="4.00"><ide><mod>65</mod></ide>',
        f"<emit><CNPJ>{emit['cnpj']}</CNPJ><xFant>{emit['nome']}</xFant></emit>",
        f"<enderEmit><xBairro>{emit['bairro']}</xBairro></enderEmit>",
    ]
    for i, ln in enumerate(decisao.get("linhas") or [], start=1):
        partes.append(
            "<det nItem=\"{n}\"><prod><cProd>{pid}</cProd><xProd>{nome}</xProd>"
            "<NCM>{ncm}</NCM><CFOP>5102</CFOP></prod>"
            "<imposto><ICMS><ICMSSN102><CSOSN>102</CSOSN></ICMSSN102></ICMS></imposto></det>".format(
                n=i,
                pid=_xml(ln["id"]),
                nome=_xml(ln["nome"]),
                ncm=ln["ncm"],
            )
        )
    partes.append("</infNFe></NFe></nfeProc>")
    return {"ok": True, "xml": "".join(partes), "cobrou": False, "motivo": ""}


def _recusa(motivo: str, pendencias: list | None = None) -> dict[str, Any]:
    return {
        "ok": False,
        "validou": True,
        "bloqueio_geral": False,
        "cobrou": False,
        "xml": None,
        "motivo": motivo,
        "pendencias": pendencias or [],
    }


def _xml(texto: str) -> str:
    return (
        str(texto)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
    )
