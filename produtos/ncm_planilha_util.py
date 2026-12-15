"""Exportação da ficha e importação exclusiva de NCM.

A chave é o id interno. Referência de pesquisa da planilha não localiza ficha.
Não grava linha pendente, vazia, divergente, sem id ou com versão velha.
"""
from __future__ import annotations

import csv
import io
from copy import deepcopy
from typing import Any

from produtos.ncm_classificacao_util import digitos_ncm

COLUNAS_EXPORT = (
    "id_interno",
    "versao",
    "nome",
    "apresentacao",
    "ncm_ficha",
    "ncm_complemento",
    "ncm_aprovado",
    "comprovacao",
    "preco",
    "estoque",
    "csosn",
    "cfop",
    "origem",
    "documento_antigo",
    "componentes",
    "ref_pesquisa",
    "ncm",
    "ncm_alternativa",
    "ncm_esperado",
    "situacao",
    "parecer",
)


def exportar_fichas(fichas: list[dict[str, Any]]) -> str:
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=COLUNAS_EXPORT, lineterminator="\n")
    w.writeheader()
    for f in fichas:
        w.writerow(
            {
                "id_interno": f.get("id_interno") or "",
                "versao": str(f.get("versao") or 0),
                "nome": f.get("nome") or "",
                "apresentacao": f.get("apresentacao") or "",
                "ncm_ficha": f.get("ncm_ficha") or "",
                "ncm_complemento": f.get("ncm_complemento") or "",
                "ncm_aprovado": f.get("ncm_aprovado") or "",
                "comprovacao": "1" if f.get("comprovacao") else "0",
                "preco": f.get("preco") or "",
                "estoque": f.get("estoque") or "",
                "csosn": f.get("csosn") or "",
                "cfop": f.get("cfop") or "",
                "origem": f.get("origem") or "",
                "documento_antigo": f.get("documento_antigo") or "",
                "componentes": ",".join(f.get("componentes") or []),
                "ref_pesquisa": f.get("ref_pesquisa") or "",
                "ncm": f.get("ncm_ficha") or "",
                "ncm_alternativa": "",
                "ncm_esperado": f.get("ncm_ficha") or "",
                "situacao": "",
                "parecer": "",
            }
        )
    return buf.getvalue()


def ler_csv(texto: str) -> list[dict[str, str]]:
    return list(csv.DictReader(io.StringIO(texto)))


def previa_importacao(
    linhas: list[dict[str, Any]],
    fichas: dict[str, dict[str, Any]],
    tabela: set[str],
) -> list[dict[str, Any]]:
    ids = [str(ln.get("id_interno") or "").strip() for ln in linhas]
    repetidos = {i for i in ids if i and ids.count(i) > 1}
    saida = []
    for ln in linhas:
        saida.append(_julgar(ln, fichas, tabela, repetidos))
    return saida


def aplicar_importacao(
    linhas: list[dict[str, Any]],
    repo: Any,
    tabela: set[str],
    *,
    autenticado: bool,
    lote: str,
) -> dict[str, Any]:
    if not autenticado:
        return {"gravados": 0, "recusados": len(linhas), "motivo": "sem autenticação", "erros": []}
    previa = previa_importacao(linhas, repo.mapa(), tabela)
    gravados = 0
    erros = []
    for item in previa:
        if not item["aceita"]:
            erros.append({"id": item["id_interno"], "motivo": item["motivo"]})
            continue
        ok, motivo = repo.gravar_ncm(
            item["id_interno"],
            item["ncm_depois"],
            versao_esperada=item["versao"],
            lote=lote,
        )
        if not ok:
            erros.append({"id": item["id_interno"], "motivo": motivo})
            continue
        gravados += 1
    return {"gravados": gravados, "recusados": len(erros), "motivo": "", "erros": erros}


def reverter_lote(repo: Any, lote: str) -> dict[str, Any]:
    revertidos = 0
    preservados = 0
    for ficha in repo.lista():
        hist = [h for h in ficha.get("historico") or [] if h.get("lote") == lote and h.get("tipo") == "importacao"]
        if not hist:
            continue
        ultimo = hist[-1]
        if int(ficha.get("versao") or 0) != int(ultimo.get("versao_depois") or 0):
            preservados += 1
            continue
        ok, _motivo = repo.restaurar(
            ficha["id_interno"],
            ncm=ultimo.get("antes") or "",
            aprovado=ultimo.get("aprovado_antes") or "",
            comprovacao=bool(ultimo.get("comprovacao_antes")),
            versao_esperada=int(ficha["versao"]),
            lote=lote,
        )
        if ok:
            revertidos += 1
        else:
            preservados += 1
    return {"revertidos": revertidos, "preservados": preservados}


def _julgar(ln: dict[str, Any], fichas: dict[str, dict], tabela: set[str], repetidos: set[str]) -> dict[str, Any]:
    pid = str(ln.get("id_interno") or "").strip()
    base = {
        "id_interno": pid,
        "ref_pesquisa": str(ln.get("ref_pesquisa") or ""),
        "aceita": False,
        "motivo": "",
        "ncm_antes": "",
        "ncm_depois": "",
        "versao": 0,
    }
    if not pid:
        base["motivo"] = "sem id interno"
        return base
    if pid in repetidos:
        base["motivo"] = "id repetido na planilha"
        return base
    ficha = fichas.get(pid)
    if not ficha:
        base["motivo"] = "id sem ficha"
        return base
    base["ncm_antes"] = ficha.get("ncm_ficha") or ""
    base["versao"] = int(ficha.get("versao") or 0)
    if digitos_ncm(ficha.get("ncm_ficha")) != digitos_ncm(ficha.get("ncm_complemento")):
        base["motivo"] = "ficha e complemento divergem"
        return base
    situacao = str(ln.get("situacao") or "").strip().lower()
    if situacao in ("pendente", "vazia", "vazio"):
        base["motivo"] = "linha pendente"
        return base
    ncm = digitos_ncm(ln.get("ncm"))
    alternativa = digitos_ncm(ln.get("ncm_alternativa"))
    if not ncm:
        base["motivo"] = "código vazio"
        return base
    if alternativa and alternativa != ncm:
        base["motivo"] = "códigos divergentes na linha"
        return base
    if len(ncm) != 8:
        base["motivo"] = "código sem 8 dígitos"
        return base
    if ncm not in tabela:
        base["motivo"] = "fora da tabela vigente"
        return base
    try:
        versao_linha = int(str(ln.get("versao") or "").strip())
    except ValueError:
        base["motivo"] = "versão inválida"
        return base
    if versao_linha != int(ficha.get("versao") or 0):
        base["motivo"] = "versão desatualizada"
        return base
    esperado = digitos_ncm(ln.get("ncm_esperado"))
    atual = digitos_ncm(ficha.get("ncm_ficha"))
    if esperado and esperado != atual:
        base["motivo"] = "ficha mudou desde a exportação"
        return base
    base["aceita"] = True
    base["ncm_depois"] = ncm
    base["motivo"] = "ok"
    return base


class MemoriaFichas:
    """Repositório da prova. Cada gravação é uma peça só: ficha e complemento juntos."""

    def __init__(self, fichas: list[dict[str, Any]] | None = None):
        self._fichas: dict[str, dict[str, Any]] = {}
        self.falha_depois_da_ficha: str | None = None
        for f in fichas or []:
            self._fichas[f["id_interno"]] = deepcopy(f)

    def mapa(self) -> dict[str, dict[str, Any]]:
        return {k: deepcopy(v) for k, v in self._fichas.items()}

    def lista(self) -> list[dict[str, Any]]:
        return [deepcopy(v) for v in self._fichas.values()]

    def obter(self, pid: str) -> dict[str, Any] | None:
        f = self._fichas.get(pid)
        return deepcopy(f) if f else None

    def gravar_ncm(self, pid: str, ncm: str, *, versao_esperada: int, lote: str) -> tuple[bool, str]:
        ficha = self._fichas.get(pid)
        if not ficha:
            return False, "id sem ficha"
        if int(ficha.get("versao") or 0) != int(versao_esperada):
            return False, "versão desatualizada"
        antes = {
            "ncm_ficha": ficha.get("ncm_ficha") or "",
            "ncm_complemento": ficha.get("ncm_complemento") or "",
            "ncm_aprovado": ficha.get("ncm_aprovado") or "",
            "comprovacao": bool(ficha.get("comprovacao")),
            "preco": ficha.get("preco"),
            "estoque": ficha.get("estoque"),
            "csosn": ficha.get("csosn"),
            "cfop": ficha.get("cfop"),
            "origem": ficha.get("origem"),
            "documento_antigo": ficha.get("documento_antigo"),
            "apresentacao": ficha.get("apresentacao"),
            "componentes": list(ficha.get("componentes") or []),
        }
        if (
            antes["ncm_ficha"] == ncm
            and antes["ncm_complemento"] == ncm
            and antes["ncm_aprovado"] == ncm
            and antes["comprovacao"]
        ):
            return True, "igual"
        snapshot = deepcopy(ficha)
        ficha["ncm_ficha"] = ncm
        if self.falha_depois_da_ficha == pid:
            self._fichas[pid] = snapshot
            self.falha_depois_da_ficha = None
            return False, "falha no meio; ficha e complemento voltaram"
        ficha["ncm_complemento"] = ncm
        ficha["ncm_aprovado"] = ncm
        ficha["comprovacao"] = True
        ficha["versao"] = int(ficha.get("versao") or 0) + 1
        hist = list(ficha.get("historico") or [])
        hist.append(
            {
                "tipo": "importacao",
                "lote": lote,
                "antes": antes["ncm_ficha"],
                "depois": ncm,
                "aprovado_antes": antes["ncm_aprovado"],
                "comprovacao_antes": antes["comprovacao"],
                "versao_depois": ficha["versao"],
            }
        )
        ficha["historico"] = hist
        for campo in ("preco", "estoque", "csosn", "cfop", "origem", "documento_antigo", "apresentacao", "componentes"):
            if ficha.get(campo) != antes[campo]:
                self._fichas[pid] = snapshot
                return False, "campo protegido mudou"
        return True, "ok"

    def restaurar(
        self,
        pid: str,
        *,
        ncm: str,
        aprovado: str,
        comprovacao: bool,
        versao_esperada: int,
        lote: str,
    ) -> tuple[bool, str]:
        ficha = self._fichas.get(pid)
        if not ficha:
            return False, "id sem ficha"
        if int(ficha.get("versao") or 0) != int(versao_esperada):
            return False, "edição posterior"
        ficha["ncm_ficha"] = ncm
        ficha["ncm_complemento"] = ncm if comprovacao else ficha.get("ncm_complemento")
        if comprovacao:
            ficha["ncm_complemento"] = ncm
        else:
            ficha["ncm_complemento"] = ncm
        ficha["ncm_aprovado"] = aprovado
        ficha["comprovacao"] = comprovacao
        ficha["versao"] = int(ficha["versao"]) + 1
        hist = list(ficha.get("historico") or [])
        hist.append({"tipo": "reversao", "lote": lote, "depois": ncm, "versao_depois": ficha["versao"]})
        ficha["historico"] = hist
        return True, "ok"

    def editar_por_fora(self, pid: str, ncm: str) -> None:
        ficha = self._fichas[pid]
        ficha["ncm_ficha"] = ncm
        ficha["ncm_complemento"] = ncm
        ficha["ncm_aprovado"] = ncm
        ficha["comprovacao"] = True
        ficha["versao"] = int(ficha.get("versao") or 0) + 1
