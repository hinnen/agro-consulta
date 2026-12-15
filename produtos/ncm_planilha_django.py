"""Ficha real (Postgres) para a importação exclusiva de NCM.

Não cria tabela nova. Histórico fica no complemento já existente.
"""
from __future__ import annotations

from typing import Any

from django.db import transaction

from produtos.models import Produto, ProdutoGestaoOverlayAgro


def _extras(ov) -> dict:
    return dict(ov.cadastro_extras) if isinstance(getattr(ov, "cadastro_extras", None), dict) else {}


def _fiscal(ex: dict) -> dict:
    fis = ex.get("fiscal")
    return dict(fis) if isinstance(fis, dict) else {}


def ficha_de_produto(p: Produto, ov: ProdutoGestaoOverlayAgro | None) -> dict[str, Any]:
    ex = _extras(ov) if ov is not None else {}
    fis = _fiscal(ex)
    return {
        "id_interno": p.produto_externo_id,
        "versao": int(ex.get("ncm_versao") or 0),
        "nome": p.nome,
        "apresentacao": str(ex.get("apresentacao") or ""),
        "ncm_ficha": p.ncm or "",
        "ncm_complemento": str(fis.get("ncm") or ""),
        "ncm_aprovado": str(ex.get("ncm_aprovado") or ""),
        "comprovacao": bool(ex.get("ncm_comprovacao")),
        "preco": str(p.preco_venda),
        "estoque": "",
        "csosn": str(fis.get("csosn") or ""),
        "cfop": str(fis.get("cfop") or ""),
        "origem": str(fis.get("origem") or ""),
        "documento_antigo": str(ex.get("documento_antigo") or ""),
        "componentes": list(ex.get("componentes") or []),
        "historico": list(ex.get("ncm_historico") or []),
        "sugestoes": dict(ex.get("ncm_sugestoes") or {}),
    }


def fichas_por_ids(ids: list[str]) -> dict[str, dict[str, Any]]:
    wanted = [i for i in ids if i]
    produtos = {p.produto_externo_id: p for p in Produto.objects.filter(produto_externo_id__in=wanted)}
    overlays = {
        o.produto_externo_id: o
        for o in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=wanted)
    }
    return {
        pid: ficha_de_produto(p, overlays.get(pid))
        for pid, p in produtos.items()
    }


class RepoDjango:
    def __init__(self) -> None:
        self.queda_no_id: str | None = None

    def mapa(self) -> dict[str, dict[str, Any]]:
        produtos = list(Produto.objects.all())
        overlays = {o.produto_externo_id: o for o in ProdutoGestaoOverlayAgro.objects.all()}
        return {p.produto_externo_id: ficha_de_produto(p, overlays.get(p.produto_externo_id)) for p in produtos}

    def lista(self) -> list[dict[str, Any]]:
        return list(self.mapa().values())

    def gravar_ncm(self, pid: str, ncm: str, *, versao_esperada: int, lote: str) -> tuple[bool, str]:
        with transaction.atomic():
            p = Produto.objects.select_for_update().filter(produto_externo_id=pid).first()
            if p is None:
                return False, "id sem ficha"
            ov, _ = ProdutoGestaoOverlayAgro.objects.select_for_update().get_or_create(produto_externo_id=pid)
            ex = _extras(ov)
            if int(ex.get("ncm_versao") or 0) != int(versao_esperada):
                return False, "versão desatualizada"
            fis = _fiscal(ex)
            antes_ncm = p.ncm or ""
            antes_aprovado = str(ex.get("ncm_aprovado") or "")
            antes_comp = bool(ex.get("ncm_comprovacao"))
            preco = p.preco_venda
            csosn, cfop, origem = fis.get("csosn"), fis.get("cfop"), fis.get("origem")
            doc = ex.get("documento_antigo")
            apresentacao = ex.get("apresentacao")
            componentes = list(ex.get("componentes") or [])
            if antes_ncm == ncm and str(fis.get("ncm") or "") == ncm and antes_aprovado == ncm and antes_comp:
                return True, "igual"
            p.ncm = ncm
            p.save(update_fields=["ncm"])
            fis["ncm"] = ncm
            ex["fiscal"] = fis
            ex["ncm_aprovado"] = ncm
            ex["ncm_comprovacao"] = True
            ex["ncm_versao"] = int(ex.get("ncm_versao") or 0) + 1
            hist = list(ex.get("ncm_historico") or [])
            hist.append(
                {
                    "tipo": "importacao",
                    "lote": lote,
                    "antes": antes_ncm,
                    "depois": ncm,
                    "aprovado_antes": antes_aprovado,
                    "comprovacao_antes": antes_comp,
                    "versao_depois": ex["ncm_versao"],
                }
            )
            ex["ncm_historico"] = hist
            ex["documento_antigo"] = doc
            ex["apresentacao"] = apresentacao
            ex["componentes"] = componentes
            ov.cadastro_extras = ex
            ov.save(update_fields=["cadastro_extras"])
            if self.queda_no_id and self.queda_no_id == pid:
                raise RuntimeError("queda simulada no meio da gravação")
            p.refresh_from_db()
            if p.preco_venda != preco or fis.get("csosn") != csosn or fis.get("cfop") != cfop or fis.get("origem") != origem:
                transaction.set_rollback(True)
                return False, "campo protegido mudou"
        return True, "ok"

    def restaurar(self, pid: str, *, ncm: str, aprovado: str, comprovacao: bool, versao_esperada: int, lote: str) -> tuple[bool, str]:
        with transaction.atomic():
            p = Produto.objects.select_for_update().filter(produto_externo_id=pid).first()
            ov = ProdutoGestaoOverlayAgro.objects.select_for_update().filter(produto_externo_id=pid).first()
            if p is None or ov is None:
                return False, "id sem ficha"
            ex = _extras(ov)
            if int(ex.get("ncm_versao") or 0) != int(versao_esperada):
                return False, "edição posterior"
            fis = _fiscal(ex)
            p.ncm = ncm
            p.save(update_fields=["ncm"])
            fis["ncm"] = ncm
            ex["fiscal"] = fis
            ex["ncm_aprovado"] = aprovado
            ex["ncm_comprovacao"] = comprovacao
            ex["ncm_versao"] = int(ex.get("ncm_versao") or 0) + 1
            hist = list(ex.get("ncm_historico") or [])
            hist.append({"tipo": "reversao", "lote": lote, "depois": ncm, "versao_depois": ex["ncm_versao"]})
            ex["ncm_historico"] = hist
            ov.cadastro_extras = ex
            ov.save(update_fields=["cadastro_extras"])
        return True, "ok"


def aplicar_lote_atomico(linhas, repo, *, tabela, lote: str, cair: bool = False) -> dict[str, Any]:
    """Um lote inteiro. Se cair no meio, nenhuma ficha desse lote fica pela metade."""
    from produtos.ncm_planilha_util import aplicar_importacao

    with transaction.atomic():
        resumo = aplicar_importacao(linhas, repo, tabela=tabela, autenticado=True, lote=lote)
        if cair:
            raise RuntimeError("queda simulada no fim do lote")
    return resumo