"""Porta da cobrança. Com o bloqueio desligado, não impede a venda.

O interruptor NCM_PROVA_BLOQUEIO_COBRANCA fica desligado. Só ligar em teste controlado.
"""
from __future__ import annotations

import os
from typing import Any, Callable

from django.conf import settings

from produtos.ncm_classificacao_util import (
    bloqueio_cobranca_ligado,
    carregar_tabela_vigente,
    validar_antes_de_cobrar,
)
from produtos.pdv_deposito_util import resolver_deposito_request


def _path_tabela_vigente() -> str:
    env = os.environ.get("NCM_TABELA_VIGENTE_CSV", "").strip()
    if env:
        return env
    base = getattr(settings, "BASE_DIR", "")
    return os.path.join(str(base), "var", "tabela_ncm_vigente.csv")


def _tabela_vigente_ou_vazia() -> set[str]:
    try:
        return carregar_tabela_vigente(_path_tabela_vigente())
    except OSError:
        return set()


def recusar_cobranca_ncm(
    request,
    data: dict | None,
    *,
    carregador: Callable[[list[str]], dict[str, dict[str, Any]]] | None = None,
    tabela: set[str] | None = None,
):
    if not bloqueio_cobranca_ligado():
        return None
    from django.http import JsonResponse

    payload = data if isinstance(data, dict) else {}
    itens = payload.get("itens") if isinstance(payload.get("itens"), list) else []
    ids = [str(i.get("id") or "").strip() for i in itens if isinstance(i, dict)]
    if carregador is None:
        carregador = _carregar_fichas_banco
    if tabela is None:
        tabela = _tabela_vigente_ou_vazia()
    efetivo = resolver_deposito_request(request)
    pedido = payload.get("deposito") or payload.get("pdv_deposito") or payload.get("loja_id")
    cnpj = payload.get("cnpj_emitente") or payload.get("emitente_cnpj") or payload.get("cnpj")
    decisao = validar_antes_de_cobrar(
        [i for i in itens if isinstance(i, dict)],
        carregador(ids),
        emitente_efetivo=efetivo,
        emitente_pedido=None if pedido in (None, "") else str(pedido),
        bloqueio_ligado=True,
        tabela=tabela,
        cnpj_pedido=None if cnpj in (None, "") else str(cnpj),
    )
    if decisao.get("ok"):
        return None
    return JsonResponse(
        {
            "ok": False,
            "erro": decisao.get("motivo") or "Classificação pendente.",
            "pendencias": decisao.get("pendencias") or [],
            "cobrou": False,
        },
        status=409,
    )


def _carregar_fichas_banco(ids: list[str]) -> dict[str, dict[str, Any]]:
    from produtos.ncm_planilha_django import fichas_por_ids

    return fichas_por_ids(ids)