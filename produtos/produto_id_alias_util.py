"""Resolve ID de tela (ERP ou texto quebrado) para a chave já gravada.

Não troca o ID da ficha, do overlay nem da venda. Só evita tratar o mesmo
produto como se fosse outro cadastro.
"""
from __future__ import annotations

from django.db.models import Q

from produtos.cadastro_planilha_util import _id_produto_planilha_valido
from produtos.models import Produto, ProdutoGestaoOverlayAgro


def _limpo(pid: str) -> str:
    return str(pid or "").strip()[:64]


def produto_por_id_loja(pid: str) -> Produto | None:
    """Acha a ficha pela chave gravada ou pelo ID ERP, se esse ID for de um só produto."""
    s = _limpo(pid)
    if not s:
        return None
    p = Produto.objects.filter(produto_externo_id=s).first()
    if p is not None:
        return p
    achados = list(Produto.objects.filter(erp_produto_id=s).order_by("pk")[:2])
    if len(achados) == 1:
        return achados[0]
    return None


def chave_overlay_canonica(pid: str) -> str:
    """Chave do overlay que o salvar já usa. ID ambíguo fica como veio."""
    s = _limpo(pid)
    if not s:
        return s
    p = produto_por_id_loja(s)
    if p is None:
        return s
    pe = _limpo(p.produto_externo_id or "")
    return pe or s


def aliases_do_produto(pid: str) -> set[str]:
    s = _limpo(pid)
    out = {s} if s else set()
    p = produto_por_id_loja(s)
    if p is None:
        return out
    for raw in (p.produto_externo_id, p.erp_produto_id):
        v = _limpo(raw or "")
        if v:
            out.add(v)
    return out


def id_gravado_invalido(pid: str) -> bool:
    s = _limpo(pid)
    return bool(s) and not _id_produto_planilha_valido(s)


def produtos_e_overlays_por_ids(pids: list[str]) -> tuple[dict[str, Produto], dict[str, ProdutoGestaoOverlayAgro]]:
    """Indexa ficha e overlay também pelo ID ERP, sem criar cadastro novo."""
    pedidos = [_limpo(x) for x in pids if _limpo(x)]
    produtos: dict[str, Produto] = {}
    overlays: dict[str, ProdutoGestaoOverlayAgro] = {}
    if not pedidos:
        return produtos, overlays

    qs = Produto.objects.filter(
        Q(produto_externo_id__in=pedidos) | Q(erp_produto_id__in=pedidos)
    )
    erp_dono: dict[str, list[Produto]] = {}
    for p in qs:
        pe = _limpo(p.produto_externo_id or "")
        erp = _limpo(p.erp_produto_id or "")
        if pe:
            produtos[pe] = p
        if erp:
            erp_dono.setdefault(erp, []).append(p)
    for erp, donos in erp_dono.items():
        if len(donos) == 1:
            produtos[erp] = donos[0]

    chaves = set(pedidos)
    for p in produtos.values():
        pe = _limpo(p.produto_externo_id or "")
        if pe:
            chaves.add(pe)
    for ov in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=chaves):
        overlays[_limpo(ov.produto_externo_id)] = ov

    for pedido in pedidos:
        p = produtos.get(pedido)
        if p is None:
            continue
        pe = _limpo(p.produto_externo_id or "")
        if pe and pe in overlays and pedido not in overlays:
            overlays[pedido] = overlays[pe]
        if pe and pe in produtos and pedido not in produtos:
            produtos[pedido] = produtos[pe]
    return produtos, overlays
