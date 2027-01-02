"""Resolve ID de tela (ERP ou texto quebrado) para a chave já gravada.

Não troca o ID da ficha, do overlay nem da venda. Só evita tratar o mesmo
produto como se fosse outro cadastro.
"""
from __future__ import annotations

import threading
from contextlib import contextmanager
from functools import wraps

from django.db.models import Q

from produtos.cadastro_planilha_util import _id_produto_planilha_valido
from produtos.models import Produto, ProdutoGestaoOverlayAgro


def _limpo(pid: str) -> str:
    return str(pid or "").strip()[:64]


_memo = threading.local()


@contextmanager
def memo_ids_loja():
    """Dentro do bloco, cada ID consulta o banco no máximo uma vez (listas com centenas de cards)."""
    if getattr(_memo, "mapa", None) is not None:
        yield
        return
    _memo.mapa = {}
    try:
        yield
    finally:
        _memo.mapa = None


def com_memo_ids_loja(fn):
    @wraps(fn)
    def _envolto(*args, **kwargs):
        with memo_ids_loja():
            return fn(*args, **kwargs)

    return _envolto


def preparar_ids_loja(pids) -> None:
    """Resolve em uma consulta os IDs ainda não vistos, com a mesma regra de ``produto_por_id_loja``."""
    mapa = getattr(_memo, "mapa", None)
    if mapa is None:
        return
    novos = list({_limpo(x) for x in pids if _limpo(x)} - set(mapa))
    if not novos:
        return
    por_ext: dict[str, Produto] = {}
    por_erp: dict[str, list[Produto]] = {}
    achados_q = Produto.objects.filter(Q(produto_externo_id__in=novos) | Q(erp_produto_id__in=novos))
    for p in sorted(achados_q, key=lambda x: x.pk or 0):
        ext = p.produto_externo_id or ""
        if ext in novos and ext not in por_ext:
            por_ext[ext] = p
        erp = p.erp_produto_id or ""
        if erp in novos:
            por_erp.setdefault(erp, []).append(p)
    faltam_espaco: list[str] = []
    for s in novos:
        p = por_ext.get(s)
        if p is None:
            achados = por_erp.get(s) or []
            p = achados[0] if len(achados) == 1 else None
        if p is None:
            faltam_espaco.append(s)
        else:
            mapa[s] = p
    if faltam_espaco:
        por_trim = _produtos_por_chave_sem_espaco_lote(faltam_espaco)
        for s in faltam_espaco:
            mapa[s] = por_trim.get(s)


def _produto_por_chave_sem_espaco(s: str) -> Produto | None:
    """A chave de 64 pode terminar com espaço. O texto sem esse espaço ainda é a mesma ficha, se for uma só."""
    if not s:
        return None
    return _produtos_por_chave_sem_espaco_lote([s]).get(s)


def _produtos_por_chave_sem_espaco_lote(ids: list[str]) -> dict[str, Produto | None]:
    """Uma consulta para o lote. Chave ambígua fica sem ficha, igual à busca de um ID."""
    from django.db.models.functions import Trim

    pedidos = list(dict.fromkeys(_limpo(x) for x in ids if _limpo(x)))
    out: dict[str, Produto | None] = {s: None for s in pedidos}
    if not pedidos:
        return out
    por_trim: dict[str, list[Produto]] = {}
    qs = (
        Produto.objects.annotate(_ext_trim=Trim("produto_externo_id"))
        .filter(_ext_trim__in=pedidos)
        .order_by("pk")
    )
    for p in qs:
        t = (p.produto_externo_id or "").strip()[:64]
        if t in out:
            por_trim.setdefault(t, []).append(p)
    for s, achados in por_trim.items():
        out[s] = achados[0] if len(achados) == 1 else None
    return out


def produto_por_id_loja(pid: str) -> Produto | None:
    """Acha a ficha pela chave gravada, pelo ID ERP ou pelo texto sem o espaço final."""
    bruto = str(pid or "").strip()
    s = _limpo(pid)
    if not s:
        return None
    mapa = getattr(_memo, "mapa", None)
    if mapa is not None and s in mapa:
        return mapa[s]
    p = Produto.objects.filter(produto_externo_id=bruto[:64]).first()
    if p is None and bruto != s:
        p = Produto.objects.filter(produto_externo_id=s).first()
    if p is None:
        achados = list(Produto.objects.filter(erp_produto_id=s).order_by("pk")[:2])
        p = achados[0] if len(achados) == 1 else None
    if p is None:
        p = _produto_por_chave_sem_espaco(s)
    if mapa is not None:
        mapa[s] = p
    return p


def chave_overlay_canonica(pid: str) -> str:
    """Chave do overlay que o salvar já usa. ID ambíguo fica como veio."""
    s = _limpo(pid)
    if not s:
        return s
    p = produto_por_id_loja(pid)
    if p is None:
        return s
    pe = str(p.produto_externo_id or "").strip()[:64]
    # A ficha pode guardar espaço no fim. O relatório precisa da chave como está gravada, até 64.
    gravada = str(p.produto_externo_id or "")[:64]
    return gravada or pe or s


def aliases_do_produto(pid: str) -> set[str]:
    s = _limpo(pid)
    out = {s} if s else set()
    p = produto_por_id_loja(pid)
    if p is None:
        return out
    for raw in (p.produto_externo_id, p.erp_produto_id):
        bruto = str(raw or "")
        if bruto:
            out.add(bruto[:100])
        v = bruto.strip()
        if v:
            out.add(v[:100])
    return out


def chaves_gravadas_por_ids(ids) -> dict[str, str]:
    """``{ID ERP: chave gravada}`` em lote.

    Só entra ID que pertence a uma única ficha e que não é a chave gravada de outra.
    """
    pedidos = list(dict.fromkeys(_limpo(x) for x in (ids or []) if _limpo(x)))
    out: dict[str, str] = {}
    for inicio in range(0, len(pedidos), 400):
        fatia = set(pedidos[inicio : inicio + 400])
        proprios: set[str] = set()
        donos: dict[str, list[str]] = {}
        for ext, erp in Produto.objects.filter(
            Q(produto_externo_id__in=fatia) | Q(erp_produto_id__in=fatia)
        ).values_list("produto_externo_id", "erp_produto_id"):
            ext, erp = _limpo(ext or ""), _limpo(erp or "")
            if ext in fatia:
                proprios.add(ext)
            if erp in fatia:
                donos.setdefault(erp, []).append(ext)
        for erp, exts in donos.items():
            if len(exts) == 1 and exts[0] and erp not in proprios:
                out[erp] = exts[0]
    return out


def id_gravado_invalido(pid: str) -> bool:
    s = _limpo(pid)
    return bool(s) and not _id_produto_planilha_valido(s)


def produtos_e_overlays_por_ids(
    pids: list[str],
    *,
    com_overlays: bool = True,
    overlays_prontos: dict[str, ProdutoGestaoOverlayAgro] | None = None,
) -> tuple[dict[str, Produto], dict[str, ProdutoGestaoOverlayAgro]]:
    """Indexa ficha e overlay também pelo ID ERP, sem criar cadastro novo.

    ``overlays_prontos`` evita reler do banco o overlay (com foto) que a tela já carregou.
    """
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
    for chave, ov in (overlays_prontos or {}).items():
        if _limpo(chave) in chaves:
            overlays[_limpo(chave)] = ov
    faltam = chaves - set(overlays) if com_overlays else set()
    if faltam:
        for ov in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=faltam):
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
