"""Recusa cadastro novo com barra no GM, GM repetido ou barra já usada.

Não funde estoque, não apaga overlay legado e não mexe nos GM já duplicados.
"""
from __future__ import annotations

import re

from django.db.models import Q

_RE_EAN_SO_DIGITOS = re.compile(r"^\d{8,}$")
_RE_NAO_DIGITO = re.compile(r"\D")


def normalizar_gm(val: str) -> str:
    return str(val or "").strip()[:64]


def eh_barra_ean_no_campo_gm(val: str) -> bool:
    """GM/interno só com 8+ dígitos = barra EAN no lugar do código."""
    s = normalizar_gm(val)
    if not s or s.upper().startswith("GM"):
        return False
    return bool(_RE_EAN_SO_DIGITOS.fullmatch(s))


def digitos_barra(val: str) -> str:
    d = _RE_NAO_DIGITO.sub("", str(val or "").strip())
    return d if len(d) >= 8 else ""


def erro_gm_parece_ean(gm: str) -> str | None:
    if eh_barra_ean_no_campo_gm(gm):
        return (
            "O código GM não pode ser a barra (EAN). "
            "Coloque a barra no campo de código de barras e use um GM (ex.: GM4252)."
        )
    return None


def _pids_produto_com_gm(gm: str) -> set[str]:
    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    g = normalizar_gm(gm)
    if not g:
        return set()
    out: set[str] = set()
    for pid in Produto.objects.filter(
        Q(codigo_nfe__iexact=g) | Q(codigo_interno__iexact=g)
    ).values_list("produto_externo_id", flat=True):
        s = str(pid or "").strip()
        if s:
            out.add(s)
    for pid in ProdutoGestaoOverlayAgro.objects.filter(codigo_nfe__iexact=g).values_list(
        "produto_externo_id", flat=True
    ):
        s = str(pid or "").strip()
        if s:
            out.add(s)
    return out


def erro_gm_duplicado_novo(gm: str) -> str | None:
    g = normalizar_gm(gm)
    if not g or g.lower() in ("__novo__", "novo", "_novo"):
        return None
    if _pids_produto_com_gm(g):
        return "Já existe um cadastro com este código GM. Use outro GM."
    return None


def erro_gm_duplicado_ao_trocar(gm: str, produto_externo_id: str, gm_atual: str) -> str | None:
    """Bloqueia só se o GM novo for de outro cadastro. Legado duplicado pode continuar."""
    g = normalizar_gm(gm)
    atual = normalizar_gm(gm_atual)
    pid = str(produto_externo_id or "").strip()[:64]
    if not g or not pid:
        return None
    if g.lower() == atual.lower():
        return None
    outros = {p for p in _pids_produto_com_gm(g) if p != pid}
    if outros:
        return "Já existe um cadastro com este código GM. Use outro GM."
    return None


def erro_barra_ocupada(cb: str, produto_externo_id: str = "") -> str | None:
    from produtos.agro_codigo_barras_loja_util import _cb_loja_ocupado_postgres_por_outro

    d = digitos_barra(cb)
    if not d:
        return None
    if _cb_loja_ocupado_postgres_por_outro(d, str(produto_externo_id or "").strip()[:64]):
        return "Esta barra já está em outro cadastro. Não dá para gravar a mesma barra de novo."
    return None


def gm_atual_do_cadastro(produto_externo_id: str) -> str:
    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    pid = str(produto_externo_id or "").strip()[:64]
    if not pid:
        return ""
    ov = (
        ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=pid)
        .only("codigo_nfe")
        .first()
    )
    if ov and (ov.codigo_nfe or "").strip():
        return (ov.codigo_nfe or "").strip()[:64]
    p = (
        Produto.objects.filter(produto_externo_id=pid)
        .only("codigo_nfe", "codigo_interno")
        .first()
    )
    if p is None:
        return ""
    return str(p.codigo_nfe or p.codigo_interno or "").strip()[:64]


def erro_codigos_cadastro_novo(*, codigo_nfe: str = "", codigo_interno: str = "", codigo_barras: str = "") -> str | None:
    gm = normalizar_gm(codigo_nfe) or normalizar_gm(codigo_interno)
    err = erro_gm_parece_ean(gm)
    if err:
        return err
    err = erro_gm_parece_ean(codigo_interno)
    if err:
        return err
    err = erro_gm_duplicado_novo(gm)
    if err:
        return err
    return erro_barra_ocupada(codigo_barras, "")


def erro_codigos_cadastro_editar(
    *,
    codigo_nfe: str = "",
    codigo_barras: str = "",
    produto_externo_id: str = "",
    codigo_nfe_no_payload: bool = True,
    codigo_barras_no_payload: bool = True,
) -> str | None:
    pid = str(produto_externo_id or "").strip()[:64]
    if not pid:
        return None
    atual = gm_atual_do_cadastro(pid)
    if codigo_nfe_no_payload:
        gm = normalizar_gm(codigo_nfe)
        if gm and gm.lower() != atual.lower():
            err = erro_gm_parece_ean(gm)
            if err:
                return err
            err = erro_gm_duplicado_ao_trocar(gm, pid, atual)
            if err:
                return err
    if codigo_barras_no_payload:
        return erro_barra_ocupada(codigo_barras, pid)
    return None


def produto_tem_linha_postgres(produto_externo_id: str) -> bool:
    from produtos.models import Produto

    pid = str(produto_externo_id or "").strip()[:64]
    if not pid:
        return False
    return Produto.objects.filter(
        Q(produto_externo_id=pid) | Q(erp_produto_id=pid)
    ).exists()


def pids_cadastro_real_por_barra(barra: str) -> list[str]:
    """IDs com linha em ``produtos_produto`` que têm essa barra (principal, extra ou overlay)."""
    from produtos.agro_codigo_barras_loja_util import variantes_busca_codigo_barras_loja
    from produtos.models import Produto, ProdutoGestaoOverlayAgro
    from produtos.mongo_index_codigos import (
        _eans_embalagem_nf_de_cadastro_extras,
        codigos_barras_opcionais_de_cadastro_extras,
    )

    d = digitos_barra(barra)
    if not d:
        return []
    keys = [d]
    if len(d) == 13 and d.startswith("230"):
        for alt in variantes_busca_codigo_barras_loja(d):
            if alt not in keys:
                keys.append(alt)

    seen: set[str] = set()
    out: list[str] = []

    def _add(pid: str) -> None:
        s = str(pid or "").strip()[:64]
        if not s or s in seen:
            return
        if not produto_tem_linha_postgres(s):
            return
        seen.add(s)
        out.append(s)

    q_p = Q()
    for k in keys:
        q_p |= Q(codigo_barras__iexact=k)
    for pid in Produto.objects.filter(q_p).values_list("produto_externo_id", flat=True):
        _add(pid)

    q_ov = Q()
    for k in keys:
        q_ov |= Q(codigo_barras__iexact=k) | Q(codigo_nfe__iexact=k)
    for ov in ProdutoGestaoOverlayAgro.objects.filter(q_ov).only(
        "produto_externo_id", "cadastro_extras"
    ):
        _add(ov.produto_externo_id)

    q_keys = Q()
    for kname in ("codigos_barras_opcionais", "codigos_barras_alternativos"):
        q_keys |= Q(**{f"cadastro_extras__has_key": kname})
    for ov in ProdutoGestaoOverlayAgro.objects.filter(q_keys).only(
        "produto_externo_id", "cadastro_extras"
    )[:800]:
        ce = ov.cadastro_extras
        extras = list(codigos_barras_opcionais_de_cadastro_extras(ce)) + list(
            _eans_embalagem_nf_de_cadastro_extras(ce)
        )
        if any(k in extras for k in keys):
            _add(ov.produto_externo_id)

    return out


def remapear_pids_overlay_orfao_se_existe_cadastro_real(pids: list[str], termo: str) -> list[str]:
    """Se o bip casa overlay sem produto e já existe cadastro certo, fica com o cadastro certo."""
    d = digitos_barra(termo)
    if not d:
        return list(pids or [])
    reais = pids_cadastro_real_por_barra(d)
    if not reais:
        return list(pids or [])
    real_set = set(reais)
    out: list[str] = []
    seen: set[str] = set()
    for pid in reais:
        if pid not in seen:
            seen.add(pid)
            out.append(pid)
    for pid in pids or []:
        s = str(pid or "").strip()
        if not s or s in seen:
            continue
        if s in real_set or produto_tem_linha_postgres(s):
            seen.add(s)
            out.append(s)
            continue
        # órfão: descarta — o cadastro certo já entrou
    return out
