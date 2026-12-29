"""Busca por código GM / barras no cadastro SisVale (Postgres e fallback Mongo)."""
from __future__ import annotations

import re
from typing import Any

from django.db.models import Q

from produtos.agro_codigo_barras_loja_util import variantes_busca_codigo_barras_loja
from produtos.mongo_index_codigos import (
    CAD_EXTRAS_CB_OPCIONAIS_KEYS,
    mongo_query_so_index_codigo,
    produto_termo_bate_campos_principais,
    somente_alnum,
)

_RE_NAO_ALNUM = re.compile(r"[^a-zA-Z0-9]")
_RE_DIGIT_ALPHA_SPACED = re.compile(r"^(\d+)\s+(.+)$")
_RE_DIGIT_ALPHA_COMPACT = re.compile(r"^(\d+)([a-z].+)$")


def variantes_token_busca_apelido(termo_token: str) -> list[str]:
    """
    Formas equivalentes de um token de apelido (ex. ``2tempo`` ↔ ``2 tempo``).
    Usado no overlay Postgres e no filtro PDV.
    """
    from integracoes.texto import normalizar

    pn = normalizar(str(termo_token or "").strip())[:200]
    if not pn:
        return []
    out: list[str] = []
    seen: set[str] = set()

    def add(x: str) -> None:
        x = (x or "").strip()[:200]
        if x and x not in seen:
            seen.add(x)
            out.append(x)

    add(pn)
    compact = re.sub(r"\s+", "", pn)
    add(compact)
    m = _RE_DIGIT_ALPHA_SPACED.match(pn)
    if m:
        add(f"{m.group(1)}{m.group(2)}")
    m2 = _RE_DIGIT_ALPHA_COMPACT.match(compact)
    if m2:
        add(f"{m2.group(1)} {m2.group(2)}")
    return out


def frase_busca_casa_no_texto(termo: str, texto: str) -> bool:
    """Frase com espaços opcionais (ordem fixa); tokens em qualquer ordem vão no AND depois."""
    from integracoes.texto import normalizar

    tn = normalizar(str(termo or "").strip())
    bl = normalizar(str(texto or ""))
    if len(tn) < 3 or not bl:
        return False
    if tn in bl:
        return True
    tc = re.sub(r"\s+", "", tn)
    bc = re.sub(r"\s+", "", bl)
    return bool(tc and len(tc) >= 3 and tc in bc)


def termo_eh_codigo_gm(termo: str) -> bool:
    """Etiqueta GM (ex. GM9503) — não usar ``icontains`` só-dígitos (9503 ≠ GM9503)."""
    return bool(re.match(r"^gm", str(termo or "").strip(), re.I))


def termo_gm_etiqueta_completa(termo: str) -> bool:
    """GM com sufixo de variante (ex. ``GM0037-1``) — busca exata, não família nem dígitos soltos."""
    t = str(termo or "").strip()
    return bool(re.match(r"^gm\d+-.+", t, re.I))


def digitos_somente_barras_cadastro(termo: str) -> str | None:
    """
    Dígitos do termo para casar ``codigo_barras`` (EAN/PLU).

    Códigos GM (``GM0037-1``) viram ``00371`` se só tirar letras — isso colide com barras
    de outros produtos; retorna ``None`` nesses casos.
    """
    t = str(termo or "").strip()
    if not t or termo_eh_codigo_gm(t):
        return None
    digits = _RE_NAO_ALNUM.sub("", t)
    if not digits.isdigit():
        return None
    if len(digits) < 4:
        return None
    return digits


def gm_base_familia(termo: str) -> str | None:
    """
    Prefixo de família GM sem variante: ``GM0024`` / ``gm0024`` → ``GM0024``.
    Com hífen (``GM0024-10``) → None (etiqueta completa, não expandir família).
    """
    t = str(termo or "").strip()
    if not t or "-" in t:
        return None
    al = somente_alnum(t)
    # gm37 (sem zeros) vira a mesma família GM0037. gm3700 continua GM3700.
    m = re.match(r"^gm(\d{1,4})$", al, re.I)
    if not m:
        return None
    return "GM" + m.group(1).zfill(4)


_VOGAL_IREGEX_PT = {
    "a": "[aáàâã]",
    "e": "[eéê]",
    "i": "[iíî]",
    "o": "[oóôõ]",
    "u": "[uúû]",
    "c": "[cç]",
}


def padrao_iregex_busca_texto_pt(token: str) -> str:
    """Padrão ``iregex`` (case-insensitive) para casar acentos PT sem extensão unaccent."""
    from integracoes.texto import normalizar

    n = normalizar(str(token or "").strip())
    if not n:
        return ""
    if len(n) < 2 and not n.isdigit():
        return ""
    out: list[str] = []
    for ch in n:
        if ch in _VOGAL_IREGEX_PT:
            out.append(_VOGAL_IREGEX_PT[ch])
        elif ch.isdigit():
            out.append(ch)
        else:
            out.append(re.escape(ch))
    return "".join(out)


def literais_icontains_busca_token(termo_token: str) -> list[str]:
    """Grafias extras para ``icontains`` (sinônimos do PDV + forma digitada)."""
    from integracoes.texto import SINONIMOS, normalizar

    raw = str(termo_token or "").strip()
    if not raw:
        return []
    out: list[str] = []
    seen: set[str] = set()

    def add(s: str) -> None:
        s = str(s or "").strip()
        if not s:
            return
        key = s.casefold()
        if key in seen:
            return
        seen.add(key)
        out.append(s[:200])

    add(raw)
    n = normalizar(raw)
    if n:
        add(n)
    if n in SINONIMOS:
        for v in SINONIMOS[n]:
            add(v)
    for chave, vals in SINONIMOS.items():
        if normalizar(chave) == n:
            add(chave)
            for v in vals:
                add(v)
        for v in vals:
            if normalizar(v) == n:
                add(chave)
                for v2 in vals:
                    add(v2)
    return out


def q_campos_texto_token_busca(*campos: str, token: str) -> Q:
    """OR em campos de texto: ``iregex`` sem acento + literais/sinônimos."""
    token = str(token or "").strip()
    if not token or not campos:
        return Q(pk__in=[])
    q = Q()
    pat = padrao_iregex_busca_texto_pt(token)
    if pat:
        for c in campos:
            q |= Q(**{f"{c}__iregex": pat})
    for lit in literais_icontains_busca_token(token):
        for c in campos:
            q |= Q(**{f"{c}__icontains": lit})
    return q


def q_prefixo_codigo_ci(*campos: str, prefixo: str) -> Q:
    """Prefixo case-insensitive (Postgres: ``istartswith`` é case-sensitive)."""
    p = str(prefixo or "").strip()
    if not p or not campos:
        return Q(pk__in=[])
    variantes = {p, p.lower(), p.upper()}
    if p[:2].lower() == "gm" and len(p) > 2:
        variantes.add("GM" + p[2:])
        variantes.add("gm" + p[2:])
    esc = re.escape(p)
    q = Q()
    for c in campos:
        q |= Q(**{f"{c}__iregex": rf"^{esc}"})
        for v in variantes:
            q |= Q(**{f"{c}__istartswith": v})
    return q


def q_familia_gm_cadastro(termo: str) -> Q | None:
    """Todas as variantes ``GMXXXX`` / ``GMXXXX-*`` (case-insensitive)."""
    base = gm_base_familia(termo)
    if not base:
        return None
    # base já é GM0024 uppercase
    bl = base.lower()
    esc = re.escape(base)
    return (
        Q(codigo_nfe__iregex=rf"^{esc}(-|$)")
        | Q(codigo_interno__iregex=rf"^{esc}(-|$)")
        | Q(codigo_barras__iregex=rf"^{esc}(-|$)")
        | Q(codigo_nfe__istartswith=base + "-")
        | Q(codigo_nfe__istartswith=bl + "-")
        | Q(codigo_interno__istartswith=base + "-")
        | Q(codigo_interno__istartswith=bl + "-")
        | Q(codigo_nfe__iexact=base)
        | Q(codigo_nfe__iexact=bl)
        | Q(codigo_interno__iexact=base)
        | Q(codigo_interno__iexact=bl)
    )


def parece_codigo_cadastro(termo: str) -> bool:
    t = str(termo or "").strip()
    if not t:
        return False
    lim = _RE_NAO_ALNUM.sub("", t)
    if not lim:
        return False
    if lim.isdigit():
        return len(lim) >= 8
    if re.match(r"^gm", lim, re.I):
        return len(lim) >= 4
    tem_l = bool(re.search(r"[a-zA-Z]", lim))
    tem_n = bool(re.search(r"\d", lim))
    return tem_l and tem_n and len(lim) >= 3 and " " not in t


def variantes_gm_literal(raw: str) -> set[str]:
    n = str(raw or "").strip().lower()
    out: set[str] = set()
    if not n or not n.startswith("gm"):
        return out
    # Etiqueta com hífen (GM0037-1): não emitir «gm00371» solto — colide com index/barras de outro SKU.
    if termo_gm_etiqueta_completa(raw):
        out.add(n)
        if n.upper() != n:
            out.add(n.upper())
        return out
    out.add(n)
    al = somente_alnum(n).lower()
    if len(al) >= 5:
        out.add(al)
    m = re.match(r"^gm(\d{3,})([a-z]?)$", al)
    if m:
        digits, suf = m.group(1), m.group(2) or ""
        if len(digits) >= 4:
            out.add(f"gm{digits[:4]}-{digits[4:]}{suf}")
            if suf:
                out.add(f"gm{digits}{suf}")
            out.add(f"gm{digits}")
    return out


def _norm_cmp(val: Any) -> str:
    return str(val or "").strip().lower()


def _alnum_cmp(val: Any) -> str:
    return somente_alnum(str(val or "")).lower()


def cb_loja_bip_equivalente(termo_digits: str, valor_digits: str) -> bool:
    """Bip EAN válido ↔ cadastro legado 230… (ex. 1471 ↔ 1479)."""
    a = _RE_NAO_ALNUM.sub("", str(termo_digits or ""))
    b = _RE_NAO_ALNUM.sub("", str(valor_digits or ""))
    if not a or not b or a == b:
        return bool(a and a == b)
    if len(a) == 13 and a.startswith("230"):
        if b in variantes_busca_codigo_barras_loja(a):
            return True
    if len(b) == 13 and b.startswith("230"):
        if a in variantes_busca_codigo_barras_loja(b):
            return True
    return False


def termo_bate_valor_codigo(termo: str, val: Any) -> bool:
    if val is None or str(val).strip() == "":
        return False
    t = _norm_cmp(termo)
    tn = _alnum_cmp(termo)
    vn = _norm_cmp(val)
    va = _alnum_cmp(val)
    if not t:
        return False
    if vn == t:
        return True
    if tn and va and tn == va:
        return True
    if tn and va and cb_loja_bip_equivalente(tn, va):
        return True
    if t.isdigit():
        vd = _RE_NAO_ALNUM.sub("", str(val))
        if vd == t:
            return True
        if cb_loja_bip_equivalente(t, vd):
            return True
    if tn and len(tn) >= 5 and va and va == tn:
        return True
    if t.startswith("gm") and len(t) >= 3:
        # Etiqueta completa (GM0037-1): só igualdade — evita GM0037-1 casar GM0037-10 e barras «00371».
        if termo_gm_etiqueta_completa(termo):
            if vn == t or (tn and va == tn):
                return True
            for v in variantes_gm_literal(t):
                if vn == v or va == somente_alnum(v).lower():
                    return True
            return False
        base = gm_base_familia(termo)
        if base and len(somente_alnum(termo)) < 6:
            # gm37 = família GM0037, não o prefixo GM3700 e não barras.
            bl = base.lower()
            if vn == bl or vn.startswith(bl + "-"):
                return True
            if va == bl or va.startswith(bl):
                # va inclui o hífen já removido: gm00371 casa a variante, não barras.
                return va.startswith(bl)
            return False
        if vn.startswith(t):
            return True
        if tn and len(tn) >= 3 and va.startswith(tn):
            return True
        for v in variantes_gm_literal(t):
            if vn == v or va == somente_alnum(v).lower():
                return True
    return False


def termo_bate_codigos_produto(
    termo: str,
    *,
    codigo_interno: str | None = None,
    codigo_nfe: str | None = None,
    codigo_barras: str | None = None,
    extras: tuple[str | None, ...] = (),
) -> bool:
    campos = (codigo_nfe, codigo_barras, codigo_interno, *extras)
    return any(termo_bate_valor_codigo(termo, c) for c in campos if c)


def canonical_overlay_produto_externo_id(pid: str) -> str:
    """Chave estável do overlay = ``Produto.produto_externo_id`` quando existir."""
    from produtos.catalogo_agro import obter_produto_model
    from produtos.produto_id_alias_util import produto_por_id_loja

    s = str(pid or "").strip()[:64]
    if not s:
        return s
    # ID ERP e texto quebrado não podem cair no código interno de outro produto.
    p = produto_por_id_loja(s)
    if p is None:
        p = obter_produto_model(s)
    if p is None:
        return s
    pe = str(p.produto_externo_id or "").strip()[:64]
    if pe:
        return pe
    erp = str(p.erp_produto_id or "").strip()[:64]
    if erp:
        return erp
    return str(p.pk)


def qs_produtos_catalogo_por_ids_externos(qs, pids: list[str]):
    """Resolve IDs do overlay (Mongo/ERP/PK) para linhas ``Produto``."""
    from produtos.models import Produto

    ids: list[str] = []
    seen: set[str] = set()
    pk_cand: list[int] = []
    for raw in pids or []:
        s = str(raw or "").strip()[:64]
        if not s or s in seen:
            continue
        seen.add(s)
        ids.append(s)
        if s.isdigit():
            try:
                pk_cand.append(int(s))
            except ValueError:
                pass
    if not ids:
        return Produto.objects.none()
    q_obj = Q(produto_externo_id__in=ids) | Q(erp_produto_id__in=ids)
    if pk_cand:
        q_obj |= Q(pk__in=pk_cand)
    return qs.filter(q_obj)


def overlay_pids_union_por_tokens_apelido(termo: str, limit: int = 80) -> list[str]:
    """
    União de overlays por token (ex. «oleo 2tempo»): apelido num token + nome no outro.
    O filtro PDV (AND) roda depois em nome + busca_texto.
    """
    from integracoes.texto import normalizar

    termo_txt = str(termo or "").strip()
    partes = tokens_termo_busca_cadastro(termo_txt)
    if len(partes) < 2:
        return []
    lim = max(1, min(int(limit or 80), 200))
    per = max(12, lim // max(1, len(partes)))
    out: list[str] = []
    seen: set[str] = set()
    for pl in partes:
        pn = normalizar(pl)
        if len(pn) < 3 and not pl.isdigit():
            continue
        for pid in overlay_pids_por_palavras_busca(pl, per):
            pid = str(pid or "").strip()
            if not pid or pid in seen:
                continue
            seen.add(pid)
            out.append(pid)
            if len(out) >= lim:
                return out
    return out


_INDICE_TEXTO_OVERLAY: dict[str, Any] = {"chave": None, "linhas": []}


def _indice_texto_overlay() -> list[tuple[str, str, str, str, str]]:
    """(pid, palavras_chave, busca_palavras_agro, descricao, modelo) de todos os overlays.

    Filtrar ``cadastro_extras->>…`` no SQL descompacta o JSON inteiro (com a foto do
    Delivery) a cada citação — a busca de frase longa citava 73 vezes e levava segundos.
    O texto é lido uma vez e fica na memória até um overlay mudar (``atualizado_em``).
    """
    from django.db.models import Count, Max
    from django.db.models.fields.json import KT

    from produtos.medicamento_vet_taxonomia import BUSCA_PALAVRAS_AGRO_CAMPO
    from produtos.models import ProdutoGestaoOverlayAgro

    agg = ProdutoGestaoOverlayAgro.objects.aggregate(n=Count("pk"), m=Max("atualizado_em"), mx=Max("pk"))
    chave = (agg["n"], agg["m"], agg["mx"])
    ind = _INDICE_TEXTO_OVERLAY
    if ind["chave"] == chave:
        return ind["linhas"]
    linhas = [
        (str(pid or "").strip(), pal or "", idx or "", desc or "", mod or "")
        for pid, pal, idx, desc, mod in ProdutoGestaoOverlayAgro.objects.order_by("pk")
        .annotate(
            _pal=KT("cadastro_extras__palavras_chave"),
            _idx=KT(f"cadastro_extras__{BUSCA_PALAVRAS_AGRO_CAMPO}"),
            _mod=KT("cadastro_extras__modelo"),
        )
        .values_list("produto_externo_id", "_pal", "_idx", "descricao", "_mod")
    ]
    ind.update(chave=chave, linhas=linhas)
    return linhas


def _contem_ci(valor: str, lit: str) -> bool:
    return bool(valor) and lit.upper() in valor.upper()


def _rx_like_ci(padrao: str) -> re.Pattern:
    """``ILIKE`` do Postgres (``%`` e ``_`` curingas)."""
    rx = "".join(".*" if ch == "%" else "." if ch == "_" else re.escape(ch) for ch in padrao)
    return re.compile(rx, re.IGNORECASE | re.DOTALL)


def _testes_token(token: str) -> tuple[re.Pattern | None, tuple[str, ...]]:
    """Mesma regra de ``q_campos_texto_token_busca``: iregex sem acento ou literal/sinônimo."""
    token = str(token or "").strip()
    if not token:
        return None, ()
    pat = padrao_iregex_busca_texto_pt(token)
    rx = re.compile(pat, re.IGNORECASE) if pat else None
    return rx, tuple(lit.upper() for lit in literais_icontains_busca_token(token) if lit)


def _casa_testes(campos: tuple[str, ...], campos_up: tuple[str, ...], testes) -> bool:
    rx, lits = testes
    if rx is not None and any(v and rx.search(v) for v in campos):
        return True
    return any(lit in v for lit in lits for v in campos_up)


def overlay_pids_por_palavras_busca(termo: str, limit: int = 80) -> list[str]:
    """Produtos cujo overlay tem apelido em palavras-chave (JSON do overlay + descrição)."""
    from integracoes.texto import normalizar

    termo_txt = str(termo or "").strip()
    if not termo_txt:
        return []
    lim = max(1, min(int(limit or 80), 200))
    linhas = _indice_texto_overlay()

    frase_n = normalizar(termo_txt)[:200]
    compact = re.sub(r"\s+", "", frase_n)
    partes = tokens_termo_busca_cadastro(termo_txt) or [termo_txt]
    fr = termo_txt[:200]
    fr_up, frase_up, compact_up = fr.upper(), frase_n.upper(), compact.upper()
    usa_compact = bool(compact) and compact != frase_n
    testes_partes = [
        [_testes_token(v) for v in (pl, *variantes_token_busca_apelido(pl))] for pl in partes
    ]

    def _casa(pal: str, idx: str, desc: str) -> bool:
        pu, iu, du = pal.upper(), idx.upper(), desc.upper()
        if fr_up in pu or frase_up in pu or frase_up in iu or fr_up in du or frase_up in du:
            return True
        if usa_compact and (compact_up in iu or compact_up in pu):
            return True
        campos, campos_up = (pal, desc, idx), (pu, du, iu)
        return all(any(_casa_testes(campos, campos_up, t) for t in tp) for tp in testes_partes)

    pids = [pid for pid, pal, idx, desc, _m in linhas if pid and _casa(pal, idx, desc)][:lim]
    if pids:
        return pids

    # Segunda chance com ILIKE simples (forma digitada e variantes), como o SQL antigo.
    fn = f"%{frase_n}%"
    pad_frase = [_rx_like_ci(p) for p in (f"%{fr}%", fn, f"%{compact}%" if compact else fn)]
    pad_tok: list[list[re.Pattern]] = []
    for pl in partes:
        vars_tok: list[str] = [f"%{pl[:200]}%"] if pl else []
        for vn in variantes_token_busca_apelido(pl):
            if f"%{vn}%" not in vars_tok[1:]:
                vars_tok.append(f"%{vn}%")
        pad_tok.append([_rx_like_ci(p) for p in vars_tok])

    def _casa_like(pal: str, idx: str, desc: str) -> bool:
        campos = (pal, idx, desc)
        if any(rx.fullmatch(v) for rx in pad_frase for v in campos):
            return True
        return bool(pad_tok) and all(
            any(rx.fullmatch(v) for rx in vars_tok for v in campos) for vars_tok in pad_tok
        )

    return [pid for pid, pal, idx, desc, _m in linhas if pid and _casa_like(pal, idx, desc)][:lim]


def overlay_pids_por_modelo(partes: list[str], limit: int = 80) -> list[str]:
    """Overlays cujo ``cadastro_extras.modelo`` contém todas as partes (sem caixa)."""
    partes = [str(p)[:120] for p in partes if str(p or "")]
    if not partes:
        return []
    lim = max(1, int(limit or 80))
    return [
        pid for pid, _p, _i, _d, mod in _indice_texto_overlay()
        if pid and all(_contem_ci(mod, p) for p in partes)
    ][:lim]


def tokens_termo_busca_cadastro(termo: str) -> list[str]:
    """Tokens do termo para AND no cadastro (inclui dígito solto, ex. «2 tempo»)."""
    out: list[str] = []
    for p in (termo or "").split():
        p = p.strip()
        if not p:
            continue
        if len(p) >= 2 or p.isdigit():
            out.append(p)
    return out


def q_nome_tokens_cadastro(termo: str) -> Q | None:
    """Busca textual leve (nome/marca por token) — evita OR em 8 colunas."""
    parts = tokens_termo_busca_cadastro(termo)
    if not parts:
        return None
    q_obj = Q()
    for pl in parts:
        q_pl = q_campos_texto_token_busca("nome", "marca", "modelo", token=pl)
        m_kg = re.match(r"^(\d+)\s*kg$", pl, re.I)
        if m_kg:
            n = m_kg.group(1)
            q_pl |= Q(nome__icontains=f"{n} kg") | Q(nome__icontains=f"{n}kg")
        q_obj &= q_pl
    return q_obj


def q_codigo_exato_cadastro(termo: str) -> Q | None:
    """Match indexável (barras, GM, ids) — sem varrer o catálogo inteiro."""
    termo = (termo or "").strip()
    if not termo:
        return None
    q_obj: Q | None = None
    digits = digitos_somente_barras_cadastro(termo)

    def _or(q_new: Q) -> None:
        nonlocal q_obj
        q_obj = q_new if q_obj is None else (q_obj | q_new)

    if termo_gm_etiqueta_completa(termo):
        t_lo = termo.strip().lower()
        t_up = termo.strip().upper()
        _or(Q(codigo_interno__iexact=t_lo) | Q(codigo_nfe__iexact=t_lo))
        if t_up != t_lo:
            _or(Q(codigo_interno__iexact=t_up) | Q(codigo_nfe__iexact=t_up))
        return q_obj
    if digits:
        _or(Q(codigo_barras=digits) | Q(codigo_barras__iexact=termo.strip()))
        if len(digits) == 13 and digits.startswith("230"):
            for alt in variantes_busca_codigo_barras_loja(digits):
                if alt != digits:
                    _or(Q(codigo_barras=alt) | Q(codigo_barras__iexact=alt))
        _or(Q(codigo_interno__iexact=digits) | Q(codigo_nfe__iexact=digits))
    for v in variantes_gm_literal(termo):
        _or(Q(codigo_interno__iexact=v) | Q(codigo_nfe__iexact=v))
    if termo_eh_codigo_gm(termo):
        if not termo_gm_etiqueta_completa(termo):
            esc = termo.strip()
            _or(q_prefixo_codigo_ci("codigo_interno", "codigo_nfe", prefixo=esc))
            fam = q_familia_gm_cadastro(termo)
            if fam is not None:
                _or(fam)
            al_gm = somente_alnum(termo).lower()
            if al_gm.startswith("gm") and len(al_gm) >= 5:
                _or(Q(codigo_nfe__icontains=al_gm) | Q(codigo_interno__icontains=al_gm))
    tl = somente_alnum(termo).lower()
    if tl and len(tl) >= 3:
        _or(Q(produto_externo_id__iexact=termo) | Q(erp_produto_id__iexact=termo))
    return q_obj


def q_icontains_cadastro(termo: str) -> Q:
    termo = (termo or "").strip()
    digits = digitos_somente_barras_cadastro(termo) or ""
    partes = tokens_termo_busca_cadastro(termo) or ([termo] if termo else [])
    q_obj = Q()
    if partes:
        for pl in partes:
            q_obj &= q_campos_texto_token_busca(
                "nome",
                "marca",
                "modelo",
                "categoria",
                token=pl,
            )
    q_obj |= (
        Q(codigo_interno__icontains=termo)
        | Q(codigo_nfe__icontains=termo)
        | Q(codigo_barras__icontains=termo)
        | Q(produto_externo_id__icontains=termo)
        | Q(erp_produto_id__icontains=termo)
    )
    for v in variantes_gm_literal(termo):
        q_obj |= Q(codigo_interno__iexact=v) | Q(codigo_nfe__iexact=v)
    if digits and len(digits) >= 4 and not termo_eh_codigo_gm(termo):
        q_obj |= Q(codigo_barras__icontains=digits) | Q(codigo_interno__icontains=digits)
        if digits.isdigit():
            q_obj |= Q(codigo_barras=digits) | Q(codigo_barras__iexact=digits)
    return q_obj


def _json_contains_suportado() -> bool:
    """``JSONField __contains`` (lista/string) — Postgres; SQLite local não."""
    try:
        from django.db import connection

        return connection.vendor == "postgresql"
    except Exception:
        return False


def q_overlay_json_barras_opcionais(digits: str) -> Q | None:
    """JSONField do overlay: lista **e** string, nas duas chaves (opcional + alias).

    No SQLite (PC local) não usa ``__contains`` — senão a busca inteira 500
    (*contains lookup is not supported*). Opcional cai no fallback ``has_key`` abaixo.
    """
    d = str(digits or "").strip()
    if not d.isdigit() or len(d) < 8:
        return None
    if not _json_contains_suportado():
        # Texto no JSON ainda ajuda a achar; fallback has_key cobre lista.
        return Q(cadastro_extras__icontains=d)
    q = Q()
    for k in CAD_EXTRAS_CB_OPCIONAIS_KEYS:
        q |= Q(**{f"cadastro_extras__{k}__contains": [d]})
        q |= Q(**{f"cadastro_extras__{k}__contains": d})
    q |= Q(cadastro_extras__icontains=d)
    return q


_INDICE_COD_FORN: dict[str, Any] = {"chave": None, "por_codigo": {}}


def _indice_codigo_fornecedor() -> dict[str, list[str]]:
    """Código do fornecedor → IDs. A consulta no JSON abria a foto de todos os produtos.

    Lê só as duas chaves, uma vez, e guarda até um overlay mudar (``atualizado_em``).
    """
    from django.db.models import Count, Max
    from django.db.models.fields.json import KT

    from produtos.models import ProdutoGestaoOverlayAgro
    from produtos.mongo_index_codigos import (
        _c_prods_nf_de_cadastro_extras,
        codigos_fornecedor_manual_de_cadastro_extras,
    )

    agg = ProdutoGestaoOverlayAgro.objects.aggregate(n=Count("pk"), m=Max("atualizado_em"), mx=Max("pk"))
    chave = (agg["n"], agg["m"], agg["mx"])
    ind = _INDICE_COD_FORN
    if ind["chave"] == chave and isinstance(ind["por_codigo"], dict):
        return ind["por_codigo"]
    por: dict[str, list[str]] = {}
    rows = (
        ProdutoGestaoOverlayAgro.objects.order_by("pk")
        .annotate(
            _forn=KT("cadastro_extras__codigo_fornecedor_manual"),
            _nfe=KT("cadastro_extras__entrada_nfe_c_prods"),
        )
        .values_list("produto_externo_id", "_forn", "_nfe")
    )
    for pid, forn, nfe in rows:
        s = str(pid or "").strip()
        if not s:
            continue
        extras = {"codigo_fornecedor_manual": forn, "entrada_nfe_c_prods": nfe}
        vistos: set[str] = set()
        for cod in (
            *codigos_fornecedor_manual_de_cadastro_extras(extras),
            *_c_prods_nf_de_cadastro_extras(extras),
        ):
            if not cod or cod in vistos:
                continue
            vistos.add(cod)
            por.setdefault(cod, []).append(s)
    ind.update(chave=chave, por_codigo=por)
    return por


def overlay_pids_por_codigo_fornecedor(termo: str, *, limit: int = 80) -> list[str]:
    """Acha o produto pelo código do fornecedor (digitado ou o que a nota gravou)."""
    from produtos.mongo_index_codigos import normalizar_c_prod_nf_entrada

    termo = (termo or "").strip()
    if not termo or " " in termo:
        return []
    al = normalizar_c_prod_nf_entrada(termo)
    if not al:
        return []
    lim = max(1, min(int(limit or 80), 160))
    try:
        return list(_indice_codigo_fornecedor().get(al, [])[:lim])
    except Exception:
        return []


def overlay_pids_por_codigo(termo: str, *, limit: int = 80) -> list[str]:
    from produtos.models import ProdutoGestaoOverlayAgro
    from produtos.mongo_index_codigos import (
        _eans_embalagem_nf_de_cadastro_extras,
        codigos_barras_opcionais_de_cadastro_extras,
    )

    termo = (termo or "").strip()
    if not termo:
        return []
    al = somente_alnum(termo).lower()
    if termo_eh_codigo_gm(termo) and len(al) < 4:
        return []
    digits = digitos_somente_barras_cadastro(termo) or ""
    # PLU balança (4 dígitos, ex. 0010) e códigos curtos: match EXATO no overlay.
    # Antes retornava [] para <8 dígitos → bip de etiqueta nunca achava «Salvar no Agro».
    if digits.isdigit() and len(digits) < 4:
        return []

    q_obj: Q | None = None

    def _or(q_new: Q) -> None:
        nonlocal q_obj
        q_obj = q_new if q_obj is None else (q_obj | q_new)

    if termo_eh_codigo_gm(termo):
        for v in variantes_gm_literal(termo):
            _or(Q(codigo_nfe__iexact=v) | Q(codigo_barras__iexact=v))
        if not termo_gm_etiqueta_completa(termo):
            esc = termo.strip()
            _or(q_prefixo_codigo_ci("codigo_nfe", "codigo_barras", prefixo=esc))
        base = gm_base_familia(termo)
        if base:
            esc_b = re.escape(base)
            _or(Q(codigo_nfe__iregex=rf"^{esc_b}(-|$)") | Q(codigo_barras__iregex=rf"^{esc_b}(-|$)"))
    elif digits.isdigit() and 4 <= len(digits) <= 7:
        # PLU zero-padded (0010): NÃO incluir short «10» — evita produto errado.
        plu = digits.zfill(4) if len(digits) <= 4 else digits
        cands = {digits, plu}
        short = digits.lstrip("0") or "0"
        if short == digits:
            cands.add(short)
        for cand in cands:
            _or(
                Q(codigo_barras=cand)
                | Q(codigo_barras__iexact=cand)
                | Q(codigo_nfe__iexact=cand)
            )
    elif digits.isdigit() and len(digits) >= 8:
        _or(Q(codigo_barras=digits) | Q(codigo_barras__iexact=digits) | Q(codigo_nfe__iexact=digits))
        if len(digits) == 13 and digits.startswith("230"):
            for alt in variantes_busca_codigo_barras_loja(digits):
                if alt != digits:
                    _or(Q(codigo_barras=alt) | Q(codigo_barras__iexact=alt))
        q_json = q_overlay_json_barras_opcionais(digits)
        if q_json is not None:
            _or(q_json)
        _or(Q(cadastro_extras__entrada_nfe_ean_embalagem=digits))
        _or(Q(cadastro_extras__ean_embalagem_nf=digits))
    else:
        _or(Q(codigo_nfe__icontains=termo) | Q(codigo_barras__icontains=termo))
        if digits and len(digits) >= 4:
            _or(Q(codigo_barras=digits) | Q(codigo_barras__iexact=digits))
            if digits.isdigit() and len(digits) >= 8:
                q_json = q_overlay_json_barras_opcionais(digits)
                if q_json is not None:
                    _or(q_json)

    if q_obj is None:
        return []
    out: list[str] = []
    seen: set[str] = set()

    def _considerar(ov) -> bool:
        pid = str(ov.produto_externo_id or "").strip()
        if not pid or pid in seen:
            return False
        ce = getattr(ov, "cadastro_extras", None)
        extras = tuple(
            list(codigos_barras_opcionais_de_cadastro_extras(ce))
            + list(_eans_embalagem_nf_de_cadastro_extras(ce))
        )
        base = gm_base_familia(termo)
        if base:
            cn = str(ov.codigo_nfe or "").strip().upper()
            cb = str(ov.codigo_barras or "").strip().upper()
            ok_fam = cn == base or cn.startswith(base + "-") or cb == base or cb.startswith(base + "-") or termo_bate_codigos_produto(
                termo, codigo_nfe=ov.codigo_nfe, codigo_barras=ov.codigo_barras, extras=extras
            )
            if not ok_fam:
                return False
        elif not termo_bate_codigos_produto(
            termo, codigo_nfe=ov.codigo_nfe, codigo_barras=ov.codigo_barras, extras=extras
        ):
            return False
        seen.add(pid)
        out.append(pid)
        return True

    try:
        qs_main = ProdutoGestaoOverlayAgro.objects.filter(q_obj).only(
            "produto_externo_id", "codigo_nfe", "codigo_barras", "cadastro_extras"
        )[: max(limit * 3, 120)]
        for ov in qs_main:
            _considerar(ov)
            if len(out) >= limit:
                break
    except Exception:
        # SQLite / backend sem JSON contains: segue só pelo fallback abaixo.
        out.clear()
        seen.clear()

    # Fallback: JSON contains pode falhar no SQLite — varre quem tem a chave (ou o alias).
    if digits.isdigit() and len(digits) >= 8 and len(out) < limit:
        q_keys = Q()
        for k in CAD_EXTRAS_CB_OPCIONAIS_KEYS:
            q_keys |= Q(**{"cadastro_extras__has_key": k})
        for ov in (
            ProdutoGestaoOverlayAgro.objects.filter(q_keys)
            .only("produto_externo_id", "codigo_nfe", "codigo_barras", "cadastro_extras")[:800]
        ):
            if digits not in codigos_barras_opcionais_de_cadastro_extras(getattr(ov, "cadastro_extras", None)):
                continue
            _considerar(ov)
            if len(out) >= limit:
                break

    from produtos.cadastro_codigos_unicos_util import remapear_pids_overlay_orfao_se_existe_cadastro_real

    return remapear_pids_overlay_orfao_se_existe_cadastro_real(out, termo)


def index_codigos_de_campos(
    *,
    codigo: str | None = None,
    codigo_nfe: str | None = None,
    codigo_barras: str | None = None,
    cadastro_extras: dict | None = None,
    extras: list[str] | tuple[str, ...] | None = None,
) -> list[str]:
    """
    Códigos para busca (PDV / Entrada NF).
    Inclui EAN da embalagem NF + cProd do fornecedor + barras opcionais do overlay.
    """
    from produtos.mongo_index_codigos import (
        _c_prods_nf_de_cadastro_extras,
        _eans_embalagem_nf_de_cadastro_extras,
        codigos_barras_opcionais_de_cadastro_extras,
        codigos_fornecedor_manual_de_cadastro_extras,
        extrair_index_codigos_de_documento_mongo,
        somente_alnum,
    )

    doc = {
        "Codigo": codigo or "",
        "CodigoNFe": codigo_nfe or codigo or "",
        "CodigoBarras": codigo_barras or "",
    }
    out = list(extrair_index_codigos_de_documento_mongo(doc) or [])
    seen = {somente_alnum(str(x)).lower() for x in out if x}
    extras_list: list[str] = []
    if isinstance(extras, (list, tuple)):
        extras_list.extend(str(x) for x in extras if x is not None and str(x).strip())
    if isinstance(cadastro_extras, dict):
        extras_list.extend(_eans_embalagem_nf_de_cadastro_extras(cadastro_extras))
        extras_list.extend(_c_prods_nf_de_cadastro_extras(cadastro_extras))
        extras_list.extend(codigos_fornecedor_manual_de_cadastro_extras(cadastro_extras))
        extras_list.extend(codigos_barras_opcionais_de_cadastro_extras(cadastro_extras))
    for raw in extras_list:
        s = str(raw or "").strip()
        if not s:
            continue
        key = somente_alnum(s).lower()
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(s)
    for raw in list(out):
        dig = somente_alnum(str(raw))
        if len(dig) == 13 and dig.startswith("230"):
            for v in variantes_busca_codigo_barras_loja(dig):
                key = somente_alnum(v).lower()
                if key and key not in seen:
                    seen.add(key)
                    out.append(v)
    return out


def cadastro_mongo_busca_por_codigo(
    db,
    client_m,
    termo: str,
    *,
    limit: int = 80,
    include_inactive: bool = False,
    projection: dict | None = None,
) -> list[dict]:
    """Fallback quando o motor de busca não acha GM/barras (ex.: ``index_codigos`` desatualizado)."""
    termo = str(termo or "").strip()
    if not termo or db is None or client_m is None:
        return []
    base: dict[str, Any] = {} if include_inactive else {"CadastroInativo": {"$ne": True}}
    col = db[client_m.col_p]
    lim = max(1, min(int(limit or 80), 160))
    proj = projection or {"Id": 1, "_id": 1, "Nome": 1}

    out: list[dict] = []
    seen: set[str] = set()

    def _push(doc: dict | None) -> None:
        if not doc:
            return
        pid = str(doc.get("Id") or doc.get("_id") or "").strip()
        if not pid or pid in seen:
            return
        seen.add(pid)
        out.append(doc)

    try:
        q_ix = mongo_query_so_index_codigo(termo)
        for doc in col.find({**base, **q_ix}, proj).limit(lim):
            _push(doc)
    except Exception:
        pass

    if len(out) < lim and parece_codigo_cadastro(termo):
        tl = somente_alnum(termo).lower()
        ors: list[dict] = []
        if tl.startswith("gm") and len(tl) >= 3:
            esc = re.escape(termo.strip())
            ors.append({"CodigoNFe": {"$regex": f"^{esc}", "$options": "i"}})
            ors.append({"Codigo": {"$regex": f"^{esc}", "$options": "i"}})
        digits = digitos_somente_barras_cadastro(termo)
        if digits:
            for fld in ("CodigoBarras", "EAN_NFe", "EAN", "CodigoDeBarras", "GTIN"):
                ors.append({fld: digits})
                ors.append({fld: termo.strip()})
        if ors:
            try:
                for doc in col.find({**base, "$or": ors}, proj).limit(lim):
                    _push(doc)
                    if len(out) >= lim:
                        break
            except Exception:
                pass

    if len(out) < lim:
        try:
            scan_cap = min(4000, max(lim * 40, 800))
            for doc in col.find(base, proj).limit(scan_cap):
                if produto_termo_bate_campos_principais(doc, termo):
                    _push(doc)
                    if len(out) >= lim:
                        break
        except Exception:
            pass

    return out[:lim]
