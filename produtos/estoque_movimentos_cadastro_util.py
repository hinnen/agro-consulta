"""Kardex / histórico de movimentação por produto (cadastro ERP modal)."""
from __future__ import annotations

import re
from datetime import timedelta
from decimal import Decimal
from typing import Any

from django.utils import timezone

from estoque.models import AjusteRapidoEstoque, OrigemAjusteEstoque

_ORIGEM_LABEL = {
    OrigemAjusteEstoque.BAIXA_VENDA_PDV: "Venda",
    OrigemAjusteEstoque.DEVOLUCAO_VENDA_PDV: "Devolução",
    OrigemAjusteEstoque.ENTRADA_NF_AGRO: "Entrada NF",
    OrigemAjusteEstoque.ESTORNO_ENTRADA_NF_AGRO: "Estorno NF (reabrir)",
    OrigemAjusteEstoque.TRANSFERENCIA_UI: "Transferência",
    OrigemAjusteEstoque.AJUSTE_PIN: "Ajuste PIN",
    OrigemAjusteEstoque.OUTRO: "Ajuste gestão",
    OrigemAjusteEstoque.VENCIMENTO_EM_LOJA: "Vencimento",
    OrigemAjusteEstoque.USO_LOJA: "Uso loja",
    OrigemAjusteEstoque.ESTORNO_USO_LOJA: "Estorno uso loja",
    OrigemAjusteEstoque.PLANILHA: "Planilha",
}

_RE_VENDA = re.compile(r"venda\s*#\s*(\d+)", re.I)
_RE_OPERADOR_PAREN = re.compile(r"\(([^)]{2,80})\)\s*$")
_RE_PIN_SOLO = re.compile(r"^\d{3,6}$")
_RE_NF_REF = re.compile(r"Entrada NF-e Agro\s*\(([^)]*)\)", re.I)
_RE_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", re.I)
_RE_OBS_NF_FORN = re.compile(r"nf_forn=([^|]+)", re.I)
_RE_OBS_NF_CUSTO = re.compile(r"nf_custo=([0-9]+(?:[.,][0-9]+)?)", re.I)


def _dec(v) -> Decimal:
    try:
        return Decimal(str(v or 0)).quantize(Decimal("0.001"))
    except Exception:
        return Decimal("0.000")


def _eh_email(s: str) -> bool:
    return bool(_RE_EMAIL.match((s or "").strip()))


def _nome_amigavel_de_email(email: str) -> str:
    """Tenta nome do User Django; senão parte antes do @ capitalizada."""
    em = (email or "").strip()
    if not em:
        return ""
    try:
        from django.contrib.auth import get_user_model

        User = get_user_model()
        u = (
            User.objects.filter(email__iexact=em)
            .only("first_name", "last_name", "username", "email")
            .first()
        )
        if u is None:
            u = (
                User.objects.filter(username__iexact=em)
                .only("first_name", "last_name", "username", "email")
                .first()
            )
        if u is not None:
            nome = (u.get_full_name() or "").strip()
            if nome and not _eh_email(nome):
                return nome[:120]
            un = (getattr(u, "username", None) or "").strip()
            if un and not _eh_email(un):
                return un[:120]
    except Exception:
        pass
    local = em.split("@", 1)[0].strip()
    if not local:
        return ""
    # agromaisgm → Agromaisgm (melhor que e-mail cru)
    return local.replace(".", " ").replace("_", " ").strip().title()[:120]


def _nome_usuario(user) -> str:
    if user is None:
        return ""
    try:
        nome = (user.get_full_name() or "").strip()
        if nome and not _eh_email(nome):
            return nome[:120]
        un = (getattr(user, "username", None) or "").strip()
        if un and not _eh_email(un):
            return un[:120]
        em = (getattr(user, "email", None) or "").strip()
        if em:
            amig = _nome_amigavel_de_email(em)
            if amig:
                return amig
        if nome:
            return _nome_amigavel_de_email(nome) or nome[:120]
        if un:
            return _nome_amigavel_de_email(un) or un[:120]
    except Exception:
        return ""
    return ""


def _candidato_operador_ok(cand: str) -> bool:
    c = (cand or "").strip()
    if not c or len(c) > 80:
        return False
    if _RE_PIN_SOLO.match(c):
        return False
    if "PIN" in c.upper():
        return False
    if _eh_email(c):
        return False
    return True


def _normalizar_operador_label(cand: str) -> str:
    """Aceita nome; se for e-mail, resolve para nome amigável."""
    c = (cand or "").strip()
    if not c:
        return ""
    if _eh_email(c):
        return _nome_amigavel_de_email(c)
    if _candidato_operador_ok(c):
        return c[:120]
    return ""


def _operador_sem_pin(row: AjusteRapidoEstoque) -> str:
    """
    Nome do operador da operação — nunca o PIN nem e-mail cru.
    Prefere o rótulo gravado na hora (PIN do PDV / label da NF) ao usuário
    Django da sessão Chrome (que costuma ficar «preso» num login).
    """
    texto = str(row.nome_produto or "")
    origem = str(row.origem or "")

    if origem in (
        OrigemAjusteEstoque.BAIXA_VENDA_PDV,
        OrigemAjusteEstoque.DEVOLUCAO_VENDA_PDV,
    ):
        m = _RE_OPERADOR_PAREN.search(texto)
        if m:
            op = _normalizar_operador_label(m.group(1) or "")
            if op:
                return op

    if origem in (
        OrigemAjusteEstoque.ENTRADA_NF_AGRO,
        OrigemAjusteEstoque.ESTORNO_ENTRADA_NF_AGRO,
    ):
        # "nome · Entrada NF-e Agro (NF 123) · Operador" / Estorno reabrir NF
        parts = [p.strip() for p in texto.split("·") if p.strip()]
        if parts:
            cand = parts[-1]
            if not cand.upper().startswith("ENTRADA") and not cand.upper().startswith("ESTORNO") and not re.match(r"^NF\b", cand, re.I):
                op = _normalizar_operador_label(cand)
                if op:
                    return op

    nome = _nome_usuario(getattr(row, "usuario", None))
    if nome:
        return nome

    m = _RE_OPERADOR_PAREN.search(texto)
    if m:
        op = _normalizar_operador_label(m.group(1) or "")
        if op:
            return op

    obs = str(row.observacao or "").strip()
    if obs and "pin" not in obs.lower() and len(obs) <= 80:
        op = _normalizar_operador_label(obs)
        if op:
            return op
    return "—"


def _forn_preco_da_observacao(obs: str) -> tuple[str, float | None]:
    """Lê ``nf_forn=… | nf_custo=…`` gravado no ajuste da Entrada NF Agro."""
    texto = str(obs or "").strip()
    if not texto:
        return "", None
    forn = ""
    m = _RE_OBS_NF_FORN.search(texto)
    if m:
        forn = (m.group(1) or "").strip()[:200]
    preco = None
    m2 = _RE_OBS_NF_CUSTO.search(texto)
    if m2:
        try:
            preco = float((m2.group(1) or "").replace(",", ".").strip() or "0")
        except (TypeError, ValueError):
            preco = None
        if preco is not None and preco <= 0:
            preco = None
    return forn, preco


def _numero_nf_digits(raw: str) -> str:
    return re.sub(r"\D+", "", str(raw or ""))


def _documento_e_venda(row: AjusteRapidoEstoque) -> tuple[str, int | None, str]:
    """Retorna (rótulo documento, venda_id, numero_nf_digits)."""
    texto = f"{row.nome_produto or ''} {row.observacao or ''}"
    m = _RE_VENDA.search(texto)
    venda_id = int(m.group(1)) if m else None
    origem = str(row.origem or "")
    if venda_id:
        if origem == OrigemAjusteEstoque.DEVOLUCAO_VENDA_PDV:
            return f"Devolução venda #{venda_id}", venda_id, ""
        return f"Venda #{venda_id}", venda_id, ""
    if origem == OrigemAjusteEstoque.ENTRADA_NF_AGRO:
        ref = ""
        mref = _RE_NF_REF.search(texto)
        if mref:
            ref = (mref.group(1) or "").strip()
        # Evita «NF NF 398454» quando a ref já vem com prefixo NF
        ref_clean = re.sub(r"^NF\s*", "", ref, flags=re.I).strip()
        digits = _numero_nf_digits(ref_clean)
        return (f"NF {ref_clean}" if ref_clean else "Entrada NF"), None, digits
    if origem == OrigemAjusteEstoque.ESTORNO_ENTRADA_NF_AGRO:
        ref = ""
        mref = re.search(r"Estorno reabrir NF\s*\(([^)]*)\)", texto, re.I)
        if mref:
            ref = (mref.group(1) or "").strip()
        ref_clean = re.sub(r"^NF\s*", "", ref, flags=re.I).strip()
        digits = _numero_nf_digits(ref_clean)
        return (
            (f"Estorno NF {ref_clean}" if ref_clean else "Estorno entrada NF"),
            None,
            digits,
        )
    if origem == OrigemAjusteEstoque.TRANSFERENCIA_UI:
        return "Transferência", None, ""
    if origem == OrigemAjusteEstoque.AJUSTE_PIN:
        return "Ajuste (PIN)", None, ""
    if origem == OrigemAjusteEstoque.OUTRO:
        obs = str(row.observacao or "").strip()
        return (obs[:80] if obs else "Ajuste gestão"), None, ""
    if origem == OrigemAjusteEstoque.VENCIMENTO_EM_LOJA:
        return "Vencimento em loja", None, ""
    if origem == OrigemAjusteEstoque.USO_LOJA:
        return "Uso loja", None, ""
    if origem == OrigemAjusteEstoque.ESTORNO_USO_LOJA:
        return "Estorno uso loja", None, ""
    return (str(row.observacao or "").strip()[:80] or "—"), None, ""


def _match_compra(
    quando,
    compras: list[dict],
    *,
    numero_nf_digits: str = "",
) -> tuple[str, float | None]:
    """Casa entrada NF com compra: prioridade número da NF; senão data do dia (sem fallback cego)."""
    if not compras:
        return "", None

    num = _numero_nf_digits(numero_nf_digits)
    if num:
        for c in compras:
            cnum = _numero_nf_digits(
                str(c.get("numero_doc") or c.get("numero") or c.get("numero_nf") or "")
            )
            if not cnum:
                continue
            if num == cnum or num in cnum or cnum in num:
                forn = str(c.get("fornecedor") or "").strip()
                try:
                    preco = float(c.get("preco_pago") or 0)
                except (TypeError, ValueError):
                    preco = None
                return forn[:200], preco

    if quando is None:
        return "", None
    try:
        dia = quando.date() if hasattr(quando, "date") else None
    except Exception:
        dia = None
    if dia is None:
        return "", None

    matches: list[dict] = []
    for c in compras:
        raw = str(c.get("data") or "")[:10]
        if not raw:
            continue
        try:
            y, m, d = [int(x) for x in raw.replace("/", "-").split("-")[:3]]
            from datetime import date

            if date(y, m, d) == dia:
                matches.append(c)
        except Exception:
            continue
    # Só usa data se houver exatamente 1 compra naquele dia (evita «RBS» errado)
    if len(matches) == 1:
        c = matches[0]
        forn = str(c.get("fornecedor") or "").strip()
        try:
            preco = float(c.get("preco_pago") or 0)
        except (TypeError, ValueError):
            preco = None
        return forn[:200], preco
    return "", None


def _camada_agro(row: AjusteRapidoEstoque) -> Decimal:
    """
    Camada Agro no momento do ajuste: saldo_informado − saldo_erp_referencia.
    Modo clássico (sem ledger): a movimentação entre dois ajustes = Δ desta camada
    (ignora salto do Mongo ERP entre uma operação e outra).
    """
    try:
        return _dec(row.diferenca_saldo)
    except Exception:
        return _dec(row.saldo_informado) - _dec(row.saldo_erp_referencia)


def _pids_sao_item_composicao(pids: list[str]) -> bool:
    """True se algum id aberto é filho de família ou tem composição com baixa nos componentes."""
    from produtos.composicao_kit_util import extrair_composicao_overlay
    from produtos.custo_familia_util import extrair_custo_familia
    from produtos.models import ProdutoGestaoOverlayAgro

    ids = [str(x).strip()[:64] for x in (pids or []) if str(x).strip()]
    if not ids:
        return False
    qs = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=ids).only(
        "produto_externo_id", "cadastro_extras"
    )
    for ov in qs:
        extras = ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else {}
        cf = extrair_custo_familia(extras)
        if cf and str(cf.get("pai_produto_id") or "").strip():
            return True
        kit = extras.get("kit") if isinstance(extras.get("kit"), dict) else {}
        if kit.get("baixa_componentes") and extrair_composicao_overlay(extras):
            return True
    return False


def _incluir_vendas_do_pacote(
    enriched: list[dict],
    venda_ids: list[int],
    *,
    pids: list[str],
    dias_n: int,
    dep_filtro: str,
) -> None:
    """Mostra a venda do item de composição quando a baixa foi gravada no saco.

    Vale para qualquer item com vínculo atual de composição ou família,
    inclusive vínculo cadastrado depois. Não usa lista fixa de código.
    """
    from produtos.models import ItemVendaAgro

    if not _pids_sao_item_composicao(pids):
        return

    ja = {
        int(e["venda_id"])
        for e in enriched
        if e.get("venda_id") and str(e.get("origem") or "") == OrigemAjusteEstoque.BAIXA_VENDA_PDV
    }
    qs = ItemVendaAgro.objects.filter(produto_id_externo__in=pids).select_related("venda")
    if dias_n > 0:
        qs = qs.filter(venda__criado_em__gte=timezone.now() - timedelta(days=dias_n))
    ultimo_saldo: dict[str, dict] = {}
    for e in enriched:
        dep = str(e.get("deposito") or "centro")
        ultimo_saldo[dep] = e

    for item in qs.order_by("venda__criado_em", "id")[:2500]:
        venda = item.venda
        if venda is None:
            continue
        vid = int(venda.pk)
        if vid in ja:
            continue
        dep = str(getattr(venda, "deposito", None) or "centro").strip().lower()
        if dep not in ("centro", "vila"):
            dep = "centro"
        if dep_filtro in ("centro", "vila") and dep != dep_filtro:
            continue
        try:
            qtd = float(item.quantidade or 0)
        except (TypeError, ValueError):
            qtd = 0.0
        if qtd <= 0:
            continue
        quando = venda.criado_em
        if quando is not None and timezone.is_aware(quando):
            quando_local = timezone.localtime(quando)
        else:
            quando_local = quando
        ref = ultimo_saldo.get(dep) or {}
        enriched.append(
            {
                "id": f"venda-{item.pk}",
                "quando": quando_local.strftime("%d/%m/%Y %H:%M") if quando_local else "",
                "quando_iso": quando.isoformat() if quando else "",
                "tipo_label": "Venda",
                "origem": OrigemAjusteEstoque.BAIXA_VENDA_PDV,
                "documento": f"Venda #{vid}",
                "venda_id": vid,
                "fornecedor": "",
                "preco_pago": None,
                "deposito": dep,
                "qtd_entrada": 0.0,
                "qtd_saida": qtd,
                "saldo_depois": ref.get("saldo_depois"),
                "saldo_centro": ref.get("saldo_centro"),
                "saldo_vila": ref.get("saldo_vila"),
                "saldo_total": ref.get("saldo_total"),
                "operador": str(getattr(venda, "usuario_registro", "") or "").strip() or "—",
            }
        )
        ja.add(vid)
        venda_ids.append(vid)


def montar_movimentos_produto(
    *,
    produto_ids: list[str],
    deposito: str = "",
    origem: str = "",
    dias: int = 90,
    limit: int = 50,
    offset: int = 0,
    compras_linhas: list[dict] | None = None,
) -> dict[str, Any]:
    """
    Lista kardex do produto a partir de ``AjusteRapidoEstoque``.

    ``dias``: 0 = sem corte de data (ainda limitado ao teto interno).
    ``limit``: máx 50 por página; ``offset`` para carregar mais (teto 200).
    """
    pids = [str(x).strip()[:100] for x in (produto_ids or []) if str(x).strip()]
    pids = list(dict.fromkeys(pids))[:120]
    if not pids:
        return {"ok": True, "linhas": [], "tem_mais": False, "total_estimado": 0}

    limit = max(1, min(int(limit or 50), 50))
    offset = max(0, min(int(offset or 0), 150))
    teto = 200
    if offset + limit > teto:
        limit = max(0, teto - offset)
    if limit <= 0:
        return {"ok": True, "linhas": [], "tem_mais": False, "total_estimado": teto}

    from produtos.estoque_saldo_agro_util import saldos_em_duas_chaves
    from produtos.produto_id_alias_util import aliases_do_produto

    extra_ids: set[str] = set()
    for pid in list(pids):
        extra_ids.update(aliases_do_produto(pid))
    pids = list({*pids, *extra_ids})
    donos, _, saldo_certo = saldos_em_duas_chaves(pids)
    pids = list({*pids, *donos, *donos.values()})
    qs = AjusteRapidoEstoque.objects.filter(produto_externo_id__in=pids).select_related(
        "usuario"
    )
    dep_filtro = (deposito or "").strip().lower()
    # Não filtra depósito no QS: precisa das duas lojas p/ colunas Centro|Vila|Total.
    # Filtro de depósito aplica-se só nas linhas exibidas, depois do cálculo.
    origem_f = (origem or "").strip()
    if origem_f:
        qs = qs.filter(origem=origem_f)
    dias_n = int(dias if dias is not None else 90)
    if dias_n > 0:
        qs = qs.filter(criado_em__gte=timezone.now() - timedelta(days=dias_n))

    # Janela cronológica (ASC) para calcular deltas; teto de leitura.
    crono = list(qs.order_by("criado_em", "id")[:2500])
    # Chave por produto+depósito.
    # Ledger (loja): saldo = snapshot ``saldo_informado`` → movimento = Δ informado.
    #   Usar Δ(camada) aqui inventava saída enorme (ex. venda 1 un. → «39,463»).
    # Clássico: movimento = Δ(camada Agro) — Δ informado misturava salto do ERP
    #   e gerava «Entrada NF» como saída (~170).
    try:
        from produtos.estoque_agro_util import agro_estoque_ledger_ativo

        ledger = bool(agro_estoque_ledger_ativo())
    except Exception:
        ledger = False

    prev_marcador: dict[tuple[str, str], Decimal] = {}
    running_saldo: dict[tuple[str, str], Decimal] = {}
    # Último saldo conhecido por depósito (para colunas Centro/Vila/Total na mesma linha).
    last_saldo_dep: dict[tuple[str, str], Decimal] = {}
    enriched: list[dict] = []
    compras = list(compras_linhas or [])
    venda_ids: list[int] = []

    for row in crono:
        dep_k = str(row.deposito or "centro").lower()
        if dep_k not in ("centro", "vila"):
            dep_k = "centro"
        pid_k = str(row.produto_externo_id or "").strip()
        pid_k = donos.get(pid_k, pid_k)
        chave = (pid_k, dep_k)
        informado = _dec(saldo_certo.get(row.pk, row.saldo_informado))
        marcador = informado if ledger else _camada_agro(row)
        antes = prev_marcador.get(chave)
        if antes is None:
            delta = None
        else:
            delta = marcador - antes
        prev_marcador[chave] = marcador

        qtd_ent = 0.0
        qtd_sai = 0.0
        if delta is not None:
            if delta > 0:
                qtd_ent = float(delta)
            elif delta < 0:
                qtd_sai = float(-delta)

        # Ledger: saldo da linha = snapshot gravado (bate com PDV/gestão).
        # Clássico: recompõe pela Δ camada (coerente com entrada/saída).
        if ledger:
            saldo_exibe = informado
            running_saldo[chave] = informado
        elif chave not in running_saldo:
            running_saldo[chave] = informado
            saldo_exibe = informado
        else:
            if delta is not None:
                running_saldo[chave] = (running_saldo[chave] + delta).quantize(
                    Decimal("0.001")
                )
            saldo_exibe = running_saldo[chave]

        last_saldo_dep[chave] = saldo_exibe
        sc = last_saldo_dep.get((pid_k, "centro"))
        sv = last_saldo_dep.get((pid_k, "vila"))
        if sc is None and sv is None:
            st_tot: float | None = None
        else:
            st_tot = float((sc or Decimal("0")) + (sv or Decimal("0")))

        doc, venda_id, nf_digits = _documento_e_venda(row)
        if venda_id:
            venda_ids.append(venda_id)
        forn = ""
        preco = None
        if row.origem == OrigemAjusteEstoque.ENTRADA_NF_AGRO:
            forn, preco = _forn_preco_da_observacao(getattr(row, "observacao", "") or "")
            if (not forn or preco is None) and compras:
                f2, p2 = _match_compra(
                    row.criado_em, compras, numero_nf_digits=nf_digits
                )
                if not forn:
                    forn = f2 or ""
                if preco is None:
                    preco = p2

        quando = row.criado_em
        if timezone.is_aware(quando):
            quando_local = timezone.localtime(quando)
        else:
            quando_local = quando

        enriched.append(
            {
                "id": row.pk,
                "quando": quando_local.strftime("%d/%m/%Y %H:%M") if quando_local else "",
                "quando_iso": quando.isoformat() if quando else "",
                "tipo_label": _ORIGEM_LABEL.get(row.origem, "Outro"),
                "origem": str(row.origem or ""),
                "documento": doc,
                "venda_id": venda_id,
                "fornecedor": forn or "",
                "preco_pago": preco,
                "deposito": dep_k,
                "qtd_entrada": qtd_ent,
                "qtd_saida": qtd_sai,
                "saldo_depois": float(saldo_exibe),
                "saldo_centro": float(sc) if sc is not None else None,
                "saldo_vila": float(sv) if sv is not None else None,
                "saldo_total": st_tot,
                "operador": _operador_sem_pin(row),
            }
        )

    # Pacote cuja baixa foi no saco: a venda continua no histórico do pacote.
    # Não cria linha nova no pai — o pai já mostra a baixa que foi gravada nele.
    if origem_f in ("", OrigemAjusteEstoque.BAIXA_VENDA_PDV):
        _incluir_vendas_do_pacote(
            enriched,
            venda_ids,
            pids=pids,
            dias_n=dias_n,
            dep_filtro="",
        )

    # Quem da venda = operador do PDV gravado na VendaAgro (fonte da verdade)
    if venda_ids:
        try:
            from produtos.models import VendaAgro

            uniq = list(dict.fromkeys(venda_ids))[:500]
            mapa_op = {
                int(pk): str(op or "").strip()
                for pk, op in VendaAgro.objects.filter(pk__in=uniq).values_list(
                    "pk", "usuario_registro"
                )
            }
            for e in enriched:
                vid = e.get("venda_id")
                if not vid:
                    continue
                op_v = _normalizar_operador_label(mapa_op.get(int(vid)) or "")
                if op_v:
                    e["operador"] = op_v[:120]
        except Exception:
            pass

    enriched.sort(key=lambda e: (str(e.get("quando_iso") or ""), str(e.get("id") or "")), reverse=True)
    # Mais recente primeiro
    if dep_filtro in ("centro", "vila"):
        enriched = [e for e in enriched if str(e.get("deposito") or "") == dep_filtro]
    total = len(enriched)
    page = enriched[offset : offset + limit]
    tem_mais = (offset + limit) < min(total, teto)

    return {
        "ok": True,
        "linhas": page,
        "tem_mais": tem_mais,
        "total_estimado": min(total, teto),
        "offset": offset,
        "limit": limit,
    }
