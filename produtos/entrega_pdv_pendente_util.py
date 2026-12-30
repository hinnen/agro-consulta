"""Entregas com venda PDV pendente (pagamento na entrega)."""

from __future__ import annotations

import re
from datetime import date, timedelta
from urllib.parse import quote

from django.db import transaction
from django.db.models import Q
from django.utils import timezone

from produtos.caixa_util import (
    PONTO_CAIXA_VILA,
    normalizar_forma_pagamento_caixa,
    rotulo_operador_pin,
    validar_pin_operador,
)
from produtos.models import PedidoEntrega, SessaoCaixa

LOJAS_ENTREGA = frozenset({"centro", "vila"})
HORAS_PAGAS_LOJA_PDV = 24


def iso_relogio_loja(dt) -> str:
    """ISO com o relógio de America/Sao_Paulo. Recorte dos 19 primeiros caracteres fica certo na impressão."""
    if not dt:
        return ""
    if timezone.is_aware(dt):
        dt = timezone.localtime(dt)
    return dt.isoformat()


def normalizar_loja_entrega(raw) -> str:
    v = str(raw or "").strip().lower()
    if v in LOJAS_ENTREGA:
        return v
    return ""


def queryset_entregas_aguardando_pagamento_pdv():
    return PedidoEntrega.objects.filter(aguarda_pagamento_pdv=True).exclude(
        status=PedidoEntrega.Status.CANCELADO
    )


def corte_pagas_loja_pdv():
    return timezone.now() - timedelta(hours=HORAS_PAGAS_LOJA_PDV)


def queryset_entregas_pagas_loja_pdv():
    """Pagas no caixa ao lançar — overlay 24h, não trava fechar caixa.

    Dia futuro combinado continua na lista até esse dia (não some em 24 h).
    """
    hoje = data_hoje_loja()
    return PedidoEntrega.objects.filter(
        paga_na_loja=True,
        pdv_lista_concluida=False,
    ).filter(
        Q(criado_em__gte=corte_pagas_loja_pdv()) | Q(data_prevista__gte=hoje)
    ).exclude(status=PedidoEntrega.Status.CANCELADO)


def maps_query_entrega(ent: PedidoEntrega) -> str:
    manual = (getattr(ent, "maps_url_manual", None) or "").strip()
    if manual:
        return manual
    plus = (getattr(ent, "plus_code", None) or "").strip()
    if plus:
        return plus
    return (getattr(ent, "endereco_linha", None) or "").strip()


def maps_url_entrega(ent: PedidoEntrega) -> str:
    q = maps_query_entrega(ent)
    if not q:
        return ""
    if q.lower().startswith("http://") or q.lower().startswith("https://"):
        return q
    return "https://www.google.com/maps/search/?api=1&query=" + quote(q)


def queryset_entregas_bloqueando_fechamento_caixa():
    """Entregas pendentes em caixas ainda abertos (ou sem caixa vinculado)."""
    return queryset_entregas_aguardando_pagamento_pdv().filter(
        Q(sessao_caixa__isnull=True) | Q(sessao_caixa__fechado_em__isnull=True)
    )


def filtrar_qs_por_loja(qs, loja: str | None):
    """Sem dono, dono = loja do PDV, pagamento nesta loja, ou caixa daquela loja."""
    loja_n = normalizar_loja_entrega(loja)
    if not loja_n:
        return qs
    q = Q(loja_entrega="") | Q(loja_entrega=loja_n) | Q(loja_pagamento=loja_n)
    if loja_n == "vila":
        q |= Q(sessao_caixa__ponto_caixa=PONTO_CAIXA_VILA)
    else:
        q |= Q(sessao_caixa_id__isnull=False) & ~Q(sessao_caixa__ponto_caixa=PONTO_CAIXA_VILA)
    return qs.filter(q)


def loja_pagamento_efetiva(ent: PedidoEntrega) -> str:
    """centro|vila do caixa desta entrega (campo, sessão ou dono)."""
    lp = normalizar_loja_entrega(getattr(ent, "loja_pagamento", None) or "")
    if lp:
        return lp
    sess = getattr(ent, "sessao_caixa", None)
    if sess is not None:
        from produtos.caixa_util import deposito_de_ponto_caixa

        return deposito_de_ponto_caixa(getattr(sess, "ponto_caixa", None))
    return normalizar_loja_entrega(ent.loja_entrega or "")


def rotulo_loja_curto(loja: str) -> str:
    v = normalizar_loja_entrega(loja)
    if v == "vila":
        return "Vila"
    if v == "centro":
        return "Centro"
    return ""


def _sessao_caixa_label_entrega(ent: PedidoEntrega) -> str:
    """Caixa #N + operador do PIN/venda — não o login Django que abriu o turno."""
    op = (getattr(ent, "operador", None) or "").strip()
    if not op:
        op = (getattr(ent, "loja_assumida_por", None) or "").strip()
    if ent.sessao_caixa_id:
        label = f"Caixa #{ent.sessao_caixa_id}"
        if op:
            label += f" — {op[:40]}"
        return label
    if op:
        return op[:40]
    return "Sem caixa vinculado"


def _itens_resumo(ent: PedidoEntrega) -> list[dict]:
    raw = ent.itens_json if isinstance(ent.itens_json, list) else []
    out = []
    for linha in raw if ent.origem == "catalogo" else raw[:40]:
        if not isinstance(linha, dict):
            continue
        out.append(
            {
                "produto_id": str(linha.get("produto_id") or linha.get("id") or ""),
                "codigo_gm": str(
                    linha.get("codigo_gm") or linha.get("codigoGm") or linha.get("codigo") or ""
                )[:40],
                "codigo": str(linha.get("codigo") or "")[:40],
                "nome": str(linha.get("nome") or "")[:200],
                "qtd": linha.get("qtd") if linha.get("qtd") is not None else linha.get("quantidade"),
                "preco": linha.get("preco"),
                "total": linha.get("total"),
                "medida_catalogo": {k:linha.get(k) for k in ("gramas","modo","preco_centavos","entrada","bruto_centavos","desconto_centavos","valor_centavos")} if linha.get("modo") else None,
                "unidade": str(linha.get("unidade") or "UN")[:20],
                "prateleira": str(linha.get("prateleira") or "")[:40],
            }
        )
    return out


def contar_entregas_pendentes_pdv(
    *,
    apenas_caixas_abertos: bool = False,
    loja: str | None = None,
) -> int:
    """Conta pendências do overlay PDV.

    Caixa já fechado não some da lista: o operador ainda precisa retomar o pagamento.
    ``apenas_caixas_abertos=True`` fica só para o bloqueio de fechar caixa.
    """
    if apenas_caixas_abertos:
        qs = queryset_entregas_bloqueando_fechamento_caixa()
    else:
        qs = queryset_entregas_aguardando_pagamento_pdv()
    qs = filtrar_qs_por_loja(qs, loja)
    return qs.count()


def _estado_pdv_pedido_catalogo(ent, itens):
    """Adapta o pedido gravado ao formato já usado pelo botão Retomar."""
    return {
        "clienteMode": "cliente",
        "cliente": {
            "cliente_agro_pk": ent.cliente_agro_id,
            "nome": (ent.cliente_agro.nome if ent.cliente_agro_id else "") or ent.cliente_nome,
            "telefone": ent.telefone,
            "endereco": ent.endereco_linha,
            "plus_code": ent.plus_code,
            "maps_url_manual": ent.maps_url_manual,
        },
        "itens": [
            {
                "id": item["produto_id"],
                "codigo": item["codigo_gm"] or item["codigo"],
                "codigoGm": item["codigo_gm"],
                "nome": item["nome"],
                "qtd": item["qtd"],
                "preco": item["preco"],
                "unidade": item["unidade"],
                "preco_manual": True,
                **({"medida_catalogo":item["medida_catalogo"],
                    "desconto":item["medida_catalogo"]["desconto_centavos"]/100}
                   if item.get("medida_catalogo") else {}),
            }
            for item in itens
        ],
        "entrega": {
            "ativa": True,
            "origem": "catalogo",
            "endereco": ent.endereco_linha,
            "plusCode": ent.plus_code,
            "lojaSaida": ent.loja_entrega,
            "lojaPagamento": loja_pagamento_efetiva(ent),
            "observacao": ent.observacoes,
        },
        "pagamento": {"frete": float(ent.frete_catalogo or 0)},
    }


def serializar_entrega_pendente_pdv(ent: PedidoEntrega, *, incluir_estado: bool = False) -> dict:
    loja = (ent.loja_entrega or "").strip()
    loja_pag = loja_pagamento_efetiva(ent)
    origem = (ent.origem or "").strip()
    tem_estado = isinstance(ent.pdv_wizard_state, dict) and bool(ent.pdv_wizard_state)
    itens = _itens_resumo(ent)
    eh_catalogo = origem == "catalogo"
    catalogo_retomavel = eh_catalogo and bool(loja) and bool(itens) and ent.aguarda_pagamento_pdv
    row = {
        "id": ent.pk,
        "cliente_nome": ent.cliente_nome or "",
        "telefone": ent.telefone or "",
        "total_texto": ent.total_texto or "",
        "forma_pagamento": ent.forma_pagamento or "",
        "status": ent.status,
        "criado_em": iso_relogio_loja(ent.criado_em),
        "retomar_codigo": (ent.retomar_codigo or "").strip()
        or (f"GMORC{ent.orc_local_id}" if ent.orc_local_id else f"ENT{ent.pk}"),
        "sessao_caixa_id": ent.sessao_caixa_id,
        "origem": origem,
        "loja_entrega": loja,
        "loja_pagamento": loja_pag,
        "loja_entrega_label": rotulo_loja_curto(loja),
        "loja_pagamento_label": rotulo_loja_curto(loja_pag),
        "loja_divergente": bool(loja and loja_pag and loja != loja_pag),
        "pode_mudar_loja": bool(ent.aguarda_pagamento_pdv)
        or bool(getattr(ent, "paga_na_loja", False)),
        "loja_assumida_em": iso_relogio_loja(ent.loja_assumida_em),
        "loja_assumida_por": (ent.loja_assumida_por or "").strip(),
        "caixa_adiada_para": ent.caixa_adiada_para.isoformat()
        if getattr(ent, "caixa_adiada_para", None)
        else "",
        "caixa_adiada_por": (getattr(ent, "caixa_adiada_por", None) or "").strip(),
        "pode_adiar": bool(ent.aguarda_pagamento_pdv),
        "endereco_linha": (ent.endereco_linha or "").strip(),
        "plus_code": (ent.plus_code or "").strip(),
        "referencia_rural": (ent.referencia_rural or "").strip(),
        "maps_url_manual": (ent.maps_url_manual or "").strip(),
        "maps_query": maps_query_entrega(ent),
        "maps_url": maps_url_entrega(ent),
        "observacoes": (ent.observacoes or "").strip(),
        "troco_precisa": bool(getattr(ent, "troco_precisa", False)),
        "itens": itens,
        "pode_assumir": not loja,
        "pode_imprimir": bool(itens),
        "pode_retomar": catalogo_retomavel if eh_catalogo else tem_estado,
        "pode_cancelar": bool(ent.aguarda_pagamento_pdv),
        "eh_catalogo": eh_catalogo,
        "frete_catalogo": float(ent.frete_catalogo) if eh_catalogo and ent.frete_catalogo is not None else None,
        "paga_na_loja": bool(getattr(ent, "paga_na_loja", False)),
        "pdv_lista_concluida": bool(getattr(ent, "pdv_lista_concluida", False)),
        "pode_concluir_overlay": bool(getattr(ent, "paga_na_loja", False))
        and not bool(getattr(ent, "pdv_lista_concluida", False)),
        "venda_agro_id": ent.venda_agro_id,
        "aguarda_pagamento_pdv": bool(ent.aguarda_pagamento_pdv),
        "hora_prevista": ent.hora_prevista.strftime("%H:%M")
        if getattr(ent, "hora_prevista", None)
        else "",
        "data_prevista": ent.data_prevista.isoformat()
        if getattr(ent, "data_prevista", None)
        else "",
    }
    if eh_catalogo:
        from .catalogo_conferencia import conferencia
        row["recebedor"] = ent.cliente_nome
        if ent.cliente_agro_id:
            row["cliente_nome"] = ent.cliente_agro.nome or ent.cliente_nome
        if ent.aguarda_pagamento_pdv:
            row["conferencia"] = conferencia(ent)
    if incluir_estado:
        if catalogo_retomavel:
            row["pdv_wizard_state"] = _estado_pdv_pedido_catalogo(ent, itens)
        else:
            row["pdv_wizard_state"] = ent.pdv_wizard_state if isinstance(ent.pdv_wizard_state, dict) else {}
    return row


def listar_entregas_pendentes_pdv(
    *,
    limite: int = 200,
    apenas_caixas_abertos: bool = False,
    loja: str | None = None,
) -> list[dict]:
    """Lista A pagar do overlay — loja do PDV, mesmo se o caixa original já fechou."""
    if apenas_caixas_abertos:
        qs = queryset_entregas_bloqueando_fechamento_caixa()
    else:
        qs = queryset_entregas_aguardando_pagamento_pdv()
    qs = filtrar_qs_por_loja(qs, loja)
    qs = qs.select_related("cliente_agro", "sessao_caixa", "sessao_caixa__usuario").order_by("criado_em")
    out = []
    for ent in qs[:limite]:
        row = serializar_entrega_pendente_pdv(ent)
        row["sessao_caixa_label"] = _sessao_caixa_label_entrega(ent)
        out.append(row)
    return out


def listar_entregas_pagas_loja_pdv(
    *,
    limite: int = 80,
    loja: str | None = None,
) -> list[dict]:
    qs = queryset_entregas_pagas_loja_pdv()
    qs = filtrar_qs_por_loja(qs, loja)
    qs = qs.select_related("cliente_agro", "sessao_caixa", "sessao_caixa__usuario").order_by("-criado_em")
    out = []
    for ent in qs[:limite]:
        row = serializar_entrega_pendente_pdv(ent)
        row["sessao_caixa_label"] = _sessao_caixa_label_entrega(ent)
        row["pode_adiar"] = False
        row["pode_retomar"] = False
        row["pode_assumir"] = False
        row["pode_cancelar"] = False
        row["paga_na_loja"] = True
        row["pode_concluir_overlay"] = True
        row["pode_mudar_loja"] = True
        out.append(row)
    return out


def concluir_entrega_paga_overlay(entrega_id: int, *, loja: str | None = None):
    """Tira da lista Pagas na loja. Sem isso, some sozinha em 24 h."""
    qs = PedidoEntrega.objects.filter(pk=entrega_id, paga_na_loja=True).exclude(
        status=PedidoEntrega.Status.CANCELADO
    )
    qs = filtrar_qs_por_loja(qs, loja)
    ent = qs.first()
    if not ent:
        return None, "Entrega não encontrada."
    if ent.pdv_lista_concluida:
        return ent, ""
    ent.pdv_lista_concluida = True
    ent.save(update_fields=["pdv_lista_concluida", "atualizado_em"])
    return ent, ""


def listar_entregas_bloqueando_fechamento_caixa(
    *,
    limite: int = 50,
    sessao_ids: list[int] | None = None,
    loja: str | None = None,
) -> list[dict]:
    """
    Pendências que impedem fechar caixa.
    Com ``sessao_ids``: só o lote que está fechando —
    · entrega com caixa #104 (Centro) não trava a Vila;
    · catálogo SEM DONO (sem loja) não trava ninguém;
    · catálogo já Assumido pela loja (sem sessão) trava essa loja.
    """
    if sessao_ids is not None:
        ids: list[int] = []
        for x in sessao_ids:
            try:
                ids.append(int(x))
            except (TypeError, ValueError):
                continue
        if not ids:
            return []
        loja_n = normalizar_loja_entrega(loja)
        q = Q(sessao_caixa_id__in=ids)
        if loja_n:
            q |= Q(sessao_caixa_id__isnull=True, loja_entrega=loja_n)
            # Caixa original já fechado: ainda trava o turno novo da mesma loja.
            q |= Q(sessao_caixa__fechado_em__isnull=False) & (
                Q(loja_entrega=loja_n) | Q(loja_pagamento=loja_n)
            )
        qs = queryset_entregas_aguardando_pagamento_pdv().filter(q)
        qs = qs_excluindo_adiadas_futuras(qs)
        qs = qs.select_related("cliente_agro", "sessao_caixa", "sessao_caixa__usuario").order_by(
            "criado_em"
        )
        out = []
        for ent in qs[:limite]:
            row = serializar_entrega_pendente_pdv(ent)
            row["sessao_caixa_label"] = _sessao_caixa_label_entrega(ent)
            out.append(row)
        return out
    return listar_entregas_pendentes_pdv(limite=limite, apenas_caixas_abertos=True)


def data_hoje_loja():
    return timezone.localdate()


def _entrega_permite_pagamento_outro_dia(data: dict | None, pagamentos_json) -> bool:
    """Entrega já virou o dia, marca ligada e há pagamento efetivo (não fiado)."""
    if not isinstance(data, dict):
        return False
    raw = data.get("cartao_maquina_dia_anterior")
    if raw is True:
        marcado = True
    else:
        marcado = str(raw or "").strip().lower() in ("1", "true", "sim", "yes", "ontem", "outro")
    if not marcado:
        return False
    try:
        ent_id = int(data.get("pedido_entrega_pendente_id") or 0)
    except (TypeError, ValueError):
        return False
    if ent_id <= 0:
        return False
    ent = (
        PedidoEntrega.objects.filter(pk=ent_id)
        .exclude(status=PedidoEntrega.Status.CANCELADO)
        .first()
    )
    if not ent or not ent.criado_em:
        return False
    if timezone.localtime(ent.criado_em).date() >= timezone.localdate():
        return False
    rows = pagamentos_json if isinstance(pagamentos_json, list) else []
    for row in rows:
        if not isinstance(row, dict):
            continue
        fn = normalizar_forma_pagamento_caixa(
            str(row.get("forma") or row.get("formaPagamento") or "")
        )
        # Fiado não foi recebido; as demais formas podem ter sido pagas antes
        # de a venda da entrega ser fechada no PDV.
        if fn != "Fiado":
            return True
    return False


def data_pagamento_entrega_escolhida(data: dict | None, pagamentos_json) -> date | None:
    """Dia do pagamento da entrega, só se for antes de hoje; sem data = ontem."""
    if not _entrega_permite_pagamento_outro_dia(data, pagamentos_json):
        return None
    hoje = timezone.localdate()
    raw = str((data or {}).get("cartao_maquina_data") or "").strip()[:10]
    if raw:
        try:
            dia = date.fromisoformat(raw)
        except ValueError:
            return None
        if dia >= hoje:
            return None
        return dia
    return hoje - timedelta(days=1)


def pagamento_entrega_dia_anterior_aceito(data: dict | None, pagamentos_json) -> bool:
    """Valida a data passada somente para entrega antiga com algum valor pago."""
    return data_pagamento_entrega_escolhida(data, pagamentos_json) is not None


# Compatibilidade com nomes anteriores usados por chamadas e provas legadas.
def _entrega_permite_cartao_outro_dia(data: dict | None, pagamentos_json) -> bool:
    return _entrega_permite_pagamento_outro_dia(data, pagamentos_json)


def data_cartao_maquina_escolhida(data: dict | None, pagamentos_json) -> date | None:
    return data_pagamento_entrega_escolhida(data, pagamentos_json)


def cartao_maquina_dia_anterior_aceito(data: dict | None, pagamentos_json) -> bool:
    return pagamento_entrega_dia_anterior_aceito(data, pagamentos_json)


def qs_excluindo_adiadas_futuras(qs, hoje=None):
    """Adiada ou marcada para dia futuro não trava o caixa de hoje."""
    dia = hoje or data_hoje_loja()
    qs = qs.filter(Q(caixa_adiada_para__isnull=True) | Q(caixa_adiada_para__lte=dia))
    return qs.filter(Q(data_prevista__isnull=True) | Q(data_prevista__lte=dia))


def parse_data_prevista_entrega(val, hoje=None):
    """
    Dia combinado no lançamento.
    Vazio ou hoje → (None, "") — mesmo comportamento de sempre.
    Futuro → (date, "").
    Passado ou texto inválido → (None, mensagem).
    """
    if val is None:
        return None, ""
    s = str(val).strip()
    if not s:
        return None, ""
    dia = None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}.*", s):
        try:
            dia = date.fromisoformat(s[:10])
        except ValueError:
            return None, "Dia da entrega inválido."
    else:
        m = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", s)
        if not m:
            return None, "Dia da entrega inválido."
        try:
            dia = date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
        except ValueError:
            return None, "Dia da entrega inválido."
    ref = hoje or data_hoje_loja()
    if dia < ref:
        return None, "O dia da entrega não pode ser no passado."
    if dia == ref:
        return None, ""
    return dia, ""


def adiar_entrega_caixa_um_dia(
    entrega_id: int,
    *,
    loja: str,
    pin: str = "",
    quem: str = "",
) -> tuple[PedidoEntrega | None, str | None]:
    """
    Solta o caixa de hoje. Amanhã a mesma entrega trava de novo.
    Pagamento, quando fechar a venda, entra no caixa aberto naquele dia.
    """
    loja_n = normalizar_loja_entrega(loja)
    if not loja_n:
        return None, "Informe a loja (centro ou vila)."
    rotulo = (quem or "").strip()
    pin_n = (pin or "").strip()
    if pin_n:
        ok_pin, err_pin = validar_pin_operador(pin_n)
        if not ok_pin:
            return None, err_pin
        rotulo = rotulo_operador_pin(pin_n) or rotulo
    if not rotulo:
        return None, "Informe o PIN."
    ent = (
        PedidoEntrega.objects.filter(pk=entrega_id, aguarda_pagamento_pdv=True)
        .exclude(status=PedidoEntrega.Status.CANCELADO)
        .first()
    )
    if not ent:
        return None, "Entrega pendente não encontrada."
    hoje = data_hoje_loja()
    ent.sessao_caixa = None
    ent.loja_entrega = loja_n
    ent.caixa_adiada_para = hoje + timedelta(days=1)
    ent.caixa_adiada_em = timezone.now()
    ent.caixa_adiada_por = rotulo[:120]
    ent.save(
        update_fields=[
            "sessao_caixa",
            "loja_entrega",
            "caixa_adiada_para",
            "caixa_adiada_em",
            "caixa_adiada_por",
            "atualizado_em",
        ]
    )
    return ent, None


@transaction.atomic
def assumir_entrega_loja(
    entrega_id: int,
    *,
    loja: str,
    username: str = "",
) -> tuple[PedidoEntrega | None, str | None, bool]:
    """
    Define dono Centro/Vila. Retorna (pedido, erro, assumida_agora).
    Se já tiver outro dono → erro conflito.
    """
    loja_n = normalizar_loja_entrega(loja)
    if not loja_n:
        return None, "Informe a loja (centro ou vila).", False
    ent = (
        PedidoEntrega.objects.select_for_update()
        .filter(pk=entrega_id, aguarda_pagamento_pdv=True)
        .exclude(status=PedidoEntrega.Status.CANCELADO)
        .first()
    )
    if not ent:
        return None, "Entrega não encontrada.", False
    atual = (ent.loja_entrega or "").strip()
    if atual and atual != loja_n:
        return None, f"Já assumida pela loja {atual}.", False
    if atual == loja_n:
        return ent, None, False
    ent.loja_entrega = loja_n
    ent.loja_assumida_em = timezone.now()
    ent.loja_assumida_por = (username or "")[:120]
    ent.save(
        update_fields=[
            "loja_entrega",
            "loja_assumida_em",
            "loja_assumida_por",
            "atualizado_em",
        ]
    )
    return ent, None, True


def resolver_sessao_caixa_entrega_pdv(request, body: dict | None = None) -> SessaoCaixa | None:
    from produtos.caixa_util import (
        adotar_sessao_caixa_unica_aberta,
        deposito_caixa_browser,
        obter_caixa_pai_aberto,
        obter_sessao_caixa_aberta_request,
        sessao_caixa_compativel_loja_browser,
    )

    body = body if isinstance(body, dict) else {}
    loja_pag = normalizar_loja_entrega(body.get("loja_pagamento"))
    loja_dest = loja_pag or normalizar_loja_entrega(
        body.get("loja_entrega") or body.get("loja")
    )
    loja_nav = ""
    if request is not None:
        loja_nav = normalizar_loja_entrega(deposito_caixa_browser(request))
    if loja_dest and loja_dest != loja_nav:
        s_dest = obter_caixa_pai_aberto(loja_dest)
        if s_dest and getattr(s_dest, "fechado_em", None) is None:
            return s_dest
        return None

    if request is not None:
        s = obter_sessao_caixa_aberta_request(request) or adotar_sessao_caixa_unica_aberta(
            request
        )
        if s and sessao_caixa_compativel_loja_browser(request, s):
            return s
    return None


ESCOPOS_MUDAR_LOJA = frozenset({"entrega", "pagamento", "ambos"})


def mudar_loja_entrega_pdv(
    entrega_id: int,
    *,
    loja: str,
    escopo: str,
    pin: str = "",
    quem: str = "",
) -> tuple[PedidoEntrega | None, str | None]:
    """
    Reaponta loja de saída e/ou caixa de pagamento.
    escopo: entrega | pagamento | ambos
    """
    from produtos.caixa_util import obter_caixa_pai_aberto

    loja_n = normalizar_loja_entrega(loja)
    esc = str(escopo or "").strip().lower()
    if not loja_n:
        return None, "Informe a loja (centro ou vila)."
    if esc not in ESCOPOS_MUDAR_LOJA:
        return None, "Escolha: só entrega, só pagamento ou as duas."

    rotulo = (quem or "").strip()
    pin_n = (pin or "").strip()
    if pin_n:
        ok_pin, err_pin = validar_pin_operador(pin_n)
        if not ok_pin:
            return None, err_pin
        rotulo = rotulo_operador_pin(pin_n) or rotulo
    if not rotulo:
        return None, "Informe o PIN."

    ent = (
        PedidoEntrega.objects.filter(pk=entrega_id)
        .exclude(status=PedidoEntrega.Status.CANCELADO)
        .select_related("sessao_caixa")
        .first()
    )
    if not ent:
        return None, "Entrega não encontrada."

    paga = bool(getattr(ent, "paga_na_loja", False)) and not bool(ent.aguarda_pagamento_pdv)
    if paga and esc in ("pagamento", "ambos"):
        return None, "Já paga na loja — só dá para mudar a loja de entrega (quem sai)."
    if not paga and not ent.aguarda_pagamento_pdv:
        return None, "Só dá para mudar loja em entrega a pagar ou paga na loja."

    loja_ent_atual = normalizar_loja_entrega(ent.loja_entrega or "")
    loja_pag_atual = loja_pagamento_efetiva(ent)
    nova_ent = loja_ent_atual
    nova_pag = loja_pag_atual
    if esc in ("entrega", "ambos"):
        nova_ent = loja_n
    if esc in ("pagamento", "ambos"):
        nova_pag = loja_n

    update_fields = ["atualizado_em", "loja_assumida_em", "loja_assumida_por"]
    ent.loja_assumida_em = timezone.now()
    ent.loja_assumida_por = rotulo[:120]

    if esc in ("entrega", "ambos"):
        ent.loja_entrega = nova_ent
        update_fields.append("loja_entrega")

    if esc in ("pagamento", "ambos"):
        ent.loja_pagamento = nova_pag
        update_fields.append("loja_pagamento")
        if ent.aguarda_pagamento_pdv:
            s_dest = obter_caixa_pai_aberto(nova_pag)
            if not s_dest or getattr(s_dest, "fechado_em", None) is not None:
                nome = "Vila" if nova_pag == "vila" else "Centro"
                return None, f"Abra o caixa da {nome} antes de mudar o pagamento."
            ent.sessao_caixa = s_dest
            update_fields.append("sessao_caixa")
    elif esc == "entrega" and not (getattr(ent, "loja_pagamento", None) or "").strip():
        # Mantém pagamento explícito no valor atual (legado sem campo).
        ent.loja_pagamento = loja_pag_atual or loja_ent_atual or loja_n
        update_fields.append("loja_pagamento")

    ent.save(update_fields=list(dict.fromkeys(update_fields)))
    return ent, None


def marcar_entrega_pendente_fechada(
    entrega_id: int,
    *,
    venda_agro_id: int | None = None,
) -> PedidoEntrega | None:
    ent = PedidoEntrega.objects.filter(pk=entrega_id, aguarda_pagamento_pdv=True).first()
    if not ent:
        return None
    ent.aguarda_pagamento_pdv = False
    ent.pdv_wizard_state = {}
    ent.status = PedidoEntrega.Status.ENTREGUE
    ent.caixa_adiada_para = None
    ent.caixa_adiada_em = None
    ent.caixa_adiada_por = ""
    if not ent.hora_entrega:
        ent.hora_entrega = timezone.now()
    update_fields = [
        "aguarda_pagamento_pdv",
        "pdv_wizard_state",
        "status",
        "hora_entrega",
        "caixa_adiada_para",
        "caixa_adiada_em",
        "caixa_adiada_por",
        "atualizado_em",
    ]
    if venda_agro_id:
        ent.venda_agro_id = int(venda_agro_id)
        update_fields.append("venda_agro_id")
    ent.save(update_fields=update_fields)
    return ent


def tentar_vincular_entrega_pendente_apos_venda(data: dict | None, venda_id: int | None) -> None:
    """Legado — encerramento fica no PDV (api_pdv_entrega_pendente_finalizar após a venda)."""


def finalizar_entregas_pagas_pendentes_ao_fechar_caixa(sessao_ids: list[int]) -> int:
    """Entregas pagas na loja (venda fechada) permanecem pendentes até o fechamento do caixa."""
    ids = [int(x) for x in sessao_ids if x is not None]
    if not ids:
        return 0
    agora = timezone.now()
    qs = (
        PedidoEntrega.objects.filter(
            status=PedidoEntrega.Status.PENDENTE,
            aguarda_pagamento_pdv=False,
            venda_agro_id__isnull=False,
        )
        .filter(Q(sessao_caixa_id__in=ids) | Q(venda_agro__sessao_caixa_id__in=ids))
        .only("pk", "status", "hora_entrega")
    )
    n = 0
    for ent in qs.iterator():
        ent.status = PedidoEntrega.Status.ENTREGUE
        if not ent.hora_entrega:
            ent.hora_entrega = agora
        ent.save(update_fields=["status", "hora_entrega", "atualizado_em"])
        n += 1
    return n


def cancelar_entrega_pendente_pdv(entrega_id: int, *, motivo: str = "") -> PedidoEntrega | None:
    ent = PedidoEntrega.objects.filter(pk=entrega_id, aguarda_pagamento_pdv=True).first()
    if not ent:
        return None
    ent.aguarda_pagamento_pdv = False
    ent.pdv_wizard_state = {}
    ent.status = PedidoEntrega.Status.CANCELADO
    if motivo:
        obs = (ent.observacoes or "").strip()
        ent.observacoes = (obs + " | " if obs else "") + f"Cancelado no PDV: {motivo[:200]}"
    ent.save(
        update_fields=[
            "aguarda_pagamento_pdv",
            "pdv_wizard_state",
            "status",
            "observacoes",
            "atualizado_em",
        ]
    )
    return ent
