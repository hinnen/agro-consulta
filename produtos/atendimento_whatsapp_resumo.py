"""Resumo Centro/Vila na barra do Zap. Números saem do Postgres."""
from __future__ import annotations

from datetime import datetime, timedelta

from django.db.models import OuterRef, Q, Subquery
from django.utils import timezone

from produtos.atendimento_whatsapp_fila import fila_aberta
from produtos.atendimento_whatsapp_tempo import RelogioAtendimento
from produtos.models import WhatsAppConversaAgro, WhatsAppMensagemAgro

LOJAS = (
    (WhatsAppConversaAgro.LOJA_CENTRO, "Centro"),
    (WhatsAppConversaAgro.LOJA_VILA, "Vila"),
)


def periodo_negocio(codigo: str, agora=None) -> tuple[datetime, datetime]:
    """Dias corridos no fuso do negócio, com o dia de hoje inteiro."""
    agora = agora or timezone.now()
    local = timezone.localtime(agora)
    hoje = local.replace(hour=0, minute=0, second=0, microsecond=0)
    dias = {"7": 7, "30": 30}.get(str(codigo or "").strip(), 1)
    ini = hoje - timedelta(days=dias - 1)
    fim = hoje + timedelta(days=1)
    return ini, fim


def texto_duracao(segundos) -> str:
    if segundos is None:
        return "—"
    s = int(max(0, segundos))
    if s < 60:
        return f"{s} s"
    minutos = s // 60
    if minutos < 60:
        return f"{minutos} min"
    horas = minutos // 60
    resto = minutos % 60
    if resto:
        return f"{horas} h {resto} min"
    return f"{horas} h"


def _humanas():
    return (
        WhatsAppMensagemAgro.objects.filter(
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            apagada=False,
            pendente_envio=False,
        )
        .exclude(tipo_midia__in=["recado", "reaction"])
        .exclude(erro_envio__gt="")
    )


def resumo_lojas(codigo: str) -> dict:
    relogio = RelogioAtendimento()
    ini, fim = periodo_negocio(codigo, relogio.agora)
    cartoes = []
    for loja_id, nome in LOJAS:
        conv = WhatsAppConversaAgro.objects.filter(loja=loja_id)
        respondidos = (
            _humanas()
            .filter(conversa__loja=loja_id, criado_em__gte=ini, criado_em__lt=fim)
            .values("conversa_id")
            .distinct()
            .count()
        )
        resolvidos = conv.filter(arquivada_em__gte=ini, arquivada_em__lt=fim).values("id").distinct().count()
        primeira_out = Subquery(
            _humanas().filter(conversa_id=OuterRef("pk")).order_by("criado_em").values("criado_em")[:1]
        )
        primeira_in = Subquery(
            WhatsAppMensagemAgro.objects.filter(
                conversa_id=OuterRef("pk"),
                direcao=WhatsAppMensagemAgro.DIRECAO_IN,
                apagada=False,
            )
            .exclude(tipo_midia__in=["recado", "reaction"])
            .order_by("criado_em")
            .values("criado_em")[:1]
        )
        amostras = []
        for linha in conv.annotate(p_out=primeira_out, p_in=primeira_in).filter(
            p_out__gte=ini, p_out__lt=fim, p_in__isnull=False
        ):
            if linha.p_in and linha.p_out and linha.p_out >= linha.p_in:
                amostras.append(relogio.segundos(loja_id, linha.p_in, linha.p_out))
        media = int(sum(amostras) / len(amostras)) if amostras else None

        espera_seg = []
        sem_primeira = 0
        # Sem loja fica no Centro, como no contador e na lista de atendimento.
        vila = Q(loja=WhatsAppConversaAgro.LOJA_VILA)
        abertas = fila_aberta().filter(vila if loja_id == "vila" else ~vila)
        for linha in abertas.annotate(prim_out=primeira_out, prim_in=primeira_in):
            marco = linha.inicio_fila
            if not marco:
                continue
            seg = int(relogio.segundos(loja_id, marco))
            espera_seg.append(seg)
            if linha.prim_out is None and relogio.segundos(loja_id, linha.prim_in) >= 30 * 60:
                sem_primeira += 1
        cartoes.append(
            {
                "loja": loja_id,
                "nome": nome,
                "respondidos": respondidos,
                "resolvidos": resolvidos,
                "primeira": texto_duracao(media),
                "tem_amostra": media is not None,
                "alerta_30": sem_primeira,
                "sem_resposta": len(espera_seg),
                "maior_espera": texto_duracao(max(espera_seg) if espera_seg else None),
                "maior_espera_curta": _texto_espera_curta(max(espera_seg) if espera_seg else None),
                "vendas_com_conversa": _vendas_com_conversa(loja_id, ini, fim),
            }
        )
    return {
        "periodo": str(codigo or "hoje"), "lojas": cartoes,
        "tempo_comercial": relogio.comercial, "expediente_compartilhado": relogio.compartilhado,
    }


def _texto_espera_curta(segundos) -> str:
    if segundos is None:
        return "—"
    s = int(max(0, segundos))
    minutos = s // 60
    if minutos < 60:
        return f"{max(1, minutos)}min" if s >= 60 else f"{s}s"
    horas = minutos // 60
    resto = minutos % 60
    if resto:
        return f"{horas}h{resto:02d}"
    return f"{horas}h"


def _vendas_com_conversa(loja_id: str, ini, fim):
    """Conta vendas casadas com conversa da loja no período. Sem tabela → None («—»)."""
    try:
        from produtos.models import WhatsAppConversaoVendaAgro
    except Exception:
        return None
    try:
        return (
            WhatsAppConversaoVendaAgro.objects.filter(
                resultado=WhatsAppConversaoVendaAgro.RESULTADO_VENDEU,
                conversa__loja=loja_id,
                criado_em__gte=ini,
                criado_em__lt=fim,
            )
            .values("id")
            .distinct()
            .count()
        )
    except Exception:
        return None
