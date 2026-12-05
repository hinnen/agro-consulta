"""Conversão venda × Zap (ensaio) — telefone BR, casar conversa, gravar vendeu/fora.

Sem tela de %. Sem aviso real da loja. Só o gancho de teste no ensaio.
"""
from __future__ import annotations

import re
from typing import Any

from django.db.models import Q
from django.utils import timezone

RESULTADO_VENDEU = "vendeu"
RESULTADO_FORA = "fora_da_metrica"

MOTIVO_TEL_INVALIDO = "telefone inválido"
MOTIVO_SEM_CONVERSA = "sem conversa no Zap"
MOTIVO_SO_LID = "conversa só com ID interno (sem telefone)"


def digitos_telefone(raw: str | None) -> str:
    return re.sub(r"\D+", "", str(raw or "").strip())


def normalizar_telefone_br(raw: str | None) -> str:
    """Limpa e normaliza celular BR: 55 + DDD + 9 + 8 dígitos (quando der).

    Aceita com/sem 55, com/sem 9º dígito, pontuação e espaços.
    Retorna string só com dígitos ou "" se inválido.
    """
    d = digitos_telefone(raw)
    if not d:
        return ""
    d = d.lstrip("0")
    if not d:
        return ""

    if d.startswith("55") and len(d) >= 12:
        nacional = d[2:]
    else:
        nacional = d

    # DDD (2) + local
    if len(nacional) == 10:
        ddd, local = nacional[:2], nacional[2:]
        # Celular antigo sem o 9: 6–9 na frente do local
        if local and local[0] in "6789":
            nacional = ddd + "9" + local
    elif len(nacional) > 11:
        nacional = nacional[-11:]
    elif len(nacional) < 10:
        return ""

    if len(nacional) not in (10, 11):
        return ""
    if not nacional[:2].isdigit():
        return ""
    return "55" + nacional


def candidatos_telefone_br(raw: str | None) -> set[str]:
    """Variações para comparar (com/sem 55, com/sem 9, últimos 10/11)."""
    out: set[str] = set()
    d = digitos_telefone(raw)
    if len(d) >= 10:
        out.add(d)
        if d.startswith("55") and len(d) >= 12:
            out.add(d[2:])
        out.add(d[-11:] if len(d) >= 11 else d)
        out.add(d[-10:])

    norm = normalizar_telefone_br(raw)
    if norm:
        out.add(norm)
        out.add(norm[2:])  # sem 55
        if len(norm) == 13:  # 55 + DDD + 9 + 8
            # sem o 9 após DDD
            out.add(norm[:4] + norm[5:])  # 55DD + 8
            out.add(norm[2:4] + norm[5:])  # DD + 8
        out.add(norm[-11:])
        out.add(norm[-10:])
    return {x for x in out if len(x) >= 10}


def telefones_iguais_br(a: str | None, b: str | None) -> bool:
    ca, cb = candidatos_telefone_br(a), candidatos_telefone_br(b)
    if not ca or not cb:
        return False
    return bool(ca & cb)


def _achar_conversa_por_telefone(telefone: str):
    from produtos.models import WhatsAppConversaAgro

    cands = candidatos_telefone_br(telefone)
    if not cands:
        return None

    qs = WhatsAppConversaAgro.objects.all().order_by("-ultima_em", "-id")
    # Atalho por igualdade exata nos campos comuns
    atalho = list(
        qs.filter(
            Q(telefone__in=list(cands))
            | Q(jid__in=[f"{c}@s.whatsapp.net" for c in cands if c.isdigit()])
        )[:20]
    )
    for conv in atalho:
        if telefones_iguais_br(conv.telefone or conv.jid, telefone):
            return conv

    # Varredura leve: só conversas com telefone preenchido (ensaio)
    for conv in qs.exclude(telefone="").only("id", "telefone", "jid", "jid_lid", "ultima_em")[:500]:
        if telefones_iguais_br(conv.telefone, telefone) or telefones_iguais_br(conv.jid, telefone):
            return conv
    return None


def processar_aviso_venda(
    *,
    telefone: str,
    venda_id: str = "",
    total: str = "",
    nome: str = "",
    empresa: str = "",
    fonte: str = "ensaio_simulado",
    payload: dict | None = None,
) -> dict[str, Any]:
    """Casa aviso de venda com conversa do Zap ou grava fora da métrica.

    Retorna dict serializável (resultado, motivo, conversa_id, registro_id, …).
    """
    from produtos.models import WhatsAppConversaoVendaAgro

    bruto = str(telefone or "").strip()
    norm = normalizar_telefone_br(bruto)
    extra = dict(payload or {})
    if venda_id:
        extra.setdefault("venda_id", str(venda_id)[:80])
    if total:
        extra.setdefault("total", str(total)[:40])
    if nome:
        extra.setdefault("nome", str(nome)[:120])
    if empresa:
        extra.setdefault("empresa", str(empresa)[:80])

    if not norm:
        reg = WhatsAppConversaoVendaAgro.objects.create(
            telefone_bruto=bruto[:40],
            telefone_normalizado="",
            resultado=RESULTADO_FORA,
            motivo=MOTIVO_TEL_INVALIDO,
            conversa=None,
            fonte=(fonte or "ensaio_simulado")[:40],
            payload=extra,
        )
        return _serializar_registro(reg)

    conv = _achar_conversa_por_telefone(norm)
    if conv is None:
        reg = WhatsAppConversaoVendaAgro.objects.create(
            telefone_bruto=bruto[:40],
            telefone_normalizado=norm[:32],
            resultado=RESULTADO_FORA,
            motivo=MOTIVO_SEM_CONVERSA,
            conversa=None,
            fonte=(fonte or "ensaio_simulado")[:40],
            payload=extra,
        )
        return _serializar_registro(reg)

    tel_conv = digitos_telefone(conv.telefone or "") or digitos_telefone(
        (conv.jid or "").split("@", 1)[0]
    )
    if not tel_conv:
        reg = WhatsAppConversaoVendaAgro.objects.create(
            telefone_bruto=bruto[:40],
            telefone_normalizado=norm[:32],
            resultado=RESULTADO_FORA,
            motivo=MOTIVO_SO_LID,
            conversa=conv,
            fonte=(fonte or "ensaio_simulado")[:40],
            payload=extra,
        )
        return _serializar_registro(reg)

    reg = WhatsAppConversaoVendaAgro.objects.create(
        telefone_bruto=bruto[:40],
        telefone_normalizado=norm[:32],
        resultado=RESULTADO_VENDEU,
        motivo="",
        conversa=conv,
        fonte=(fonte or "ensaio_simulado")[:40],
        payload=extra,
    )
    return _serializar_registro(reg)


def _serializar_registro(reg) -> dict[str, Any]:
    return {
        "ok": True,
        "registro_id": int(reg.pk),
        "resultado": reg.resultado,
        "motivo": reg.motivo or "",
        "telefone_bruto": reg.telefone_bruto,
        "telefone_normalizado": reg.telefone_normalizado,
        "conversa_id": int(reg.conversa_id) if reg.conversa_id else None,
        "fonte": reg.fonte,
        "payload": reg.payload or {},
        "criado_em": timezone.localtime(reg.criado_em).isoformat(timespec="seconds"),
    }


def listar_registros_conversao(*, limite: int = 50) -> list[dict[str, Any]]:
    from produtos.models import WhatsAppConversaoVendaAgro

    lim = max(1, min(int(limite or 50), 200))
    qs = WhatsAppConversaoVendaAgro.objects.order_by("-id")[:lim]
    return [_serializar_registro(r) for r in qs]
