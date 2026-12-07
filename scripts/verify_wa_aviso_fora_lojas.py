# -*- coding: utf-8 -*-
"""Textos do aviso fora do horário, sem WhatsApp.

  python scripts/verify_wa_aviso_fora_lojas.py
"""
from __future__ import annotations

import os
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

from django.utils import timezone

from produtos.atendimento_whatsapp_bot_config import (
    BOT_DEFAULT,
    LINK_CENTRO,
    _merge,
    aviso_fora_da_conversa,
)

FAILS: list[str] = []


def check(cond: bool, msg: str) -> None:
    if not cond:
        FAILS.append(msg)
        print("FAIL", msg)


def quando(y, m, d, hh, mm=0):
    return timezone.make_aware(datetime(y, m, d, hh, mm, 0))


def ver(nome: str, loja: str, dt, cfg) -> str:
    bruto = aviso_fora_da_conversa(cfg, loja, dt)
    texto = (bruto or "").replace("{cliente}", "Ana")
    print()
    print("---", nome, "---")
    print(texto if texto else "(sem aviso)")
    return texto


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    cfg = _merge(
        BOT_DEFAULT,
        {
            "horario_por_dia": {
                "0": {"ativo": False, "ini": "08:00", "fim": "18:00"},
                "1": {"ativo": True, "ini": "08:00", "fim": "18:00"},
                "2": {"ativo": True, "ini": "08:00", "fim": "18:00"},
                "3": {"ativo": True, "ini": "08:00", "fim": "18:00"},
                "4": {"ativo": True, "ini": "08:00", "fim": "18:00"},
                "5": {"ativo": True, "ini": "08:00", "fim": "18:00"},
                "6": {"ativo": True, "ini": "08:00", "fim": "18:00"},
            },
            "msg_fora_horario": (
                "Olá! Agora estamos *fora do horário* (seg–sáb 8h–18h).\n"
                "Deixe sua mensagem que a loja responde no próximo expediente."
            ),
        },
    )
    check(cfg["horario_por_dia_vila"]["6"]["fim"] == "18:00", "vila salva ate 18")
    check(cfg["horario_por_dia_vila"]["0"]["ativo"] is False, "vila domingo fechado")
    check(cfg["horario_por_dia_centro"]["1"]["fim"] == "19:00", "centro semana ate 19")
    check(cfg["horario_por_dia_centro"]["6"]["fim"] == "17:00", "centro sabado ate 17")
    check(cfg["horario_por_dia_centro"]["0"]["fim"] == "13:00", "centro domingo ate 13")

    vila_18 = ver("Vila dia de semana 18-19", "vila", quando(2026, 12, 8, 18, 30), cfg)
    vila_dom = ver("Vila domingo 9-13", "vila", quando(2026, 12, 6, 10, 0), cfg)
    vila_19 = ver("Vila depois das 19", "vila", quando(2026, 12, 8, 19, 30), cfg)
    vila_sab = ver("Vila sabado apos 18", "vila", quando(2026, 12, 5, 18, 30), cfg)
    vila_fora = ver("Vila domingo fora do Centro", "vila", quando(2026, 12, 6, 14, 0), cfg)
    vila_cedo = ver("Vila antes das 8", "vila", quando(2026, 12, 8, 7, 30), cfg)
    centro_19 = ver("Centro depois das 19", "centro", quando(2026, 12, 8, 19, 30), cfg)
    centro_sab = ver("Centro sabado apos 17", "centro", quando(2026, 12, 5, 17, 30), cfg)
    centro_dom = ver("Centro domingo apos 13", "centro", quando(2026, 12, 6, 14, 0), cfg)
    centro_cedo = ver("Centro antes de abrir", "centro", quando(2026, 12, 8, 7, 30), cfg)
    ver("Centro domingo antes das 9", "centro", quando(2026, 12, 6, 8, 30), cfg)
    vila_aberta = ver("Vila sabado 17-18 (nao avisa)", "vila", quando(2026, 12, 5, 17, 30), cfg)
    centro_aberto = ver("Centro dia de semana 18-19 (nao avisa)", "centro", quando(2026, 12, 8, 18, 30), cfg)

    check(LINK_CENTRO in vila_18 and LINK_CENTRO in vila_dom, "link so na janela da Vila")
    check("até às 19h." in vila_18 and "até às 13h." in vila_dom, "ate quando o Centro atende")
    check("• Hoje (terça): até 18h" in vila_18 and "• Amanhã (quarta): 8h às 18h" in vila_18, "especial so hoje e amanha")
    check("• Hoje (domingo): fechado" in vila_dom and "• Amanhã (segunda): 8h às 18h" in vila_dom, "especial domingo")
    check("Segunda a sábado" not in vila_18, "sem semana inteira")
    check("\n\n📍 " in vila_18 and "\n\n🔔 " in vila_18 and "\n\n💬 " in vila_18, "blocos separados no especial")
    for txt in (vila_19, vila_sab, vila_fora, centro_19, centro_sab, centro_dom):
        check(LINK_CENTRO not in txt, "link fora do aviso normal")
        check("fora do horário" in txt, "tom normal")
        check("\n\n🔔 " in txt and "\n\n💬 " in txt, "linha em branco entre blocos")
        check("📍" not in txt, "sem bloco do mapa no normal")
    check("• Hoje: abre às 8h (até 18h)" in vila_cedo, "vila antes de abrir")
    check("• Hoje: abre às 8h (até 19h)" in centro_cedo, "centro antes de abrir")
    check(LINK_CENTRO not in vila_cedo and LINK_CENTRO not in centro_cedo, "antes de abrir sem link")
    check("• Hoje (terça): até 19h" in centro_19 and "• Amanhã (quarta): 8h às 19h" in centro_19, "centro terca")
    check("• Hoje (sábado): até 18h" in vila_sab and "• Amanhã (domingo): fechado" in vila_sab, "vila sabado")
    check("• Segunda: 8h às 18h" in vila_sab, "vila sabado aponta a segunda")
    check("• Hoje (sábado): até 17h" in centro_sab and "• Amanhã (domingo): 9h às 13h" in centro_sab, "centro sabado")
    check("• Hoje (domingo): fechado" in vila_fora, "vila domingo fechado")
    check(vila_aberta == "" and centro_aberto == "", "loja aberta nao avisa")
    check("Vila" not in centro_sab, "sabado do Centro sem falar da Vila")

    prova_entrada(cfg)
    print()
    print("---")
    print("FAIL", len(FAILS))
    return 1 if FAILS else 0


def prova_entrada(cfg) -> None:
    """processar_entrada de verdade, com rollback — não grava conversa no ensaio."""
    from unittest.mock import patch

    from django.db import transaction

    from produtos.atendimento_whatsapp_util import processar_entrada
    from produtos.models import WhatsAppConversaAgro, WhatsAppMensagemAgro

    antes = WhatsAppConversaAgro.objects.count()
    original = timezone.localtime

    def _congelar(dt):
        def _local(valor=None):
            if valor is None:
                return dt
            return original(valor)

        return _local

    try:
        with transaction.atomic():
            with patch(
                "produtos.atendimento_whatsapp_bot_config.carregar_bot",
                return_value=cfg,
            ):
                with patch(
                    "produtos.atendimento_whatsapp_util.timezone.localtime",
                    side_effect=_congelar(quando(2026, 12, 8, 18, 30)),
                ):
                    processar_entrada(
                        jid="5513999000181@s.whatsapp.net",
                        texto="2",
                        nome="Ana",
                        wa_id="ensaio-aviso-vila-1830",
                    )
                bots = list(
                    WhatsAppMensagemAgro.objects.filter(
                        conversa__jid="5513999000181@s.whatsapp.net",
                        direcao="bot",
                    )
                )
                check(len(bots) == 1, "entrada Vila 18:30 uma mensagem")
                if bots:
                    check("Vila Elias" in bots[0].texto, "entrada cumprimenta a Vila")
                    check(LINK_CENTRO in bots[0].texto, "entrada manda o link")
                    check("até às 19h." in bots[0].texto, "entrada diz ate 19h")
                with patch(
                    "produtos.atendimento_whatsapp_util.timezone.localtime",
                    side_effect=_congelar(quando(2026, 12, 5, 17, 30)),
                ):
                    processar_entrada(
                        jid="5513999000171@s.whatsapp.net",
                        texto="1",
                        nome="Ana",
                        wa_id="ensaio-aviso-centro-sab",
                    )
                centro = WhatsAppMensagemAgro.objects.filter(
                    conversa__jid="5513999000171@s.whatsapp.net",
                    direcao="bot",
                )
                textos = " ".join(m.texto for m in centro)
                check(centro.count() == 1, "entrada Centro sabado uma mensagem")
                check(LINK_CENTRO not in textos, "entrada Centro sabado sem link")
                check("17h" in textos, "entrada Centro sabado horario")
            transaction.set_rollback(True)
    except Exception as exc:
        FAILS.append("entrada: " + type(exc).__name__)
        print("FAIL entrada", type(exc).__name__, str(exc)[:200])
        return
    check(WhatsAppConversaAgro.objects.count() == antes, "rollback nao gravou conversa")


if __name__ == "__main__":
    raise SystemExit(main())
