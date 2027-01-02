"""Testes — atendimento WhatsApp (bot Vila/Centro)."""
from __future__ import annotations

from datetime import datetime
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import Client, SimpleTestCase, TestCase, TransactionTestCase
from django.urls import reverse
from django.utils import timezone

from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT, fora_do_horario
from produtos.atendimento_whatsapp_util import interpretar_loja, processar_entrada
from produtos.models import WhatsAppConversaAgro, WhatsAppMensagemAgro


class BotConfigPadraoTests(SimpleTestCase):
    def test_horario_e_mensagens(self):
        self.assertTrue(BOT_DEFAULT["horario_ativo"])
        self.assertFalse(BOT_DEFAULT["ainda_atende_fora"])
        self.assertTrue(BOT_DEFAULT["aviso_fora_ligado"])
        self.assertTrue(BOT_DEFAULT["separar_lojas"])
        self.assertTrue(BOT_DEFAULT["enviar_boas_vindas"])
        self.assertTrue(BOT_DEFAULT["ausencia_ligada"])
        domingo = timezone.make_aware(datetime(2026, 9, 6, 10, 0, 0))
        self.assertTrue(fora_do_horario(BOT_DEFAULT, domingo))
        segunda = timezone.make_aware(datetime(2026, 9, 7, 10, 0, 0))
        self.assertFalse(fora_do_horario(BOT_DEFAULT, segunda))

    def test_horario_por_dia_sabado_diferente(self):
        import copy

        cfg = copy.deepcopy(BOT_DEFAULT)
        cfg["horario_por_dia"]["6"] = {"ativo": True, "ini": "08:00", "fim": "12:00"}
        # 2026-09-05 = sábado
        sab_11 = timezone.make_aware(datetime(2026, 9, 5, 11, 0, 0))
        sab_13 = timezone.make_aware(datetime(2026, 9, 5, 13, 0, 0))
        seg_13 = timezone.make_aware(datetime(2026, 9, 7, 13, 0, 0))
        self.assertFalse(fora_do_horario(cfg, sab_11))
        self.assertTrue(fora_do_horario(cfg, sab_13))
        self.assertFalse(fora_do_horario(cfg, seg_13))

    def test_horario_legado_vira_por_dia(self):
        from produtos.atendimento_whatsapp_bot_config import _merge

        legado = {
            "horario_ini": "09:00",
            "horario_fim": "17:00",
            "horario_dias": [1, 2, 3, 4, 5],
        }
        m = _merge(BOT_DEFAULT, legado)
        self.assertFalse(m["horario_por_dia"]["0"]["ativo"])
        self.assertFalse(m["horario_por_dia"]["6"]["ativo"])
        self.assertTrue(m["horario_por_dia"]["1"]["ativo"])
        self.assertEqual(m["horario_por_dia"]["1"]["ini"], "09:00")
        self.assertEqual(m["horario_por_dia"]["1"]["fim"], "17:00")
        self.assertEqual(m["horario_dias"], [1, 2, 3, 4, 5])

    def test_config_antiga_continua_seg_sab_08_18(self):
        from produtos.atendimento_whatsapp_bot_config import _merge, cfg_da_loja

        antigo = {
            "horario_ativo": True,
            "horario_ini": "08:00",
            "horario_fim": "18:00",
            "horario_dias": [1, 2, 3, 4, 5, 6],
            "msg_fora_horario": "Fora do expediente.",
            "bot_ligado": True,
            "atraso_resposta_seg": 2,
        }
        m = _merge(BOT_DEFAULT, antigo)
        self.assertEqual(m["por_loja"], {})
        seg_10 = timezone.make_aware(datetime(2026, 9, 7, 10, 0, 0))
        sab_17 = timezone.make_aware(datetime(2026, 9, 5, 17, 0, 0))
        dom = timezone.make_aware(datetime(2026, 9, 6, 10, 0, 0))
        for loja in ("centro", "vila", "pendente"):
            c = cfg_da_loja(m, loja)
            self.assertFalse(fora_do_horario(c, seg_10))
            self.assertFalse(fora_do_horario(c, sab_17))
            self.assertTrue(fora_do_horario(c, dom))
            self.assertEqual(c["msg_fora_horario"], "Fora do expediente.")

    def test_salvar_uma_loja_nao_apaga_a_outra(self):
        import copy

        from produtos.atendimento_whatsapp_bot_config import _merge, cfg_da_loja, juntar_por_loja

        vila_h = copy.deepcopy(BOT_DEFAULT["horario_por_dia"])
        vila_h["6"] = {"ativo": True, "ini": "08:00", "fim": "12:00"}
        primeiro = _merge(
            BOT_DEFAULT,
            {
                "horario_por_dia": BOT_DEFAULT["horario_por_dia"],
                "msg_fora_horario": "Fora geral.",
                "bot_ligado": True,
                "atraso_resposta_seg": 4,
                "por_loja": {
                    "vila": {
                        "horario_por_dia": vila_h,
                        "msg_fora_horario": "VILA FORA",
                        "msg_ausencia": "VILA OCUPADA",
                    }
                },
            },
        )
        sab = timezone.make_aware(datetime(2026, 9, 5, 13, 0, 0))
        self.assertTrue(fora_do_horario(cfg_da_loja(primeiro, "vila"), sab))
        self.assertFalse(fora_do_horario(cfg_da_loja(primeiro, "centro"), sab))
        self.assertEqual(cfg_da_loja(primeiro, "vila")["msg_fora_horario"], "VILA FORA")
        self.assertEqual(cfg_da_loja(primeiro, "centro")["msg_fora_horario"], "Fora geral.")
        self.assertNotIn("bot_ligado", primeiro["por_loja"]["vila"])
        segundo = _merge(
            BOT_DEFAULT,
            {
                "horario_por_dia": primeiro["horario_por_dia"],
                "msg_fora_horario": primeiro["msg_fora_horario"],
                "bot_ligado": True,
                "atraso_resposta_seg": 4,
                "por_loja": juntar_por_loja(
                    primeiro["por_loja"],
                    {"centro": {"msg_ausencia": "CENTRO OCUPADO", "horario_ativo": True}},
                ),
            },
        )
        self.assertEqual(segundo["por_loja"]["vila"]["msg_fora_horario"], "VILA FORA")
        self.assertEqual(segundo["por_loja"]["centro"]["msg_ausencia"], "CENTRO OCUPADO")
        self.assertEqual(segundo["horario_por_dia"]["6"]["fim"], "18:00")

    def test_html_bot_escolhe_loja(self):
        from pathlib import Path

        from django.conf import settings

        html = Path(settings.BASE_DIR, "produtos/templates/produtos/_wa_bot_painel.html").read_text(
            encoding="utf-8"
        )
        js = Path(settings.BASE_DIR, "produtos/static/produtos/js/atendimento_whatsapp_bot.js").read_text(
            encoding="utf-8"
        )
        self.assertIn('data-loja="centro"', html)
        self.assertIn('data-loja="vila"', html)
        self.assertIn("número inteiro", html)
        self.assertIn('data-loja-col="vila"', html)
        self.assertIn("POR_LOJA", js)


def _dt(y, m, d, hh, mm=0):
    return timezone.make_aware(datetime(y, m, d, hh, mm, 0))


class AvisoForaLojaTests(SimpleTestCase):
    """Aviso usa o horário salvo de cada loja. Especial só Vila com Centro aberto."""

    def setUp(self):
        from produtos.atendimento_whatsapp_bot_config import _merge

        # Como o ensaio gravou: um horário só (o da Vila) e o texto fixo antigo.
        self.cfg = _merge(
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

    def _txt(self, loja, quando):
        from produtos.atendimento_whatsapp_bot_config import aviso_fora_da_conversa

        return aviso_fora_da_conversa(self.cfg, loja, quando) or ""

    def test_horario_salvo_da_vila_e_centro_padrao(self):
        self.assertEqual(self.cfg["horario_por_dia_vila"]["1"]["fim"], "18:00")
        self.assertFalse(self.cfg["horario_por_dia_vila"]["0"]["ativo"])
        self.assertEqual(self.cfg["horario_por_dia_centro"]["1"]["fim"], "19:00")
        self.assertEqual(self.cfg["horario_por_dia_centro"]["6"]["fim"], "17:00")
        self.assertEqual(self.cfg["horario_por_dia_centro"]["0"]["ini"], "09:00")
        self.assertEqual(self.cfg["horario_por_dia_centro"]["0"]["fim"], "13:00")

    def test_cenarios(self):
        from produtos.atendimento_whatsapp_bot_config import LINK_CENTRO

        casos = {
            "vila_semana_18": self._txt("vila", _dt(2026, 12, 8, 18, 30)),
            "vila_domingo_centro": self._txt("vila", _dt(2026, 12, 6, 10, 0)),
            "vila_depois_19": self._txt("vila", _dt(2026, 12, 8, 19, 30)),
            "vila_sabado_depois_18": self._txt("vila", _dt(2026, 12, 5, 18, 30)),
            "vila_domingo_fora": self._txt("vila", _dt(2026, 12, 6, 14, 0)),
            "vila_antes_8": self._txt("vila", _dt(2026, 12, 8, 7, 30)),
            "centro_depois_19": self._txt("centro", _dt(2026, 12, 8, 19, 30)),
            "centro_sabado_depois_17": self._txt("centro", _dt(2026, 12, 5, 17, 30)),
            "centro_domingo_depois_13": self._txt("centro", _dt(2026, 12, 6, 14, 0)),
            "centro_antes_abrir": self._txt("centro", _dt(2026, 12, 8, 7, 30)),
        }
        especial = casos["vila_semana_18"]
        self.assertIn(LINK_CENTRO, especial)
        self.assertIn("até às 19h.", especial)
        self.assertIn("*Horário*", especial)
        self.assertIn("• Hoje: 8h às 18h\n• Próximo dia: 8h às 18h", especial)
        self.assertNotIn(" • ", especial)
        self.assertNotIn("Segunda a sábado", especial)
        self.assertIn("\n\n🔔 ", especial)
        self.assertIn("\n\n💬 ", especial)
        self.assertIn("\n\n📍 ", especial)
        self.assertNotIn("seg–sáb", especial)
        self.assertNotIn("Deixe sua mensagem", especial)

        domingo = casos["vila_domingo_centro"]
        self.assertIn(LINK_CENTRO, domingo)
        self.assertIn("até às 13h.", domingo)
        self.assertIn("• Hoje: fechado", domingo)
        self.assertIn("• Próximo dia: 8h às 18h", domingo)
        self.assertIn("*Horário*", domingo)

        for chave in (
            "vila_depois_19",
            "vila_sabado_depois_18",
            "vila_domingo_fora",
            "centro_depois_19",
            "centro_sabado_depois_17",
            "centro_domingo_depois_13",
        ):
            self.assertNotIn(LINK_CENTRO, casos[chave], chave)
            self.assertIn("fora do horário", casos[chave], chave)
            self.assertIn("\n\n🔔 ", casos[chave], chave)
            self.assertIn("\n\n💬 ", casos[chave], chave)
            self.assertNotIn("📍", casos[chave], chave)

        self.assertIn("• Hoje: 8h às 18h\n• Próximo dia: 8h às 18h", casos["vila_depois_19"])
        self.assertIn("• Hoje: 8h às 18h\n• Próximo dia: 8h às 18h", casos["vila_sabado_depois_18"])
        self.assertNotIn("fechado", casos["vila_sabado_depois_18"])
        self.assertIn("• Hoje: fechado\n• Próximo dia: 8h às 18h", casos["vila_domingo_fora"])
        self.assertEqual(casos["vila_domingo_fora"], self._txt("vila", _dt(2026, 12, 6, 8, 30)))
        self.assertIn("• Hoje: 8h às 18h\n• Próximo dia: 8h às 18h", casos["vila_antes_8"])
        self.assertIn("fora do horário", casos["vila_antes_8"])
        self.assertNotIn(LINK_CENTRO, casos["vila_antes_8"])
        self.assertIn("• Hoje: 8h às 19h\n• Próximo dia: 8h às 19h", casos["centro_depois_19"])
        self.assertIn("• Hoje: 8h às 17h\n• Próximo dia: 9h às 13h", casos["centro_sabado_depois_17"])
        self.assertNotIn("Vila", casos["centro_sabado_depois_17"])
        self.assertIn("• Hoje: 9h às 13h\n• Próximo dia: 8h às 19h", casos["centro_domingo_depois_13"])
        self.assertIn("• Hoje: 8h às 19h\n• Próximo dia: 8h às 19h", casos["centro_antes_abrir"])
        self.assertIn("• Hoje: 9h às 13h", self._txt("centro", _dt(2026, 12, 6, 8, 30)))

        self.assertEqual(self._txt("vila", _dt(2026, 12, 5, 17, 30)), "")
        self.assertEqual(self._txt("centro", _dt(2026, 12, 8, 18, 30)), "")
        self.assertEqual(self._txt("centro", _dt(2026, 12, 6, 10, 0)), "")

    def test_fim_salvo_entra_no_texto(self):
        from produtos.atendimento_whatsapp_bot_config import _merge, aviso_fora_da_conversa

        centro = {
            str(d): {"ativo": True, "ini": "08:00", "fim": "19:30"} for d in range(1, 6)
        }
        centro["0"] = {"ativo": True, "ini": "09:00", "fim": "13:00"}
        centro["6"] = {"ativo": True, "ini": "08:00", "fim": "17:00"}
        cfg = _merge(BOT_DEFAULT, {"horario_por_dia_centro": centro})
        txt = aviso_fora_da_conversa(cfg, "vila", _dt(2026, 12, 8, 18, 30))
        self.assertIn("até às 19h30.", txt)
        self.assertIn("https://sistvale.com.br/centro", txt)

    def test_cada_situacao_tem_texto_proprio(self):
        from produtos.atendimento_whatsapp_bot_config import (
            _merge,
            aviso_fora_da_conversa,
            textos_aviso_para_tela,
        )

        cfg = _merge(
            BOT_DEFAULT,
            {
                "msg_fora_horario_centro": "FORA {loja}\n{horarios}",
                "msg_antes_abrir_centro": "ANTES {loja}\n{horarios}",
                "msg_vila_centro_aberto": "ESPECIAL até às {fecha}\n{horarios}",
            },
        )
        fora = aviso_fora_da_conversa(cfg, "centro", _dt(2026, 12, 8, 19, 30))
        antes = aviso_fora_da_conversa(cfg, "centro", _dt(2026, 12, 8, 7, 30))
        self.assertTrue(fora.startswith("FORA "))
        self.assertIn("\n8h às 19h\n8h às 19h", fora)
        self.assertTrue(antes.startswith("ANTES "))
        self.assertIn("\n8h às 19h\n8h às 19h", antes)
        vila_antes = aviso_fora_da_conversa(cfg, "vila", _dt(2026, 12, 8, 7, 30))
        self.assertIn("fora do horário", vila_antes)
        self.assertNotIn("ESPECIAL", vila_antes)
        especial = aviso_fora_da_conversa(cfg, "vila", _dt(2026, 12, 8, 18, 30))
        self.assertTrue(especial.startswith("ESPECIAL até às 19h"))
        self.assertIn("\n8h às 18h\n8h às 18h", especial)
        tela = textos_aviso_para_tela({})
        self.assertIn("{horarioatual}", tela["msg_antes_abrir_centro"])
        self.assertIn("{horariodiaseguinte}", tela["msg_antes_abrir_centro"])
        self.assertIn("https://sistvale.com.br/centro", tela["msg_vila_centro_aberto"])
        self.assertIn("{fecha}", tela["msg_vila_centro_aberto"])

    def test_variavel_por_dia_e_proximo_pula_fechado(self):
        from produtos.atendimento_whatsapp_bot_config import aviso_fora_da_conversa

        txt = aviso_fora_da_conversa(
            {
                **BOT_DEFAULT,
                "msg_fora_horario_vila": (
                    "{horariosegundafeira}|{horariodomingo}|{horarioatual}|{horariodiaseguinte}"
                ),
            },
            "vila",
            _dt(2026, 12, 5, 18, 30),
        )
        self.assertEqual(txt, "8h às 18h|fechado|8h às 18h|8h às 18h")

    def test_feriado_nao_fecha_sozinho_e_escolha_entra_no_texto(self):
        from datetime import datetime

        from produtos.atendimento_whatsapp_bot_config import (
            FERIADOS_2026,
            _combinar_feriados,
            _merge,
            aviso_fora_da_conversa,
            calendario_feriados,
            feriados_do_ano,
            textos_aviso_para_tela,
        )

        datas = [item[0] for item in FERIADOS_2026]
        self.assertEqual(len(datas), 24)
        self.assertIn(("2026-01-01", "Feriado nacional", "Confraternização Universal"), FERIADOS_2026)
        self.assertIn(("2026-07-09", "Feriado estadual", "Data Magna do Estado de São Paulo"), FERIADOS_2026)
        self.assertIn(("2026-12-08", "Feriado municipal", "Nossa Senhora da Conceição"), FERIADOS_2026)
        self.assertIn(("2026-02-17", "Ponto facultativo", "Carnaval"), FERIADOS_2026)
        self.assertIn(("2026-04-03", "Feriado nacional", "Paixão de Cristo"), FERIADOS_2026)
        self.assertIn(("2026-06-04", "Ponto facultativo", "Corpus Christi"), FERIADOS_2026)
        ano_2027 = [item[0] for item in feriados_do_ano(2027)]
        self.assertEqual(len(ano_2027), 14)
        self.assertIn("2027-01-01", ano_2027)
        self.assertIn("2027-03-26", ano_2027)
        self.assertIn("2027-05-27", ano_2027)
        self.assertNotIn("2027-02-17", ano_2027)
        self.assertNotIn("2027-01-02", ano_2027)
        self.assertNotIn("2027-12-07", ano_2027)
        novembro = [item[0] for item in calendario_feriados(datetime(2026, 11, 1, 10, 0))]
        self.assertEqual(novembro[0], "2026-01-01")
        self.assertEqual(novembro[-1], "2026-12-25")
        self.assertNotIn("2027-01-01", novembro)
        dezembro = [item[0] for item in calendario_feriados(datetime(2026, 12, 7, 10, 0))]
        self.assertIn("2026-02-17", dezembro)
        self.assertIn("2027-01-01", dezembro)
        self.assertIn("2027-03-26", dezembro)
        self.assertNotIn("2027-02-17", dezembro)
        janeiro = [item[0] for item in calendario_feriados(datetime(2027, 1, 10, 10, 0))]
        self.assertEqual(len(janeiro), 14)
        self.assertNotIn("2026-12-25", janeiro)
        self.assertIn("2027-12-25", janeiro)
        self.assertEqual(self._txt("centro", _dt(2026, 1, 1, 10, 0)), "")
        self.assertEqual(self._txt("vila", _dt(2026, 9, 7, 10, 0)), "")

        cfg = _merge(
            BOT_DEFAULT,
            {
                "feriados_vila": {
                    "2026-12-08": {"modo": "aberto"},
                    "2026-12-07": {"modo": "fechado"},
                    "2026-12-08b": {"modo": "fechado"},
                    "2026-01-03": {"modo": "fechado"},
                    "2027-02-17": {"modo": "fechado"},
                },
                "feriados_centro": {
                    "2026-07-10": {"modo": "outro", "ini": "10:00", "fim": "12:00"},
                },
            },
        )
        self.assertEqual(cfg["feriados_vila"], {"2026-12-07": {"modo": "fechado"}})
        self.assertEqual(aviso_fora_da_conversa(cfg, "vila", _dt(2026, 12, 8, 10, 0)), None)
        fechou = aviso_fora_da_conversa(cfg, "vila", _dt(2026, 12, 7, 10, 0)) or ""
        self.assertIn("https://sistvale.com.br/centro", fechou)
        self.assertIn("• Hoje: fechado", fechou)
        self.assertIn("• Próximo dia: 8h às 18h", fechou)
        self.assertEqual(aviso_fora_da_conversa(cfg, "centro", _dt(2026, 7, 10, 11, 0)), None)
        outro = aviso_fora_da_conversa(cfg, "centro", _dt(2026, 7, 10, 13, 0)) or ""
        self.assertIn("• Hoje: 10h às 12h", outro)
        self.assertIn("• Próximo dia: 8h às 17h", outro)
        pula = _merge(
            BOT_DEFAULT,
            {
                "feriados_vila": {
                    "2026-12-07": {"modo": "fechado"},
                    "2026-12-08": {"modo": "outro", "ini": "09:00", "fim": "12:00"},
                },
            },
        )
        sabado = aviso_fora_da_conversa(pula, "vila", _dt(2026, 12, 5, 18, 30)) or ""
        self.assertIn("• Hoje: 8h às 18h\n• Próximo dia: 9h às 12h", sabado)
        tela = textos_aviso_para_tela(cfg, datetime(2026, 11, 2, 10, 0))
        self.assertEqual(len(tela["feriados_calendario"]), 24)
        self.assertEqual(tela["feriados_calendario"][0]["data"], "2026-01-01")
        tela_dez = textos_aviso_para_tela(cfg, datetime(2026, 12, 7, 10, 0))
        self.assertGreater(len(tela_dez["feriados_calendario"]), 24)
        guardada = _combinar_feriados(
            {
                "2026-12-25": {"modo": "fechado"},
                "2027-01-01": {"modo": "outro", "ini": "10:00", "fim": "12:00"},
            },
            {"2027-04-21": {"modo": "fechado"}},
            set(janeiro),
        )
        self.assertEqual(guardada["2026-12-25"]["modo"], "fechado")
        self.assertNotIn("2027-01-01", guardada)
        self.assertEqual(guardada["2027-04-21"]["modo"], "fechado")


class InterpretarLojaTests(SimpleTestCase):
    def test_centro_e_vila(self):
        self.assertEqual(interpretar_loja("1"), "centro")
        self.assertEqual(interpretar_loja("Centro"), "centro")
        self.assertEqual(interpretar_loja("2"), "vila")
        self.assertEqual(interpretar_loja("vila elias"), "vila")
        self.assertEqual(interpretar_loja("oi"), "")


class BotRoteamentoTests(TestCase):
    def test_menu_depois_escolha(self):
        m, err = processar_entrada(jid="5513999999999@s.whatsapp.net", texto="Oi", nome="Ana")
        self.assertEqual(err, "")
        self.assertIsNotNone(m)
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "pendente")
        self.assertTrue(conv.menu_enviado)
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(direcao="bot", pendente_envio=True).count(), 1)

        processar_entrada(jid="5513999999999@s.whatsapp.net", texto="2")
        conv.refresh_from_db()
        self.assertEqual(conv.loja, "vila")
        bots = list(WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id"))
        self.assertGreaterEqual(len(bots), 2)
        self.assertIn("Vila", bots[-1].texto)

    def test_eco_do_zap_nao_duplica(self):
        processar_entrada(jid="5513999111222@s.whatsapp.net", texto="1", nome="Ana")
        conv = WhatsAppConversaAgro.objects.get()
        from produtos.atendimento_whatsapp_util import enviar_loja

        enviar_loja(conversa_id=conv.pk, texto="oi", autor="Renan")
        n = WhatsAppMensagemAgro.objects.filter(texto="oi").count()
        _m, err = processar_entrada(
            jid="5513999111222@s.whatsapp.net",
            texto="oi",
            de_mim=True,
            wa_id="eco-oi-1",
        )
        self.assertEqual(err, "duplicada")
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(texto="oi").count(), n)
        conv.refresh_from_db()
        self.assertEqual(conv.loja, "centro")

    def test_resposta_fora_do_zap_vai_para_centro(self):
        processar_entrada(jid="5513999222333@s.whatsapp.net", texto="Oi", nome="Bia")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "pendente")
        processar_entrada(
            jid="5513999222333@s.whatsapp.net",
            texto="pode retirar",
            de_mim=True,
            wa_id="fora-1",
        )
        conv.refresh_from_db()
        self.assertEqual(conv.loja, "centro")

    def test_resposta_fora_nao_muda_quem_ja_tem_loja(self):
        processar_entrada(jid="5513999444555@s.whatsapp.net", texto="Oi", nome="Duda")
        processar_entrada(jid="5513999444555@s.whatsapp.net", texto="2")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "vila")
        processar_entrada(
            jid="5513999444555@s.whatsapp.net",
            texto="no celular",
            de_mim=True,
            wa_id="fora-vila",
        )
        conv.refresh_from_db()
        self.assertEqual(conv.loja, "vila")

    def test_painel_fica_com_cliente_sem_loja(self):
        from produtos.atendimento_whatsapp_util import enviar_loja

        processar_entrada(jid="5513999555666@s.whatsapp.net", texto="Oi", nome="Eva")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "pendente")
        ok, err = enviar_loja(
            conversa_id=conv.pk,
            texto="é a vila",
            autor="Renan",
            loja_painel="vila",
        )
        self.assertEqual(err, "")
        self.assertIsNotNone(ok)
        conv.refresh_from_db()
        self.assertEqual(conv.loja, "vila")

    def test_aba_centro_mostra_quem_nao_tem_loja(self):
        from produtos.atendimento_whatsapp_util import listar_conversas

        processar_entrada(jid="5513999666777@s.whatsapp.net", texto="Oi", nome="Fábio")
        ids = [c["id"] for c in listar_conversas(loja="centro")]
        conv = WhatsAppConversaAgro.objects.get()
        self.assertIn(conv.pk, ids)
        self.assertEqual(conv.loja, "pendente")

    def test_vila_respondida_no_painel_nao_muda(self):
        from produtos.atendimento_whatsapp_util import enviar_loja

        processar_entrada(jid="5513999333444@s.whatsapp.net", texto="Oi", nome="Caio")
        processar_entrada(jid="5513999333444@s.whatsapp.net", texto="2")
        conv = WhatsAppConversaAgro.objects.get()
        ok, err = enviar_loja(conversa_id=conv.pk, texto="já separei", autor="Renan")
        self.assertEqual(err, "")
        self.assertIsNotNone(ok)
        processar_entrada(
            jid="5513999333444@s.whatsapp.net",
            texto="mando outra coisa",
            de_mim=True,
            wa_id="fora-2",
        )
        conv.refresh_from_db()
        self.assertEqual(conv.loja, "vila")

    def test_ja_diz_centro_na_primeira(self):
        processar_entrada(jid="5513888888888@s.whatsapp.net", texto="quero o centro")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "centro")

    def test_status_zap_nao_vira_conversa(self):
        m, err = processar_entrada(
            jid="status@broadcast",
            texto="Almoço diferente hoje",
            nome="Rafa",
            telefone="5547999999999",
            wa_id="status-1",
        )
        self.assertIsNone(m)
        self.assertEqual(err, "ignorado")
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 0)

    def test_status_salva_separado(self):
        from produtos.atendimento_whatsapp_util import listar_status, processar_status
        from produtos.models import WhatsAppStatusAgro

        st, err = processar_status(
            jid="5513999000888@s.whatsapp.net",
            texto="Bom dia loja",
            nome="Ana Status",
            wa_id="st-ana-1",
            tipo_midia="text",
        )
        self.assertEqual(err, "")
        self.assertIsNotNone(st)
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 0)
        self.assertEqual(WhatsAppStatusAgro.objects.count(), 1)
        rows = listar_status()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["nome"], "Ana Status")
        self.assertEqual(len(rows[0]["itens"]), 1)
        self.assertEqual(rows[0]["itens"][0]["texto"], "Bom dia loja")

    def test_vila_na_janela_do_centro_uma_mensagem_com_link(self):
        from unittest.mock import patch

        tarde = timezone.make_aware(datetime(2026, 12, 8, 18, 30, 0))
        original = timezone.localtime

        def _local(dt=None):
            if dt is None:
                return tarde
            return original(dt)

        with patch("produtos.atendimento_whatsapp_util.timezone.localtime", side_effect=_local):
            processar_entrada(jid="5513999000181@s.whatsapp.net", texto="2", nome="Ana")
        bots = list(WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id"))
        self.assertEqual(len(bots), 1)
        self.assertIn("https://sistvale.com.br/centro", bots[0].texto)
        self.assertIn("até às 19h.", bots[0].texto)
        self.assertIn("Vila Elias", bots[0].texto)
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "vila")

    def test_centro_sabado_aviso_normal_sem_link(self):
        from unittest.mock import patch

        sab = timezone.make_aware(datetime(2026, 12, 5, 17, 30, 0))
        original = timezone.localtime

        def _local(dt=None):
            if dt is None:
                return sab
            return original(dt)

        with patch("produtos.atendimento_whatsapp_util.timezone.localtime", side_effect=_local):
            processar_entrada(jid="5513999000171@s.whatsapp.net", texto="1", nome="Ana")
        bots = list(WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id"))
        self.assertEqual(len(bots), 1)
        self.assertIn("fora do horário", bots[0].texto.lower())
        self.assertIn("17h", bots[0].texto)
        self.assertNotIn("sistvale.com.br/centro", bots[0].texto)
        self.assertNotIn("Vila", bots[0].texto)
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "centro")

    def test_vila_sabado_17h_nao_avisa(self):
        from unittest.mock import patch

        sab = timezone.make_aware(datetime(2026, 12, 5, 17, 30, 0))
        original = timezone.localtime

        def _local(dt=None):
            if dt is None:
                return sab
            return original(dt)

        with patch("produtos.atendimento_whatsapp_util.timezone.localtime", side_effect=_local):
            processar_entrada(jid="5513999000172@s.whatsapp.net", texto="2", nome="Ana")
        textos = " ".join(m.texto for m in WhatsAppMensagemAgro.objects.filter(direcao="bot"))
        self.assertNotIn("fora do horário", textos.lower())
        self.assertNotIn("sistvale.com.br/centro", textos)
        self.assertIn("Vila", textos)


class ConsultaFiadoWhatsAppTests(TestCase):
    def test_fiado_pelo_zap(self):
        from datetime import date
        from decimal import Decimal

        from produtos.models import ClienteAgro, FiadoTituloAgro

        cli = ClienteAgro.objects.create(nome="Maria Zap", whatsapp="13988887777")
        FiadoTituloAgro.objects.create(
            chave_unica="test-wa-fiado-1",
            cliente_agro=cli,
            cliente_nome="Maria Zap",
            vencimento=date(2026, 9, 15),
            valor_bruto=Decimal("80.50"),
            valor_pago=Decimal("0"),
        )
        processar_entrada(jid="5513988887777@s.whatsapp.net", texto="fiado")
        bots = list(WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id"))
        self.assertGreaterEqual(len(bots), 1)
        self.assertIn("80,50", bots[0].texto.replace(".", ","))
        self.assertIn("Maria", bots[0].texto)
        self.assertIn("Fiado", bots[0].texto)

    def test_fiado_sem_cadastro(self):
        processar_entrada(jid="5513999000111@s.whatsapp.net", texto="quanto eu devo")
        bot = WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id").first()
        self.assertIsNotNone(bot)
        self.assertIn("Não achamos cadastro", bot.texto)

    def test_fiado_fora_do_horario(self):
        from unittest.mock import patch

        with patch("produtos.atendimento_whatsapp_bot_config.fora_do_horario", return_value=True):
            processar_entrada(jid="5513999000111@s.whatsapp.net", texto="fiado")
        bot = WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id").last()
        self.assertIsNotNone(bot)
        self.assertNotIn("fora do horário", bot.texto.lower())
        self.assertTrue("cadastro" in bot.texto.lower() or "fiado" in bot.texto.lower())

    def test_horario_desligado_nao_avisa(self):
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

        cfg = dict(BOT_DEFAULT)
        cfg["horario_ativo"] = False
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            processar_entrada(jid="5513999000333@s.whatsapp.net", texto="Oi")
        textos = " ".join(m.texto.lower() for m in WhatsAppMensagemAgro.objects.filter(direcao="bot"))
        self.assertNotIn("fora do horário", textos)

    def test_aviso_fora_respeita_intervalo(self):
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

        cfg = dict(BOT_DEFAULT)
        cfg["aviso_fora_minutos"] = 60
        cfg["ainda_atende_fora"] = False
        tarde = timezone.make_aware(datetime(2026, 12, 8, 20, 0, 0))
        original = timezone.localtime

        def _local(dt=None):
            if dt is None:
                return tarde
            return original(dt)

        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            with patch("produtos.atendimento_whatsapp_util.timezone.localtime", side_effect=_local):
                processar_entrada(jid="5513999000666@s.whatsapp.net", texto="Oi", wa_id="fora-1")
                processar_entrada(jid="5513999000666@s.whatsapp.net", texto="Oi de novo", wa_id="fora-2")
        bots = list(WhatsAppMensagemAgro.objects.filter(direcao="bot"))
        self.assertEqual(len(bots), 1)
        self.assertNotIn("sistvale.com.br/centro", bots[0].texto)
        self.assertIn("fora do horário", bots[0].texto.lower())

    def test_saudacao_sem_separar_lojas(self):
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

        cfg = dict(BOT_DEFAULT)
        cfg["separar_lojas"] = False
        cfg["horario_ativo"] = False
        cfg["enviar_boas_vindas"] = True
        cfg["msg_boas_vindas"] = "Oi da {empresa}"
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            processar_entrada(jid="5513999000777@s.whatsapp.net", texto="Oi", nome="Ana")
        textos = " ".join(m.texto for m in WhatsAppMensagemAgro.objects.filter(direcao="bot"))
        self.assertIn("GM Agro", textos)
        self.assertNotIn("Responda *1*", textos)

    def test_nome_olha_perfil_primeiro(self):
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT
        from produtos.models import ClienteAgro

        ClienteAgro.objects.create(nome="Maria Cadastro", whatsapp="13988887777")
        cfg = dict(BOT_DEFAULT)
        cfg["nome_fontes"] = "perfil,cadastro,agenda,telefone"
        cfg["horario_ativo"] = False
        cfg["separar_lojas"] = False
        cfg["enviar_boas_vindas"] = False
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            processar_entrada(jid="5513988887777@s.whatsapp.net", texto="Oi", nome="ZapNome")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.nome, "ZapNome")
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

        cfg = dict(BOT_DEFAULT)
        cfg["aviso_fora_ligado"] = False
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            with patch("produtos.atendimento_whatsapp_bot_config.fora_do_horario", return_value=True):
                processar_entrada(jid="5513999000444@s.whatsapp.net", texto="Oi")
        textos = " ".join(m.texto.lower() for m in WhatsAppMensagemAgro.objects.filter(direcao="bot"))
        self.assertNotIn("fora do horário", textos)

    def test_sem_separar_lojas(self):
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT

        cfg = dict(BOT_DEFAULT)
        cfg["separar_lojas"] = False
        cfg["horario_ativo"] = False
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            processar_entrada(jid="5513999000555@s.whatsapp.net", texto="Oi")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "centro")
        textos = " ".join(m.texto.lower() for m in WhatsAppMensagemAgro.objects.filter(direcao="bot"))
        self.assertNotIn("responda *1*", textos)

    def test_salvar_desliga_flags(self):
        from produtos.atendimento_whatsapp_bot_config import carregar_bot, salvar_bot

        salvar_bot(
            {
                "horario_ativo": False,
                "aviso_fora_ligado": False,
                "separar_lojas": False,
                "ausencia_ligada": False,
            }
        )
        b = carregar_bot()
        self.assertFalse(b["horario_ativo"])
        self.assertFalse(b["aviso_fora_ligado"])
        self.assertFalse(b["separar_lojas"])
        self.assertFalse(b["ausencia_ligada"])

    def test_nome_do_cadastro(self):
        from produtos.models import ClienteAgro

        ClienteAgro.objects.create(nome="Maria Cadastro", whatsapp="13988887777")
        processar_entrada(jid="5513988887777@s.whatsapp.net", texto="Oi", nome="ZapNome")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.nome, "Maria Cadastro")

    def test_lid_e_telefone_viram_um_chat(self):
        lid = "201812074319879@lid"
        processar_entrada(jid=lid, texto="Oi", nome="Renan", wa_id="lid-1")
        processar_entrada(
            jid="5513997851403@s.whatsapp.net",
            texto="Oi de novo",
            nome="Renan",
            wa_id="pn-1",
            telefone="5513997851403",
            jid_lid=lid,
        )
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 1)
        conv = WhatsAppConversaAgro.objects.get()
        self.assertTrue(conv.jid.endswith("@s.whatsapp.net"))
        self.assertEqual(conv.jid_lid, lid)
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(conversa=conv, direcao="in").count(), 2)

    def test_fiado_pelo_lid_depois_do_numero(self):
        from produtos.models import ClienteAgro

        ClienteAgro.objects.create(nome="Renan Hinnen", whatsapp="13997851403")
        lid = "201812074319879@lid"
        processar_entrada(jid=lid, texto="Oi", wa_id="lid-fiado-1")
        processar_entrada(
            jid=lid,
            texto="fiado",
            wa_id="lid-fiado-2",
            telefone="5513997851403",
            jid_lid=lid,
        )
        conv = WhatsAppConversaAgro.objects.get()
        self.assertIn("13997851403", conv.telefone or conv.jid)
        bot = WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id").last()
        self.assertIsNotNone(bot)
        self.assertNotIn("Não achamos cadastro", bot.texto)
        self.assertIn("Renan", bot.texto)

    def test_fiado_no_lid_com_chat_gemeo(self):
        from unittest.mock import patch

        from produtos.models import ClienteAgro

        ClienteAgro.objects.create(nome="Cliente Gemeo Cadastro", whatsapp="13990001403")
        lid = "999000111222333@lid"
        with patch("produtos.atendimento_whatsapp_util._mapa_lid_disco", return_value={}):
            processar_entrada(jid=lid, texto="Oi", nome="Cliente Gemeo", wa_id="gemeo-1")
            processar_entrada(
                jid="5513990001403@s.whatsapp.net",
                texto="Oi",
                nome="Cliente Gemeo Cadastro",
                wa_id="gemeo-2",
            )
            self.assertEqual(WhatsAppConversaAgro.objects.count(), 2)
            processar_entrada(jid=lid, texto="fiado", nome="Cliente Gemeo", wa_id="gemeo-3")
            self.assertEqual(WhatsAppConversaAgro.objects.count(), 2)
            bot = WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id").last()
            self.assertIsNotNone(bot)
            self.assertIn("Não achamos cadastro", bot.texto)
            processar_entrada(
                jid=lid,
                texto="Oi de novo",
                nome="Cliente Gemeo",
                wa_id="gemeo-4",
                telefone="5513990001403",
                jid_lid=lid,
            )
            self.assertEqual(WhatsAppConversaAgro.objects.count(), 1)
            processar_entrada(
                jid=lid,
                texto="quanto eu devo",
                nome="Cliente Gemeo",
                wa_id="gemeo-5",
                telefone="5513990001403",
                jid_lid=lid,
            )
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 1)
        conv = WhatsAppConversaAgro.objects.get()
        self.assertIn("13990001403", conv.telefone or conv.jid)
        bot = WhatsAppMensagemAgro.objects.filter(direcao="bot").order_by("id").last()
        self.assertIsNotNone(bot)
        self.assertNotIn("Não achamos cadastro", bot.texto)

    def test_pairing_numero_curto(self):
        from produtos.atendimento_whatsapp_util import pedir_codigo_pareamento

        p, err = pedir_codigo_pareamento("123")
        self.assertIsNone(p)
        self.assertTrue(err)

    def test_excluir_conversa(self):
        from produtos.atendimento_whatsapp_util import excluir_conversa

        processar_entrada(jid="5513999000222@s.whatsapp.net", texto="Oi")
        conv = WhatsAppConversaAgro.objects.get()
        ok, err = excluir_conversa(conv.pk)
        self.assertTrue(ok)
        self.assertEqual(err, "")
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 0)

    def test_excluir_todas_conversas(self):
        from produtos.atendimento_whatsapp_util import excluir_todas_conversas

        processar_entrada(jid="5513999000222@s.whatsapp.net", texto="Oi", wa_id="limpar-1")
        processar_entrada(jid="5513999000444@s.whatsapp.net", texto="Oi", wa_id="limpar-2")
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 2)
        n = excluir_todas_conversas()
        self.assertEqual(n, 2)
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 0)

    def test_mapa_lid_nao_cria_conversa_vazia(self):
        from produtos.atendimento_whatsapp_util import aplicar_mapa_lid, excluir_todas_conversas

        aplicar_mapa_lid({"201812074319879@lid": "5513997851403@s.whatsapp.net"})
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 0)
        processar_entrada(jid="5513997851403@s.whatsapp.net", texto="Oi", wa_id="mapa-1")
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 1)
        excluir_todas_conversas()
        aplicar_mapa_lid({"201812074319879@lid": "5513997851403@s.whatsapp.net"})
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 0)

    def test_apagar_mensagem_pendente_local(self):
        from produtos.atendimento_whatsapp_util import pedir_apagar_mensagem

        processar_entrada(jid="5513999000333@s.whatsapp.net", texto="Oi")
        conv = WhatsAppConversaAgro.objects.get()
        m = WhatsAppMensagemAgro.objects.create(
            conversa=conv,
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            texto="erro sem querer",
            pendente_envio=True,
            autor_nome="Loja",
        )
        ok, err = pedir_apagar_mensagem(m.pk)
        self.assertTrue(ok)
        self.assertEqual(err, "")
        m.refresh_from_db()
        self.assertTrue(m.apagada)
        self.assertFalse(m.pendente_envio)
        self.assertEqual(m.texto, "Mensagem apagada")

    def test_apagar_mensagem_cliente_bloqueado(self):
        from produtos.atendimento_whatsapp_util import pedir_apagar_mensagem

        processar_entrada(jid="5513999000444@s.whatsapp.net", texto="Oi cliente")
        m = WhatsAppMensagemAgro.objects.filter(direcao="in").first()
        ok, err = pedir_apagar_mensagem(m.pk)
        self.assertFalse(ok)
        self.assertIn("loja", err.lower())

    @patch("produtos.atendimento_whatsapp_util.zapi_modo_servico", return_value=True)
    @patch("produtos.atendimento_whatsapp_util._zapi_apagar_mensagem", return_value=(True, ""))
    def test_apagar_mensagem_zapi_nao_usa_ponte(self, mock_zapi, _modo):
        from produtos.atendimento_whatsapp_util import pedir_apagar_mensagem
        from produtos.models import WhatsAppPontePedidoAgro

        processar_entrada(jid="5513999000555@s.whatsapp.net", texto="Oi")
        conv = WhatsAppConversaAgro.objects.get()
        m = WhatsAppMensagemAgro.objects.create(
            conversa=conv,
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            texto="erro zapi",
            wa_id="01A1EA9883087E9EB1E0D7432E185E2B",
            autor_nome="Loja",
        )
        ok, err = pedir_apagar_mensagem(m.pk)
        self.assertTrue(ok)
        self.assertEqual(err, "")
        mock_zapi.assert_called_once()
        self.assertEqual(mock_zapi.call_args[0][0], "01A1EA9883087E9EB1E0D7432E185E2B")
        self.assertEqual(mock_zapi.call_args[0][1], "5513999000555")
        self.assertEqual(WhatsAppPontePedidoAgro.objects.count(), 0)
        m.refresh_from_db()
        self.assertTrue(m.apagada)
        self.assertEqual(m.texto, "Mensagem apagada")

    @patch("produtos.atendimento_whatsapp_util.zapi_modo_servico", return_value=True)
    @patch(
        "produtos.atendimento_whatsapp_util._zapi_apagar_mensagem",
        return_value=(False, "Z-API não apagou."),
    )
    def test_apagar_mensagem_zapi_falha_nao_marca(self, _mock_zapi, _modo):
        from produtos.atendimento_whatsapp_util import pedir_apagar_mensagem
        from produtos.models import WhatsAppPontePedidoAgro

        processar_entrada(jid="5513999000666@s.whatsapp.net", texto="Oi")
        conv = WhatsAppConversaAgro.objects.get()
        m = WhatsAppMensagemAgro.objects.create(
            conversa=conv,
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            texto="fica",
            wa_id="msgid-falha",
            autor_nome="Loja",
        )
        ok, err = pedir_apagar_mensagem(m.pk)
        self.assertFalse(ok)
        self.assertIn("Z-API", err)
        self.assertEqual(WhatsAppPontePedidoAgro.objects.count(), 0)
        m.refresh_from_db()
        self.assertFalse(m.apagada)
        self.assertEqual(m.texto, "fica")

    def test_apagar_zapi_usa_lid_quando_nao_tem_telefone(self):
        from produtos.atendimento_whatsapp_util import _telefone_apagar_zapi

        conv = WhatsAppConversaAgro(
            jid="201812074319879@lid",
            jid_lid="201812074319879@lid",
            telefone="",
        )
        self.assertEqual(_telefone_apagar_zapi(conv), "201812074319879@lid")


class ZapiApagarMensagemTests(SimpleTestCase):
    @patch("produtos.atendimento_whatsapp_util.zapi_cfg", return_value=("https://x", "canal1", "segredo", "55", "tok1"))
    @patch("produtos.atendimento_whatsapp_util.urllib.request.urlopen")
    def test_delete_manda_message_id_omni(self, mock_open, _cfg):
        from produtos.atendimento_whatsapp_util import _zapi_apagar_mensagem

        resp = mock_open.return_value.__enter__.return_value
        resp.read.return_value = b'{"value": true}'
        resp.status = 200
        ok, err = _zapi_apagar_mensagem("01ABC", "5511999999999")
        self.assertTrue(ok)
        self.assertEqual(err, "")
        req = mock_open.call_args[0][0]
        self.assertEqual(req.get_method(), "DELETE")
        self.assertIn("/channels/canal1/token/tok1/messages?", req.full_url)
        self.assertIn("messageId=01ABC", req.full_url)
        self.assertIn("phone=5511999999999", req.full_url)
        self.assertIn("owner=true", req.full_url)
        self.assertEqual(req.get_header("Authorization"), "Bearer segredo")


class UrlAtendimentoTests(TestCase):
    def setUp(self):
        User = get_user_model()
        self.user = User.objects.create_user("waop", password="x")
        self.client = Client()

    def test_pagina_pede_login(self):
        r = self.client.get(reverse("atendimento_whatsapp"))
        self.assertEqual(r.status_code, 302)

    def test_pagina_ok_logado(self):
        self.client.force_login(self.user)
        r = self.client.get(reverse("atendimento_whatsapp"))
        self.assertEqual(r.status_code, 200)

    def test_pagina_bot_ok_logado(self):
        self.client.force_login(self.user)
        r = self.client.get(reverse("atendimento_whatsapp_bot"))
        self.assertEqual(r.status_code, 200)

    def test_bridge_sem_token(self):
        r = self.client.post(
            reverse("api_atendimento_whatsapp_bridge_entrada"),
            data="{}",
            content_type="application/json",
        )
        self.assertEqual(r.status_code, 403)


class ChamarHistoricoWhatsAppTests(TestCase):
    def test_ignora_grupo_falso(self):
        m, err = processar_entrada(
            jid="120363162264887116@s.whatsapp.net",
            texto="Link de fofoca",
            wa_id="grp-1",
        )
        self.assertEqual(err, "ignorado")
        self.assertIsNone(m)
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 0)

    def test_historico_nao_dispara_bot(self):
        from datetime import timedelta

        from django.utils import timezone

        ts = int((timezone.now() - timedelta(days=1)).timestamp())
        processar_entrada(jid="5513999000111@s.whatsapp.net", texto="Oi", wa_id="hist-0")
        m, err = processar_entrada(
            jid="5513999000111@s.whatsapp.net",
            texto="Oi antigo",
            wa_id="hist-1",
            historico=True,
            ts=ts,
        )
        self.assertEqual(err, "")
        self.assertIsNotNone(m)
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(direcao="bot").count(), 0)
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.nao_lidas, 0)

    def test_msg_recente_cria_chat_depois_limpar(self):
        from produtos.atendimento_whatsapp_util import excluir_todas_conversas

        processar_entrada(jid="5513999000777@s.whatsapp.net", texto="Oi", wa_id="nova-0")
        excluir_todas_conversas()
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 0)
        m, err = processar_entrada(
            jid="5513999000777@s.whatsapp.net",
            texto="Oi de novo",
            wa_id="nova-1",
            historico=False,
        )
        self.assertEqual(err, "")
        self.assertIsNotNone(m)
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 1)

    def test_msg_antiga_como_ao_vivo_nao_dispara_bot(self):
        """Reconnect do Zap não pode mandar boas-vindas sozinho."""
        from datetime import timedelta

        from django.utils import timezone

        ts = int((timezone.now() - timedelta(minutes=30)).timestamp())
        processar_entrada(jid="5513999000888@s.whatsapp.net", texto="Oi", wa_id="replay-0")
        m, err = processar_entrada(
            jid="5513999000888@s.whatsapp.net",
            texto="Oi velho replay",
            wa_id="replay-1",
            historico=False,
            ts=ts,
        )
        self.assertEqual(err, "")
        self.assertIsNotNone(m)
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(direcao="bot").count(), 0)

    def test_aguardando_e_concluir(self):
        from datetime import timedelta

        from django.utils import timezone

        from produtos.atendimento_whatsapp_util import (
            concluir_atendimento,
            enviar_loja,
            marcar_lidas,
            serializar_conversa,
        )

        ts_hist = int((timezone.now() - timedelta(hours=2)).timestamp())
        processar_entrada(
            jid="5513999000999@s.whatsapp.net",
            texto="Oi antigo",
            wa_id="ag-1",
            historico=True,
            ts=ts_hist,
        )
        conv = WhatsAppConversaAgro.objects.get()
        self.assertFalse(conv.aguardando_loja)
        processar_entrada(jid="5513999000999@s.whatsapp.net", texto="Preciso de ração", wa_id="ag-2")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        self.assertEqual(serializar_conversa(conv)["status"], "nova")
        marcar_lidas(conv.pk)
        conv.refresh_from_db()
        self.assertEqual(serializar_conversa(conv)["status"], "espera")
        ok, err = concluir_atendimento(conv.pk)
        self.assertTrue(ok)
        self.assertEqual(err, "")
        conv.refresh_from_db()
        self.assertFalse(conv.aguardando_loja)
        self.assertEqual(serializar_conversa(conv)["status"], "ok")
        processar_entrada(jid="5513999000999@s.whatsapp.net", texto="Oi de novo", wa_id="ag-3")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        marcar_lidas(conv.pk)
        msg, err_env = enviar_loja(conversa_id=conv.pk, texto="Já te ajudo", autor="Loja")
        self.assertEqual(err_env, "")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        from produtos.atendimento_whatsapp_util import marcar_enviadas

        marcar_enviadas([msg.pk], wa_id="ag-out-1")
        conv.refresh_from_db()
        self.assertFalse(conv.aguardando_loja)
        self.assertEqual(serializar_conversa(conv)["status"], "ok")

    def test_contar_esperando_e_marcar_nao_lida(self):
        from produtos.atendimento_whatsapp_util import (
            contar_esperando,
            marcar_lidas,
            marcar_nao_lida,
        )

        processar_entrada(
            jid="5513999000777@s.whatsapp.net",
            texto="Fila espera",
            wa_id="esp-1",
        )
        conv = WhatsAppConversaAgro.objects.get()
        conv.loja = WhatsAppConversaAgro.LOJA_CENTRO
        conv.save(update_fields=["loja"])
        marcar_lidas(conv.pk)
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        self.assertEqual(conv.nao_lidas, 0)
        esp = contar_esperando()
        self.assertGreaterEqual(esp["todas"], 1)
        self.assertGreaterEqual(esp["centro"], 1)
        ok, err = marcar_nao_lida(conv.pk)
        self.assertTrue(ok)
        self.assertEqual(err, "")
        conv.refresh_from_db()
        self.assertEqual(conv.nao_lidas, 1)
        self.assertTrue(conv.aguardando_loja)
        # Já respondida: não-lida não volta pra Esperando
        from produtos.atendimento_whatsapp_util import enviar_loja, marcar_enviadas

        msg, err_env = enviar_loja(conversa_id=conv.pk, texto="Respondi", autor="Loja")
        self.assertEqual(err_env, "")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        marcar_enviadas([msg.pk], wa_id="esp-out-1")
        conv.refresh_from_db()
        self.assertFalse(conv.aguardando_loja)
        marcar_nao_lida(conv.pk)
        conv.refresh_from_db()
        self.assertEqual(conv.nao_lidas, 1)
        self.assertFalse(conv.aguardando_loja)

    def test_telefone_jid_e_novo(self):
        from produtos.atendimento_whatsapp_util import abrir_conversa_saida, telefone_para_jid

        self.assertEqual(telefone_para_jid("13988887777"), "5513988887777@s.whatsapp.net")
        m, err = abrir_conversa_saida(
            telefone="13988887777",
            loja="centro",
            texto="Oi da loja",
            nome="Maria",
        )
        self.assertEqual(err, "")
        self.assertIsNotNone(m)
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "centro")
        self.assertEqual(conv.origem_abertura, "loja")
        self.assertTrue(m.pendente_envio)

    def test_importar_agenda_vcard(self):
        from produtos.atendimento_whatsapp_util import buscar_contatos_envio, importar_agenda_vcard
        from produtos.models import WhatsAppAgendaContatoAgro

        vcf = (
            "BEGIN:VCARD\nVERSION:2.1\n"
            "FN:Esposa My life\n"
            "TEL;CELL;PREF:+5513996911723\n"
            "END:VCARD\n"
            "BEGIN:VCARD\nVERSION:2.1\n"
            "FN;CHARSET=UTF-8;ENCODING=QUOTED-PRINTABLE:=41=6E=64=72=C3=A9\n"
            "TEL;X-WhatsApp:+5547999906228\n"
            "END:VCARD\n"
        )
        out = importar_agenda_vcard(vcf)
        self.assertEqual(out["lidos"], 2)
        self.assertGreaterEqual(out["gravados"], 2)
        self.assertTrue(WhatsAppAgendaContatoAgro.objects.filter(nome="Esposa My life").exists())
        rows = buscar_contatos_envio("Esposa")
        self.assertTrue(any("Esposa" in (r.get("nome") or "") for r in rows))

    def test_busca_agenda_nome_lid(self):
        from produtos.atendimento_whatsapp_util import buscar_contatos_envio, gravar_agenda_zap
        from produtos.models import WhatsAppAgendaContatoAgro

        n = gravar_agenda_zap(
            [{"jid": "201812074319879@lid", "jid_lid": "201812074319879@lid", "nome": "Joao da Agenda", "telefone": ""}]
        )
        self.assertEqual(n, 1)
        self.assertTrue(WhatsAppAgendaContatoAgro.objects.filter(nome="Joao da Agenda").exists())
        rows = buscar_contatos_envio("Joao")
        self.assertTrue(any(r.get("nome") == "Joao da Agenda" for r in rows))

    def test_abrir_busca_sem_mensagem(self):
        from produtos.atendimento_whatsapp_util import abrir_conversa_busca, enviar_loja

        conv, err = abrir_conversa_busca(telefone="13977776666", nome="Joao Zap")
        self.assertEqual(err, "")
        self.assertEqual(conv.loja, "pendente")
        self.assertEqual(conv.origem_abertura, "loja")
        m, err2 = enviar_loja(conversa_id=conv.pk, texto="Oi", autor="Loja")
        self.assertEqual(err2, "")
        self.assertIsNotNone(m)

    def test_abrir_busca_nao_cria_gemeo_lid(self):
        from produtos.atendimento_whatsapp_util import abrir_conversa_busca, buscar_contatos_envio

        lid = "201812074319879@lid"
        processar_entrada(
            jid=lid,
            texto="Oi do lid",
            nome="",
            wa_id="lid-abrir-1",
            telefone="5513997851403",
            jid_lid=lid,
        )
        conv, err = abrir_conversa_busca(telefone="13997851403", nome="Renan")
        self.assertEqual(err, "")
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 1)
        self.assertEqual(conv.pk, WhatsAppConversaAgro.objects.get().pk)
        rows = buscar_contatos_envio("13997851403")
        self.assertTrue(any(int(r.get("conversa_id") or 0) == conv.pk for r in rows))

    def test_transferir_centro_vila(self):
        from produtos.atendimento_whatsapp_util import transferir_conversa

        processar_entrada(jid="5513999000333@s.whatsapp.net", texto="1")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "centro")
        dest, err = transferir_conversa(conv.pk, "vila", autor="Renan")
        self.assertEqual(err, "")
        self.assertEqual(dest.loja, "vila")
        self.assertGreaterEqual(dest.nao_lidas, 1)
        self.assertTrue(
            WhatsAppMensagemAgro.objects.filter(conversa=dest, direcao="bot", texto__icontains="Vila").exists()
        )

    def test_entrada_mesmo_wa_id_nao_duplica(self):
        m1, e1 = processar_entrada(
            jid="5513999000555@s.whatsapp.net", texto="AA", wa_id="dedup-wa-1"
        )
        m2, e2 = processar_entrada(
            jid="5513999000555@s.whatsapp.net", texto="AA", wa_id="dedup-wa-1"
        )
        self.assertEqual(e1, "")
        self.assertIsNotNone(m1)
        self.assertEqual(e2, "duplicada")
        self.assertIsNone(m2)
        self.assertEqual(
            WhatsAppMensagemAgro.objects.filter(wa_id="dedup-wa-1").count(), 1
        )

    def test_entrada_mesmo_texto_janela_curta_nao_duplica(self):
        m1, e1 = processar_entrada(
            jid="5513999000556@s.whatsapp.net", texto="AE", wa_id="dedup-txt-1"
        )
        m2, e2 = processar_entrada(
            jid="5513999000556@s.whatsapp.net", texto="AE", wa_id="dedup-txt-2"
        )
        self.assertEqual(e1, "")
        self.assertIsNotNone(m1)
        self.assertEqual(e2, "duplicada")
        self.assertEqual(
            WhatsAppMensagemAgro.objects.filter(conversa=m1.conversa, texto="AE").count(), 1
        )


class ArquivoConversaTests(TestCase):
    def test_arquivar_some_da_fila_e_reabrir_volta(self):
        from produtos.atendimento_whatsapp_util import (
            arquivar_conversa,
            listar_conversas,
            reabrir_conversa,
        )

        processar_entrada(jid="5513999111001@s.whatsapp.net", texto="1", nome="Arq")
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.loja, "centro")
        ok, _ = arquivar_conversa(conv.pk, operador="Renan")
        self.assertTrue(ok)
        conv.refresh_from_db()
        self.assertTrue(conv.arquivada)
        ids_ativas = {c["id"] for c in listar_conversas(loja="centro")}
        self.assertNotIn(conv.pk, ids_ativas)
        ids_arq = {c["id"] for c in listar_conversas(loja="arquivadas")}
        self.assertIn(conv.pk, ids_arq)
        ok2, _ = reabrir_conversa(conv.pk)
        self.assertTrue(ok2)
        conv.refresh_from_db()
        self.assertFalse(conv.arquivada)
        self.assertEqual(conv.loja, "centro")
        self.assertIn(conv.pk, {c["id"] for c in listar_conversas(loja="centro")})

    def test_msg_cliente_desarquiva(self):
        from produtos.atendimento_whatsapp_util import arquivar_conversa, listar_conversas

        processar_entrada(jid="5513999111002@s.whatsapp.net", texto="2", nome="Volta")
        conv = WhatsAppConversaAgro.objects.get()
        arquivar_conversa(conv.pk, operador="Loja")
        processar_entrada(
            jid="5513999111002@s.whatsapp.net", texto="oi de novo", wa_id="reopen-1"
        )
        conv.refresh_from_db()
        self.assertFalse(conv.arquivada)
        self.assertIn(conv.pk, {c["id"] for c in listar_conversas(loja="vila")})

    def test_mesmo_texto_apos_resolver_reabre(self):
        from produtos.atendimento_whatsapp_util import arquivar_conversa, listar_conversas

        processar_entrada(jid="5513999111099@s.whatsapp.net", texto="tem racao?", wa_id="reabre-igual-1")
        conv = WhatsAppConversaAgro.objects.get(telefone="5513999111099")
        arquivar_conversa(conv.pk, operador="Loja", sync_zap=False)
        conv.refresh_from_db()
        self.assertTrue(conv.arquivada)
        m2, err2 = processar_entrada(
            jid="5513999111099@s.whatsapp.net", texto="tem racao?", wa_id="reabre-igual-2"
        )
        self.assertEqual(err2, "")
        self.assertIsNotNone(m2)
        conv.refresh_from_db()
        self.assertFalse(conv.arquivada)
        self.assertTrue(conv.aguardando_loja)
        self.assertIn(conv.pk, {c["id"] for c in listar_conversas(loja="espera")})
        m3, err3 = processar_entrada(
            jid="5513999111099@s.whatsapp.net", texto="tem racao?", wa_id="reabre-igual-2"
        )
        self.assertEqual(err3, "duplicada")
        self.assertIsNone(m3)
        self.assertEqual(
            WhatsAppMensagemAgro.objects.filter(conversa=conv, texto="tem racao?", direcao="in").count(),
            2,
        )

    def test_msg_loja_celular_desarquiva(self):
        """Eco fromMe (oficial/celular) também tira de Resolvidas."""
        from produtos.atendimento_whatsapp_util import arquivar_conversa, listar_conversas

        processar_entrada(jid="5513999111003@s.whatsapp.net", texto="oi", nome="Eco")
        conv = WhatsAppConversaAgro.objects.get()
        arquivar_conversa(conv.pk, operador="Loja", sync_zap=False)
        processar_entrada(
            jid="5513999111003@s.whatsapp.net",
            texto="manda loja",
            wa_id="fromme-1",
            de_mim=True,
        )
        conv.refresh_from_db()
        self.assertFalse(conv.arquivada)
        self.assertIn(conv.pk, {c["id"] for c in listar_conversas(loja="todas")})

    def test_enviar_loja_desarquiva(self):
        from produtos.atendimento_whatsapp_util import arquivar_conversa, enviar_loja

        processar_entrada(jid="5513999111004@s.whatsapp.net", texto="x", nome="Zap")
        conv = WhatsAppConversaAgro.objects.get()
        arquivar_conversa(conv.pk, operador="Loja", sync_zap=False)
        m, err = enviar_loja(conversa_id=conv.pk, texto="volto", autor="Renan")
        self.assertEqual(err, "")
        self.assertIsNotNone(m)
        conv.refresh_from_db()
        self.assertFalse(conv.arquivada)

    def test_espera_junta_quem_nao_foi_respondido(self):
        from produtos.atendimento_whatsapp_util import enviar_loja, listar_conversas, marcar_enviadas

        processar_entrada(jid="5513999222001@s.whatsapp.net", texto="oi", nome="Sem loja")
        processar_entrada(jid="5513999222002@s.whatsapp.net", texto="2", nome="Vila espera")
        processar_entrada(jid="5513999222003@s.whatsapp.net", texto="1", nome="Centro ok")
        sem = WhatsAppConversaAgro.objects.get(telefone="5513999222001")
        vila = WhatsAppConversaAgro.objects.get(telefone="5513999222002")
        centro = WhatsAppConversaAgro.objects.get(telefone="5513999222003")
        msg, err_env = enviar_loja(conversa_id=centro.pk, texto="já vi", autor="Loja")
        self.assertEqual(err_env, "")
        marcar_enviadas([msg.pk], wa_id="esp-centro-1")
        ids = {c["id"] for c in listar_conversas(loja="espera")}
        self.assertIn(sem.pk, ids)
        self.assertIn(vila.pk, ids)
        self.assertNotIn(centro.pk, ids)
        self.assertIn(vila.pk, {c["id"] for c in listar_conversas(loja="vila")})

    def test_envio_falho_nao_conta_como_respondido(self):
        from produtos.atendimento_whatsapp_resumo import resumo_lojas
        from produtos.atendimento_whatsapp_util import (
            enviar_loja,
            listar_conversas,
            marcar_enviadas,
            serializar_mensagem,
        )

        processar_entrada(jid="5513999333001@s.whatsapp.net", texto="preciso de ração", wa_id="falha-1")
        conv = WhatsAppConversaAgro.objects.get()
        conv.loja = WhatsAppConversaAgro.LOJA_VILA
        conv.save(update_fields=["loja"])
        desde = (conv.extras or {}).get("fila_desde")
        msg, err = enviar_loja(conversa_id=conv.pk, texto="já separo", autor="Loja")
        self.assertEqual(err, "")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        self.assertEqual((conv.extras or {}).get("fila_desde"), desde)
        marcar_enviadas([msg.pk], erro="ponte caiu")
        msg.refresh_from_db()
        conv.refresh_from_db()
        self.assertTrue(msg.pendente_envio)
        self.assertEqual(msg.erro_envio, "ponte caiu")
        self.assertTrue(conv.aguardando_loja)
        self.assertIn(conv.pk, {c["id"] for c in listar_conversas(loja="espera")})
        visto = serializar_mensagem(msg)
        self.assertTrue(visto["pendente"])
        self.assertEqual(visto["erro"], "ponte caiu")
        painel = resumo_lojas("hoje")["lojas"][1]
        self.assertEqual(painel["respondidos"], 0)
        self.assertFalse(painel["tem_amostra"])
        processar_entrada(jid="5513999333001@s.whatsapp.net", texto="e o preço?", wa_id="falha-2")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        self.assertEqual((conv.extras or {}).get("fila_desde"), desde)
        marcar_enviadas([msg.pk], wa_id="falha-ok-1")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        msg2, err2 = enviar_loja(conversa_id=conv.pk, texto="o preço é esse", autor="Loja")
        self.assertEqual(err2, "")
        marcar_enviadas([msg2.pk], wa_id="falha-ok-2")
        conv.refresh_from_db()
        self.assertFalse(conv.aguardando_loja)
        painel = resumo_lojas("hoje")["lojas"][1]
        self.assertEqual(painel["respondidos"], 1)
        processar_entrada(jid="5513999333001@s.whatsapp.net", texto="manda foto", wa_id="falha-3")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        foto, err3 = enviar_loja(
            conversa_id=conv.pk,
            texto="",
            autor="Loja",
            tipo_midia="image",
            midia_b64="data:image/jpeg;base64,/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAP//////////////////////////////////////////////////////////////////////////////////////wgALCAABAAEBAREA/8QAFBABAAAAAAAAAAAAAAAAAAAAAP/aAAgBAQABPxA=",
        )
        self.assertEqual(err3, "")
        conv.refresh_from_db()
        self.assertTrue(conv.aguardando_loja)
        processar_entrada(
            jid="5513999333001@s.whatsapp.net",
            texto="[imagem]",
            de_mim=True,
            wa_id="falha-foto-1",
            tipo_midia="image",
        )
        foto.refresh_from_db()
        conv.refresh_from_db()
        self.assertFalse(foto.pendente_envio)
        self.assertFalse(conv.aguardando_loja)

    def test_arquivo_auto_default_off(self):
        self.assertFalse(BOT_DEFAULT.get("arquivo_auto_ligado"))
        self.assertTrue(BOT_DEFAULT.get("arquivo_auto_nunca_com_nao_lidas"))
        self.assertTrue(BOT_DEFAULT.get("saudacao_depois_menu"))
        self.assertEqual(int(BOT_DEFAULT.get("saudacao_atraso_seg") or 0), 0)


class NomeLojaWhatsAppTests(TestCase):
    """PushName da loja não pode virar o nome do cliente na lista."""

    LOJA = "Agropecuária Agro Mais"

    def setUp(self):
        from produtos.atendimento_whatsapp_util import corrigir_nomes_que_sao_da_loja

        corrigir_nomes_que_sao_da_loja._mono = 0  # type: ignore[attr-defined]

    def _cfg_quieto(self):
        cfg = dict(BOT_DEFAULT)
        cfg["horario_ativo"] = False
        cfg["separar_lojas"] = False
        cfg["enviar_boas_vindas"] = False
        cfg["aviso_fora_ligado"] = False
        return cfg

    def test_eco_celular_nao_apaga_nome_do_cliente(self):
        from unittest.mock import patch

        from produtos.models import WhatsAppBotConfigAgro

        cfg = self._cfg_quieto()
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            processar_entrada(
                jid="5513988002201@s.whatsapp.net",
                texto="Oi",
                nome="João da Silva",
                wa_id="cli-1",
            )
            processar_entrada(
                jid="5513988002201@s.whatsapp.net",
                texto="Pode retirar",
                nome=self.LOJA,
                nome_loja=self.LOJA,
                de_mim=True,
                wa_id="eco-1",
            )
        conv = WhatsAppConversaAgro.objects.get()
        self.assertEqual(conv.nome, "João da Silva")
        dados = WhatsAppBotConfigAgro.objects.get().dados
        self.assertEqual(dados.get("nome_zap_loja"), self.LOJA)

    def test_quatro_nomes_iguais_nao_viram_loja(self):
        from produtos.atendimento_whatsapp_util import corrigir_nomes_que_sao_da_loja

        for i in range(4):
            WhatsAppConversaAgro.objects.create(
                jid=f"55139880030{i:02d}@s.whatsapp.net",
                telefone=f"55139880030{i:02d}",
                nome="Cliente Repetido Silva",
            )
        n = corrigir_nomes_que_sao_da_loja(cfg=self._cfg_quieto())
        self.assertEqual(n, 0)
        self.assertEqual(
            WhatsAppConversaAgro.objects.filter(nome="Cliente Repetido Silva").count(),
            4,
        )

    def test_oito_chats_com_nome_da_loja_voltam_ao_telefone(self):
        from produtos.atendimento_whatsapp_util import corrigir_nomes_que_sao_da_loja
        from produtos.models import WhatsAppBotConfigAgro

        for i in range(8):
            WhatsAppConversaAgro.objects.create(
                jid=f"5513988004{i:03d}@s.whatsapp.net",
                telefone=f"5513988004{i:03d}",
                nome=self.LOJA,
            )
        n = corrigir_nomes_que_sao_da_loja(cfg=self._cfg_quieto())
        self.assertEqual(n, 8)
        self.assertFalse(WhatsAppConversaAgro.objects.filter(nome=self.LOJA).exists())
        amostra = WhatsAppConversaAgro.objects.order_by("id").first()
        self.assertIn(amostra.telefone, amostra.nome)
        dados = WhatsAppBotConfigAgro.objects.get().dados
        self.assertEqual(dados.get("nome_zap_loja"), self.LOJA)

    def test_push_da_loja_nao_entra_como_cliente(self):
        from unittest.mock import patch

        cfg = self._cfg_quieto()
        cfg["nome_zap_loja"] = self.LOJA
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            processar_entrada(
                jid="5513988001122@s.whatsapp.net",
                texto="oi",
                nome=self.LOJA,
                wa_id="loja-push",
            )
        conv = WhatsAppConversaAgro.objects.get()
        self.assertNotEqual(conv.nome, self.LOJA)
        self.assertIn("88001122", conv.nome)


class FilaEResumoTests(SimpleTestCase):
    def test_periodo_inclui_hoje_e_dias_corridos(self):
        from produtos.atendimento_whatsapp_resumo import periodo_negocio, texto_duracao

        agora = timezone.make_aware(datetime(2026, 12, 4, 15, 0, 0))
        ini, fim = periodo_negocio("hoje", agora)
        self.assertEqual(timezone.localtime(ini).date().isoformat(), "2026-12-04")
        self.assertEqual(timezone.localtime(fim).date().isoformat(), "2026-12-05")
        ini7, _fim7 = periodo_negocio("7", agora)
        self.assertEqual((timezone.localtime(fim) - timezone.localtime(ini7)).days, 7)
        ini30, _fim30 = periodo_negocio("30", agora)
        self.assertEqual((timezone.localtime(fim) - timezone.localtime(ini30)).days, 30)
        self.assertEqual(texto_duracao(None), "—")
        self.assertEqual(texto_duracao(90), "1 min")

    def test_audio_do_webhook_vira_mensagem(self):
        from django.test import override_settings

        from produtos.atendimento_whatsapp_util import entradas_de_zapi

        corpo = {
            "message": {
                "_id": "aud1",
                "sender": {"identifier": "5511999998888", "name": "Ana"},
                "contents": [{"type": "audio", "url": "https://exemplo.invalid/a.ogg", "mime": "audio/ogg"}],
            }
        }
        with override_settings(AGRO_WA_ZAPI_NUMERO="5513997673389"):
            itens = entradas_de_zapi(corpo)
        self.assertEqual(len(itens), 1)
        self.assertEqual(itens[0]["tipo_midia"], "audio")
        self.assertEqual(itens[0]["texto"], "[áudio]")
        self.assertTrue(itens[0]["midia_url"].startswith("https://"))

    def test_imagem_omni_com_legenda_no_anexo(self):
        from django.test import override_settings

        from produtos.atendimento_whatsapp_util import entradas_de_zapi

        corpo = {
            "message": {
                "_id": "img-legenda",
                "sender": {"identifier": "5511999998888", "name": "Ana"},
                "contents": [],
                "attachments": [
                    {
                        "type": "IMAGE",
                        "url": "",
                        "caption": "tem dessa ração?",
                        "mime_type": "image/jpeg",
                    }
                ],
            }
        }
        with override_settings(AGRO_WA_ZAPI_NUMERO="5513997673389"):
            itens = entradas_de_zapi(corpo)
        self.assertEqual(len(itens), 1)
        self.assertEqual(itens[0]["tipo_midia"], "image")
        self.assertEqual(itens[0]["texto"], "tem dessa ração?")

    def test_imagem_omni_sem_legenda_fica_sem_texto(self):
        from django.test import override_settings

        from produtos.atendimento_whatsapp_util import entradas_de_zapi

        corpo = {
            "message": {
                "_id": "img-sem-legenda",
                "sender": {"identifier": "5511999998888", "name": "Ana"},
                "contents": [],
                "attachments": [
                    {
                        "type": "IMAGE",
                        "url": "",
                        "caption": "",
                        "mime_type": "image/jpeg",
                    }
                ],
            }
        }
        with override_settings(AGRO_WA_ZAPI_NUMERO="5513997673389"):
            itens = entradas_de_zapi(corpo)
        self.assertEqual(len(itens), 1)
        self.assertEqual(itens[0]["tipo_midia"], "image")
        self.assertEqual(itens[0]["texto"], "")

    def test_fila_guarda_texto_e_audio_sem_rede(self):
        import os
        import tempfile
        from unittest.mock import patch

        from produtos.wa_fila_spool import apagar, guardar, listar

        with tempfile.TemporaryDirectory() as tmp:
            os.environ["AGRO_WA_FILA_DIR"] = tmp
            try:
                with patch("produtos.wa_fila_spool.baixar_audio", return_value=("QQ==", "audio/ogg")):
                    ident = guardar(
                        {
                            "message": {
                                "text": "oi da fila",
                                "contents": [{"type": "audio", "url": "https://exemplo.invalid/a.ogg"}],
                            }
                        }
                    )
                pacotes = listar()
                self.assertEqual(pacotes[0]["id"], ident)
                self.assertEqual(pacotes[0]["corpo"]["message"]["text"], "oi da fila")
                self.assertEqual(pacotes[0]["audio_b64"], "QQ==")
                apagar(ident)
                self.assertEqual(listar(), [])
            finally:
                os.environ.pop("AGRO_WA_FILA_DIR", None)

    def test_audio_de_saida_vai_no_send_audio(self):
        import json
        from io import BytesIO
        from unittest.mock import MagicMock, patch

        from produtos.atendimento_whatsapp_util import _enviar_zapi_mensagem

        class _Arq:
            name = "voz.webm"

            def open(self, modo):
                return None

            def read(self):
                return b"\x1a\x45\xdf\xa3webm"

            def close(self):
                return None

        conv = MagicMock()
        conv.telefone = "5513999999999"
        msg = MagicMock()
        msg.conversa = conv
        msg.tipo_midia = "audio"
        msg.texto = "[áudio]"
        msg.arquivo = _Arq()
        pedido = {}

        class _Resp(BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def _abrir(req, timeout=25):
            pedido["url"] = req.full_url
            pedido["corpo"] = json.loads(req.data.decode())
            return _Resp(b'{"messageId":"abc"}')

        with patch("produtos.atendimento_whatsapp_util.zapi_cfg", return_value=("https://z", "c", "s", "5513", "t")):
            with patch("produtos.atendimento_whatsapp_util._jid_envio", return_value="123@lid"):
                with patch(
                    "produtos.atendimento_whatsapp_util._audio_pronto_zap",
                    return_value=(b"OggSvoz", "audio/ogg"),
                ):
                    with patch("produtos.atendimento_whatsapp_util.urllib.request.urlopen", side_effect=_abrir):
                        wa = _enviar_zapi_mensagem(msg)
        self.assertEqual(wa, "abc")
        self.assertTrue(pedido["url"].endswith("/send-audio"))
        self.assertEqual(pedido["corpo"]["phone"], "123@lid")
        self.assertTrue(pedido["corpo"]["audio"].startswith("data:audio/ogg;base64,"))
        self.assertTrue(pedido["corpo"]["waveform"])

    def test_figurinha_de_saida_vai_no_send_sticker(self):
        import json
        from io import BytesIO
        from unittest.mock import MagicMock, patch

        from produtos.atendimento_whatsapp_util import _enviar_zapi_mensagem

        webp = b"RIFF" + (20).to_bytes(4, "little") + b"WEBP" + b"xxxx"

        class _Arq:
            name = "fig.webp"

            def open(self, modo):
                return None

            def read(self):
                return webp

            def close(self):
                return None

        conv = MagicMock()
        conv.telefone = "5513999999999"
        msg = MagicMock()
        msg.conversa = conv
        msg.tipo_midia = "sticker"
        msg.texto = "[figurinha]"
        msg.arquivo = _Arq()
        msg.reply_wa_id = ""
        pedido = {}

        class _Resp(BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def _abrir(req, timeout=25):
            pedido["url"] = req.full_url
            pedido["corpo"] = json.loads(req.data.decode())
            return _Resp(b'{"messageId":"fig1"}')

        with patch("produtos.atendimento_whatsapp_util.zapi_cfg", return_value=("https://z", "c", "s", "5513", "t")):
            with patch("produtos.atendimento_whatsapp_util._jid_envio", return_value="123@lid"):
                with patch("produtos.atendimento_whatsapp_util.urllib.request.urlopen", side_effect=_abrir):
                    wa = _enviar_zapi_mensagem(msg)
        self.assertEqual(wa, "fig1")
        self.assertTrue(pedido["url"].endswith("/send-sticker"))
        self.assertEqual(pedido["corpo"]["phone"], "123@lid")
        self.assertTrue(pedido["corpo"]["sticker"].startswith("data:image/webp;base64,"))
        self.assertNotIn("image", pedido["corpo"])

    def test_video_ainda_nao_vai_pela_zapi(self):
        from unittest.mock import MagicMock, patch

        from produtos.atendimento_whatsapp_util import _enviar_zapi_mensagem

        conv = MagicMock()
        conv.telefone = "5513999999999"
        msg = MagicMock()
        msg.conversa = conv
        msg.tipo_midia = "video"
        msg.texto = "[vídeo]"
        with patch("produtos.atendimento_whatsapp_util.zapi_cfg", return_value=("https://z", "c", "s", "5513", "t")):
            with patch("produtos.atendimento_whatsapp_util._jid_envio", return_value="123@lid"):
                with self.assertRaises(RuntimeError) as ctx:
                    _enviar_zapi_mensagem(msg)
        self.assertIn("ainda não", str(ctx.exception))

    def test_palpite_de_mp3_nao_pula_conversao(self):
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_util import _audio_pronto_zap

        bruto = bytes([0xFF, 0xFB]) + b"nao-e-mp3"
        with patch("produtos.atendimento_whatsapp_util.subprocess.run", side_effect=AssertionError("pulou")):
            with self.assertRaises(AssertionError):
                _audio_pronto_zap(bruto)

    def test_foto_aceita_ate_5mb_da_zapi(self):
        import base64

        from produtos.atendimento_whatsapp_util import MAX_IMAGEM_ZAPI_BYTES, _b64_para_bytes

        self.assertEqual(MAX_IMAGEM_ZAPI_BYTES, 5 * 1024 * 1024)
        grande = base64.b64encode(b"x" * (MAX_IMAGEM_ZAPI_BYTES + 1)).decode()
        raw, err = _b64_para_bytes(grande, teto=MAX_IMAGEM_ZAPI_BYTES)
        self.assertIsNone(raw)
        self.assertIn("5 MB", err)
        ok, err2 = _b64_para_bytes(base64.b64encode(b"abc").decode(), teto=MAX_IMAGEM_ZAPI_BYTES)
        self.assertEqual(ok, b"abc")
        self.assertEqual(err2, "")

    def test_resposta_citada_manda_message_id_na_zapi(self):
        import json
        from io import BytesIO
        from unittest.mock import MagicMock, patch

        from produtos.atendimento_whatsapp_util import _enviar_zapi_mensagem

        conv = MagicMock()
        conv.telefone = "5513999999999"
        msg = MagicMock()
        msg.conversa = conv
        msg.tipo_midia = ""
        msg.texto = "ta bom"
        msg.reply_wa_id = "MSGCLIENTE123"
        pedido = {}

        class _Resp(BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def _abrir(req, timeout=25):
            pedido["corpo"] = json.loads(req.data.decode())
            return _Resp(b'{"messageId":"out1"}')

        with patch("produtos.atendimento_whatsapp_util.zapi_cfg", return_value=("https://z", "c", "s", "5513", "t")):
            with patch("produtos.atendimento_whatsapp_util._jid_envio", return_value="123@lid"):
                with patch("produtos.atendimento_whatsapp_util.urllib.request.urlopen", side_effect=_abrir):
                    wa = _enviar_zapi_mensagem(msg)
        self.assertEqual(wa, "out1")
        self.assertEqual(pedido["corpo"]["message"], "ta bom")
        self.assertEqual(pedido["corpo"]["messageId"], "MSGCLIENTE123")

    def test_reacao_omni_nao_vira_mensagem_e_traz_o_alvo(self):
        from produtos.atendimento_whatsapp_util import entradas_de_zapi, reacoes_de_zapi

        corpo = {
            "message": {
                "_id": "reac1",
                "metadata": {"from_me": False},
                "sender": {"identifier": "5511999998888"},
                "contents": [
                    {
                        "type": "REACTION",
                        "value": "💚",
                        "message_id_reply": "MSGLOJA999",
                        "referenced_message": {
                            "identifier": "MSGLOJA999",
                            "message_id": "WAIDCURTO",
                        },
                    }
                ],
            }
        }
        self.assertEqual(entradas_de_zapi(corpo), [])
        reacs = reacoes_de_zapi(corpo)
        self.assertEqual(len(reacs), 1)
        self.assertEqual(reacs[0]["emoji"], "💚")
        self.assertEqual(reacs[0]["target_wa_id"], "MSGLOJA999")
        self.assertFalse(reacs[0]["de_mim"])

    def test_reacao_formato_zapi_traz_o_alvo(self):
        from produtos.atendimento_whatsapp_util import reacoes_de_zapi

        corpo = {
            "fromMe": False,
            "reaction": {
                "value": "🙏",
                "referencedMessage": {"messageId": "ABC123"},
            },
        }
        reacs = reacoes_de_zapi(corpo)
        self.assertEqual(reacs[0]["emoji"], "🙏")
        self.assertEqual(reacs[0]["target_wa_id"], "ABC123")

    def test_citacao_omni_traz_o_id_da_mensagem_citada(self):
        from django.test import override_settings

        from produtos.atendimento_whatsapp_util import entradas_de_zapi

        corpo = {
            "message": {
                "_id": "resp1",
                "sender": {"identifier": "5511999998888", "name": "Ana"},
                "contents": [
                    {
                        "type": "TEXT",
                        "message": "Pode ser no tamanho G?",
                        "message_id_reply": "4F2B7E9A1C3D5E6F708192A3B4C5D6E7",
                        "integration_id_reply": "3EB0AFBEEA29FFE7ED8A83",
                    }
                ],
            }
        }
        with override_settings(AGRO_WA_ZAPI_NUMERO="5513997673389"):
            itens = entradas_de_zapi(corpo)
        self.assertEqual(len(itens), 1)
        self.assertEqual(itens[0]["texto"], "Pode ser no tamanho G?")
        self.assertEqual(itens[0]["reply_wa_id"], "4F2B7E9A1C3D5E6F708192A3B4C5D6E7")
        self.assertFalse(itens[0]["reply_de_status"])

    def test_citacao_no_anexo_omni_tambem_traz_o_id(self):
        from django.test import override_settings

        from produtos.atendimento_whatsapp_util import entradas_de_zapi

        corpo = {
            "message": {
                "_id": "resp-fig",
                "sender": {"identifier": "5511999998888"},
                "contents": [{"type": "TEXT", "message": "essa"}],
                "attachments": [
                    {
                        "type": "STICKER",
                        "message_id_reply": "FIGCITADA99",
                    }
                ],
            }
        }
        with override_settings(AGRO_WA_ZAPI_NUMERO="5513997673389"):
            itens = entradas_de_zapi(corpo)
        self.assertEqual(itens[0]["reply_wa_id"], "FIGCITADA99")

    def test_citacao_so_com_id_do_whatsapp_quando_nao_ha_id_omni(self):
        from django.test import override_settings

        from produtos.atendimento_whatsapp_util import entradas_de_zapi

        corpo = {
            "message": {
                "_id": "resp2",
                "sender": {"identifier": "5511999998888"},
                "contents": [
                    {
                        "type": "TEXT",
                        "message": "vi sim",
                        "integration_id_reply": "3EB0SOLOID",
                    }
                ],
            }
        }
        with override_settings(AGRO_WA_ZAPI_NUMERO="5513997673389"):
            itens = entradas_de_zapi(corpo)
        self.assertEqual(itens[0]["reply_wa_id"], "3EB0SOLOID")

    def test_resposta_de_status_classica_baixa_a_previa(self):
        import base64
        from io import BytesIO
        from unittest.mock import patch

        from django.test import override_settings

        from produtos.atendimento_whatsapp_util import entradas_de_zapi

        png = base64.b64decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
        )

        class _Resp(BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def _abrir(req, timeout=25):
            self.assertTrue(str(req.full_url).startswith("https://exemplo.invalid/status.jpg"))
            return _Resp(png)

        corpo = {
            "isStatusReply": True,
            "messageId": "STATUSREPLY1",
            "phone": "5511999998888",
            "fromMe": False,
            "referenceMessageId": "3EB054C12BAAC70228AAB6",
            "type": "ReceivedCallback",
            "text": {"message": "gostei"},
            "statusImage": {
                "imageUrl": "https://exemplo.invalid/status.jpg",
                "thumbnailUrl": "https://exemplo.invalid/status-thumb.jpg",
                "caption": "oferta",
                "mimeType": "image/jpeg",
            },
        }
        with override_settings(AGRO_WA_ZAPI_NUMERO="5513997673389"):
            with patch("produtos.atendimento_whatsapp_util.urllib.request.urlopen", side_effect=_abrir):
                itens = entradas_de_zapi(corpo)
        self.assertEqual(len(itens), 1)
        self.assertTrue(itens[0]["reply_de_status"])
        self.assertEqual(itens[0]["reply_wa_id"], "3EB054C12BAAC70228AAB6")
        self.assertEqual(itens[0]["reply_texto"], "Status · oferta")
        self.assertEqual(base64.b64decode(itens[0]["reply_midia_b64"]), png)
        self.assertEqual(itens[0]["reply_tipo_midia"], "image")

    def test_reacao_continua_sem_virar_citacao(self):
        from produtos.atendimento_whatsapp_util import entradas_de_zapi, reacoes_de_zapi

        corpo = {
            "message": {
                "_id": "reac2",
                "metadata": {"from_me": False},
                "sender": {"identifier": "5511999998888"},
                "contents": [
                    {
                        "type": "REACTION",
                        "value": "💚",
                        "message_id_reply": "MSGLOJA999",
                    }
                ],
            }
        }
        self.assertEqual(entradas_de_zapi(corpo), [])
        self.assertEqual(reacoes_de_zapi(corpo)[0]["target_wa_id"], "MSGLOJA999")


class CitacaoRecebidaZapiTests(TestCase):
    def test_grava_citacao_do_cliente_e_previa_de_status(self):
        import base64
        import copy
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT
        from produtos.atendimento_whatsapp_util import _url_previa_citacao, processar_entrada
        from produtos.models import WhatsAppStatusAgro

        cfg = copy.deepcopy(BOT_DEFAULT)
        cfg["bot_ligado"] = False
        png = base64.b64decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
        )
        b64 = base64.b64encode(png).decode()
        jid = "5513999000791@s.whatsapp.net"
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            foto, err_foto = processar_entrada(
                jid=jid,
                texto="[imagem]",
                wa_id="FOTOCLIENTE1",
                tipo_midia="image",
                midia_b64=b64,
                mime="image/png",
                historico=True,
            )
            self.assertEqual(err_foto, "")
            cit, err_cit = processar_entrada(
                jid=jid,
                texto="essa foto",
                wa_id="CITAFOTO1",
                reply_wa_id="FOTOCLIENTE1",
                historico=True,
            )
            self.assertEqual(err_cit, "")
            self.assertEqual(cit.reply_wa_id, "FOTOCLIENTE1")
            self.assertEqual(cit.reply_texto, "[imagem]")
            self.assertTrue(_url_previa_citacao(cit).endswith(f"/midia/{int(foto.pk)}/"))

            fig, err_fig = processar_entrada(
                jid=jid,
                texto="[figurinha]",
                wa_id="FIGCLIENTE1",
                tipo_midia="sticker",
                midia_b64=b64,
                mime="image/png",
                historico=True,
            )
            self.assertEqual(err_fig, "")
            cit_fig, err_cf = processar_entrada(
                jid=jid,
                texto="essa",
                wa_id="CITAFIG1",
                reply_wa_id="FIGCLIENTE1",
                historico=True,
            )
            self.assertEqual(err_cf, "")
            self.assertEqual(cit_fig.reply_texto, "[figurinha]")
            self.assertIn(f"/midia/{int(fig.pk)}/", _url_previa_citacao(cit_fig))

            st_msg, err_st = processar_entrada(
                jid=jid,
                texto="gostei",
                wa_id="RESPSTATUS1",
                reply_wa_id="STATUSWA1",
                reply_texto="Status · oferta",
                reply_de_status=True,
                reply_midia_b64=b64,
                reply_mime="image/png",
                reply_tipo_midia="image",
                historico=True,
            )
            self.assertEqual(err_st, "")
            self.assertEqual(st_msg.reply_texto, "Status · oferta")
            st = WhatsAppStatusAgro.objects.get(wa_id="STATUSWA1")
            self.assertEqual(st.autor_jid, "preview-citacao")
            self.assertTrue(str(st.arquivo.name))
            self.assertIn(f"/status/midia/{int(st.pk)}/", _url_previa_citacao(st_msg))


class PdfNaConversaTests(TestCase):
    def test_pdf_grava_na_mensagem_que_so_tinha_o_rotulo(self):
        import base64
        import copy
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT
        from produtos.atendimento_whatsapp_util import _ext_midia
        from produtos.views_atendimento_whatsapp import _ctype_pelos_bytes

        cfg = copy.deepcopy(BOT_DEFAULT)
        cfg["bot_ligado"] = False
        self.assertEqual(_ext_midia("document", "application/pdf", ""), ".pdf")
        self.assertEqual(_ext_midia("document", "", "comprovante.pdf"), ".pdf")
        self.assertEqual(_ctype_pelos_bytes(b"%PDF-1.4\nresto", "application/octet-stream"), "application/pdf")
        pdf = b"%PDF-1.4\n1 0 obj<<>>endobj\ntrailer<<>>\n%%EOF"
        b64 = base64.b64encode(pdf).decode()
        jid = "5513999000781@s.whatsapp.net"
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            m, err = processar_entrada(
                jid=jid,
                texto="[arquivo]",
                wa_id="pdf-cleo",
                tipo_midia="document",
                historico=True,
            )
            self.assertEqual(err, "")
            self.assertFalse(getattr(m.arquivo, "name", ""))
            m2, err2 = processar_entrada(
                jid=jid,
                texto="[arquivo]",
                wa_id="pdf-cleo",
                tipo_midia="document",
                midia_b64=b64,
                mime="application/pdf",
                nome_arquivo="comprovante.pdf",
                historico=True,
            )
        self.assertEqual(err2, "")
        self.assertEqual(m2.pk, m.pk)
        self.assertTrue(str(m2.arquivo.name).endswith(".pdf"))


class VideoNaConversaTests(TestCase):
    def test_video_abre_inline_na_conversa(self):
        import base64
        import copy
        from unittest.mock import patch

        from produtos.atendimento_whatsapp_bot_config import BOT_DEFAULT
        from produtos.atendimento_whatsapp_util import _ext_midia

        cfg = copy.deepcopy(BOT_DEFAULT)
        cfg["bot_ligado"] = False
        self.assertEqual(_ext_midia("video", "video/mp4", ""), ".mp4")
        self.assertEqual(_ext_midia("video", "video/webm", "clipe.webm"), ".webm")
        webm = b"\x1aE\xdf\xa3" + b"\x00" * 32
        b64 = base64.b64encode(webm).decode()
        jid = "5513999000782@s.whatsapp.net"
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            m, err = processar_entrada(
                jid=jid,
                texto="[vídeo]",
                wa_id="video-cleo",
                tipo_midia="video",
                midia_b64=b64,
                mime="video/webm",
                nome_arquivo="ensaio.webm",
                historico=True,
            )
        self.assertEqual(err, "")
        self.assertTrue(str(m.arquivo.name).endswith(".webm"))
        User = get_user_model()
        user = User.objects.create_user("wavideo", password="x")
        self.client.force_login(user)
        r = self.client.get(f"/api/atendimento-whatsapp/midia/{m.pk}/")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r["Content-Type"], "video/webm")
        self.assertEqual(r["Content-Disposition"], "inline")


class PixZapiModoServicoTests(SimpleTestCase):
    @patch("produtos.atendimento_whatsapp_util.zapi_modo_servico", return_value=True)
    def test_ponte_nao_poll_pix_na_loja_zapi(self, _mock):
        from produtos.atendimento_whatsapp_util import listar_saida_pendente

        self.assertEqual(listar_saida_pendente(limit=5), [])

    @patch("produtos.atendimento_whatsapp_util._zapi_enviar_texto_conversa")
    @patch("produtos.atendimento_whatsapp_util._zapi_destino_lid", return_value="5511999999999@lid")
    def test_pix_zapi_loja_dois_send_text(self, _lid, mock_txt):
        from produtos.atendimento_whatsapp_util import PIX_COPY_SEP, _enviar_pix_zapi_loja

        from produtos.models import WhatsAppConversaAgro

        mock_txt.side_effect = ["intro-id", "chave-id"]
        conv = WhatsAppConversaAgro(telefone="5511999999999")
        texto = f"Chave Pix da loja{PIX_COPY_SEP}12345678901"
        wa_i, wa_c = _enviar_pix_zapi_loja(conv, texto)
        self.assertEqual(wa_i, "intro-id")
        self.assertEqual(wa_c, "chave-id")
        self.assertEqual(mock_txt.call_count, 2)
        self.assertEqual(mock_txt.call_args_list[0][0][1], "Chave Pix da loja")
        chave_msg = mock_txt.call_args_list[1][0][1]
        self.assertIn("12345", chave_msg)
        self.assertIn("678901", chave_msg)

    @patch("produtos.atendimento_whatsapp_util._zapi_enviar_texto_conversa", return_value="x")
    @patch("produtos.atendimento_whatsapp_util._zapi_destino_lid", return_value="x@lid")
    @patch("produtos.atendimento_whatsapp_util.enviar_botao_pix_zapi")
    def test_pix_zapi_loja_nao_chama_botao_pix(self, mock_btn, *_rest):
        from produtos.atendimento_whatsapp_util import PIX_COPY_SEP, _enviar_pix_zapi_loja

        from produtos.models import WhatsAppConversaAgro

        conv = WhatsAppConversaAgro(telefone="5511888888888")
        _wa_i, _wa_c = _enviar_pix_zapi_loja(conv, f"intro{PIX_COPY_SEP}evp-key")
        mock_btn.assert_not_called()


class PixAtendentePainelTests(TestCase):
    @patch("produtos.atendimento_whatsapp_util.zapi_modo_servico", return_value=True)
    @patch("produtos.atendimento_whatsapp_util._zapi_destino_lid", return_value="5511999887766@lid")
    @patch("produtos.atendimento_whatsapp_util._zapi_enviar_texto_conversa")
    @patch("produtos.atendimento_whatsapp_bot_config.carregar_bot")
    def test_pix_atendente_duas_saidas_operador(self, mock_cfg, mock_send, *_m):
        from produtos.atendimento_whatsapp_recursos import acao_enviar_chave_pix

        mock_cfg.return_value = {
            "pix_chave": "12345678901",
            "nome_empresa": "Teste",
            "msg_pix_chave": "Intro Pix *{empresa}*",
        }
        mock_send.side_effect = ["wa-intro", "wa-chave"]
        conv = WhatsAppConversaAgro.objects.create(
            telefone="5511999887766",
            jid="5511999887766@s.whatsapp.net",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        ok, err = acao_enviar_chave_pix(conversa_id=conv.pk, autor="Renan")
        self.assertTrue(ok, err)
        msgs = list(
            WhatsAppMensagemAgro.objects.filter(
                conversa=conv, direcao=WhatsAppMensagemAgro.DIRECAO_OUT
            ).order_by("id")
        )
        self.assertEqual(len(msgs), 2)
        self.assertNotIn("|||PIX|||", msgs[0].texto)
        self.assertEqual(msgs[0].autor_nome, "Renan")
        self.assertEqual(msgs[1].autor_nome, "Renan")
        self.assertIn("12345", msgs[1].texto)

    def test_eco_zapi_celular_suprime_se_operador_ja_tem_intro(self):
        conv = WhatsAppConversaAgro.objects.create(
            telefone="5511888776655",
            jid="5511888776655@s.whatsapp.net",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        intro = "Intro Pix da loja"
        WhatsAppMensagemAgro.objects.create(
            conversa=conv,
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            texto=intro,
            autor_nome="Renan",
            wa_id="wa-intro-painel",
            pendente_envio=False,
            ack=1,
        )
        m, err = processar_entrada(
            jid=conv.jid,
            texto=intro,
            wa_id="eco-zapi-1",
            de_mim=True,
            telefone=conv.telefone,
        )
        self.assertIsNone(m)
        self.assertEqual(err, "duplicada")
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(conversa=conv).count(), 1)


class ReacaoStatusEConversaTests(TestCase):
    def test_reacao_acha_o_id_do_whatsapp_quando_o_aviso_traz_os_dois(self):
        from produtos.atendimento_whatsapp_util import receber_reacoes_zapi

        conv = WhatsAppConversaAgro.objects.create(
            telefone="5511999990001",
            jid="5511999990001@s.whatsapp.net",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        msg = WhatsAppMensagemAgro.objects.create(
            conversa=conv,
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            texto="pode vir",
            wa_id="3EB0CHATREACAO1",
        )
        corpo = {
            "message": {
                "_id": "reac-chat-1",
                "metadata": {"from_me": False},
                "sender": {"identifier": "5511999990001", "name": "Ana"},
                "contents": [
                    {
                        "type": "REACTION",
                        "value": "👍",
                        "message_id_reply": "OMNIIDQUE NAO ESTA",
                        "integration_id_reply": "3EB0CHATREACAO1",
                    }
                ],
            }
        }
        self.assertEqual(receber_reacoes_zapi(corpo), 1)
        msg.refresh_from_db()
        self.assertEqual(msg.reacoes, [{"emoji": "👍", "from_me": False}])
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(conversa=conv).count(), 1)

    def test_emoji_citando_mensagem_vira_reacao_e_nao_bolha(self):
        from produtos.atendimento_whatsapp_util import entradas_de_zapi, receber_reacoes_zapi

        conv = WhatsAppConversaAgro.objects.create(
            telefone="5511999990002",
            jid="5511999990002@s.whatsapp.net",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        msg = WhatsAppMensagemAgro.objects.create(
            conversa=conv,
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            texto="ta bom",
            wa_id="MSGLOJATA BOM",
        )
        corpo = {
            "message": {
                "_id": "reac-cit-1",
                "metadata": {"from_me": False},
                "sender": {"identifier": "5511999990002"},
                "contents": [
                    {
                        "type": "TEXT",
                        "message": "🙏",
                        "message_id_reply": "MSGLOJATA BOM",
                    }
                ],
            }
        }
        self.assertEqual(entradas_de_zapi(corpo), [])
        self.assertEqual(receber_reacoes_zapi(corpo), 1)
        msg.refresh_from_db()
        self.assertEqual(msg.reacoes[0]["emoji"], "🙏")
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(conversa=conv).count(), 1)

    def test_reacao_de_status_aparece_como_status_com_foto(self):
        import base64

        from produtos.atendimento_whatsapp_util import (
            _url_previa_citacao,
            entradas_de_zapi,
            receber_reacoes_zapi,
        )
        from produtos.models import WhatsAppStatusAgro

        png = base64.b64decode(
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
        )
        corpo = {
            "message": {
                "_id": "reac-status-1",
                "metadata": {"from_me": False},
                "sender": {"identifier": "5511999990003", "name": "Bia"},
                "isStatusReply": True,
                "statusImage": {
                    "imageUrl": "https://example.invalid/status.png",
                    "mimeType": "image/png",
                },
                "contents": [
                    {
                        "type": "TEXT",
                        "message": "🙏",
                        "message_id_reply": "STATUSFOTO1553",
                    }
                ],
            }
        }
        self.assertEqual(entradas_de_zapi(corpo), [])
        with patch(
            "produtos.atendimento_whatsapp_util._baixar_https_bytes",
            return_value=png,
        ):
            self.assertEqual(receber_reacoes_zapi(corpo), 1)
        gravada = WhatsAppMensagemAgro.objects.get(wa_id="reac-status-1")
        self.assertEqual(gravada.texto, "🙏")
        self.assertEqual(gravada.reply_wa_id, "STATUSFOTO1553")
        self.assertTrue(str(gravada.reply_texto).startswith("Status"))
        self.assertNotEqual(gravada.reply_texto, "Mensagem")
        self.assertIn("imagem", gravada.reply_texto)
        self.assertTrue(WhatsAppStatusAgro.objects.filter(wa_id="STATUSFOTO1553").exclude(arquivo="").exists())
        self.assertTrue(_url_previa_citacao(gravada))

    def test_reacao_de_status_sem_foto_nao_vira_mensagem(self):
        from produtos.atendimento_whatsapp_util import receber_reacoes_zapi

        corpo = {
            "message": {
                "_id": "reac-status-2",
                "metadata": {"from_me": False},
                "sender": {"identifier": "5511999990004"},
                "contents": [
                    {
                        "type": "REACTION",
                        "value": "🙏",
                        "message_id_reply": "STATUSSEMFOTO",
                    }
                ],
            }
        }
        self.assertEqual(receber_reacoes_zapi(corpo), 1)
        gravada = WhatsAppMensagemAgro.objects.get(wa_id="reac-status-2")
        self.assertEqual(gravada.reply_texto, "Status")
        self.assertEqual(gravada.texto, "🙏")

    def test_reacao_de_grupo_nao_vira_status(self):
        from produtos.atendimento_whatsapp_util import receber_reacoes_zapi

        conv = WhatsAppConversaAgro.objects.create(
            telefone="5511999990005",
            jid="5511999990005@s.whatsapp.net",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        corpo = {
            "message": {
                "_id": "reac-grupo-1",
                "metadata": {"from_me": False},
                "sender": {"identifier": "5511999990005", "name": "Luana"},
                "contents": [
                    {
                        "type": "REACTION",
                        "value": "❤️",
                        "message_id_reply": "FOTOGRUPO0800",
                        "internal_information": {"group_id": "120363292344348053"},
                    }
                ],
            }
        }
        self.assertEqual(receber_reacoes_zapi(corpo), 1)
        self.assertFalse(
            WhatsAppMensagemAgro.objects.filter(conversa=conv, reply_texto__startswith="Status").exists()
        )
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(conversa=conv).count(), 0)

    def test_reacao_de_grupo_fica_na_mensagem_se_ela_existir(self):
        from produtos.atendimento_whatsapp_util import receber_reacoes_zapi

        conv = WhatsAppConversaAgro.objects.create(
            telefone="5511999990006",
            jid="5511999990006@s.whatsapp.net",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        foto = WhatsAppMensagemAgro.objects.create(
            conversa=conv,
            direcao=WhatsAppMensagemAgro.DIRECAO_OUT,
            texto="[imagem]",
            tipo_midia="image",
            wa_id="FOTOGRUPO0800B",
        )
        corpo = {
            "isGroup": True,
            "phone": "120363292344348053-group",
            "message": {
                "_id": "reac-grupo-2",
                "metadata": {"from_me": False},
                "sender": {"identifier": "5511999990006", "name": "Luana"},
                "contents": [
                    {
                        "type": "REACTION",
                        "value": "❤️",
                        "message_id_reply": "FOTOGRUPO0800B",
                    }
                ],
            },
        }
        self.assertEqual(receber_reacoes_zapi(corpo), 1)
        foto.refresh_from_db()
        self.assertEqual(foto.reacoes, [{"emoji": "❤️", "from_me": False}])
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(conversa=conv).count(), 1)
        self.assertFalse(
            WhatsAppMensagemAgro.objects.filter(conversa=conv, reply_texto__startswith="Status").exists()
        )

    def test_bridge_reacao_de_grupo_nao_vira_status(self):
        from django.test import override_settings

        conv = WhatsAppConversaAgro.objects.create(
            telefone="5511999990007",
            jid="5511999990007@s.whatsapp.net",
            nome="Luana",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        with override_settings(AGRO_WA_BRIDGE_TOKEN="token-ensaio-reacao-grupo"):
            r = Client().post(
                reverse("api_atendimento_whatsapp_bridge_reacao"),
                data={
                    "jid": conv.jid,
                    "telefone": conv.telefone,
                    "nome": "Luana",
                    "target_wa_id": "FOTOGRUPO0800C",
                    "target_jid": "120363292344348053@g.us",
                    "emoji": "❤️",
                    "de_mim": False,
                    "de_status": True,
                    "de_grupo": True,
                    "evento_wa_id": "reac-grupo-bridge-1",
                },
                content_type="application/json",
                HTTP_HOST="127.0.0.1",
                HTTP_X_AGRO_WA_TOKEN="token-ensaio-reacao-grupo",
            )
        self.assertEqual(r.status_code, 200)
        self.assertFalse(r.json().get("achou"))
        self.assertEqual(WhatsAppMensagemAgro.objects.filter(conversa=conv).count(), 0)
        self.assertFalse(
            WhatsAppMensagemAgro.objects.filter(reply_texto__startswith="Status").exists()
        )


class FotoPerfilZapiTests(TransactionTestCase):
    def _jpeg(self):
        return b"\xff\xd8\xff" + b"foto-perfil-prova"

    def test_lista_nao_pede_foto(self):
        from produtos.atendimento_whatsapp_util import listar_fotos_pendentes

        WhatsAppConversaAgro.objects.create(
            jid="5511999000101@s.whatsapp.net",
            telefone="5511999000101",
            nome="Sem foto",
        )
        self.assertEqual(listar_fotos_pendentes(limit=3), [])

    def test_guarda_arquivo_e_tela_nao_mostra_o_link(self):
        from django.test import override_settings

        from produtos.atendimento_whatsapp_util import (
            guardar_foto_perfil_zapi,
            serializar_conversa,
        )

        conv = WhatsAppConversaAgro.objects.create(
            jid="5511999000102@s.whatsapp.net",
            telefone="5511999000102",
            nome="Cliente",
        )
        jpeg = self._jpeg()
        with override_settings(
            AGRO_WA_ZAPI_URL="https://api.omni.z-api.io",
            AGRO_WA_ZAPI_CHANNEL="canal-teste",
            AGRO_WA_ZAPI_SECRET="segredo-teste",
            AGRO_WA_ZAPI_TOKEN="token-teste",
        ):
            with patch(
                "produtos.atendimento_whatsapp_util.zapi_ativo", return_value=True
            ), patch(
                "produtos.atendimento_whatsapp_util._zapi_get",
                return_value=(200, {"photoUrl": "https://pps.whatsapp.net/v/foto-vence.jpg"}),
            ) as get_foto, patch(
                "produtos.atendimento_whatsapp_util._baixar_https_bytes",
                return_value=jpeg,
            ):
                ok, err = guardar_foto_perfil_zapi(conv.pk)
        self.assertTrue(ok, err)
        self.assertEqual(get_foto.call_count, 1)
        self.assertIn("/contacts/5511999000102/photo", get_foto.call_args[0][0])
        conv.refresh_from_db()
        self.assertTrue(conv.foto_perfil)
        self.assertEqual(bytes(conv.foto_perfil.read()), jpeg)
        tela = serializar_conversa(conv)
        self.assertEqual(tela["foto_url"], f"/api/atendimento-whatsapp/foto/{conv.pk}/")
        self.assertNotIn("http", tela["foto_url"])
        self.assertNotIn("pps.whatsapp", tela["foto_url"])

    def test_mensagem_sem_foto_pede_uma_vez(self):
        from produtos.atendimento_whatsapp_util import esperar_fila_foto_zapi

        jpeg = self._jpeg()
        with patch(
            "produtos.atendimento_whatsapp_util.zapi_ativo", return_value=True
        ), patch(
            "produtos.atendimento_whatsapp_util.zapi_cfg",
            return_value=("https://api.omni.z-api.io", "canal-teste", "s", "55", "t"),
        ), patch(
            "produtos.atendimento_whatsapp_util._zapi_get",
            return_value=(200, {"photoUrl": "https://pps.whatsapp.net/v/foto-vence.jpg"}),
        ) as get_foto, patch(
            "produtos.atendimento_whatsapp_util._baixar_https_bytes",
            return_value=jpeg,
        ):
            msg, err = processar_entrada(
                jid="5511999000103@s.whatsapp.net",
                texto="Oi",
                nome="Uma",
                telefone="5511999000103",
                wa_id="foto-zapi-1",
            )
            self.assertIsNotNone(msg, err)
            esperar_fila_foto_zapi(timeout=4)
            processar_entrada(
                jid="5511999000103@s.whatsapp.net",
                texto="Oi de novo",
                nome="Uma",
                telefone="5511999000103",
                wa_id="foto-zapi-2",
            )
            esperar_fila_foto_zapi(timeout=4)
        self.assertEqual(get_foto.call_count, 1)
        conv = WhatsAppConversaAgro.objects.get(telefone="5511999000103")
        self.assertTrue(conv.foto_perfil)

    def test_duas_conversas_uma_foto_por_vez(self):
        from produtos.atendimento_whatsapp_util import (
            agendar_foto_perfil_zapi,
            esperar_fila_foto_zapi,
        )

        a = WhatsAppConversaAgro.objects.create(
            jid="5511999000104@s.whatsapp.net", telefone="5511999000104", nome="A"
        )
        b = WhatsAppConversaAgro.objects.create(
            jid="5511999000105@s.whatsapp.net", telefone="5511999000105", nome="B"
        )
        visto = []
        ativo = {"n": 0, "max": 0}

        def _get(_caminho):
            ativo["n"] += 1
            ativo["max"] = max(ativo["max"], ativo["n"])
            visto.append(_caminho)
            ativo["n"] -= 1
            return 200, {"photoUrl": "https://pps.whatsapp.net/v/foto-vence.jpg"}

        with patch(
            "produtos.atendimento_whatsapp_util.zapi_ativo", return_value=True
        ), patch(
            "produtos.atendimento_whatsapp_util.zapi_cfg",
            return_value=("https://api.omni.z-api.io", "canal-teste", "s", "55", "t"),
        ), patch(
            "produtos.atendimento_whatsapp_util._zapi_get", side_effect=_get
        ), patch(
            "produtos.atendimento_whatsapp_util._baixar_https_bytes",
            return_value=self._jpeg(),
        ):
            agendar_foto_perfil_zapi(a)
            agendar_foto_perfil_zapi(b)
            esperar_fila_foto_zapi(timeout=4)
        self.assertEqual(len(visto), 2)
        self.assertEqual(ativo["max"], 1)
        a.refresh_from_db()
        b.refresh_from_db()
        self.assertTrue(a.foto_perfil)
        self.assertTrue(b.foto_perfil)

    def test_envio_da_loja_pede_foto_se_ainda_nao_tem(self):
        from produtos.atendimento_whatsapp_util import (
            enviar_loja,
            listar_fotos_pendentes,
        )

        conv = WhatsAppConversaAgro.objects.create(
            jid="5511999000106@s.whatsapp.net",
            telefone="5511999000106",
            nome="Envio",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        outra = WhatsAppConversaAgro.objects.create(
            jid="5511999000107@s.whatsapp.net",
            telefone="5511999000107",
            nome="Parada",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        with patch("produtos.atendimento_whatsapp_util.zapi_ativo", return_value=False):
            self.assertEqual(listar_fotos_pendentes(limit=80), [])
            msg, err = enviar_loja(conversa_id=conv.pk, texto="Oi", autor="Loja")
            self.assertIsNotNone(msg, err)
            pend = listar_fotos_pendentes(limit=80)
            self.assertEqual(len(pend), 1)
            self.assertEqual(pend[0]["id"], conv.pk)
            self.assertNotEqual(pend[0]["id"], outra.pk)
            enviar_loja(conversa_id=conv.pk, texto="Oi de novo", autor="Loja")
            self.assertEqual(len(listar_fotos_pendentes(limit=80)), 1)

    def test_arquivo_sumido_pede_de_novo(self):
        from produtos.atendimento_whatsapp_util import (
            esperar_fila_foto_zapi,
            guardar_foto_perfil_zapi,
            serializar_conversa,
        )

        conv = WhatsAppConversaAgro.objects.create(
            jid="5511999000108@s.whatsapp.net",
            telefone="5511999000108",
            nome="Sumiu",
        )
        jpeg = self._jpeg()
        with patch(
            "produtos.atendimento_whatsapp_util.zapi_ativo", return_value=True
        ), patch(
            "produtos.atendimento_whatsapp_util.zapi_cfg",
            return_value=("https://api.omni.z-api.io", "canal-teste", "s", "55", "t"),
        ), patch(
            "produtos.atendimento_whatsapp_util._zapi_get",
            return_value=(200, {"photoUrl": "https://pps.whatsapp.net/v/foto-vence.jpg"}),
        ) as get_foto, patch(
            "produtos.atendimento_whatsapp_util._baixar_https_bytes",
            return_value=jpeg,
        ):
            ok, err = guardar_foto_perfil_zapi(conv.pk)
            self.assertTrue(ok, err)
            conv.refresh_from_db()
            conv.foto_perfil.delete(save=False)
            cache = getattr(
                __import__(
                    "produtos.atendimento_whatsapp_util", fromlist=["_foto_no_disco"]
                )._foto_no_disco,
                "_cache",
                None,
            )
            if isinstance(cache, dict):
                cache.clear()
            self.assertEqual(serializar_conversa(conv)["foto_url"], "")
            msg, err_msg = processar_entrada(
                jid=conv.jid,
                texto="Voltou",
                nome="Sumiu",
                telefone=conv.telefone,
                wa_id="foto-zapi-sumiu",
            )
            self.assertIsNotNone(msg, err_msg)
            esperar_fila_foto_zapi(timeout=4)
        self.assertEqual(get_foto.call_count, 2)
        conv.refresh_from_db()
        self.assertTrue(conv.foto_perfil)
        self.assertEqual(
            serializar_conversa(conv)["foto_url"],
            f"/api/atendimento-whatsapp/foto/{conv.pk}/",
        )
