"""Testes — atendimento WhatsApp (bot Vila/Centro)."""
from __future__ import annotations

from datetime import datetime

from django.contrib.auth import get_user_model
from django.test import Client, SimpleTestCase, TestCase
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
        with patch("produtos.atendimento_whatsapp_bot_config.carregar_bot", return_value=cfg):
            with patch("produtos.atendimento_whatsapp_bot_config.fora_do_horario", return_value=True):
                processar_entrada(jid="5513999000666@s.whatsapp.net", texto="Oi", wa_id="fora-1")
                processar_entrada(jid="5513999000666@s.whatsapp.net", texto="Oi de novo", wa_id="fora-2")
        n = WhatsAppMensagemAgro.objects.filter(direcao="bot").count()
        self.assertEqual(n, 1)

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
        from produtos.models import ClienteAgro

        ClienteAgro.objects.create(nome="Renan Hinnen 1403", whatsapp="13997851403")
        lid = "201812074319879@lid"
        processar_entrada(jid=lid, texto="Oi", nome="Renan Hinnen", wa_id="gemeo-1")
        processar_entrada(
            jid="5513997851403@s.whatsapp.net",
            texto="Oi",
            nome="Renan Hinnen 1403",
            wa_id="gemeo-2",
        )
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 2)
        processar_entrada(jid=lid, texto="fiado", nome="Renan Hinnen", wa_id="gemeo-3")
        self.assertEqual(WhatsAppConversaAgro.objects.count(), 1)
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
        enviar_loja(conversa_id=conv.pk, texto="Já te ajudo", autor="Loja")
        conv.refresh_from_db()
        self.assertFalse(conv.aguardando_loja)
        self.assertEqual(serializar_conversa(conv)["status"], "ok")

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
        from produtos.atendimento_whatsapp_util import enviar_loja, listar_conversas

        processar_entrada(jid="5513999222001@s.whatsapp.net", texto="oi", nome="Sem loja")
        processar_entrada(jid="5513999222002@s.whatsapp.net", texto="2", nome="Vila espera")
        processar_entrada(jid="5513999222003@s.whatsapp.net", texto="1", nome="Centro ok")
        sem = WhatsAppConversaAgro.objects.get(telefone="5513999222001")
        vila = WhatsAppConversaAgro.objects.get(telefone="5513999222002")
        centro = WhatsAppConversaAgro.objects.get(telefone="5513999222003")
        enviar_loja(conversa_id=centro.pk, texto="já vi", autor="Loja")
        ids = {c["id"] for c in listar_conversas(loja="espera")}
        self.assertIn(sem.pk, ids)
        self.assertIn(vila.pk, ids)
        self.assertNotIn(centro.pk, ids)
        self.assertIn(vila.pk, {c["id"] for c in listar_conversas(loja="vila")})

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
