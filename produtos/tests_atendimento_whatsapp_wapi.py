"""W-API no ensaio: config vazia fica na ponte atual. Sem rede."""
from __future__ import annotations

import json
import os
from unittest import mock
from urllib.request import Request

from django.test import RequestFactory, SimpleTestCase

from produtos.atendimento_whatsapp_util import (
    MSG_BOTOES_LOJA,
    MSG_MENU,
    interpretar_loja,
    ponte_ligada_pela_wapi,
    texto_botoes_loja,
    texto_pede_digitar_loja,
    wapi_ensaio_conectada,
)
from produtos.atendimento_whatsapp_wapi import (
    ativo,
    config_pronta,
    corpo_botoes_loja,
    extrair_mensagem_recebida,
    kwargs_entrada,
    pedido_botoes_loja,
    pedido_enviar_texto,
    pedido_registrar_webhook,
    pedido_status,
    redigir_corpo,
    telefone_para_wapi,
    url_webhook_publica,
)
from produtos.views_atendimento_whatsapp import api_atendimento_whatsapp_ensaio_wapi_webhook


class WapiConfigTests(SimpleTestCase):
    def setUp(self):
        self._antes = {
            k: os.environ.get(k)
            for k in (
                "AGRO_WA_TESTE",
                "AGRO_WA_WAPI_TOKEN",
                "AGRO_WA_WAPI_INSTANCE_ID",
                "AGRO_WA_WAPI_WEBHOOK_URL",
            )
        }
        for k in self._antes:
            os.environ.pop(k, None)

    def tearDown(self):
        for k, v in self._antes.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def test_config_vazia_nao_liga(self):
        os.environ["AGRO_WA_TESTE"] = "1"
        self.assertFalse(config_pronta())
        self.assertFalse(ativo())

    def test_sem_ensaio_nao_liga_mesmo_com_config(self):
        os.environ["AGRO_WA_WAPI_TOKEN"] = "token-teste"
        os.environ["AGRO_WA_WAPI_INSTANCE_ID"] = "INST-TESTE"
        self.assertTrue(config_pronta())
        self.assertFalse(ativo())

    def test_ensaio_com_config_nao_envia_durante_o_teste(self):
        os.environ["AGRO_WA_TESTE"] = "1"
        os.environ["AGRO_WA_WAPI_TOKEN"] = "token-teste"
        os.environ["AGRO_WA_WAPI_INSTANCE_ID"] = "INST-TESTE"
        self.assertTrue(config_pronta())
        self.assertFalse(ativo())

    def test_pedido_de_texto_usa_a_rota_publica(self):
        req = pedido_enviar_texto("token-teste", "INST-TESTE", "5511999999999", "olá")
        self.assertIsInstance(req, Request)
        self.assertEqual(req.get_method(), "POST")
        self.assertTrue(
            req.full_url.startswith("https://api.w-api.app/v1/message/send-text?instanceId=INST-TESTE")
        )
        self.assertNotIn("/quere/", req.full_url)
        self.assertEqual(req.get_header("Authorization"), "Bearer token-teste")
        corpo = json.loads(req.data.decode("utf-8"))
        self.assertEqual(corpo, {"phone": "5511999999999", "message": "olá"})

    def test_pedido_de_status_nao_pede_qr(self):
        req = pedido_status("token-teste", "INST-TESTE")
        self.assertEqual(req.get_method(), "GET")
        self.assertTrue(
            req.full_url.startswith(
                "https://api.w-api.app/v1/instance/status-instance?instanceId=INST-TESTE"
            )
        )
        self.assertNotIn("qr-code", req.full_url)
        self.assertNotIn("disconnect", req.full_url)

    def test_registro_do_webhook_usa_value_e_recusa_localhost(self):
        url = "https://sky-attacks-asus-arrangements.trycloudflare.com/api/atendimento-whatsapp/ensaio/wapi/webhook/"
        self.assertTrue(url_webhook_publica(url))
        self.assertFalse(url_webhook_publica("http://127.0.0.1:8011/api/atendimento-whatsapp/ensaio/wapi/webhook/"))
        req = pedido_registrar_webhook("token-teste", "INST-TESTE", url)
        self.assertEqual(req.get_method(), "PUT")
        self.assertTrue(
            req.full_url.startswith(
                "https://api.w-api.app/v1/webhook/update-webhook-received?instanceId=INST-TESTE"
            )
        )
        self.assertEqual(json.loads(req.data.decode("utf-8")), {"value": url})
        self.assertNotIn("qr-code", req.full_url)

    def test_message_received_com_conversation(self):
        info = extrair_mensagem_recebida(
            {
                "event": "message.received",
                "instanceId": "NAO-GRAVAR",
                "data": {
                    "messageId": "ABC",
                    "phone": "5511988887777",
                    "pushName": "Ana",
                    "fromMe": False,
                    "message": {"conversation": "oi"},
                },
            }
        )
        self.assertTrue(info["criar"])
        self.assertEqual(info["texto"], "oi")
        self.assertEqual(info["telefone"], "5511988887777")
        self.assertEqual(info["nome"], "Ana")
        self.assertFalse(info["de_mim"])
        entrada = kwargs_entrada(info)
        self.assertEqual(entrada["jid"], "5511988887777@s.whatsapp.net")
        self.assertEqual(entrada["texto"], "oi")

    def test_webhook_received_com_extended_text(self):
        info = extrair_mensagem_recebida(
            {
                "event": "webhookReceived",
                "sender": {"id": "5511988887777@s.whatsapp.net", "pushName": "Bia"},
                "msgContent": {"extendedTextMessage": {"text": "olá"}},
                "messageId": "XYZ",
            }
        )
        self.assertTrue(info["criar"])
        self.assertEqual(info["texto"], "olá")
        self.assertEqual(info["telefone"], "5511988887777")
        self.assertEqual(info["nome"], "Bia")

    def test_text_message_do_callback_real(self):
        info = extrair_mensagem_recebida(
            {
                "type": "ReceivedCallback",
                "phone": "5511988887777",
                "senderName": "Caio",
                "fromMe": False,
                "text": {"message": "oi"},
                "messageId": "M1",
            }
        )
        self.assertTrue(info["criar"])
        self.assertEqual(info["texto"], "oi")
        self.assertEqual(info["telefone"], "5511988887777")

    def test_grupo_e_status_nao_criam_conversa(self):
        grupo = extrair_mensagem_recebida(
            {
                "event": "message.received",
                "isGroup": True,
                "phone": "5511988887777",
                "message": {"conversation": "oi"},
            }
        )
        self.assertFalse(grupo["criar"])
        status = extrair_mensagem_recebida(
            {"event": "webhookConnected", "phone": "5511988887777", "text": {"message": "oi"}}
        )
        self.assertFalse(status["criar"])

    def test_corpo_gravado_nao_leva_token(self):
        limpo = redigir_corpo(
            {
                "event": "message.received",
                "token": "SEGREDO",
                "instanceId": "INST",
                "data": {"message": {"conversation": "oi"}, "phone": "5511988887777"},
            }
        )
        self.assertEqual(limpo["token"], "***")
        self.assertEqual(limpo["instanceId"], "***")
        self.assertEqual(limpo["data"]["message"]["conversation"], "oi")
        self.assertNotIn("SEGREDO", json.dumps(limpo))

    def test_grupo_nao_vira_telefone(self):
        self.assertEqual(telefone_para_wapi("5511999999999", "123@g.us"), "")
        self.assertEqual(telefone_para_wapi("", "5511999999999@s.whatsapp.net"), "5511999999999")

    def test_botoes_usam_a_rota_e_o_texto_1_ou_2_continua(self):
        self.assertIn("Responda *1*", MSG_MENU)
        self.assertNotIn("Responda *1*", MSG_BOTOES_LOJA)
        corpo = corpo_botoes_loja("5511999999999", MSG_BOTOES_LOJA)
        self.assertEqual(corpo["phone"], "5511999999999")
        self.assertIn("\n", corpo["message"])
        self.assertEqual(
            [b["label"] for b in corpo["buttons"]],
            ["Centro", "Vila"],
        )
        self.assertEqual(corpo["buttons"][0]["buttonText"]["displayText"], "Centro")
        self.assertEqual(corpo["buttons"][1]["buttonId"], "2")
        self.assertNotIn("buttonList", corpo)
        req = pedido_botoes_loja("token-teste", "INST-TESTE", "5511999999999", MSG_BOTOES_LOJA)
        self.assertEqual(req.get_method(), "POST")
        self.assertTrue(
            req.full_url.startswith(
                "https://api.w-api.app/v1/message/send-button-list?instanceId=INST-TESTE"
            )
        )
        self.assertEqual(req.get_header("Authorization"), "Bearer token-teste")

    def test_ensaio_sem_config_nao_liga_a_bolinha_pela_wapi(self):
        self.assertFalse(wapi_ensaio_conectada())

    def test_wapi_conectada_deixa_a_bolinha_ligada(self):
        info = ponte_ligada_pela_wapi(
            {
                "status": "desconectado",
                "conectada": False,
                "ponte_viva": False,
                "numero": "5513997673389",
                "aviso": "Não está recebendo",
                "qr": "data:image/png",
                "pairing_code": "1234",
            }
        )
        self.assertTrue(info["ponte_viva"])
        self.assertTrue(info["conectada"])
        self.assertEqual(info["status"], "conectado")
        self.assertEqual(info["numero"], "")
        self.assertEqual(info["qr"], "")
        self.assertEqual(info["aviso"], "")

    def test_texto_dos_botoes_vazio_usa_o_de_hoje_e_o_menu_1_ou_2_fica(self):
        self.assertIn("Responda *1*", MSG_MENU)
        self.assertEqual(texto_botoes_loja({}), MSG_BOTOES_LOJA)
        self.assertEqual(texto_botoes_loja({"msg_botoes_loja": "  "}), MSG_BOTOES_LOJA)
        self.assertEqual(texto_botoes_loja({"msg_botoes_loja": "Qual loja?"}), "Qual loja?")
        self.assertNotIn("Responda *1*", MSG_BOTOES_LOJA)

    def test_toque_no_botao_centro_escolhe_a_loja(self):
        info = extrair_mensagem_recebida(
            {
                "event": "webhookReceived",
                "sender": {"id": "5511988887777"},
                "msgContent": {
                    "templateButtonReplyMessage": {
                        "selectedDisplayText": "Centro",
                        "selectedID": "1",
                    }
                },
            }
        )
        self.assertTrue(info["criar"])
        self.assertEqual(info["texto"], "Centro")
        self.assertEqual(interpretar_loja(info["texto"]), "centro")
        so_id = extrair_mensagem_recebida(
            {
                "event": "webhookReceived",
                "phone": "5511988887777",
                "msgContent": {"templateButtonReplyMessage": {"selectedID": "2"}},
            }
        )
        self.assertEqual(so_id["texto"], "2")
        self.assertEqual(interpretar_loja(so_id["texto"]), "vila")
        class Conv:
            nome = ""
            telefone = ""
            loja = "pendente"

        cfg = {"msg_menu": MSG_MENU, "msg_pedir_de_novo": "Responda *1* para o Centro ou *2* para a Vila Elias."}
        self.assertTrue(texto_pede_digitar_loja(MSG_MENU, cfg, Conv()))
        self.assertFalse(texto_pede_digitar_loja("Certo, loja do Centro.", cfg, Conv()))

    def test_webhook_fora_do_ensaio_nao_existe(self):
        req = RequestFactory().post(
            "/api/atendimento-whatsapp/ensaio/wapi/webhook/",
            data="{}",
            content_type="application/json",
        )
        r = api_atendimento_whatsapp_ensaio_wapi_webhook(req)
        self.assertEqual(r.status_code, 404)

    def test_webhook_do_ensaio_dispara_a_entrada(self):
        os.environ["AGRO_WA_TESTE"] = "1"
        req = RequestFactory().post(
            "/api/atendimento-whatsapp/ensaio/wapi/webhook/",
            data=json.dumps(
                {
                    "event": "webhookReceived",
                    "sender": {"id": "5511988887777"},
                    "msgContent": {"extendedTextMessage": {"text": "oi"}},
                    "token": "SEGREDO",
                }
            ),
            content_type="application/json",
        )
        with mock.patch("produtos.views_atendimento_whatsapp.threading.Thread") as thread:
            thread.return_value.start.return_value = None
            r = api_atendimento_whatsapp_ensaio_wapi_webhook(req)
        self.assertEqual(r.status_code, 200)
        corpo = json.loads(r.content.decode("utf-8"))
        self.assertTrue(corpo["ok"])
        self.assertTrue(corpo["conversa"])
        self.assertNotIn("SEGREDO", r.content.decode("utf-8"))
        kwargs = thread.call_args.kwargs["args"][0]
        self.assertEqual(kwargs["texto"], "oi")
        self.assertEqual(kwargs["telefone"], "5511988887777")
