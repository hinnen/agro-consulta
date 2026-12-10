"""W-API no ensaio: config vazia fica na ponte atual. Sem rede."""
from __future__ import annotations

import json
import os
from urllib.request import Request

from django.test import RequestFactory, SimpleTestCase

from produtos.atendimento_whatsapp_util import (
    MSG_BOTOES_LOJA,
    MSG_MENU,
    ponte_ligada_pela_wapi,
    texto_pede_digitar_loja,
    wapi_ensaio_conectada,
)
from produtos.atendimento_whatsapp_wapi import (
    ativo,
    config_pronta,
    corpo_botoes_loja,
    esboco_recebido,
    pedido_botoes_loja,
    pedido_enviar_texto,
    pedido_status,
    telefone_para_wapi,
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

    def test_webhook_continua_esboco(self):
        info = esboco_recebido()
        self.assertFalse(info["pronto"])
        self.assertTrue(info["esboco"])
        self.assertNotIn("texto", info)
        self.assertNotIn("phone", info)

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
            [b["label"] for b in corpo["buttonList"]["buttons"]],
            ["Centro", "Vila"],
        )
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

    def test_menu_de_1_ou_2_e_reconhecido_e_outro_texto_nao(self):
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

    def test_webhook_do_ensaio_nao_grava(self):
        os.environ["AGRO_WA_TESTE"] = "1"
        req = RequestFactory().post(
            "/api/atendimento-whatsapp/ensaio/wapi/webhook/",
            data=json.dumps(
                {
                    "event": "webhookReceived",
                    "msgContent": {"conversation": "não gravar"},
                }
            ),
            content_type="application/json",
        )
        r = api_atendimento_whatsapp_ensaio_wapi_webhook(req)
        self.assertEqual(r.status_code, 200)
        corpo = json.loads(r.content.decode("utf-8"))
        self.assertFalse(corpo["ok"])
        self.assertTrue(corpo["esboco"])
        self.assertFalse(corpo["pronto"])
