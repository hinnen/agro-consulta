"""Z-API Omni da loja. Sem rede e sem segredo real."""
from __future__ import annotations

import json
import os

from django.test import SimpleTestCase

from produtos.atendimento_whatsapp_util import MSG_BOTOES_LOJA, MSG_MENU
from produtos.atendimento_whatsapp_zapi import (
    ativo,
    config_pronta,
    corpo_botoes_loja,
    corpo_texto,
    pedido,
)


class ZapiLojaTests(SimpleTestCase):
    def setUp(self):
        self._antes = {
            k: os.environ.get(k)
            for k in ("ZAPI_OMNI_CHANNEL", "ZAPI_OMNI_SECRET", "ZAPI_OMNI_KEYS", "AGRO_WA_WAPI_TOKEN")
        }
        for k in self._antes:
            os.environ.pop(k, None)

    def tearDown(self):
        for k, v in self._antes.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def test_sem_config_nao_liga(self):
        self.assertFalse(config_pronta())
        self.assertFalse(ativo())

    def test_config_nao_chama_rede_no_teste(self):
        os.environ["ZAPI_OMNI_CHANNEL"] = "CANAL-TESTE"
        os.environ["ZAPI_OMNI_SECRET"] = "segredo-teste"
        self.assertTrue(config_pronta())
        self.assertFalse(ativo())

    def test_chave_reserva_quando_o_secret_falta(self):
        os.environ["ZAPI_OMNI_CHANNEL"] = "CANAL-TESTE"
        os.environ["ZAPI_OMNI_KEYS"] = "segredo-teste"
        self.assertTrue(config_pronta())

    def test_botoes_centro_e_vila_e_o_texto_1_ou_2_continua(self):
        self.assertIn("Responda *1*", MSG_MENU)
        corpo = corpo_botoes_loja("5511999999999", MSG_BOTOES_LOJA)
        self.assertEqual(corpo["content"]["type"], "INTERACTIVE_BUTTON")
        self.assertEqual(
            [(b["id"], b["title"]) for b in corpo["content"]["attachments"]],
            [("1", "Centro"), ("2", "Vila")],
        )
        self.assertNotIn("Responda *1*", corpo["content"]["body"]["message"])
        req = pedido("/send-button-list", "segredo-teste", "CANAL-TESTE", corpo)
        self.assertEqual(req.get_method(), "POST")
        self.assertTrue(
            req.full_url.startswith(
                "https://api.omni.z-api.io/v1/channels/CANAL-TESTE/send-button-list"
            )
        )
        self.assertNotIn("w-api.app", req.full_url)
        self.assertEqual(req.get_header("Authorization"), "Bearer segredo-teste")
        self.assertEqual(json.loads(req.data.decode("utf-8"))["content"]["type"], "INTERACTIVE_BUTTON")

    def test_texto_usa_a_rota_publica(self):
        corpo = corpo_texto("5511999999999", "olá")
        self.assertEqual(corpo["content"]["type"], "TEXT")
        self.assertEqual(corpo["content"]["body"]["message"], "olá")
        req = pedido("/send-text", "segredo-teste", "CANAL-TESTE", corpo)
        self.assertTrue(req.full_url.startswith("https://api.omni.z-api.io/v1/channels/CANAL-TESTE/send-text"))
        self.assertNotIn("api.w-api.app", req.full_url)
