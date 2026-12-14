"""Menu Centro/Vila em botões. Sem rede e sem segredo real."""
from __future__ import annotations

import os
import urllib.error
from io import BytesIO
from unittest.mock import patch

from django.test import SimpleTestCase, override_settings

from datetime import datetime, timezone as dt_timezone

from produtos.atendimento_whatsapp_util import (
    _acrescentar_confirma_loja,
    textos_saudacao_ou_menu,
    MSG_BOTOES_LOJA,
    MSG_MENU,
    _enviar_menu_botoes_ou_texto,
    _preencher_msg_bot,
    _ts_aware,
    corpo_botoes_loja,
    entradas_de_zapi,
    enviar_botoes_loja,
    texto_botoes_loja,
    texto_pede_digitar_loja,
    zapi_cfg,
)


class _Conv:
    def __init__(self, telefone="5511999999999"):
        self.telefone = telefone
        self.jid = telefone + "@s.whatsapp.net"
        self.nome = "Ana"
        self.loja = ""


class BotoesLojaTests(SimpleTestCase):
    def test_campo_vazio_usa_o_texto_de_hoje(self):
        self.assertNotIn("Responda *1*", MSG_BOTOES_LOJA)
        self.assertEqual(texto_botoes_loja({}), MSG_BOTOES_LOJA)
        self.assertEqual(texto_botoes_loja({"msg_botoes_loja": "  "}), MSG_BOTOES_LOJA)
        self.assertEqual(texto_botoes_loja({"msg_botoes_loja": "Qual loja?"}), "Qual loja?")

    def test_botoes_sao_centro_e_vila(self):
        corpo = corpo_botoes_loja("5511999999999", MSG_BOTOES_LOJA)
        self.assertEqual(corpo["content"]["type"], "INTERACTIVE_BUTTON")
        self.assertEqual(
            [(b["id"], b["title"]) for b in corpo["content"]["attachments"]],
            [("1", "Centro"), ("2", "Vila Elias")],
        )
        self.assertNotIn("Responda *1*", corpo["content"]["body"]["message"])

    def test_menu_de_1_e_2_pede_botao_e_oi_nao(self):
        menu = _preencher_msg_bot(MSG_MENU, {}, None)
        self.assertTrue(texto_pede_digitar_loja(menu, {}, None))
        self.assertFalse(texto_pede_digitar_loja("oi", {}, None))

    def test_toque_no_botao_vira_1(self):
        corpo = {
            "message": {
                "_id": "b1",
                "sender": {"identifier": "5511999998888", "name": "Ana"},
                "contents": [{"type": "button", "button": {"id": "1", "title": "Centro"}}],
            }
        }
        itens = entradas_de_zapi(corpo)
        self.assertEqual(len(itens), 1)
        self.assertEqual(itens[0]["texto"], "1")

    @override_settings(
        AGRO_WA_ZAPI_URL="https://api.omni.z-api.io",
        AGRO_WA_ZAPI_CHANNEL="",
        AGRO_WA_ZAPI_SECRET="",
        AGRO_WA_ZAPI_TOKEN="tok-teste",
        AGRO_WA_ZAPI_NUMERO="5513997673389",
    )
    def test_chave_reserva_quando_o_secret_falta(self):
        antes = {k: os.environ.get(k) for k in ("ZAPI_OMNI_CHANNEL", "ZAPI_OMNI_SECRET", "ZAPI_OMNI_KEYS")}
        os.environ["ZAPI_OMNI_CHANNEL"] = "CANAL-TESTE"
        os.environ.pop("ZAPI_OMNI_SECRET", None)
        os.environ["ZAPI_OMNI_KEYS"] = "segredo-teste"
        try:
            _url, canal, secret, _numero, _token = zapi_cfg()
            self.assertEqual(canal, "CANAL-TESTE")
            self.assertEqual(secret, "segredo-teste")
        finally:
            for k, v in antes.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    @override_settings(
        AGRO_WA_ZAPI_URL="https://api.omni.z-api.io",
        AGRO_WA_ZAPI_CHANNEL="CANAL-TESTE",
        AGRO_WA_ZAPI_SECRET="segredo-teste",
        AGRO_WA_ZAPI_TOKEN="tok-teste",
        AGRO_WA_ZAPI_NUMERO="5513997673389",
    )
    def test_rota_publica_sem_wapi(self):
        with patch("produtos.atendimento_whatsapp_util._zapi_post", return_value={"messageId": "m1"}) as post:
            out = enviar_botoes_loja("5511999999999", "Qual loja?")
        self.assertTrue(out["ok"])
        caminho = post.call_args[0][0]
        self.assertTrue(caminho.startswith("/v1/channels/CANAL-TESTE/send-button-list"))
        self.assertNotIn("w-api", caminho)
        self.assertEqual(post.call_args[0][1]["content"]["type"], "INTERACTIVE_BUTTON")

    @override_settings(
        AGRO_WA_ZAPI_URL="https://api.omni.z-api.io",
        AGRO_WA_ZAPI_CHANNEL="CANAL-TESTE",
        AGRO_WA_ZAPI_SECRET="segredo-teste",
        AGRO_WA_ZAPI_TOKEN="tok-teste",
        AGRO_WA_ZAPI_NUMERO="5513997673389",
    )
    def test_recusa_volta_ao_texto_1_e_2(self):
        recusa = urllib.error.HTTPError(
            "https://api.omni.z-api.io/v1/channels/x/send-button-list",
            400,
            "no",
            {},
            BytesIO(b""),
        )
        conv = _Conv()
        with patch("produtos.atendimento_whatsapp_util._zapi_post", side_effect=recusa):
            with patch("produtos.atendimento_whatsapp_util.responder_bot") as bot:
                _enviar_menu_botoes_ou_texto(conv, MSG_MENU, 3, {})
        bot.assert_called_once()
        self.assertEqual(bot.call_args[0][1], MSG_MENU)
        self.assertEqual(bot.call_args[1]["delay_seg"], 3)
        self.assertFalse(bot.call_args[1].get("ja_enviado"))

    @override_settings(
        AGRO_WA_ZAPI_URL="https://api.omni.z-api.io",
        AGRO_WA_ZAPI_CHANNEL="CANAL-TESTE",
        AGRO_WA_ZAPI_SECRET="segredo-teste",
        AGRO_WA_ZAPI_TOKEN="tok-teste",
        AGRO_WA_ZAPI_NUMERO="5513997673389",
    )
    def test_aceite_nao_reenvia_o_texto_1_e_2(self):
        conv = _Conv()
        with patch("produtos.atendimento_whatsapp_util._zapi_post", return_value={"messageId": "m9"}):
            with patch("produtos.atendimento_whatsapp_util.responder_bot") as bot:
                _enviar_menu_botoes_ou_texto(conv, MSG_MENU, 3, {})
        bot.assert_called_once()
        self.assertEqual(bot.call_args[0][1], MSG_BOTOES_LOJA)
        self.assertTrue(bot.call_args[1]["ja_enviado"])
        self.assertEqual(bot.call_args[1]["wa_id"], "m9")
        self.assertNotIn("Responda *1*", bot.call_args[0][1])

    def test_hora_de_envio_nao_e_a_hora_da_chegada(self):
        envio = datetime(2026, 12, 8, 15, 30, tzinfo=dt_timezone.utc)
        ms = int(envio.timestamp() * 1000)
        corpo = {
            "type": "ReceivedCallback",
            "phone": "5511999998888",
            "fromMe": False,
            "momment": ms,
            "messageId": "MSG-HORA-1",
            "text": {"message": "oi de segunda"},
        }
        itens = entradas_de_zapi(corpo)
        self.assertEqual(len(itens), 1)
        self.assertEqual(itens[0]["ts"], ms)
        quando = _ts_aware(itens[0]["ts"])
        self.assertEqual(quando.astimezone(dt_timezone.utc).date().isoformat(), "2026-12-08")
        self.assertEqual(quando.astimezone(dt_timezone.utc).strftime("%H:%M"), "15:30")

    def test_created_em_texto_tambem_vale(self):
        corpo = {
            "message": {
                "_id": "abc",
                "created": "2026-12-08T15:30:00Z",
                "sender": {"identifier": "5511999998888", "name": "Ana"},
                "contents": [{"type": "TEXT", "message": "oi"}],
            }
        }
        itens = entradas_de_zapi(corpo)
        self.assertEqual(itens[0]["ts"], "2026-12-08T15:30:00Z")
        quando = _ts_aware(itens[0]["ts"])
        self.assertEqual(quando.astimezone(dt_timezone.utc).date().isoformat(), "2026-12-08")

    def test_loja_fechada_nao_manda_o_certo(self):
        lote = ["Loja fechada hoje."]
        _acrescentar_confirma_loja(
            lote,
            fechada=True,
            ok="Certo! Você está falando com a loja do *Vila Elias*.\n\nComo podes ajudar hoje?",
            ausencia="ocupada",
            ausencia_ligada=True,
        )
        self.assertEqual(lote, ["Loja fechada hoje."])

    def test_loja_aberta_manda_o_certo(self):
        lote = []
        _acrescentar_confirma_loja(
            lote,
            fechada=False,
            ok="Certo! Você está falando com a loja do *Centro*.",
            ausencia="ocupada",
            ausencia_ligada=True,
        )
        self.assertEqual(lote[0], "Certo! Você está falando com a loja do *Centro*.")
        self.assertEqual(lote[1], "ocupada")

    def test_sem_loja_so_o_menu(self):
        lote = textos_saudacao_ou_menu(
            tem_loja=False,
            saudacao="Olá! Bem-vindo à *GM Agro*.",
            menu="Por qual loja você quer falar?",
        )
        self.assertEqual(lote, ["Por qual loja você quer falar?"])

    def test_com_loja_so_a_saudacao(self):
        lote = textos_saudacao_ou_menu(
            tem_loja=True,
            saudacao="Olá! Bem-vindo à *GM Agro*.",
            menu="Por qual loja você quer falar?",
        )
        self.assertEqual(lote, ["Olá! Bem-vindo à *GM Agro*."])
