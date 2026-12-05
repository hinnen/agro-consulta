"""Testes — conversão venda × Zap (ensaio)."""
from __future__ import annotations

import json
import os

from django.test import Client, SimpleTestCase, TestCase, override_settings
from django.urls import reverse

from produtos.atendimento_whatsapp_conversao import (
    RESULTADO_FORA,
    RESULTADO_VENDEU,
    MOTIVO_SEM_CONVERSA,
    MOTIVO_TEL_INVALIDO,
    normalizar_telefone_br,
    processar_aviso_venda,
    telefones_iguais_br,
)
from produtos.models import WhatsAppConversaAgro, WhatsAppConversaoVendaAgro


class TelefoneBrTests(SimpleTestCase):
    def test_normaliza_55_ddd_9(self):
        self.assertEqual(normalizar_telefone_br("(13) 99691-1723"), "5513996911723")
        self.assertEqual(normalizar_telefone_br("13996911723"), "5513996911723")
        self.assertEqual(normalizar_telefone_br("5513996911723"), "5513996911723")
        # sem o 9 — celular antigo
        self.assertEqual(normalizar_telefone_br("1396911723"), "5513996911723")
        self.assertEqual(normalizar_telefone_br("+55 13 99691-1723"), "5513996911723")

    def test_invalido(self):
        self.assertEqual(normalizar_telefone_br(""), "")
        self.assertEqual(normalizar_telefone_br("123"), "")
        self.assertEqual(normalizar_telefone_br("abc"), "")

    def test_compara_variantes(self):
        self.assertTrue(telefones_iguais_br("13996911723", "5513996911723"))
        self.assertTrue(telefones_iguais_br("(13) 99691-1723", "13 9969-11723"))
        self.assertTrue(telefones_iguais_br("1396911723", "5513996911723"))
        self.assertFalse(telefones_iguais_br("13996911723", "13996911724"))
        self.assertFalse(telefones_iguais_br("", "5513996911723"))


class ConversaoVendaTests(TestCase):
    def test_vendeu_quando_casa_conversa(self):
        conv = WhatsAppConversaAgro.objects.create(
            jid="5513996911723@s.whatsapp.net",
            telefone="5513996911723",
            nome="Cliente Ensaio",
            loja=WhatsAppConversaAgro.LOJA_CENTRO,
        )
        out = processar_aviso_venda(
            telefone="(13) 99691-1723",
            venda_id="V-99",
            total="150.00",
            nome="Cliente Ensaio",
        )
        self.assertEqual(out["resultado"], RESULTADO_VENDEU)
        self.assertEqual(out["motivo"], "")
        self.assertEqual(out["conversa_id"], conv.pk)
        self.assertEqual(out["telefone_normalizado"], "5513996911723")
        self.assertEqual(WhatsAppConversaoVendaAgro.objects.count(), 1)
        reg = WhatsAppConversaoVendaAgro.objects.get()
        self.assertEqual(reg.resultado, RESULTADO_VENDEU)
        self.assertEqual(reg.conversa_id, conv.pk)

    def test_fora_sem_conversa(self):
        out = processar_aviso_venda(telefone="5513997000999", venda_id="X1")
        self.assertEqual(out["resultado"], RESULTADO_FORA)
        self.assertEqual(out["motivo"], MOTIVO_SEM_CONVERSA)
        self.assertIsNone(out["conversa_id"])

    def test_fora_telefone_invalido(self):
        out = processar_aviso_venda(telefone="12")
        self.assertEqual(out["resultado"], RESULTADO_FORA)
        self.assertEqual(out["motivo"], MOTIVO_TEL_INVALIDO)


@override_settings(ROOT_URLCONF="config.urls")
class EnsaioAvisoVendaApiTests(TestCase):
    def setUp(self):
        self._prev = os.environ.get("AGRO_WA_TESTE")
        os.environ["AGRO_WA_TESTE"] = "1"
        self.client = Client()

    def tearDown(self):
        if self._prev is None:
            os.environ.pop("AGRO_WA_TESTE", None)
        else:
            os.environ["AGRO_WA_TESTE"] = self._prev

    def test_endpoint_casa_e_lista(self):
        WhatsAppConversaAgro.objects.create(
            jid="5513988001122@s.whatsapp.net",
            telefone="5513988001122",
            nome="Ana",
            loja=WhatsAppConversaAgro.LOJA_VILA,
        )
        url = reverse("api_atendimento_whatsapp_ensaio_aviso_venda")
        r = self.client.post(
            url,
            data=json.dumps({"telefone": "13 98800-1122", "venda_id": "S1", "total": "10"}),
            content_type="application/json",
        )
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertTrue(body.get("ok"))
        self.assertEqual(body.get("resultado"), RESULTADO_VENDEU)

        r2 = self.client.get(reverse("api_atendimento_whatsapp_ensaio_conversoes"))
        self.assertEqual(r2.status_code, 200)
        itens = r2.json().get("itens") or []
        self.assertGreaterEqual(len(itens), 1)
        self.assertEqual(itens[0]["resultado"], RESULTADO_VENDEU)

    def test_fora_do_ensaio_404(self):
        os.environ["AGRO_WA_TESTE"] = "0"
        r = self.client.post(
            reverse("api_atendimento_whatsapp_ensaio_aviso_venda"),
            data=json.dumps({"telefone": "5513996911723"}),
            content_type="application/json",
        )
        self.assertEqual(r.status_code, 404)
