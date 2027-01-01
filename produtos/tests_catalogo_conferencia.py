from unittest.mock import patch
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from .catalogo_conferencia import comparar, telefones
from .entrega_pdv_pendente_util import serializar_entrega_pendente_pdv
from .models import ClienteAgro, PedidoEntrega, CatalogoDeliveryConfig
from .tests_catalogo_operacao import ITEM, LISTAGEM_PEDIDO, dados_pedido, enviar


class ConferenciaTests(TestCase):
    def setUp(self):
        CatalogoDeliveryConfig.objects.create(pk=1, publicado=True)
        self.end = dict(logradouro="Rua José Bonifácio", numero="1403", bairro="Centro",
                        cidade="Jacupiranga", uf="SP")
        self.cli = ClienteAgro.objects.create(nome="Renan 1403", whatsapp="551399000001", **self.end)
        self.user = get_user_model().objects.create_user(username="operador")

    def pedido(self, **ajustes):
        with patch(LISTAGEM_PEDIDO, return_value=[ITEM]):
            resposta = enviar(self.client, uuid4().hex, dados_pedido(**{**self.end, **ajustes}))
        self.assertEqual(resposta.status_code, 200, resposta.content)
        self.ent = PedidoEntrega.objects.get()
        self.url = reverse("api_pdv_conferir_catalogo", args=[self.ent.pk])
        self.client.force_login(self.user)
        return serializar_entrega_pendente_pdv(self.ent)

    def agir(self, acao, **kwargs):
        return self.client.post(self.url, {"acao": acao, "cliente": self.cli.pk,
                                "cadastro": self.cli.endereco, **kwargs}, content_type="application/json")

    def test_ddd_fixo_e_nono(self):
        self.assertNotIn("13933334444", telefones("1333334444"))
        self.assertFalse(telefones("11999000001") & telefones("13999000001"))
        self.assertEqual(telefones("551399000001"), telefones("13999000001"))

    def test_nome_e_retomada(self):
        row = self.pedido(logradouro="R. Jose   Bonifacio")
        self.assertEqual(row["cliente_nome"], "Renan 1403")
        self.assertEqual(row["conferencia"]["tipo"], "confere")
        self.ent.loja_entrega = "centro"
        estado = serializar_entrega_pendente_pdv(self.ent, incluir_estado=True)["pdv_wizard_state"]
        self.assertEqual(estado["cliente"]["nome"], "Renan 1403")
        self.assertEqual(ClienteAgro.objects.count(), 1)

    def test_compartilhado(self):
        ClienteAgro.objects.create(nome="Outro", whatsapp="13999000001")
        row = self.pedido()
        self.assertIsNone(self.ent.cliente_agro_id)
        self.assertEqual(len(row["conferencia"]["opcoes"]), 2)
        self.assertEqual(self.agir("vincular").status_code, 200)
        self.ent.refresh_from_db()
        self.assertEqual(self.ent.cliente_agro_id, self.cli.pk)
        self.assertEqual(ClienteAgro.objects.count(), 2)

    def test_grafia(self):
        self.assertEqual(self.pedido(logradouro="Rua Jose Bonifasio")["conferencia"]["tipo"], "semelhante")
        self.assertEqual(self.agir("cadastro").status_code, 200)
        self.ent.refresh_from_db()
        self.assertEqual(self.ent.endereco_linha, self.cli.endereco)
        self.assertEqual(self.ent.conferencia_catalogo["pedido"]["logradouro"], "Rua Jose Bonifasio")

    def test_numero_e_complemento(self):
        self.assertEqual(comparar(dict(self.end, complemento="Apto 2"), self.cli), "complemento")
        row = self.pedido(numero="1430", complemento="Apto 2")
        self.assertEqual(row["conferencia"]["tipo"], "numero")
        self.assertIn("Apto 2", self.ent.endereco_linha)
        self.assertEqual(self.agir("cadastro").status_code, 409)
        self.assertEqual(self.agir("pedido").status_code, 200)
        self.cli.refresh_from_db()
        self.assertEqual(self.cli.numero, "1403")

    def test_permissao(self):
        self.pedido(logradouro="Outra rua")
        self.assertEqual(self.agir("atualizar", confirmado=True).status_code, 409)
        self.user.is_staff = True
        self.user.save()
        self.assertEqual(self.agir("atualizar").status_code, 409)
        self.assertEqual(self.agir("atualizar", confirmado=True).status_code, 200)
        self.cli.refresh_from_db()
        self.assertEqual(self.cli.logradouro, "Outra rua")
        self.assertEqual(self.agir("pedido").status_code, 409)

    def test_atualizar_preserva_cep_quando_pedido_nao_traz(self):
        self.cli.cep = "11940-000"
        self.cli.save()
        self.cli.refresh_from_db()
        self.pedido(logradouro="Outra rua")
        self.user.is_staff = True
        self.user.save()
        self.assertEqual(self.agir("atualizar", confirmado=True).status_code, 200)
        self.cli.refresh_from_db()
        self.assertEqual(self.cli.logradouro, "Outra rua")
        self.assertEqual(self.cli.cep, "11940-000")
