"""Grafia da marca: pergunta antes de alterar. Não duplica e não corrige sozinho."""
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from base.models import PerfilUsuario
from produtos.models import DeliveryTermo, Produto, ProdutoGestaoOverlayAgro


class DeliveryMarcaGrafiaTests(TestCase):
    def setUp(self):
        User = get_user_model()
        self.user = User.objects.create_user("caixa-marca", password="x", is_staff=False)
        PerfilUsuario.objects.create(user=self.user, codigo_vendedor="94", senha_rapida="2468", ativo=True)
        Produto.objects.create(
            produto_externo_id="marca-1",
            codigo_interno="GMTESTE1",
            codigo_nfe="GMTESTE1",
            nome="Racao A",
            marca="ADIMAX",
        )
        ProdutoGestaoOverlayAgro.objects.create(produto_externo_id="marca-1", marca="ADIMAX")
        Produto.objects.create(
            produto_externo_id="marca-2",
            codigo_interno="GMTESTE2",
            codigo_nfe="GMTESTE2",
            nome="Racao B",
            marca="OUTRA",
        )
        DeliveryTermo.objects.create(tipo="linha", chave="linha-adimax", valor="Class", dados={"marca": "ADIMAX"})
        self.client.force_login(self.user)

    def _post(self, valor, confirmar=False):
        payload = {"tipo": "marca", "valor": valor, "pin": "2468"}
        if confirmar:
            payload["confirmar_grafia"] = True
        return self.client.post(
            reverse("api_produtos_cadastro_faceta_nova"),
            payload,
            content_type="application/json",
        )

    def test_grafia_existente_pergunta_e_nao_altera_sozinha(self):
        r = self._post("Adimax")
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertTrue(body["precisa_confirmar"])
        self.assertEqual(body["grafia_atual"], "ADIMAX")
        self.assertEqual(Produto.objects.get(produto_externo_id="marca-1").marca, "ADIMAX")
        self.assertEqual(ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="marca-1").marca, "ADIMAX")

    def test_confirmado_altera_so_a_grafia(self):
        r = self._post("Adimax", confirmar=True)
        self.assertEqual(r.status_code, 200)
        self.assertFalse(r.json().get("precisa_confirmar"))
        self.assertEqual(r.json()["valor"], "Adimax")
        self.assertEqual(Produto.objects.get(produto_externo_id="marca-1").marca, "Adimax")
        self.assertEqual(ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="marca-1").marca, "Adimax")
        self.assertEqual(DeliveryTermo.objects.get(chave="linha-adimax").dados.get("marca"), "Adimax")
        self.assertEqual(Produto.objects.get(produto_externo_id="marca-2").marca, "OUTRA")

    def test_marca_diferente_nao_junta(self):
        r = self._post("Adimax Plus")
        self.assertEqual(r.status_code, 200)
        self.assertFalse(r.json().get("precisa_confirmar"))
        self.assertEqual(Produto.objects.get(produto_externo_id="marca-1").marca, "ADIMAX")
        self.assertEqual(Produto.objects.get(produto_externo_id="marca-2").marca, "OUTRA")
