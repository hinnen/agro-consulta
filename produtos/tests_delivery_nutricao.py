"""Salvar pela Gestão não pode apagar a nutrição do cartão."""
from django.contrib.auth import get_user_model
from django.test import TestCase
from django.urls import reverse

from produtos.models import Produto, ProdutoGestaoOverlayAgro


class NutricaoGestaoTests(TestCase):
    def setUp(self):
        user = get_user_model().objects.create_user("gestao-nutri", password="x", is_staff=True)
        self.client.force_login(user)
        self.pid = "nutri-1"
        Produto.objects.create(
            produto_externo_id=self.pid, codigo_interno="GN1", codigo_nfe="GN1",
            nome="Ração nutrição", marca="Origens", preco_venda="10.00",
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=self.pid, nome="Ração nutrição", marca="Origens",
            cadastro_extras={"delivery": {
                "ativo": True, "titulo": "Nutrição", "descricao": "Antes",
                "nutricao": "Proteína bruta 23%.",
            }},
        )

    def _salvar(self, delivery):
        return self.client.post(
            reverse("api_produtos_gestao_overlay_salvar"),
            {
                "produto_id": self.pid,
                "nome": "Ração nutrição",
                "marca": "Origens",
                "delivery": delivery,
            },
            content_type="application/json",
        )

    def test_salvar_sem_nutricao_preserva_texto(self):
        resp = self._salvar({"ativo": True, "titulo": "Nutrição", "descricao": "Depois", "foto_acao": "MANTER"})
        self.assertEqual(resp.status_code, 200, resp.content)
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id=self.pid)
        delivery = ov.cadastro_extras["delivery"]
        self.assertEqual(delivery.get("descricao"), "Depois")
        self.assertEqual(delivery.get("nutricao"), "Proteína bruta 23%.")

    def test_salvar_com_nutricao_nova_grava(self):
        resp = self._salvar({
            "ativo": True, "titulo": "Nutrição", "descricao": "Depois",
            "nutricao": "Proteína bruta 25%.", "foto_acao": "MANTER",
        })
        self.assertEqual(resp.status_code, 200, resp.content)
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id=self.pid)
        self.assertEqual(ov.cadastro_extras["delivery"].get("nutricao"), "Proteína bruta 25%.")
