from django.test import TestCase

from produtos.delivery_ficha import salvar
from produtos.models import DeliveryFicha, DeliveryTermo, Produto, ProdutoGestaoOverlayAgro


class DeliveryFichaSalvarTests(TestCase):
    def setUp(self):
        self.pid = "card-ficha-1"
        Produto.objects.create(
            produto_externo_id=self.pid,
            codigo_interno="GMTESTE",
            codigo_nfe="GMTESTE",
            nome="Racao teste",
            marca="MarcaTeste",
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=self.pid,
            nome="Racao teste",
            marca="MarcaTeste",
        )
        DeliveryTermo.objects.create(tipo="sabor", chave="frango", valor="Frango")

    def test_salva_proteina_com_ficha_desmarcada_sem_trocar_marca(self):
        salvar(
            self.pid,
            {
                "revisao": 0,
                "ativa": False,
                "marca": "MarcaTeste",
                "linha": "",
                "sabor": "Frango",
                "complementar": "",
                "segmento": 2,
                "proteina": 28,
                "titulo_manual": "Gato adulto",
            },
            {"marca": ["MarcaTeste"], "linhas": {}, "sabor": ["Frango"]},
        )
        f = DeliveryFicha.objects.get(pk=self.pid)
        self.assertFalse(f.ativa)
        self.assertEqual(f.proteina, 28)
        self.assertEqual(f.segmento, 2)
        self.assertEqual(f.titulo_manual, "Gato adulto")
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id=self.pid)
        self.assertEqual(ov.marca, "MarcaTeste")
