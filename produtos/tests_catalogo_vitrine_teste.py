from django.test import SimpleTestCase

from produtos.catalogo_delivery_util import item_teste_vitrine


class ItemTesteVitrineTests(SimpleTestCase):
    def test_esconde_ensaio(self):
        self.assertTrue(item_teste_vitrine("teste Título na vitrine (opcional)", "TESTE DIVISÃO SISTEMA"))
        self.assertTrue(item_teste_vitrine("Ração normal", "teste interna"))

    def test_mantem_racao(self):
        self.assertFalse(item_teste_vitrine("Special Dog Adulto 15Kg", "Special Dog"))
        self.assertFalse(item_teste_vitrine("Estimação Cachorro", "Caomil"))
