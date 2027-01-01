from django.test import TestCase
from django.urls import reverse

from produtos.catalogo_ruas import lista_ruas_jacupiranga
from produtos.models import CatalogoDeliveryConfig


def _chave(texto):
    import unicodedata

    nfd = unicodedata.normalize("NFD", texto or "")
    sem = "".join(c for c in nfd if not unicodedata.combining(c))
    return " ".join(sem.casefold().split())


class CatalogoRuasTests(TestCase):
    def test_lista_tem_jose_bonifacio_e_rua_fora_do_centro(self):
        ruas = lista_ruas_jacupiranga()
        self.assertGreaterEqual(len(ruas), 400)
        nomes = [_chave(item["n"]) for item in ruas]
        self.assertTrue(any("jose bonifacio" in nome for nome in nomes))
        jose = [item for item in ruas if "jose" in _chave(item["n"])]
        self.assertGreaterEqual(len(jose), 5)
        fora = [item for item in ruas if item.get("b") and item["b"] != "Centro"]
        self.assertTrue(fora)
        self.assertTrue(any("cajamar" in _chave(item["n"]) for item in ruas))

    def test_catalogo_publica_lista_local(self):
        CatalogoDeliveryConfig.objects.create(pk=1, publicado=True)
        pagina = self.client.get(reverse("catalogo_delivery"))
        self.assertEqual(pagina.status_code, 200)
        self.assertContains(pagina, "catalogo-data-ruas")
        self.assertContains(pagina, "Bonif")
        self.assertContains(pagina, "Alameda Cajamar")
        self.assertContains(pagina, "catalogo_delivery.js")
