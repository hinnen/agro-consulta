from django.test import SimpleTestCase

from produtos.relatorios_familia_util import (
    aplicar_visao_familia,
    arredondar_saco,
    parse_visao_familia,
    somar_composicao_nas_vendas,
)


FILHOS = {
    "granel": {"pai_id": "saco", "fator": 1 / 47},
    "pct5": {"pai_id": "saco", "fator": 5 / 47},
}


class RelatorioFamiliaTests(SimpleTestCase):
    def test_arredonda_ate_4_desce_de_5_sobe(self):
        self.assertEqual(arredondar_saco(9.4), 9)
        self.assertEqual(arredondar_saco(9.5), 10)
        self.assertEqual(arredondar_saco(433.405), 433)

    def test_padrao_e_por_saco(self):
        self.assertEqual(parse_visao_familia(""), "saco")
        self.assertEqual(parse_visao_familia("pacote"), "pacote")

    def test_granel_e_pacote_entram_no_saco_mesmo_sem_venda_do_saco(self):
        agg = [
            {"produto_id_externo": "granel", "qtd": 47, "valor": 100},
            {"produto_id_externo": "pct5", "qtd": 2, "valor": 40},
            {"produto_id_externo": "outro", "qtd": 3, "valor": 9},
        ]
        rows = {r["produto_id_externo"]: r for r in somar_composicao_nas_vendas(agg, filhos_map=FILHOS)}
        self.assertNotIn("granel", rows)
        self.assertNotIn("pct5", rows)
        saco = rows["saco"]
        self.assertEqual(saco["qtd_saco"], 0)
        self.assertAlmostEqual(saco["qtd_exata"], 47 / 47 + 10 / 47, places=4)
        self.assertEqual(saco["qtd"], 1)
        self.assertAlmostEqual(saco["valor"], 140, places=2)
        self.assertEqual(rows["outro"]["qtd"], 3)
        self.assertEqual(rows["outro"]["qtd_saco"], 3)

    def test_saco_seco_fica_separado_da_soma(self):
        agg = [
            {"produto_id_externo": "saco", "qtd": 10, "valor": 800},
            {"produto_id_externo": "granel", "qtd": 23.5, "valor": 50},
        ]
        rows = {r["produto_id_externo"]: r for r in somar_composicao_nas_vendas(agg, filhos_map=FILHOS)}
        saco = rows["saco"]
        self.assertEqual(saco["qtd_saco"], 10)
        self.assertAlmostEqual(saco["qtd_exata"], 10.5, places=4)
        self.assertEqual(saco["qtd"], 11)

    def test_por_pacote_nao_soma_de_novo_no_saco(self):
        agg = [
            {"produto_id_externo": "saco", "qtd": 10, "valor": 800},
            {"produto_id_externo": "granel", "qtd": 23.5, "valor": 50},
        ]
        rows = {
            r["produto_id_externo"]: r
            for r in aplicar_visao_familia(agg, "pacote", filhos_map=FILHOS)
        }
        self.assertEqual(rows["saco"]["qtd"], 10)
        self.assertAlmostEqual(rows["saco"]["valor"], 800, places=2)
        self.assertEqual(rows["granel"]["qtd"], 23.5)
        self.assertAlmostEqual(sum(r["valor"] for r in rows.values()), 850, places=2)
        saco_view = {
            r["produto_id_externo"]: r
            for r in aplicar_visao_familia(agg, "saco", filhos_map=FILHOS)
        }
        self.assertNotIn("granel", saco_view)
        self.assertAlmostEqual(saco_view["saco"]["valor"], 850, places=2)
