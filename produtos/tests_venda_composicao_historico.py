from django.test import TestCase

from estoque.models import AjusteRapidoEstoque, OrigemAjusteEstoque
from produtos.estoque_movimentos_cadastro_util import montar_movimentos_produto
from produtos.models import ItemVendaAgro, ProdutoGestaoOverlayAgro, VendaAgro
from produtos.relatorios_familia_util import aplicar_visao_familia


class VendaComposicaoHistoricoTests(TestCase):
    def setUp(self):
        self.filho = "filho-pacote-5"
        self.pai = "pai-saco-25"
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=self.filho,
            nome="Pacote 5kg",
            codigo_nfe="GMTESTE-5",
            cadastro_extras={
                "custo_familia": {
                    "ativo": True,
                    "pai_produto_id": self.pai,
                    "pai_nome": "Saco 25kg",
                    "kg_pai": 25,
                    "kg_filho": 5,
                    "baixa_estoque_saco": True,
                },
                "kit": {"baixa_componentes": True, "usar": False},
                "composicao": [
                    {
                        "produto_id": self.pai,
                        "nome": "Saco 25kg",
                        "quantidade": 0.2,
                        "origem": "custo_familia",
                    }
                ],
            },
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=self.pai,
            nome="Saco 25kg",
            codigo_nfe="GMTESTE-25",
        )
        self.venda = VendaAgro.objects.create(total=20, deposito="centro", usuario_registro="caixa")
        ItemVendaAgro.objects.create(
            venda=self.venda,
            produto_id_externo=self.filho,
            codigo="GMTESTE-5",
            descricao="Pacote 5kg",
            quantidade=1,
            valor_unitario=20,
            valor_total=20,
        )
        AjusteRapidoEstoque.objects.create(
            produto_externo_id=self.pai,
            deposito="centro",
            saldo_informado=10,
            origem=OrigemAjusteEstoque.BAIXA_VENDA_PDV,
            nome_produto=f"Saco · Baixa venda #{self.venda.pk} Agro (caixa)",
        )

    def test_historico_do_filho_mostra_a_venda_e_o_pai_nao_ganha_linha_extra(self):
        filho = montar_movimentos_produto(produto_ids=[self.filho], dias=30, limit=50)
        vendas_filho = [ln for ln in filho["linhas"] if ln.get("venda_id") == self.venda.pk]
        self.assertEqual(len(vendas_filho), 1)
        self.assertEqual(vendas_filho[0]["tipo_label"], "Venda")
        self.assertEqual(vendas_filho[0]["qtd_saida"], 1)

        pai = montar_movimentos_produto(produto_ids=[self.pai], dias=30, limit=50)
        vendas_pai = [ln for ln in pai["linhas"] if ln.get("venda_id") == self.venda.pk]
        self.assertEqual(len(vendas_pai), 1)

    def test_vinculo_novo_tambem_mostra_a_venda(self):
        outro = "filho-novo"
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=outro,
            nome="Pacote novo",
            cadastro_extras={
                "custo_familia": {
                    "ativo": True,
                    "pai_produto_id": self.pai,
                    "kg_pai": 25,
                    "kg_filho": 5,
                }
            },
        )
        venda = VendaAgro.objects.create(total=15, deposito="vila")
        ItemVendaAgro.objects.create(
            venda=venda,
            produto_id_externo=outro,
            codigo="GMNOVO-5",
            descricao="Pacote novo",
            quantidade=2,
            valor_total=15,
        )
        linhas = montar_movimentos_produto(produto_ids=[outro], dias=30)["linhas"]
        self.assertTrue(any(ln.get("venda_id") == venda.pk and ln.get("qtd_saida") == 2 for ln in linhas))

    def test_relatorio_nao_soma_pacote_de_novo_no_saco(self):
        agg = [
            {"produto_id_externo": self.filho, "qtd": 1, "valor": 20},
            {"produto_id_externo": self.pai, "qtd": 3, "valor": 90},
        ]
        filhos = {self.filho: {"pai_id": self.pai, "fator": 0.2}}
        pacote = {r["produto_id_externo"]: r for r in aplicar_visao_familia(agg, "pacote", filhos_map=filhos)}
        self.assertEqual(pacote[self.filho]["qtd"], 1)
        self.assertEqual(pacote[self.pai]["qtd"], 3)
        self.assertAlmostEqual(sum(r["valor"] for r in pacote.values()), 110, places=2)
        saco = {r["produto_id_externo"]: r for r in aplicar_visao_familia(agg, "saco", filhos_map=filhos)}
        self.assertNotIn(self.filho, saco)
        self.assertAlmostEqual(saco[self.pai]["valor"], 110, places=2)
