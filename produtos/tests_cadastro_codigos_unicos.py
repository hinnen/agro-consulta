"""Recusa cadastro novo: barra no GM, GM repetido, barra já usada; PDV não vende órfão."""
from django.test import TestCase

from produtos.cadastro_codigos_unicos_util import (
    eh_barra_ean_no_campo_gm,
    erro_codigos_cadastro_editar,
    erro_codigos_cadastro_novo,
    pids_cadastro_real_por_barra,
    remapear_pids_overlay_orfao_se_existe_cadastro_real,
)
from produtos.models import Produto, ProdutoGestaoOverlayAgro


class CadastroCodigosUnicosTests(TestCase):
    def test_ean_no_gm(self):
        self.assertTrue(eh_barra_ean_no_campo_gm("9503360319054"))
        self.assertFalse(eh_barra_ean_no_campo_gm("GM9503"))
        self.assertFalse(eh_barra_ean_no_campo_gm("4252"))

    def test_recusa_gm_ean_no_novo(self):
        err = erro_codigos_cadastro_novo(
            codigo_nfe="9503360319054",
            codigo_barras="",
        )
        self.assertIsNotNone(err)
        self.assertIn("GM", err)

    def test_recusa_gm_duplicado_novo(self):
        Produto.objects.create(
            produto_externo_id="pid-shampoo",
            nome="Shampoo certo",
            codigo_nfe="GM9503",
            codigo_interno="9503",
            ativo=True,
        )
        err = erro_codigos_cadastro_novo(codigo_nfe="GM9503", codigo_barras="")
        self.assertIsNotNone(err)
        self.assertIn("GM", err)

    def test_legado_duplicado_pode_salvar_mesmo_gm(self):
        Produto.objects.create(
            produto_externo_id="pid-a",
            nome="Ração A",
            codigo_nfe="GM0007-1",
            codigo_interno="0007a",
            ativo=True,
        )
        Produto.objects.create(
            produto_externo_id="pid-b",
            nome="Ração B",
            codigo_nfe="GM0007-1",
            codigo_interno="0007b",
            ativo=True,
        )
        err = erro_codigos_cadastro_editar(
            codigo_nfe="GM0007-1",
            codigo_barras="",
            produto_externo_id="pid-b",
            codigo_nfe_no_payload=True,
            codigo_barras_no_payload=False,
        )
        self.assertIsNone(err)

    def test_recusa_barra_ja_usada_no_novo(self):
        Produto.objects.create(
            produto_externo_id="pid-real",
            nome="Cadastro certo",
            codigo_nfe="GM9503",
            codigo_interno="9503",
            codigo_barras="4567895672349",
            ativo=True,
        )
        err = erro_codigos_cadastro_novo(
            codigo_nfe="GM9999",
            codigo_barras="4567895672349",
        )
        self.assertIsNotNone(err)
        self.assertIn("barra", err.lower())

    def test_pdv_prefere_cadastro_certo_nao_orfao(self):
        Produto.objects.create(
            produto_externo_id="pid-certo",
            nome="Shampoo certo",
            codigo_nfe="GM9503",
            codigo_interno="9503",
            codigo_barras="4567895672349",
            ativo=True,
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="pid-certo",
            codigo_nfe="GM9503",
            codigo_barras="4567895672349",
            cadastro_extras={"codigos_barras_opcionais": ["9503360319054"]},
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="AGRO545DB2DC93896D74F04E0E9F",
            nome="Fantasma shampoo",
            codigo_nfe="9503360319054",
            codigo_barras="9503360319054",
        )
        reais = pids_cadastro_real_por_barra("9503360319054")
        self.assertEqual(reais, ["pid-certo"])
        remapeado = remapear_pids_overlay_orfao_se_existe_cadastro_real(
            ["AGRO545DB2DC93896D74F04E0E9F", "pid-certo"],
            "9503360319054",
        )
        self.assertEqual(remapeado, ["pid-certo"])

    def test_criar_postgres_recusa_ean_no_gm(self):
        from produtos.catalogo_agro import try_criar_produto_postgres_somente_agro

        err, pid = try_criar_produto_postgres_somente_agro(
            {
                "nome": "Produto barra no GM",
                "codigo": "4252",
                "codigo_nfe": "7894091370196",
                "codigo_barras": "",
                "preco_venda": "1.00",
                "preco_custo": "1.00",
            }
        )
        self.assertIsNotNone(err)
        self.assertIsNone(pid)
        self.assertEqual(Produto.objects.count(), 0)
