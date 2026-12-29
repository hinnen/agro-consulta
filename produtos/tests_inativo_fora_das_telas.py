"""Inativo some da busca. Gestão com «todos» continua vendo. Código repetido continua travado."""
from django.test import TestCase

from produtos.models import Produto, ProdutoGestaoOverlayAgro


class InativoForaDasTelasTests(TestCase):
    def setUp(self):
        self.ativo = Produto.objects.create(
            produto_externo_id="inat-ativo",
            codigo_interno="GM8801",
            codigo_nfe="GM8801",
            codigo_barras="7898801000001",
            nome="Racao ativa teste",
            ativo=True,
            cadastro_inativo=False,
        )
        self.inativo = Produto.objects.create(
            produto_externo_id="inat-off",
            codigo_interno="GM8802",
            codigo_nfe="GM8802",
            codigo_barras="7898801000002",
            nome="Racao inativa teste",
            ativo=True,
            cadastro_inativo=False,
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="inat-off",
            nome="Racao inativa teste",
            codigo_nfe="GM8802",
            codigo_barras="7898801000002",
            ativo_exibicao=False,
            cadastro_extras={"palavras_chave": "apelidoinativo"},
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="inat-ativo",
            nome="Racao ativa teste",
            codigo_nfe="GM8801",
            codigo_barras="7898801000001",
            ativo_exibicao=True,
            cadastro_extras={"palavras_chave": "apelidoativo"},
        )

    def _ids(self, rows):
        return {str(r.get("id") or "") for r in rows}

    def test_busca_esconde_inativo_por_nome_gm_barra_e_apelido(self):
        from produtos.catalogo_agro import buscar

        for termo in ("Racao", "GM8802", "7898801000002", "apelidoinativo"):
            ids = self._ids(buscar(termo, limit=20, inativos=False))
            self.assertNotIn("inat-off", ids, termo)
        self.assertIn("inat-ativo", self._ids(buscar("GM8801", limit=10, inativos=False)))

    def test_gestao_todos_ainda_acha_inativo(self):
        from produtos.catalogo_agro import buscar

        ids = self._ids(buscar("GM8802", limit=10, inativos=True))
        self.assertIn("inat-off", ids)

    def test_aviso_no_codigo_do_inativo(self):
        from produtos.catalogo_agro import AVISO_PRODUTO_INATIVO, aviso_se_codigo_so_inativo

        self.assertEqual(aviso_se_codigo_so_inativo("GM8802"), AVISO_PRODUTO_INATIVO)
        self.assertEqual(aviso_se_codigo_so_inativo("GM8801"), "")

    def test_etiqueta_nao_lista_inativo_e_avisa(self):
        from produtos.etiquetas_fila_util import resolver_produtos_por_codigos

        data = resolver_produtos_por_codigos(["GM8802", "GM8801"])
        ids = {str(p.get("id") or "") for p in data["produtos"]}
        self.assertNotIn("inat-off", ids)
        self.assertIn("inat-ativo", ids)
        self.assertTrue(data["inativos"])
        self.assertIn("Reative na Gestão", data["inativos"][0]["aviso"])

    def test_codigo_repetido_ainda_ve_inativo(self):
        from produtos.cadastro_codigos_unicos_util import erro_gm_duplicado_novo

        self.assertTrue(erro_gm_duplicado_novo("GM8802"))

    def test_reativar_volta_na_busca(self):
        from produtos.catalogo_agro import buscar

        ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="inat-off").update(
            ativo_exibicao=True
        )
        ids = self._ids(buscar("GM8802", limit=10, inativos=False))
        self.assertIn("inat-off", ids)

    def test_slim_nao_traz_inativo(self):
        from produtos.catalogo_agro import listar_slim_rows_pdv

        ids = {str(r.get("id") or "") for r in listar_slim_rows_pdv()}
        self.assertIn("inat-ativo", ids)
        self.assertNotIn("inat-off", ids)
