"""Lista do Delivery — conferência da vitrine a partir da Gestão."""
from __future__ import annotations

from unittest.mock import MagicMock, patch

from django.test import SimpleTestCase
from django.urls import reverse

from produtos.lista_delivery_util import montar_linha_lista_delivery
from produtos.models import Produto, ProdutoGestaoOverlayAgro


class ListaDeliveryLinhaTests(SimpleTestCase):
    def test_mostra_titulo_e_nome_cadastro_quando_diferem(self):
        ov = ProdutoGestaoOverlayAgro(
            produto_externo_id="P1",
            nome="Racao Golden Adulto 15kg",
            codigo_nfe="GM100-15",
        )
        d = {"ativo": True, "titulo": "Golden Adulto", "categoria_id": 0, "embalagens": []}
        linha = montar_linha_lista_delivery(
            pid="P1",
            ov=ov,
            pg=None,
            d=d,
            cats={},
            saldo_total=3.0,
            parent_id="",
            tamanhos=[{"id": "P1", "rotulo": "15 kg"}],
        )
        self.assertEqual(linha["nome_vitrine"], "Golden Adulto")
        self.assertTrue(linha["nome_cadastro_diferente"])
        self.assertEqual(linha["titulo"], "Golden Adulto")
        self.assertEqual(linha["nome_cadastro"], "Racao Golden Adulto 15kg")
        self.assertTrue(linha["ligado"])
        self.assertFalse(linha["esgotado"])
        from urllib.parse import unquote

        self.assertIn("/produtos/cadastro-erp/?abrir=P1", linha["url_cadastro"])
        self.assertIn("next=", linha["url_cadastro"])
        self.assertIn("foco=P1", unquote(linha["url_cadastro"]))
        self.assertIn("/produtos/gestao/delivery/", unquote(linha["url_cadastro"]))
        self.assertNotIn("/dashboard/gerencial", linha["url_cadastro"])
        self.assertNotIn("/produtos/cadastro-erp/produto/", linha["url_cadastro"])

    def test_esgotado_sem_forcar(self):
        ov = ProdutoGestaoOverlayAgro(produto_externo_id="P2", nome="X")
        linha = montar_linha_lista_delivery(
            pid="P2",
            ov=ov,
            pg=None,
            d={"ativo": True, "permitir_estoque_negativo": False},
            cats={},
            saldo_total=0,
        )
        self.assertTrue(linha["esgotado"])

    def test_tamanho_de_outro_card(self):
        ov = ProdutoGestaoOverlayAgro(produto_externo_id="P3", nome="1kg")
        linha = montar_linha_lista_delivery(
            pid="P3",
            ov=ov,
            pg=None,
            d={"ativo": True},
            cats={},
            saldo_total=1,
            parent_id="P-DONO",
        )
        self.assertTrue(linha["some_da_lista"])
        self.assertEqual(linha["card_pai_id"], "P-DONO")

    def test_cadastro_inativo_badge(self):
        ov = ProdutoGestaoOverlayAgro(produto_externo_id="P4", nome="Y", ativo_exibicao=False)
        pg = Produto(produto_externo_id="P4", nome="Y", ativo=False, cadastro_inativo=True)
        linha = montar_linha_lista_delivery(
            pid="P4", ov=ov, pg=pg, d={"ativo": True}, cats={}, saldo_total=8
        )
        self.assertTrue(linha["cadastro_inativo"])


class ListaDeliveryListarTests(SimpleTestCase):
    def test_busca_usa_motor_gestao(self):
        from produtos import lista_delivery_util as u

        fake_row = {"id": "AGRO-1", "nome": "Billy 15kg"}
        ov = ProdutoGestaoOverlayAgro(
            produto_externo_id="AGRO-1",
            nome="Billy 15kg",
            cadastro_extras={"delivery": {"ativo": False, "titulo": ""}},
        )

        class _QS:
            def filter(self, *a, **k):
                return [ov]

        with patch(
            "produtos.catalogo_agro.buscar_gestao", return_value=[fake_row]
        ), patch.object(ProdutoGestaoOverlayAgro.objects, "filter", return_value=_QS().filter()), patch.object(
            u, "_carregar_produtos", return_value={}
        ), patch.object(u, "_cats_map", return_value={}), patch.object(
            u, "mapa_saldos_operacionais_agro", return_value={"AGRO-1": {"saldo_centro": 1, "saldo_vila": 0}}
        ):
            out = u.listar_lista_delivery(q="billy", pagina=1, por_pagina=40)
        self.assertTrue(out["ok"])
        self.assertEqual(out["modo"], "busca")
        self.assertEqual(out["total"], 1)
        self.assertFalse(out["itens"][0]["ligado"])

    def test_busca_vincular_so_ativos(self):
        from produtos import lista_delivery_util as u

        with patch("produtos.catalogo_agro.buscar_gestao", return_value=[]) as bg, patch.object(
            ProdutoGestaoOverlayAgro.objects, "filter", return_value=[]
        ), patch.object(u, "_carregar_produtos", return_value={}), patch.object(
            u, "_cats_map", return_value={}
        ), patch.object(u, "mapa_saldos_operacionais_agro", return_value={}):
            u.listar_lista_delivery(q="golden", pagina=1, por_pagina=20, somente_ativos=True)
        self.assertEqual(bg.call_args.kwargs.get("status_q"), "ativos")

    def test_lista_oculta_irmao_do_card(self):
        from produtos import lista_delivery_util as u

        dono = ProdutoGestaoOverlayAgro(
            produto_externo_id="D1",
            nome="Adulto 15kg",
            cadastro_extras={
                "delivery": {
                    "ativo": True,
                    "titulo": "Adulto",
                    "embalagens": [{"produto_id": "D2", "rotulo": "1 kg"}],
                }
            },
        )
        irmao = ProdutoGestaoOverlayAgro(
            produto_externo_id="D2",
            nome="Adulto 1kg",
            cadastro_extras={"delivery": {"ativo": True, "titulo": "Adulto 1kg"}},
        )

        class _OVS:
            def exclude(self, *a, **k):
                return self

            def filter(self, *a, **k):
                if "produto_externo_id__in" in k:
                    return []
                return [dono, irmao]

        with patch.object(ProdutoGestaoOverlayAgro.objects, "exclude", return_value=_OVS()), patch.object(
            ProdutoGestaoOverlayAgro.objects, "filter", return_value=[]
        ), patch.object(u, "_carregar_produtos", return_value={}), patch.object(
            u, "_cats_map", return_value={}
        ), patch.object(u, "mapa_saldos_operacionais_agro", return_value={}):
            out = u.listar_lista_delivery(q="", pagina=1)
        ids = [i["id"] for i in out["itens"]]
        self.assertEqual(ids, ["D1"])
        self.assertEqual(len(out["itens"][0]["tamanhos"]), 2)

    def test_patch_grava_embalagens_sem_o_dono(self):
        from produtos import lista_delivery_util as u

        ov = ProdutoGestaoOverlayAgro(
            produto_externo_id="D1",
            nome="Adulto 15kg",
            cadastro_extras={"delivery": {"ativo": True, "embalagens": []}},
        )
        ov.save = lambda **k: None
        qs = MagicMock()
        qs.first.return_value = None
        with patch.object(u, "obter_overlay_para_patch", return_value=ov), patch.object(
            Produto.objects, "filter", return_value=qs
        ), patch.object(u, "_cats_map", return_value={}):
            u.gravar_delivery_patch("D1", embalagens=[{"produto_id": "D1"}, {"produto_id": "D2", "rotulo": "1 kg"}])
        embs = ov.cadastro_extras["delivery"]["embalagens"]
        self.assertEqual(embs, [{"produto_id": "D2", "rotulo": "1 kg"}])
        self.assertEqual(ov.nome, "Adulto 15kg")

    def test_patch_embalagens_nao_troca_titulo_nem_nome(self):
        from produtos import lista_delivery_util as u

        ov = ProdutoGestaoOverlayAgro(
            produto_externo_id="D1",
            nome="Racao Golden Adulto 15kg",
            cadastro_extras={
                "delivery": {
                    "ativo": True,
                    "titulo": "Golden Adulto",
                    "embalagens": [],
                }
            },
        )
        ov.save = lambda **k: None
        qs = MagicMock()
        qs.first.return_value = None
        with patch.object(u, "obter_overlay_para_patch", return_value=ov), patch.object(
            Produto.objects, "filter", return_value=qs
        ), patch.object(u, "_cats_map", return_value={}):
            u.gravar_delivery_patch("D1", embalagens=[{"produto_id": "D2", "rotulo": "1 kg"}])
        self.assertEqual(ov.nome, "Racao Golden Adulto 15kg")
        self.assertEqual(ov.cadastro_extras["delivery"]["titulo"], "Golden Adulto")

    def test_config_propaga_aos_vinculados_sem_peso_nem_ordem(self):
        from produtos import lista_delivery_util as u

        dono = ProdutoGestaoOverlayAgro(
            produto_externo_id="D1",
            nome="Adulto 15kg",
            cadastro_extras={
                "delivery": {
                    "ativo": True,
                    "titulo": "Golden Adulto",
                    "embalagens": [{"produto_id": "D2", "rotulo": "1 kg"}],
                }
            },
        )
        irmao = ProdutoGestaoOverlayAgro(
            produto_externo_id="D2",
            nome="Adulto 1kg",
            cadastro_extras={
                "delivery": {
                    "ativo": False,
                    "titulo": "",
                    "peso_texto": "1 kg",
                    "ordem": 7,
                    "descricao": "velha",
                    "embalagens": [],
                }
            },
        )
        saved = []

        def _save(self_ov=None, **k):
            saved.append(getattr(self_ov, "produto_externo_id", ""))

        dono.save = lambda **k: saved.append("D1")
        irmao.save = lambda **k: saved.append("D2")

        def _ov(pid):
            return dono if pid == "D1" else irmao

        qs = MagicMock()
        qs.first.return_value = None
        with patch.object(u, "obter_overlay_para_patch", side_effect=_ov), patch.object(
            Produto.objects, "filter", return_value=qs
        ), patch.object(u, "_cats_map", return_value={}):
            u.gravar_delivery_patch(
                "D1",
                config={
                    "ativo": True,
                    "titulo": "Golden Adulto",
                    "descricao": "adulto premium",
                    "peso_texto": "15 kg",
                    "ordem": 1,
                    "permitir_estoque_negativo": True,
                    "categoria_id": 9,
                },
                propagar_vinculados=True,
            )
        d2 = irmao.cadastro_extras["delivery"]
        self.assertTrue(d2["ativo"])
        self.assertEqual(d2["titulo"], "Golden Adulto")
        self.assertEqual(d2["descricao"], "adulto premium")
        self.assertEqual(d2["peso_texto"], "1 kg")
        self.assertEqual(int(d2["ordem"] or 0), 7)
        self.assertEqual(int(d2["categoria_id"] or 0), 9)
        self.assertTrue(d2["permitir_estoque_negativo"])
        self.assertEqual(dono.nome, "Adulto 15kg")
        self.assertEqual(irmao.nome, "Adulto 1kg")

    def test_salvar_pesos_por_tamanho_nao_copia_do_dono(self):
        from produtos import lista_delivery_util as u

        dono = ProdutoGestaoOverlayAgro(
            produto_externo_id="D1",
            nome="Adulto 15kg",
            cadastro_extras={"delivery": {"ativo": True, "peso_texto": "15 kg", "ordem": 1, "embalagens": [{"produto_id": "D2"}]}},
        )
        irmao = ProdutoGestaoOverlayAgro(
            produto_externo_id="D2",
            nome="Adulto 1kg",
            cadastro_extras={"delivery": {"ativo": True, "peso_texto": "1 kg", "ordem": 2}},
        )
        dono.save = lambda **k: None
        irmao.save = lambda **k: None

        def _ov(pid):
            return dono if pid == "D1" else irmao

        qs = MagicMock()
        qs.first.return_value = None
        with patch.object(u, "obter_overlay_para_patch", side_effect=_ov), patch.object(
            Produto.objects, "filter", return_value=qs
        ), patch.object(u, "_cats_map", return_value={}):
            u.gravar_delivery_patch(
                "D1",
                config={"ativo": True},
                propagar_vinculados=True,
                pesos_tamanhos=[
                    {"produto_id": "D1", "peso_texto": "15 kg", "ordem": 1},
                    {"produto_id": "D2", "peso_texto": "1 kg", "ordem": 3},
                ],
            )
        self.assertEqual(irmao.cadastro_extras["delivery"]["peso_texto"], "1 kg")
        self.assertEqual(int(irmao.cadastro_extras["delivery"]["ordem"] or 0), 3)
        self.assertEqual(dono.cadastro_extras["delivery"]["peso_texto"], "15 kg")

    def test_propaga_manter_nao_apaga_foto_do_tamanho(self):
        from produtos import lista_delivery_util as u

        dono = ProdutoGestaoOverlayAgro(
            produto_externo_id="D1",
            nome="Adulto 15kg",
            cadastro_extras={
                "delivery": {
                    "ativo": True,
                    "titulo": "Golden",
                    "imagem_base64": "",
                    "embalagens": [{"produto_id": "D2"}],
                }
            },
        )
        irmao = ProdutoGestaoOverlayAgro(
            produto_externo_id="D2",
            nome="Adulto 1kg",
            cadastro_extras={
                "delivery": {
                    "ativo": True,
                    "peso_texto": "1 kg",
                    "imagem_base64": "FOTOIRMAO",
                    "imagem_mime": "image/jpeg",
                }
            },
        )
        dono.save = lambda **k: None
        irmao.save = lambda **k: None

        def _ov(pid):
            return dono if pid == "D1" else irmao

        qs = MagicMock()
        qs.first.return_value = None
        with patch.object(u, "obter_overlay_para_patch", side_effect=_ov), patch.object(
            Produto.objects, "filter", return_value=qs
        ), patch.object(u, "_cats_map", return_value={}):
            u.gravar_delivery_patch(
                "D1",
                config={"ativo": True, "titulo": "Golden", "foto_acao": "MANTER"},
                propagar_vinculados=True,
            )
        self.assertEqual(irmao.cadastro_extras["delivery"]["imagem_base64"], "FOTOIRMAO")


class ListaDeliveryUrlsTests(SimpleTestCase):
    def test_rotas_existem(self):
        self.assertEqual(reverse("produtos_lista_delivery"), "/produtos/gestao/delivery/")
        self.assertEqual(reverse("api_lista_delivery"), "/api/produtos/gestao/delivery/lista/")
        self.assertEqual(reverse("api_lista_delivery_patch"), "/api/produtos/gestao/delivery/patch/")

    def test_gestao_tem_botao(self):
        from pathlib import Path

        cadastro = Path("produtos/templates/produtos/produtos_cadastro_erp.html").read_text(encoding="utf-8")
        self.assertIn("produtos_lista_delivery", cadastro)
        self.assertIn("Lista do Delivery", cadastro)
        legado = Path("produtos/templates/produtos/produtos_gestao.html").read_text(encoding="utf-8")
        self.assertNotIn("produtos_lista_delivery", legado)
        lista = Path("produtos/templates/produtos/produtos_lista_delivery.html").read_text(encoding="utf-8")
        self.assertIn("data-act=\"grupo\"", lista)
        self.assertIn("data-act=\"on\"", lista)
        self.assertIn("id=\"dl-ajuda\"", lista)
        self.assertIn("data-ajuda=\"lista\"", lista)
        self.assertIn("dl-emb-q", lista)
        self.assertIn("somente_ativos=1", lista)
        self.assertIn("Vincular tamanhos", lista)
        self.assertIn("data-toggle-emb", lista)
        self.assertIn("whitespace-nowrap", lista)
        self.assertNotIn("id=\"dl-modal-list\"", lista)
        self.assertIn("md:grid-cols-2", lista)
        self.assertIn("function tabelaTamanhos", lista)
        self.assertIn("Código GM", lista)
        self.assertIn("Configurar Delivery", lista)
        self.assertIn("ajudaTxt", lista)
        self.assertIn("card inteiro", lista)
        self.assertIn("cfg-tams", lista)
        self.assertIn("dl-cfg-shell", lista)
        self.assertIn("100dvh", lista)
        self.assertIn("pesos_tamanhos", lista)
        self.assertIn("propagar_vinculados", lista)
        self.assertIn("dl-ac", lista)
        self.assertIn("/api/buscar/", lista)
        self.assertIn("api/produtos/gestao/facetas", lista)
        self.assertIn("data-ms=\"fornecedor\"", lista)
        self.assertIn("data-nome", lista)
        self.assertIn("function renderVinculados", lista)
        js_cat = Path("produtos/static/produtos/js/catalogo_delivery.js").read_text(encoding="utf-8")
        self.assertIn("nomeEl.textContent = dono.nome", js_cat)
        cadastro_js = Path("produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html").read_text(
            encoding="utf-8"
        )
        self.assertIn("qs.get('abrir')", cadastro_js)
        self.assertIn("/produtos/gestao/delivery", cadastro_js)
