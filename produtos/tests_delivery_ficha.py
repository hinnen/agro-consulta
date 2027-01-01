"""Ficha do Delivery, granel, travas e correção de marca. Dados fictícios."""
from decimal import Decimal
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase, TransactionTestCase
from django.urls import reverse

from base.models import PerfilUsuario
from produtos.catalogo_agro import defaults_import_com_overlay
from produtos.catalogo_delivery_util import ErroPedidoCatalogo, criar_pedido_catalogo_delivery
from produtos.delivery_ficha import aplicar, granel, transferir
from produtos.delivery_granel import calcular, conferir_pesagem
from produtos.entrega_pdv_pendente_util import _estado_pdv_pedido_catalogo, _itens_resumo
from produtos.models import (
    CatalogoDeliveryConfig,
    DeliveryFicha,
    DeliveryTermo,
    Produto,
    ProdutoGestaoOverlayAgro,
    ProdutoGrupoAgro,
    ProdutoGrupoVarianteAgro,
    ProdutoMarcaVariacaoAgro,
)


def _pdv_centavos(item):
    bruto = round(float(item["qtd"]) * float(item["preco"]) * 100)
    desconto = round(float(item.get("desconto") or 0) * 100)
    return bruto - desconto


class GranelTest(SimpleTestCase):
    def test_limites_peso(self):
        self.assertEqual(calcular(dict(modo="g", entrada=500, preco_centavos=3990), 3990), (500, 1995))
        self.assertEqual(calcular(dict(modo="g", entrada=99000, preco_centavos=1140), 1140)[0], 99000)
        for n in (400, 499, 550, 99100, True, "500"):
            with self.assertRaises(ValueError):
                calcular(dict(modo="g", entrada=n, preco_centavos=1140), 1140)

    def test_valor_com_peso_quebrado(self):
        # R$ 20,00 a R$ 39,90/kg: 501 g dariam R$ 19,99. O mínimo que alcança R$ 20,00 é 502 g.
        m = dict(modo="brl", entrada=2000, preco_centavos=3990)
        g, cent = calcular(m, 3990)
        self.assertEqual((g, cent), (502, 2000))
        self.assertNotEqual(g % 100, 0)
        pesagem = conferir_pesagem(m, 3990, 502)
        self.assertEqual(pesagem["valor_centavos"], 2000)
        self.assertEqual(pesagem["desconto_centavos"], 3)
        self.assertEqual(calcular(dict(modo="brl", entrada=1000, preco_centavos=1140), 1140), (877, 1000))

    def test_valor_limites(self):
        with self.assertRaises(ValueError):
            calcular(dict(modo="brl", entrada=569, preco_centavos=1140), 1140)
        with self.assertRaises(ValueError):
            calcular(dict(modo="brl", entrada=1000, preco_centavos=3990), 1140)  # preço mudou

    def test_unidade_errada_nao_vira_granel(self):
        self.assertFalse(granel(dict(unidade="UN", rotulo="Granel kg")))
        self.assertFalse(granel(dict(unidade="KG"), "fechada"))
        self.assertTrue(granel(dict(unidade="KG")))
        self.assertTrue(granel(dict(unidade="UN"), "granel"))
        self.assertTrue(granel(dict(unidade="kg")))


class FichaCardTest(TestCase):
    def test_card_preco_por_kg(self):
        DeliveryFicha.objects.create(
            produto_id="p", linha="Class", sabor="Carne", complementar="Batata-doce", segmento=3
        )
        x = dict(
            id="p", nome="antigo", marca="Origens", subcategoria_nome="Adulto",
            embalagens=[dict(id="q", unidade="KG", preco=11.40), dict(id="p", unidade="UN", preco=9)],
        )
        aplicar([x])
        self.assertEqual(x["ficha"]["complementar"], "Batata-doce")
        self.assertEqual(x["ficha"]["sabor"], "Carne")
        self.assertEqual(x["preco_lista"], 11.40)
        self.assertTrue(x["por_kg"])
        self.assertTrue(x["preco_desde"])
        x["embalagens"][0]["unidade"] = "UN"
        aplicar([x])
        self.assertTrue(x["preco_desde"])
        self.assertEqual(x["preco_lista"], 9)

    def test_sem_ficha_cartao_esconde_sabor_e_proteina(self):
        x = dict(
            id="sem", nome="Ração", marca="Luckcat", subcategoria_nome="Adulto",
            embalagens=[dict(id="sem", unidade="UN", preco=10)],
        )
        aplicar([x])
        self.assertEqual(x["ficha"]["sabor"], "")
        self.assertIsNone(x["ficha"]["proteina"])
        self.assertIsNone(x["ficha"]["segmento"])
        self.assertEqual(x["nome"], "Ração")
        self.assertEqual(x["ficha"]["titulo"], "Adulto")
        self.assertFalse(DeliveryFicha.objects.filter(pk="sem").exists())

    def test_titulo_vitrine_vale_no_cartao(self):
        x = dict(
            id="tit", nome="Ração", titulo="Ração do saco", marca="Luckcat",
            subcategoria_nome="Adulto",
            embalagens=[dict(id="tit", unidade="UN", preco=10)],
        )
        aplicar([x])
        self.assertEqual(x["ficha"]["titulo"], "Ração do saco")

    def test_transferir_troca_a_chave(self):
        DeliveryFicha.objects.create(produto_id="pai", sabor="Carne", segmento=2, revisao=1)
        transferir("pai", "filho")
        self.assertFalse(DeliveryFicha.objects.filter(pk="pai").exists())
        nova = DeliveryFicha.objects.get(pk="filho")
        self.assertEqual(nova.sabor, "Carne")
        self.assertTrue(nova.ativa)


class PedidoGranelTest(TestCase):
    def setUp(self):
        CatalogoDeliveryConfig.objects.update_or_create(pk=1, defaults={"publicado": True})
        self.pid = "granel-kg"
        Produto.objects.create(
            produto_externo_id=self.pid, codigo_interno="GM9001", codigo_nfe="GM9001",
            nome="Ração granel fictícia", marca="MarcaFicticia", unidade="KG", preco_venda=Decimal("39.90"),
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=self.pid, nome="Ração granel fictícia", marca="MarcaFicticia", unidade="KG",
            codigo_nfe="GM9001", preco_venda=Decimal("39.90"),
            cadastro_extras={"delivery": {"ativo": True, "titulo": "Granel fictícia", "peso_texto": "Granel"}},
        )

    def _pedido(self, medida):
        return criar_pedido_catalogo_delivery({
            "cliente_nome": "Cliente ficticio",
            "telefone": "13999000001",
            "logradouro": "Rua de teste",
            "numero": "10",
            "bairro": "Água Parada",
            "cidade": "Jacupiranga",
            "uf": "SP",
            "forma_pagamento": "PIX",
            "itens": [{"produto_id": self.pid, "qtd": 1, "medida": medida}],
        })

    def test_peso_igual_no_pedido_e_no_pdv(self):
        ped = self._pedido(dict(modo="g", entrada=500, preco_centavos=3990))
        linha = ped.itens_json[0]
        self.assertEqual(linha["total"], 19.95)
        self.assertEqual(linha["qtd"], 0.5)
        self.assertEqual(linha["unidade"], "KG")
        self.assertEqual(linha["nome"], "Ração granel fictícia")
        estado = _estado_pdv_pedido_catalogo(ped, _itens_resumo(ped))
        self.assertEqual(_pdv_centavos(estado["itens"][0]), 1995)

    def test_valor_recusado_com_trava(self):
        with self.assertRaises(ErroPedidoCatalogo) as ctx:
            self._pedido(dict(modo="brl", entrada=2000, preco_centavos=3990))
        self.assertIn("não liberada", str(ctx.exception))

    def test_valor_igual_ate_o_centavo_com_trava_ligada(self):
        with patch("produtos.delivery_travas.VALOR_LIBERADO", True):
            ped = self._pedido(dict(modo="brl", entrada=2000, preco_centavos=3990))
        linha = ped.itens_json[0]
        self.assertEqual(linha["valor_centavos"], 2000)
        self.assertEqual(linha["gramas"], 502)
        self.assertEqual(linha["total"], 20.0)
        estado = _estado_pdv_pedido_catalogo(ped, _itens_resumo(ped))
        self.assertEqual(_pdv_centavos(estado["itens"][0]), 2000)

    def test_unidade_un_com_rotulo_granel_recusa_medida(self):
        Produto.objects.filter(produto_externo_id=self.pid).update(unidade="UN")
        ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=self.pid).update(unidade="UN")
        with self.assertRaises(ErroPedidoCatalogo):
            self._pedido(dict(modo="g", entrada=500, preco_centavos=3990))


class MarcaLoteTest(TestCase):
    def setUp(self):
        User = get_user_model()
        self.staff = User.objects.create_user("gerente-teste", password="x", is_staff=True)
        self.comum = User.objects.create_user("caixa-teste", password="x", is_staff=False)
        PerfilUsuario.objects.create(user=self.staff, codigo_vendedor="91", senha_rapida="2468", ativo=True)
        for i in range(15):
            Produto.objects.create(
                produto_externo_id=f"orig-{i}", codigo_interno=f"O{i}", nome=f"Origem {i}", marca="LUCKCAT",
            )
        for i in range(30):
            Produto.objects.create(
                produto_externo_id=f"dest-{i}", codigo_interno=f"D{i}", nome=f"Destino {i}", marca="Luckcat",
            )
        ProdutoGestaoOverlayAgro.objects.create(produto_externo_id="orig-0", marca="LUCKCAT")
        ProdutoMarcaVariacaoAgro.objects.create(produto_externo_id="orig-0", marca="LUCKCAT", codigo_barras="1")
        grupo = ProdutoGrupoAgro.objects.create(nome="Grupo teste", preco_venda=Decimal("10.00"))
        ProdutoGrupoVarianteAgro.objects.create(grupo=grupo, marca="LUCKCAT", codigo_barras="2")
        DeliveryTermo.objects.create(tipo="linha", chave="linha-luck", valor="Class", dados={"marca": "LUCKCAT"})

    def _post(self, user, payload):
        self.client.force_login(user)
        return self.client.post(
            reverse("delivery_opcoes"), payload, content_type="application/json",
        )

    def test_trava_de_marca_ligada_e_valor_desligado(self):
        from produtos.delivery_travas import MARCAS_LIBERADO, VALOR_LIBERADO
        self.assertTrue(MARCAS_LIBERADO)
        self.assertFalse(VALOR_LIBERADO)

    def test_trava_recusa_mesmo_com_pin(self):
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", False):
            r = self._post(self.staff, {"tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat", "pin": "2468"})
            self.assertEqual(r.status_code, 403)
            self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 15)

    def test_permissao_e_pin(self):
        self.comum.first_name = "Ana Caixa"
        self.comum.save(update_fields=["first_name"])
        PerfilUsuario.objects.create(user=self.comum, codigo_vendedor="92", senha_rapida="8642", ativo=True)
        inativo = get_user_model().objects.create_user("inativo-teste", password="x", is_staff=False)
        PerfilUsuario.objects.create(user=inativo, codigo_vendedor="93", senha_rapida="9753", ativo=False)
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            r = self._post(self.staff, {"tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat"})
            self.assertEqual(r.status_code, 200)
            token = r.json()["token"]
            for pin in ("", "0000", "9753"):
                r = self._post(self.staff, {
                    "tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat", "token": token, "pin": pin,
                })
                self.assertEqual(r.status_code, 400)
            self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 15)
            feito = self._post(self.staff, {
                "tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat", "token": token, "pin": "8642",
            }).json()
            self.assertTrue(feito["ok"])
            self.assertEqual(feito["operador"], "Ana Caixa")
            from produtos.models import ProdutoCadastroAlteracaoAgro
            log = ProdutoCadastroAlteracaoAgro.objects.filter(campo="marca_delivery").latest("id")
            self.assertIn("PIN Ana Caixa", log.valor_depois)
            self.assertNotIn("gerente-teste", log.valor_depois)

    def test_junta_e_desfaz_so_os_quinze(self):
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            prev = self._post(self.staff, {"tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat"}).json()
            self.assertEqual(prev["contagens"][0], 15)
            feito = self._post(self.staff, {
                "tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat",
                "token": prev["token"], "pin": "2468",
            }).json()
            self.assertTrue(feito["ok"])
            self.assertEqual(Produto.objects.filter(marca="Luckcat").count(), 45)
            self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 0)
            self.assertEqual(ProdutoGrupoVarianteAgro.objects.filter(marca="Luckcat").count(), 1)
            volta = self._post(self.staff, {"tipo": "desfazer", "lote": feito["lote"]}).json()
            desfeito = self._post(self.staff, {
                "tipo": "desfazer", "lote": feito["lote"], "token": volta["token"], "pin": "2468",
            }).json()
            self.assertTrue(desfeito["ok"])
        self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 15)
        self.assertEqual(Produto.objects.filter(marca="Luckcat").count(), 30)
        self.assertFalse(DeliveryTermo.objects.filter(tipo="anterior", chave="LUCKCAT").exists())

    def _juntar(self, user, pin, antes, valor):
        prev = self._post(user, {"tipo": "corrigir", "antes": antes, "valor": valor}).json()
        return self._post(user, {
            "tipo": "corrigir", "antes": antes, "valor": valor, "token": prev["token"], "pin": pin,
        }).json()

    def _desfazer(self, user, pin, lote):
        volta = self._post(user, {"tipo": "desfazer", "lote": lote}).json()
        return volta, self._post(user, {
            "tipo": "desfazer", "lote": lote, "token": volta["token"], "pin": pin,
        }).json()

    def test_desfazer_nao_atropela_marca_editada(self):
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            feito = self._juntar(self.staff, "2468", "LUCKCAT", "Luckcat")
            Produto.objects.filter(produto_externo_id="orig-0").update(marca="Outra")
            volta, desfeito = self._desfazer(self.staff, "2468", feito["lote"])
            self.assertIn("Origem 0", volta["fora"])
            self.assertTrue(desfeito["ok"])
            self.assertIn("Origem 0", desfeito["fora"])
        self.assertEqual(Produto.objects.get(produto_externo_id="orig-0").marca, "Outra")
        self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 14)
        self.assertEqual(Produto.objects.filter(produto_externo_id="orig-1").first().marca, "LUCKCAT")

    def test_duas_juncoes_e_desfazer_fora_de_ordem(self):
        for i in range(4):
            Produto.objects.create(
                produto_externo_id=f"prem-{i}", codigo_interno=f"P{i}", nome=f"Premium {i}", marca="PREMIUMX",
            )
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            primeiro = self._juntar(self.staff, "2468", "LUCKCAT", "Luckcat")
            segundo = self._juntar(self.staff, "2468", "PREMIUMX", "PremiumX")
            self.assertTrue(primeiro["ok"] and segundo["ok"])
            _, desfeito = self._desfazer(self.staff, "2468", primeiro["lote"])
            self.assertTrue(desfeito["ok"])
        self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 15)
        self.assertEqual(Produto.objects.filter(marca="PremiumX").count(), 4)
        self.assertEqual(Produto.objects.filter(marca="PREMIUMX").count(), 0)

    def test_nota_e_venda_ficam(self):
        from produtos.models import NfceDocumentoAgro, VendaAgro
        venda = VendaAgro.objects.create(cliente_nome="Cliente ficticio", total=Decimal("10.00"), usuario_registro="caixa")
        nota = NfceDocumentoAgro.objects.create(venda=venda, status="autorizada", chave="1" * 44, numero=9)
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            feito = self._juntar(self.staff, "2468", "LUCKCAT", "Luckcat")
            self._desfazer(self.staff, "2468", feito["lote"])
        venda.refresh_from_db()
        nota.refresh_from_db()
        self.assertEqual(venda.cliente_nome, "Cliente ficticio")
        self.assertEqual(venda.total, Decimal("10.00"))
        self.assertEqual(nota.chave, "1" * 44)
        self.assertEqual(nota.numero, 9)

    def test_importacao_nao_traz_grafia_antiga(self):
        DeliveryTermo.objects.create(tipo="anterior", chave="LUCKCAT", valor="Luckcat", dados={"lote": "x"})
        out = defaults_import_com_overlay("novo-erp", {"marca": "LUCKCAT", "nome": "Novo"})
        self.assertEqual(out["marca"], "Luckcat")

    def test_pin_recusado_no_desfazer(self):
        inativo = get_user_model().objects.create_user("inativo-desfazer", password="x")
        PerfilUsuario.objects.create(user=inativo, codigo_vendedor="94", senha_rapida="9753", ativo=False)
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            feito = self._juntar(self.staff, "2468", "LUCKCAT", "Luckcat")
            volta = self._post(self.staff, {"tipo": "desfazer", "lote": feito["lote"]}).json()
            for pin in ("", "0000", "9753"):
                r = self._post(self.staff, {
                    "tipo": "desfazer", "lote": feito["lote"], "token": volta["token"], "pin": pin,
                })
                self.assertEqual(r.status_code, 400)
            self.assertEqual(Produto.objects.filter(marca="Luckcat").count(), 45)
            self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 0)

    def test_desfazer_grava_nome_do_pin(self):
        self.comum.first_name = "Ana Caixa"
        self.comum.save(update_fields=["first_name"])
        PerfilUsuario.objects.create(user=self.comum, codigo_vendedor="92", senha_rapida="8642", ativo=True)
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            feito = self._juntar(self.staff, "2468", "LUCKCAT", "Luckcat")
            _, desfeito = self._desfazer(self.staff, "8642", feito["lote"])
            self.assertTrue(desfeito["ok"])
            self.assertEqual(desfeito["operador"], "Ana Caixa")
            from produtos.models import ProdutoCadastroAlteracaoAgro
            log = ProdutoCadastroAlteracaoAgro.objects.filter(campo="marca_delivery").latest("id")
            self.assertIn("PIN Ana Caixa", log.valor_depois)
            self.assertNotIn("gerente-teste", log.valor_depois)
            lote = DeliveryTermo.objects.get(tipo="lote", chave=feito["lote"])
            self.assertEqual(lote.dados.get("desfeito_por"), "Ana Caixa")

    def test_rota_de_marca_exige_login(self):
        self.client.logout()
        url = reverse("delivery_opcoes")
        get = self.client.get(url)
        post = self.client.post(url, {"tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat"}, content_type="application/json")
        self.assertEqual(get.status_code, 302)
        self.assertIn("/entrar/", get["Location"])
        self.assertEqual(post.status_code, 302)
        self.assertIn("/entrar/", post["Location"])
        self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 15)
        catalogo = self.client.get("/catalogo/")
        self.assertEqual(catalogo.status_code, 200)
        self.assertNotContains(catalogo, "delivery/opcoes")
        self.assertNotContains(catalogo, "Corrigir ou unificar marca")

    def test_limite_de_pin_errado(self):
        from django.core.cache import cache
        cache.clear()
        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            prev = self._post(self.staff, {"tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat"}).json()
            for _ in range(5):
                r = self._post(self.staff, {
                    "tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat",
                    "token": prev["token"], "pin": "0000",
                })
                self.assertEqual(r.status_code, 400)
            bloqueado = self._post(self.staff, {
                "tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat",
                "token": prev["token"], "pin": "2468",
            })
            self.assertEqual(bloqueado.status_code, 429)
            self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 15)
            self.client.force_login(self.comum)
            outro = self.client.post(
                reverse("delivery_opcoes"),
                {"tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat"},
                content_type="application/json",
            )
            self.assertEqual(outro.status_code, 200)


class MarcaConcorrenciaTest(TransactionTestCase):
    def setUp(self):
        User = get_user_model()
        self.a = User.objects.create_user("op-a", password="x", first_name="Operador A")
        self.b = User.objects.create_user("op-b", password="x", first_name="Operador B")
        PerfilUsuario.objects.create(user=self.a, codigo_vendedor="81", senha_rapida="2468", ativo=True)
        PerfilUsuario.objects.create(user=self.b, codigo_vendedor="82", senha_rapida="8642", ativo=True)
        for i in range(6):
            Produto.objects.create(
                produto_externo_id=f"conc-{i}", codigo_interno=f"C{i}", nome=f"Conc {i}", marca="LUCKCAT",
            )

    def test_dois_operadores_ao_mesmo_tempo(self):
        from concurrent.futures import ThreadPoolExecutor
        from django.test import Client

        def juntar(user, pin):
            from django.db import connections
            try:
                client = Client()
                client.force_login(user)
                prev = client.post(
                    reverse("delivery_opcoes"),
                    {"tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat"},
                    content_type="application/json",
                )
                if prev.status_code != 200:
                    return prev.status_code
                token = prev.json()["token"]
                feito = client.post(
                    reverse("delivery_opcoes"),
                    {"tipo": "corrigir", "antes": "LUCKCAT", "valor": "Luckcat", "token": token, "pin": pin},
                    content_type="application/json",
                )
                return feito.status_code
            finally:
                connections.close_all()

        with patch("produtos.delivery_ficha.MARCAS_LIBERADO", True):
            with ThreadPoolExecutor(max_workers=2) as pool:
                fa = pool.submit(juntar, self.a, "2468")
                fb = pool.submit(juntar, self.b, "8642")
                codigos = sorted([fa.result(), fb.result()])
        self.assertEqual(codigos[0], 200)
        self.assertIn(codigos[1], (200, 400))
        self.assertEqual(Produto.objects.filter(marca="LUCKCAT").count(), 0)
        self.assertEqual(Produto.objects.filter(marca="Luckcat").count(), 6)
        self.assertEqual(DeliveryTermo.objects.filter(tipo="lote").count(), 1)
