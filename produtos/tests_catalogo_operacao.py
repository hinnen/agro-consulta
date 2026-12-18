from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.db import connection, connections
from django.test import Client, TestCase, TransactionTestCase, override_settings
from django.urls import reverse

from produtos.catalogo_operacao import limitar_catalogo
from produtos.models import (
    CatalogoDeliveryConfig, CatalogoLimiteRequisicao, CatalogoVisitaDia, ClienteAgro, PedidoEntrega, VendaAgro,
)


ITEM = {"id": "racao-1", "nome": "Ração", "preco": "10.50", "esgotado": False}
LISTAGEM_PEDIDO = "produtos.catalogo_delivery_util.listar_itens_catalogo"


def dados_pedido(**ajustes):
    return {
        "cliente_nome": "Cliente de teste",
        "telefone": "(13) 99900-0001",
        "uf": "SP",
        "cidade": "Jacupiranga",
        "logradouro": "Estrada municipal",
        "numero": "S/N",
        "bairro": "Água Parada",
        "forma_pagamento": "PIX",
        "itens": [{"produto_id": ITEM["id"], "qtd": 2, "preco": 0.01}],
        **ajustes,
    }


def enviar(client, chave, dados):
    return client.post(
        reverse("api_catalogo_pedido"), dados, content_type="application/json",
        headers={"Idempotency-Key": chave},
    )


class CatalogoOperacaoTests(TestCase):
    def setUp(self):
        cache.clear()
        self.cfg = CatalogoDeliveryConfig.objects.create(pk=1, publicado=True)
        self.chave = uuid4().hex

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    def test_reenvio_retorna_mesmo_pedido_e_nova_compra_pode_ser_identica(self, listar):
        primeiro = enviar(self.client, self.chave, dados_pedido())
        self.assertEqual(primeiro.status_code, 200)
        self.assertEqual(PedidoEntrega.objects.get().total_texto, "R$ 21,00")
        listar.return_value = []
        repetido = enviar(Client(), self.chave, dados_pedido())
        self.assertEqual(repetido.json()["id"], primeiro.json()["id"])
        self.assertEqual(listar.call_count, 1)
        conflito = enviar(self.client, self.chave, dados_pedido(observacoes="Outra compra"))
        self.assertEqual(conflito.status_code, 409)
        listar.return_value = [ITEM]
        outro = enviar(self.client, uuid4().hex, dados_pedido())
        self.assertEqual(outro.status_code, 200)
        self.assertNotEqual(outro.json()["id"], primeiro.json()["id"])
        self.assertEqual(ClienteAgro.objects.count(), 1)

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    def test_preserva_vinculo_com_cadastro_que_tem_ddi(self, listar):
        cliente = ClienteAgro.objects.create(nome="Cadastro existente", whatsapp="5513999000001")
        resposta = enviar(self.client, self.chave, dados_pedido(telefone="+55 (13) 99900-0001"))
        self.assertEqual(resposta.status_code, 200)
        self.assertEqual(PedidoEntrega.objects.get().cliente_agro_id, cliente.pk)
        self.assertEqual(ClienteAgro.objects.count(), 1)

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    def test_rejeita_payloads_invalidos_sem_criar_cliente_ou_travar_tentativa(self, listar):
        for dados in [
            dados_pedido(forma_pagamento="Transferência"),
            dados_pedido(telefone="123"),
            dados_pedido(bairro={"nome": "Centro"}),
            dados_pedido(itens=[{"produto_id": ITEM["id"], "qtd": True}]),
            dados_pedido(itens=[{"produto_id": ITEM["id"], "qtd": 50}] * 2),
            dados_pedido(forma_pagamento="Dinheiro", troco_precisa=True, troco_para="NaN"),
        ]:
            with self.subTest(dados=dados):
                self.assertEqual(enviar(self.client, self.chave, dados).status_code, 400)
        self.assertFalse(ClienteAgro.objects.exists())
        self.assertFalse(PedidoEntrega.objects.exists())
        resposta = enviar(self.client, self.chave, dados_pedido(
            maps_url="https://example.invalid/", endereco_linha="Endereço inventado",
        ))
        self.assertEqual(resposta.status_code, 200)
        pedido = PedidoEntrega.objects.get()
        self.assertEqual(pedido.maps_url_manual, "")
        self.assertIn("Estrada municipal", pedido.endereco_linha)

    @patch(LISTAGEM_PEDIDO)
    def test_disponibilidade_e_preco_sao_da_embalagem_pedida(self, listar):
        outro_sku = {**ITEM, "id": "racao-2", "preco": "25.00"}
        listar.return_value = [{**ITEM, "embalagens": [{**ITEM, "esgotado": True}, outro_sku]}]
        self.assertEqual(enviar(self.client, self.chave, dados_pedido()).status_code, 400)
        novo = enviar(self.client, self.chave, dados_pedido(itens=[{"produto_id": "racao-2", "qtd": 1}]))
        self.assertEqual(novo.status_code, 200)
        self.assertEqual(PedidoEntrega.objects.get().total_texto, "R$ 25,00")

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    def test_cobertura_restringe_jacupiranga_por_bairro(self, listar):
        self.cfg.cobertura_entrega = [["SP", "Jacupiranga", "Água Parada"], ["SP", "Eldorado"]]
        self.cfg.save()
        self.assertEqual(enviar(self.client, self.chave, dados_pedido(bairro="Centro")).status_code, 422)
        self.assertEqual(enviar(self.client, self.chave, dados_pedido(bairro="agua parada")).status_code, 200)
        self.assertIn("Água Parada", PedidoEntrega.objects.get().endereco_linha)
        self.assertEqual(enviar(self.client, uuid4().hex, dados_pedido(cidade="Eldorado")).status_code, 422)

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    def test_lista_vazia_permite_bairros_cadastrados_de_jacupiranga(self, listar):
        self.assertEqual(enviar(self.client, self.chave, dados_pedido(cidade="Registro")).status_code, 422)
        self.assertEqual(enviar(self.client, self.chave, dados_pedido(bairro="Inventado")).status_code, 400)
        self.assertEqual(enviar(self.client, self.chave, dados_pedido(bairro="Vila Elias")).status_code, 200)

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    @patch("produtos.catalogo_geo_util.reverse_geocode_endereco")
    def test_gps_pede_bairro_apenas_depois_de_confirmar_municipio(self, geocode, listar):
        def consultar():
            return self.client.post(
                reverse("api_catalogo_localizacao"), {"lat": -24.5, "lng": -48.1}, content_type="application/json",
            )

        for endereco in ({}, {"cidade": "Eldorado", "uf": "SP", "bairro": "Centro"}):
            geocode.return_value = endereco
            resposta = consultar()
            self.assertEqual(resposta.status_code, 422)
            self.assertNotIn("localizacao_token", resposta.json())

        geocode.return_value = {"cidade": "Jacupiranga", "uf": "SP"}
        resposta = consultar()
        self.assertEqual(resposta.status_code, 200)
        self.assertFalse(geocode.call_args.kwargs["ajustar_bairro"])
        self.assertEqual(resposta.json()["bairro"], "")
        token = resposta.json()["localizacao_token"]
        self.assertEqual(enviar(self.client, self.chave, dados_pedido(localizacao_token=token, bairro="")).status_code, 400)
        self.assertEqual(enviar(self.client, self.chave, dados_pedido(localizacao_token=token + "!")).status_code, 400)
        aceito = enviar(self.client, self.chave, dados_pedido(
            localizacao_token=token, bairro="Água Parada", logradouro="", numero="",
        ))
        self.assertEqual(aceito.status_code, 200)
        pedido = PedidoEntrega.objects.get()
        self.assertIn("Água Parada", pedido.endereco_linha)
        self.assertTrue(pedido.maps_url_manual.startswith("https://www.google.com/maps?q="))

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    @override_settings(PDV_ENTREGA_WHATSAPP="5513999000000")
    def test_comprovante_linka_whatsapp_com_numero_do_pedido(self, listar):
        resposta = enviar(self.client, self.chave, dados_pedido())
        dados = resposta.json()
        recibo = self.client.get(dados["redirect"])
        self.assertContains(recibo, "Falar com a loja no WhatsApp")
        self.assertContains(recibo, f"https://wa.me/5513999000000?text=Ol%C3%A1%21%20Gostaria%20de%20falar%20sobre%20o%20pedido%20%23{dados['id']}")

    @patch(LISTAGEM_PEDIDO, return_value=[{**ITEM, "codigo": "GM1234"}])
    def test_frete_gravado_e_retomada_do_catalogo_no_pdv(self, listar):
        self.cfg.fretes_bairro = {"Água Parada": 750, "Centro": 0}
        self.cfg.save()
        desatualizado = enviar(self.client, self.chave, dados_pedido(frete_centavos=100))
        self.assertEqual(desatualizado.status_code, 409)
        resp = enviar(self.client, self.chave, dados_pedido(frete_centavos=750))
        self.assertEqual(resp.status_code, 200)
        pedido_id = resp.json()["id"]
        self.assertEqual(PedidoEntrega.objects.get(pk=pedido_id).total_texto, "R$ 28,50")

        self.cfg.fretes_bairro = {"Água Parada": 1000}
        self.cfg.save()
        self.client.force_login(get_user_model().objects.create_user(username="caixa"))
        lista = reverse("api_pdv_entregas_pendentes")
        for loja in ("centro", "vila"):
            fila = self.client.get(lista, {"loja": loja}).json()["itens"]
            self.assertTrue(any(p["id"] == pedido_id and p["eh_catalogo"] and not p["pode_retomar"] for p in fila))

        assumir = reverse("api_pdv_entrega_pendente_assumir", args=[pedido_id])
        primeira = self.client.post(assumir, {"loja": "centro"}, content_type="application/json")
        self.assertTrue(primeira.json()["assumida_agora"])
        repetida = self.client.post(assumir, {"loja": "centro"}, content_type="application/json")
        self.assertFalse(repetida.json()["assumida_agora"])
        self.assertEqual(self.client.post(assumir, {"loja": "vila"}, content_type="application/json").status_code, 409)
        self.assertFalse(self.client.get(lista, {"loja": "vila"}).json()["itens"])

        detalhe = self.client.get(reverse("api_pdv_entrega_pendente_detalhe", args=[pedido_id])).json()["entrega"]
        self.assertTrue(detalhe["pode_retomar"])
        estado = detalhe["pdv_wizard_state"]
        self.assertEqual(estado["entrega"]["lojaSaida"], "centro")
        self.assertEqual(estado["pagamento"]["frete"], 7.5)
        self.assertEqual(estado["itens"][0]["codigo"], "GM1234")
        self.assertEqual(estado["itens"][0]["preco"], 10.5)
        self.assertTrue(estado["itens"][0]["preco_manual"])

        venda = VendaAgro.objects.create(total="28.50", frete="7.50", forma_pagamento="PIX")
        finalizar = reverse("api_pdv_entrega_pendente_finalizar", args=[pedido_id])
        primeira_baixa = self.client.post(finalizar, {"venda_id": venda.pk}, content_type="application/json")
        segunda_baixa = self.client.post(finalizar, {"venda_id": venda.pk}, content_type="application/json")
        self.assertEqual(primeira_baixa.json()["venda_id"], venda.pk)
        self.assertTrue(segunda_baixa.json()["ja_fechada"])
        self.assertFalse(self.client.get(lista, {"loja": "centro"}).json()["itens"])

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    def test_frete_gratis_e_a_combinar_sao_distintos(self, listar):
        self.cfg.fretes_bairro = {"Centro": 0}
        self.cfg.save()
        gratis = enviar(self.client, self.chave, dados_pedido(bairro="Centro", frete_centavos=0))
        combinar = enviar(self.client, uuid4().hex, dados_pedido(frete_centavos=None))
        self.assertEqual(gratis.status_code, 200)
        self.assertEqual(combinar.status_code, 200)
        self.assertEqual(PedidoEntrega.objects.get(pk=gratis.json()["id"]).frete_catalogo, 0)
        self.assertIsNone(PedidoEntrega.objects.get(pk=combinar.json()["id"]).frete_catalogo)

    def test_gestao_converte_tarifas_em_centavos(self):
        from produtos.catalogo_frete import ler_fretes_bairro_campos
        from produtos.entrega_bairros_data import BAIRROS_JACUPI_RURAIS, BAIRROS_JACUPI_URBANOS

        campos = {f"modo_{bairro}": "combinar" for bairro in BAIRROS_JACUPI_RURAIS + BAIRROS_JACUPI_URBANOS}
        campos.update({"modo_Centro": "gratis", "modo_Água Parada": "fixo", "valor_Água Parada": "12,50"})
        self.assertEqual(ler_fretes_bairro_campos(campos), {"Centro": 0, "Água Parada": 1250})
        campos["valor_Água Parada"] = "-12"
        with self.assertRaises(ValueError):
            ler_fretes_bairro_campos(campos)

    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    def test_limite_preserva_reenvio_e_csrf_permanece_ativo(self, listar):
        with patch("produtos.catalogo_operacao._ip_catalogo", return_value="192.0.2.1"):
            ok = enviar(self.client, self.chave, dados_pedido())
            self.assertEqual(ok.status_code, 200)
            CatalogoLimiteRequisicao.objects.update(quantidade=120)
            resposta = enviar(self.client, uuid4().hex, dados_pedido())
            self.assertEqual(resposta.status_code, 429)
            self.assertEqual(resposta["Retry-After"], "60")
            self.assertEqual(enviar(self.client, self.chave, dados_pedido()).json()["id"], ok.json()["id"])
        csrf = enviar(Client(enforce_csrf_checks=True), uuid4().hex, dados_pedido())
        self.assertEqual(csrf.status_code, 403)

    @patch("produtos.views_catalogo_delivery.listar_itens_catalogo", return_value=[])
    def test_gestao_e_eventos(self, listar):
        pagina = self.client.get(reverse("catalogo_delivery"))
        self.assertEqual(pagina.status_code, 200)
        self.assertIn("catalogo_visitante", pagina.cookies)
        for evento in ("visita", "visita", "produto", "adicao", "checkout"):
            resposta = self.client.post(
                reverse("api_catalogo_evento"), {"evento": evento}, content_type="application/json",
            )
            self.assertEqual(resposta.status_code, 204)
        self.assertEqual(CatalogoVisitaDia.objects.count(), 1)
        gestao = reverse("catalogo_gestao")
        self.assertEqual(self.client.get(gestao).status_code, 302)
        staff = get_user_model().objects.create_user(username="operador", is_staff=True)
        self.client.force_login(staff)
        painel = self.client.get(gestao, {"periodo": "7"})
        self.assertContains(painel, "Indicadores do catálogo")
        self.assertEqual(painel.context["indicadores"], {
            "visitantes": 1, "visualizacoes": 1, "adicoes": 1,
            "pedidos_iniciados": 1, "visitantes_checkout": 1, "taxa_checkout": 100,
        })
        self.client.post(gestao, {"acao": "salvar_cobertura", "cobertura_entrega": "sp; Jacupiranga; Água Parada"})
        self.cfg.refresh_from_db()
        self.assertEqual(self.cfg.cobertura_entrega, [["SP", "Jacupiranga", "Água Parada"]])

    @override_settings(AGRO_CATALOGO_PROXY_SALTOS=0)
    def test_nao_confia_em_header_de_ip_sem_proxy_configurado(self):
        from django.test import RequestFactory
        from produtos.catalogo_operacao import _ip_catalogo

        req = RequestFactory().post("/", REMOTE_ADDR="192.0.2.12", HTTP_X_FORWARDED_FOR="192.0.2.13")
        self.assertEqual(_ip_catalogo(req), "192.0.2.12")


class CatalogoConcorrenciaTests(TransactionTestCase):
    @patch(LISTAGEM_PEDIDO, return_value=[ITEM])
    def test_mesma_chave_simultanea_so_cria_um_pedido(self, listar):
        if connection.vendor != "postgresql":
            self.skipTest("A garantia de concorrência é validada no PostgreSQL.")
        CatalogoDeliveryConfig.objects.create(pk=1, publicado=True)
        chave = uuid4().hex
        barreira = Barrier(2)

        def limitar_junto(*args, **kwargs):
            limitar_catalogo(*args, **kwargs)
            barreira.wait(timeout=10)

        def enviar_em_outra_conexao():
            try:
                return enviar(Client(), chave, dados_pedido())
            finally:
                connections.close_all()

        with patch("produtos.catalogo_operacao.limitar_catalogo", side_effect=limitar_junto):
            with ThreadPoolExecutor(max_workers=2) as pool:
                respostas = list(pool.map(lambda _: enviar_em_outra_conexao(), range(2)))
        self.assertEqual([r.status_code for r in respostas], [200, 200])
        self.assertEqual(respostas[0].json()["id"], respostas[1].json()["id"])
        self.assertEqual(PedidoEntrega.objects.filter(origem="catalogo").count(), 1)
        self.assertEqual(listar.call_count, 1)
