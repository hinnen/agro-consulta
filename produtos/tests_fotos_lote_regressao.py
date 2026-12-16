"""Regressão da auditoria da Central de fotos. Banco descartável. Sem cadastro real."""

from __future__ import annotations

import io
import zipfile

from django.contrib.auth.models import User
from django.test import Client, TestCase, override_settings
from django.urls import reverse
from openpyxl import Workbook, load_workbook

from base.models import PerfilUsuario
from produtos.bca_busca_cache_util import BCA_BUSCA_CACHE_VERSION
from produtos.fotos_lote_util import (
    FotoLoteErro,
    avaliar_galeria,
    criar_lote,
    decidir_delivery_modal,
    desfazer_lote,
    gerar_planilha,
    gravar_lote,
    historico,
    invalidar_cache_fotos_lote,
    ler_planilha,
    ler_zip,
    sugerir_produto,
)
from produtos.models import FotoLoteAgro, Produto, ProdutoGestaoOverlayAgro
from produtos.tests_fotos_lote import _ficha, _jpeg, _produto

FONTE = override_settings(AGRO_FONTE_CATALOGO="agro_pg", FOTOS_LOTE_MODO_SIMPLIFICADO=True)
FONTE_COMPLETO = override_settings(AGRO_FONTE_CATALOGO="agro_pg", FOTOS_LOTE_MODO_SIMPLIFICADO=False)


def _pin(client, user, codigo="9001"):
    PerfilUsuario.objects.create(user=user, codigo_vendedor=codigo, senha_rapida="x", ativo=True)
    session = client.session
    session["gestao_pin_liberado"] = True
    session["pdv_operador_user_id"] = user.id
    session.save()


@FONTE_COMPLETO
class SugestaoRegressaoTests(TestCase):
    def test_frango_nao_vira_carne_e_grama_nao_e_quilo(self):
        carne = _ficha(id="carne", nome="Max Adulto Carne 15kg", marca="Max", situacao="vazia")
        frango = _ficha(id="frango", nome="Max Adulto Frango 15kg", marca="Max", situacao="tem")
        grama = _ficha(id="g", nome="Max Adulto 15g", marca="Max")
        quilo = _ficha(id="k", nome="Max Adulto 15kg", marca="Max")
        sug = sugerir_produto("Max Adulto Frango 15kg.webp", [carne, frango])
        self.assertEqual(sug["produto_id"], "")
        self.assertFalse(sug["marcado"])
        self.assertIn("foto", sug["motivo"].casefold())
        outro = sugerir_produto("Max Adulto 15g.webp", [quilo])
        self.assertEqual(outro["produto_id"], "")
        self.assertFalse(outro["marcado"])
        nu = sugerir_produto("Titan_Filhotes_27.webp", [_ficha(id="t", nome="Titan Filhotes 27kg", marca="Titan")])
        self.assertEqual(nu["produto_id"], "")
        sem = sugerir_produto(
            "Special_Dog_Premium_Adulto_Carne.webp",
            [_ficha(id="s", nome="Special Dog Premium Adulto Carne 15kg", marca="Special Dog")],
        )
        self.assertEqual(sem["produto_id"], "")

    def test_nome_unico_continua_sugerido_e_desmarcado(self):
        unico = _ficha(id="u", nome="Areia Pipicat 4kg", marca="Pipicat")
        sug = sugerir_produto("pipicat areia 4kg.jpg", [unico])
        self.assertEqual(sug["status"], "sugerido")
        self.assertEqual(sug["produto_id"], "u")
        self.assertFalse(sug["marcado"])


@FONTE_COMPLETO
class GaleriaRegressaoTests(TestCase):
    def test_nulo_nao_e_vazio(self):
        self.assertEqual(avaliar_galeria({"delivery": None})[0], "ilegivel")
        self.assertEqual(avaliar_galeria({"delivery": {"imagens_extras": [None]}})[0], "ilegivel")
        self.assertEqual(avaliar_galeria({"delivery": {}})[0], "vazia")
        self.assertEqual(avaliar_galeria({})[0], "vazia")


@FONTE_COMPLETO
class GravacaoRegressaoTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_user("op", password="op-teste")

    def test_destino_livre_nao_grava_outro_produto(self):
        certo = _produto("certo", "Areia Pipicat 4kg", marca="Pipicat")
        outro = _produto("outro", "Shampoo Vet 500ml", marca="Vet")
        lote = criar_lote(categoria="Racoes", pares=[("pipicat areia 4kg.jpg", _jpeg())], mapa_planilha=None, usuario=self.user)
        self.assertEqual(lote["itens"][0]["produto_id"], "certo")
        res = gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-livre",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "outro"}],
            usuario=self.user,
        )
        self.assertEqual(res["gravados"], 0)
        self.assertFalse(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="outro").exists())
        certo.refresh_from_db()
        self.assertEqual(certo.nome, "Areia Pipicat 4kg")
        outro.refresh_from_db()
        self.assertEqual(outro.nome, "Shampoo Vet 500ml")

    def test_mesma_chave_outro_conteudo_recusa(self):
        _produto("u", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(categoria="Racoes", pares=[("pipicat areia 4kg.jpg", _jpeg())], mapa_planilha=None, usuario=self.user)
        item = lote["itens"][0]["id"]
        gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-a",
            escolhas=[{"id": item, "produto_id": "u"}],
            usuario=self.user,
        )
        with self.assertRaises(FotoLoteErro) as ctx:
            gravar_lote(
                lote_id=lote["lote_id"],
                chave="k-a",
                escolhas=[{"id": item, "produto_id": "outro-id"}],
                usuario=self.user,
            )
        self.assertEqual(ctx.exception.status, 409)

    def test_desfazer_exato_e_recusa_se_o_nome_ou_extra_mudou(self):
        prod = _produto("d1", "Areia Pipicat 4kg", marca="Pipicat", preco="11.00")
        lote = criar_lote(categoria="Racoes", pares=[("pipicat areia 4kg.jpg", _jpeg())], mapa_planilha=None, usuario=self.user)
        gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-d",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "d1"}],
            usuario=self.user,
        )
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="d1")
        self.assertNotIn("imagem_url", ov.cadastro_extras["delivery"])
        des = desfazer_lote(lote_id=lote["lote_id"], usuario=self.user)
        self.assertEqual(des["desfeitos"], 1)
        ov.refresh_from_db()
        self.assertFalse(str(ov.cadastro_extras["delivery"].get("imagem_base64") or "").strip())
        self.assertNotIn("imagem_mime", ov.cadastro_extras["delivery"])
        de_novo = desfazer_lote(lote_id=lote["lote_id"], usuario=self.user)
        self.assertTrue(de_novo["repetido"])
        prod.nome = "Areia mudou"
        prod.save(update_fields=["nome"])
        lote2 = criar_lote(categoria="Racoes", pares=[("pipicat areia 4kg.png", _jpeg((3, 3, 3)))], mapa_planilha=None, usuario=self.user)
        self.assertEqual(lote2["itens"][0]["produto_id"], "")
        ov.cadastro_extras["delivery"]["imagens_extras"] = [{"imagem_base64": "extra"}]
        ov.save(update_fields=["cadastro_extras"])
        lote3 = criar_lote(
            categoria="Racoes",
            pares=[("foto-extra.jpg", _jpeg((4, 4, 4)))],
            mapa_planilha={"foto-extra.jpg": "d1"},
            usuario=self.user,
        )
        self.assertEqual(lote3["itens"][0]["produto_id"], "")
        prod.refresh_from_db()
        self.assertEqual(str(prod.preco_venda), "11.00")

    def test_formulario_antigo_nao_ressuscita_foto_desfeita(self):
        prod = _produto("f1", "Areia Pipicat 4kg", marca="Pipicat")
        ov = ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="f1",
            cadastro_extras={"delivery": {}},
        )
        modo, delivery = decidir_delivery_modal(
            ov,
            {"descricao": "só texto", "imagem_base64": "foto-velha", "imagem_mime": "image/jpeg"},
            {"descricao": "só texto", "imagem_base64": "foto-velha", "imagem_mime": "image/jpeg", "galeria_versao": "velha"},
        )
        self.assertEqual(modo, "protegido")
        self.assertFalse(str(delivery.get("imagem_base64") or "").strip())
        self.assertEqual(delivery.get("descricao"), "só texto")
        prod.refresh_from_db()
        self.assertEqual(prod.nome, "Areia Pipicat 4kg")


@FONTE_COMPLETO
class ZipPlanilhaRegressaoTests(TestCase):
    def test_zip_absoluto_recusa_e_planilha_alterada_recusa(self):
        with self.assertRaises(FotoLoteErro):
            ler_zip(_zip_abs())
        pid = "12345678901234567890"
        _produto(pid, "Areia Pipicat 4kg", marca="Pipicat")
        from produtos.fotos_lote_util import gerar_planilha

        blob = gerar_planilha("Racoes")
        wb = load_workbook(io.BytesIO(blob))
        wb.active["A3"] = "outro"
        buf = io.BytesIO()
        wb.save(buf)
        with self.assertRaises(FotoLoteErro):
            ler_planilha(buf.getvalue())
        extra = load_workbook(io.BytesIO(blob))
        extra.create_sheet("Preco")
        buf2 = io.BytesIO()
        extra.save(buf2)
        with self.assertRaises(FotoLoteErro):
            ler_planilha(buf2.getvalue())
        formula = load_workbook(io.BytesIO(blob))
        formula.active["K3"] = "=1+1"
        buf3 = io.BytesIO()
        formula.save(buf3)
        with self.assertRaises(FotoLoteErro):
            ler_planilha(buf3.getvalue())
        comercial = Workbook()
        comercial.active["A1"] = "SISVALE_FOTOS_V1"
        cru = io.BytesIO()
        comercial.save(cru)
        with self.assertRaises(Exception):
            from produtos.cadastro_planilha_util import _ler_planilha
            from pathlib import Path
            import tempfile

            with tempfile.NamedTemporaryFile(suffix=".xlsx") as tmp:
                tmp.write(cru.getvalue())
                tmp.flush()
                _ler_planilha(Path(tmp.name))


def _zip_abs() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as arquivo:
        info = zipfile.ZipInfo("/etc/passwd.jpg")
        arquivo.writestr(info, _jpeg())
    return buf.getvalue()


@FONTE
class GestaoAuthPainelTests(TestCase):
    def setUp(self):
        self.staff = User.objects.create_user("staff_fl", password="op-teste")
        self.op = User.objects.create_user(
            "maria_fl", password="op-teste", first_name="Maria", last_name="Loja"
        )
        PerfilUsuario.objects.create(user=self.op, senha_rapida="9999", ativo=True)
        self.client = Client()
        self.client.login(username="staff_fl", password="op-teste")

    def test_painel_apos_pin_gestao_api(self):
        r = self.client.post(
            reverse("api_login_mobile"),
            {"pin": "9999", "origem": "gestao", "gestao_nonce": "prova-fl-1"},
        )
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json().get("ok"))
        self.assertTrue(self.client.session.get("gestao_pin_liberado"))
        self.assertEqual(int(self.client.session.get("pdv_operador_user_id")), self.op.id)
        r2 = self.client.get("/api/produtos/cadastro/fotos-lote/painel/")
        self.assertEqual(r2.status_code, 200)
        body = r2.json()
        self.assertTrue(body.get("ok"))
        self.assertIn("categorias", body)

    def test_painel_gestao_liberada_so_nome_na_sessao(self):
        _produto("rac1", "Ração teste", categoria="Racoes")
        session = self.client.session
        session["gestao_pin_liberado"] = True
        session["pdv_operador_nome"] = "Maria Loja"
        session.save()
        r = self.client.get("/api/produtos/cadastro/fotos-lote/painel/?categoria=Racoes")
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertTrue(body.get("ok"))
        self.assertIn("Racoes", body.get("categorias") or [])
        self.assertEqual(int(self.client.session.get("pdv_operador_user_id")), self.op.id)

    def test_painel_prioriza_nome_sobre_user_id_antigo(self):
        outro = User.objects.create_user(
            "joao_fl", password="op-teste", first_name="Joao", last_name="PDV"
        )
        PerfilUsuario.objects.create(user=outro, senha_rapida="1111", ativo=True)
        session = self.client.session
        session["gestao_pin_liberado"] = True
        session["pdv_operador_nome"] = "Maria Loja"
        session["pdv_operador_user_id"] = outro.id
        session.save()
        r = self.client.get("/api/produtos/cadastro/fotos-lote/painel/")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.json().get("ok"))
        self.assertEqual(int(self.client.session.get("pdv_operador_user_id")), self.op.id)

    def test_api_operador_expoe_gestao_sem_pdv_fresco(self):
        session = self.client.session
        session["gestao_pin_liberado"] = True
        session["pdv_operador_nome"] = "Maria Loja"
        session["pdv_operador_user_id"] = self.op.id
        session.save()
        r = self.client.get(reverse("api_pdv_registrar_operador"))
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertTrue(body.get("gestao_pin_liberado"))
        self.assertEqual(body.get("gestao_operador"), "Maria Loja")
        self.assertFalse(body.get("fresco"))

    def test_painel_staff_sem_gestao_pin_lista_categorias(self):
        _produto("rac_sem_pin", "Ração sem PIN", categoria="Racoes")
        r = self.client.get("/api/produtos/cadastro/fotos-lote/painel/")
        self.assertEqual(r.status_code, 200)
<<<<<<< HEAD
=======
        body = r.json()
        self.assertTrue(body.get("ok"))
        cats = body.get("categorias") or []
        self.assertIn("Racoes", cats)

    @override_settings(AGRO_FONTE_CATALOGO="legacy")
    def test_painel_catalogo_legacy_lista_categorias(self):
        _produto("rac_leg", "Racao legacy", categoria="Racoes")
        r = self.client.get("/api/produtos/cadastro/fotos-lote/painel/")
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertTrue(body.get("ok"))
        self.assertFalse(body.get("catalogo_grava_postgres"))
        self.assertIn("Racoes", body.get("categorias") or [])

    @override_settings(AGRO_FONTE_CATALOGO="legacy")
    def test_buscar_catalogo_legacy_sem_gestao_pin(self):
        _produto("rac_busca_leg", "Racao Billy Dog Adulto", categoria="Racoes", marca="Billy")
        r = self.client.get(
            "/api/produtos/cadastro/fotos-lote/buscar/",
            {"q": "billy", "limit": "40"},
        )
        self.assertEqual(r.status_code, 200, r.content[:300])
        body = r.json()
        self.assertTrue(body.get("ok"))
        self.assertFalse(body.get("catalogo_grava_postgres"))
        self.assertIn("produtos", body)

    def test_receber_http_multipart_com_gestao_pin(self):
        from django.core.files.uploadedfile import SimpleUploadedFile

        _produto("rac-upload", "Ração upload teste", categoria="Racoes")
        session = self.client.session
        session["gestao_pin_liberado"] = True
        session["pdv_operador_nome"] = "Maria Loja"
        session.save()
        foto = SimpleUploadedFile("prova.jpg", _jpeg(), content_type="image/jpeg")
        r = self.client.post(
            "/api/produtos/cadastro/fotos-lote/receber/",
            {"categoria": "Racoes", "fotos": foto},
        )
        self.assertEqual(r.status_code, 200, r.content[:500])
>>>>>>> 74371cc6 (fix(fotos-lote): painel GET sem PIN; modal após carregar categorias)
        body = r.json()
        self.assertTrue(body.get("ok"))
        cats = body.get("categorias") or []
        self.assertIn("Racoes", cats)


@FONTE_COMPLETO
class AutorizacaoRegressaoTests(TestCase):
    def test_sem_pin_outro_operador_e_csrf(self):
        dono = User.objects.create_user("dono", password="op-teste")
        outro = User.objects.create_user("outro", password="op-teste")
        client = Client()
        client.login(username="dono", password="op-teste")
        r = client.get("/api/produtos/cadastro/fotos-lote/historico/")
        self.assertEqual(r.status_code, 403)
        _pin(client, dono, "9101")
        _produto("h1", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(
            categoria="Racoes",
            pares=[("pipicat areia 4kg.jpg", _jpeg())],
            mapa_planilha=None,
            usuario=dono,
            operador_user_id=dono.id,
        )
        gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-h",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "h1"}],
            usuario=dono,
            operador_user_id=dono.id,
        )
        visto = historico(operador_user_id=outro.id)
        self.assertEqual(visto["lotes"], [])
        with self.assertRaises(FotoLoteErro) as ctx:
            desfazer_lote(lote_id=lote["lote_id"], usuario=outro, operador_user_id=outro.id)
        self.assertEqual(ctx.exception.status, 404)
        perfil = PerfilUsuario.objects.get(user=dono)
        perfil.ativo = False
        perfil.save(update_fields=["ativo"])
        r2 = client.get("/api/produtos/cadastro/fotos-lote/historico/")
        self.assertEqual(r2.status_code, 403)
        cru = Client(enforce_csrf_checks=True)
        cru.login(username="dono", password="op-teste")
        r3 = cru.post("/api/produtos/cadastro/fotos-lote/historico/", {})
        self.assertIn(r3.status_code, (403, 405))
        self.assertFalse(FotoLoteAgro.objects.filter(operador_user_id=outro.id).exists())


@FONTE_COMPLETO
class Rodada3Tests(TestCase):
    def setUp(self):
        self.user = User.objects.create_user("op3", password="op-teste")

    def test_desfazer_nao_apaga_extra_nem_url_posterior(self):
        _produto("e1", "Areia Pipicat 4kg", marca="Pipicat")
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="e1",
            cadastro_extras={"delivery": {"imagens_extras": [], "imagem_url": ""}},
        )
        lote = criar_lote(
            categoria="Racoes",
            pares=[("pipicat areia 4kg.jpg", _jpeg())],
            mapa_planilha=None,
            usuario=self.user,
        )
        gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-extra",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "e1"}],
            usuario=self.user,
        )
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="e1")
        delivery = dict(ov.cadastro_extras["delivery"])
        delivery["imagens_extras"] = [{"imagem_base64": "extra-depois"}]
        delivery["imagem_url"] = "http://loja/depois.jpg"
        ov.cadastro_extras["delivery"] = delivery
        ov.save(update_fields=["cadastro_extras", "atualizado_em"])
        des = desfazer_lote(lote_id=lote["lote_id"], usuario=self.user)
        self.assertEqual(des["desfeitos"], 0)
        ov.refresh_from_db()
        self.assertEqual(ov.cadastro_extras["delivery"]["imagens_extras"], [{"imagem_base64": "extra-depois"}])
        self.assertEqual(ov.cadastro_extras["delivery"]["imagem_url"], "http://loja/depois.jpg")
        self.assertTrue(ov.cadastro_extras["delivery"]["imagem_base64"])

    def test_escolha_manual_grava(self):
        from produtos.fotos_lote_util import escolher_produto

        _produto("m1", "Shampoo Vet 500ml", marca="Vet")
        lote = criar_lote(
            categoria="Racoes",
            pares=[("foto-sem-nome.jpg", _jpeg())],
            mapa_planilha=None,
            usuario=self.user,
        )
        self.assertEqual(lote["itens"][0]["produto_id"], "")
        escolher_produto(
            lote_id=lote["lote_id"],
            item_id=lote["itens"][0]["id"],
            produto_id="m1",
            usuario=self.user,
        )
        res = gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-mao",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "m1"}],
            usuario=self.user,
        )
        self.assertEqual(res["gravados"], 1)
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="m1")
        self.assertTrue(ov.cadastro_extras["delivery"]["imagem_base64"])

    def test_sabor_linha_e_unidade_nao_cedem_a_marca(self):
        carne = _ficha(id="c", nome="EstimaCat Premium Adulto Carne", marca="EstimaCat")
        salmao = sugerir_produto("EstimaCat_Ouro_Adulto_Salmao.webp", [carne])
        self.assertEqual(salmao["produto_id"], "")
        ultra = _ficha(id="u", nome="Special Dog Ultralife Adulto Pequeno Porte Frango", marca="Special Dog")
        veg = sugerir_produto("Special_Dog_Premium_Adulto_Carnes_e_Vegetais.webp", [ultra])
        self.assertEqual(veg["produto_id"], "")
        composto = _ficha(id="cf", nome="Origens Class Adulto Carne e Frango", marca="Origens")
        ok = sugerir_produto("Origens_Class_Adulto_Carne_e_Frango.webp", [composto])
        self.assertEqual(ok["produto_id"], "cf")
        errado = _ficha(
            id="max",
            nome="Max Adulto Carne 15kg",
            marca="Max",
            codigo="12345678",
            codigo_nfe="12345678",
            codigo_barras="12345678",
        )
        codigo = sugerir_produto("Max_Adulto_Frango_15g_12345678.webp", [errado])
        self.assertEqual(codigo["produto_id"], "")

    def test_mime_padrao_sem_foto_nao_bloqueia(self):
        from produtos.catalogo_delivery_util import normalizar_delivery

        self.assertEqual(avaliar_galeria(normalizar_delivery({"descricao": "texto"}))[0], "vazia")
        self.assertEqual(avaliar_galeria({"delivery": {"imagem_mime": "image/jpeg"}})[0], "vazia")
        self.assertEqual(avaliar_galeria({"delivery": {"imagem_mime": "text/html"}})[0], "ilegivel")
        self.assertEqual(avaliar_galeria({"delivery": {"imagem_base64": "abc"}})[0], "tem")

    def test_duas_fotos_no_mesmo_produto_nao_gravam(self):
        _produto("d1", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(
            categoria="Racoes",
            pares=[("pipicat areia 4kg.jpg", _jpeg()), ("pipicat areia 4kg.png", _jpeg((4, 4, 4)))],
            mapa_planilha=None,
            usuario=self.user,
        )
        self.assertTrue(all(i["status"] == "revisar" for i in lote["itens"] if i["produto_id"] == "d1"))
        res = gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-duas",
            escolhas=[
                {"id": lote["itens"][0]["id"], "produto_id": "d1"},
                {"id": lote["itens"][1]["id"], "produto_id": "d1"},
            ],
            usuario=self.user,
        )
        self.assertEqual(res["gravados"], 0)
        self.assertFalse(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="d1").exists())

    def test_planilha_propria_com_mime_padrao_le(self):
        from produtos.catalogo_delivery_util import normalizar_delivery

        _produto("pl1", "Areia Pipicat 4kg", marca="Pipicat")
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="pl1",
            cadastro_extras={"delivery": normalizar_delivery({"descricao": "texto"})},
        )
        blob = gerar_planilha("Racoes")
        wb = load_workbook(io.BytesIO(blob))
        wb["Fotos"]["K3"] = "areia.jpg"
        out = io.BytesIO()
        wb.save(out)
        mapa = ler_planilha(out.getvalue())
        self.assertEqual(mapa.get("areia.jpg"), "pl1")

    def test_nome_mudou_nao_cria_overlay_vazio(self):
        _produto("n1", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(
            categoria="Racoes",
            pares=[("pipicat areia 4kg.jpg", _jpeg())],
            mapa_planilha=None,
            usuario=self.user,
        )
        Produto.objects.filter(produto_externo_id="n1").update(nome="Areia outro nome")
        res = gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-nome",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "n1"}],
            usuario=self.user,
        )
        self.assertEqual(res["gravados"], 0)
        self.assertFalse(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="n1").exists())

    def test_recibo_incompleto_nao_desfaz(self):
        from produtos.models import FotoLoteItemAgro

        _produto("r1", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(
            categoria="Racoes",
            pares=[("pipicat areia 4kg.jpg", _jpeg())],
            mapa_planilha=None,
            usuario=self.user,
        )
        gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-recibo",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "r1"}],
            usuario=self.user,
        )
        item = FotoLoteItemAgro.objects.get(pk=lote["itens"][0]["id"])
        item.recibo = {"chaves_antes": {}}
        item.save(update_fields=["recibo"])
        des = desfazer_lote(lote_id=lote["lote_id"], usuario=self.user)
        self.assertEqual(des["desfeitos"], 0)
        self.assertTrue(ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="r1").cadastro_extras["delivery"]["imagem_base64"])

    def test_interrupcao_retoma_sem_duplicar(self):
        from unittest.mock import patch

        from produtos import fotos_lote_util as util
        from produtos.fotos_lote_util import escolher_produto

        for i in range(5):
            _produto(f"i{i}", f"Item foto {i}", marca="Marca")
        pares = [(f"foto-{i}.jpg", _jpeg((i + 1, i + 1, i + 1))) for i in range(5)]
        lote = criar_lote(categoria="Racoes", pares=pares, mapa_planilha=None, usuario=self.user)
        for i, item in enumerate(lote["itens"]):
            escolher_produto(
                lote_id=lote["lote_id"],
                item_id=item["id"],
                produto_id=f"i{i}",
                usuario=self.user,
            )
        escolhas = [{"id": item["id"], "produto_id": f"i{i}"} for i, item in enumerate(lote["itens"])]
        real = util._gravar_um
        chamadas = {"n": 0}

        def corta(*args, **kwargs):
            chamadas["n"] += 1
            if chamadas["n"] == 3:
                raise RuntimeError("corte")
            return real(*args, **kwargs)

        with patch.object(util, "_gravar_um", side_effect=corta):
            meio = gravar_lote(lote_id=lote["lote_id"], chave="k-corta", escolhas=escolhas, usuario=self.user)
        self.assertFalse(meio["fechado"])
        self.assertEqual(meio["gravados"], 2)
        fim = gravar_lote(lote_id=lote["lote_id"], chave="k-corta", escolhas=escolhas, usuario=self.user)
        self.assertTrue(fim["fechado"])
        self.assertEqual(fim["gravados"], 5)
        self.assertEqual(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__startswith="i").count(), 5)


@FONTE_COMPLETO
class CacheRegressaoTests(TestCase):
    def test_invalidar_sobe_a_busca_do_pdv(self):
        import produtos.bca_busca_cache_util as cache_mod

        antes = cache_mod.BCA_BUSCA_CACHE_VERSION
        invalidar_cache_fotos_lote()
        self.assertGreater(cache_mod.BCA_BUSCA_CACHE_VERSION, antes)
        self.assertGreaterEqual(BCA_BUSCA_CACHE_VERSION, 13)
