"""Regressão da auditoria da Central de fotos. Banco descartável. Sem cadastro real."""

from __future__ import annotations

import io
import zipfile

from django.contrib.auth.models import User
from django.test import Client, TestCase, override_settings
from openpyxl import Workbook, load_workbook

from base.models import PerfilUsuario
from produtos.bca_busca_cache_util import BCA_BUSCA_CACHE_VERSION
from produtos.fotos_lote_util import (
    FotoLoteErro,
    avaliar_galeria,
    criar_lote,
    decidir_delivery_modal,
    desfazer_lote,
    gravar_lote,
    historico,
    invalidar_cache_fotos_lote,
    ler_planilha,
    ler_zip,
    sugerir_produto,
)
from produtos.models import FotoLoteAgro, Produto, ProdutoGestaoOverlayAgro
from produtos.tests_fotos_lote import _ficha, _jpeg, _produto

FONTE = override_settings(AGRO_FONTE_CATALOGO="agro_pg")


def _pin(client, user, codigo="9001"):
    PerfilUsuario.objects.create(user=user, codigo_vendedor=codigo, senha_rapida="x", ativo=True)
    session = client.session
    session["gestao_pin_liberado"] = True
    session["pdv_operador_user_id"] = user.id
    session.save()


@FONTE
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


@FONTE
class GaleriaRegressaoTests(TestCase):
    def test_nulo_nao_e_vazio(self):
        self.assertEqual(avaliar_galeria({"delivery": None})[0], "ilegivel")
        self.assertEqual(avaliar_galeria({"delivery": {"imagens_extras": [None]}})[0], "ilegivel")
        self.assertEqual(avaliar_galeria({"delivery": {}})[0], "vazia")
        self.assertEqual(avaliar_galeria({})[0], "vazia")


@FONTE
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


@FONTE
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


@FONTE
class CacheRegressaoTests(TestCase):
    def test_invalidar_sobe_a_busca_do_pdv(self):
        import produtos.bca_busca_cache_util as cache_mod

        antes = cache_mod.BCA_BUSCA_CACHE_VERSION
        invalidar_cache_fotos_lote()
        self.assertGreater(cache_mod.BCA_BUSCA_CACHE_VERSION, antes)
        self.assertGreaterEqual(BCA_BUSCA_CACHE_VERSION, 13)
