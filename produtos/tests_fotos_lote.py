"""Fotos em lote: sugestão, conferência e trava. Banco descartável."""

from __future__ import annotations

import base64
import io
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from django.contrib.auth.models import User
from django.db import connection, connections
from django.test import Client, TestCase, TransactionTestCase, override_settings
from django.urls import reverse
from openpyxl import Workbook, load_workbook

from produtos.fotos_lote_util import (
    avaliar_galeria,
    criar_lote,
    desfazer_lote,
    escolher_produto,
    gerar_planilha,
    gravar_lote,
    ler_planilha,
    ler_zip,
    casar_arquivo,
    montar_entradas,
    nome_estavel,
    sugerir_produto,
    validar_imagem,
    buscar_produtos_catalogo,
    variantes_busca_catalogo,
)
from produtos.fotos_produto_util import versao_galeria
from base.models import PerfilUsuario
from produtos.models import FotoLoteItemAgro, Produto, ProdutoGestaoOverlayAgro

FONTE = override_settings(AGRO_FONTE_CATALOGO="agro_pg", FOTOS_LOTE_MODO_SIMPLIFICADO=True)
FONTE_COMPLETO = override_settings(AGRO_FONTE_CATALOGO="agro_pg", FOTOS_LOTE_MODO_SIMPLIFICADO=False)


def _png(cor=(20, 140, 60)) -> bytes:
    from PIL import Image, PngImagePlugin

    im = Image.new("RGB", (90, 70), cor)
    buf = io.BytesIO()
    meta = PngImagePlugin.PngInfo()
    meta.add_text("Comment", "<?xml version='1.0'?><metadata/>")
    im.save(buf, format="PNG", pnginfo=meta)
    dados = buf.getvalue()
    assert b"<?xml" in dados[:400]
    return dados


def _jpeg(cor=(20, 140, 60)) -> bytes:
    from PIL import Image

    im = Image.new("RGB", (90, 70), cor)
    buf = io.BytesIO()
    im.save(buf, format="JPEG", quality=85)
    return buf.getvalue()


def _gif() -> bytes:
    from PIL import Image

    im = Image.new("RGB", (20, 20), (1, 2, 3))
    buf = io.BytesIO()
    im.save(buf, format="GIF")
    return buf.getvalue()


def _webp_animado() -> bytes:
    from PIL import Image

    a = Image.new("RGB", (16, 16), (255, 0, 0))
    b = Image.new("RGB", (16, 16), (0, 0, 255))
    buf = io.BytesIO()
    a.save(buf, format="WEBP", save_all=True, append_images=[b], duration=80, loop=0)
    return buf.getvalue()


def _zip(pares: list[tuple[str, bytes]]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as arquivo:
        for nome, raw in pares:
            arquivo.writestr(nome, raw)
    return buf.getvalue()


def _ficha(**kwargs) -> dict:
    base = {
        "id": "p1",
        "nome": "Racao Max 15kg",
        "marca": "",
        "codigo": "",
        "codigo_nfe": "",
        "codigo_barras": "",
        "peso": "",
        "situacao": "vazia",
    }
    base.update(kwargs)
    return base


def _produto(pid: str, nome: str, *, categoria="Racoes", marca="", codigo="", preco="12.50") -> Produto:
    return Produto.objects.create(
        produto_externo_id=pid,
        codigo_interno=f"ci-{pid}"[:50],
        nome=nome,
        categoria=categoria,
        marca=marca,
        codigo_nfe=codigo,
        ncm="23099010",
        preco_venda=preco,
        ativo=True,
        cadastro_inativo=False,
    )


@FONTE_COMPLETO
class SugestaoTests(TestCase):
    def test_peso_fase_e_marca_parecida_nao_grudam(self):
        dezoito = _ficha(id="a", nome="Racao Max 18kg")
        vinte = _ficha(id="b", nome="Racao Max 27kg")
        self.assertEqual(sugerir_produto("racao max 18kg.jpg", [vinte])["produto_id"], "")
        self.assertEqual(sugerir_produto("racao max 18kg.jpg", [dezoito, vinte])["produto_id"], "a")
        filhote = _ficha(id="f", nome="Racao Max Filhote 15kg", marca="Golden")
        adulto = _ficha(id="d", nome="Racao Max Adulto 15kg", marca="Golden")
        self.assertEqual(
            sugerir_produto("golden racao max filhote 15kg.jpg", [adulto])["produto_id"], ""
        )
        self.assertEqual(
            sugerir_produto("golden racao max filhote 15kg.jpg", [filhote, adulto])["produto_id"],
            "f",
        )
        golden = _ficha(id="g", nome="Racao Golden 15kg", marca="Golden")
        special = _ficha(id="s", nome="Racao Golden Special 15kg", marca="Golden Special")
        confuso = sugerir_produto("golden 15kg.jpg", [golden, special])
        self.assertEqual(confuso["produto_id"], "")
        self.assertEqual(confuso["status"], "revisar")
        certo = sugerir_produto("golden special 15kg.jpg", [golden, special])
        self.assertEqual(certo["produto_id"], "s")
        premier = _ficha(id="p", nome="Racao Premier 15kg", marca="Premier")
        pet = _ficha(id="r", nome="Racao Premier Pet 15kg", marca="PremieR Pet")
        self.assertEqual(sugerir_produto("premier 15kg.jpg", [premier, pet])["produto_id"], "")
        self.assertEqual(sugerir_produto("premier pet 15kg.jpg", [premier, pet])["produto_id"], "r")
        igual = _ficha(id="i", nome="Racao Premier 15kg", marca="PremieR")
        self.assertEqual(sugerir_produto("premier racao 15kg.jpg", [igual])["confianca"], "nome")

    def test_codigo_exato_nao_e_prefixo_e_fase_conflita(self):
        curto = _ficha(id="c", nome="Outro nome", codigo="GM0037", codigo_nfe="GM0037")
        longo = _ficha(id="l", nome="Outro maior", codigo="GM00371", codigo_nfe="GM00371")
        self.assertEqual(sugerir_produto("foto GM0037.jpg", [curto, longo])["produto_id"], "c")
        self.assertEqual(sugerir_produto("foto GM0037.jpg", [longo])["produto_id"], "")
        adulto = _ficha(id="d", nome="Racao Adulto", codigo="GM0037", codigo_nfe="GM0037")
        self.assertEqual(sugerir_produto("GM0037 filhote.jpg", [adulto])["produto_id"], "")

    def test_nome_unico_so_sugere(self):
        unico = _ficha(id="u", nome="Areia Pipicat 4kg", marca="Pipicat")
        sug = sugerir_produto("pipicat areia 4kg.jpg", [unico])
        self.assertEqual(sug["status"], "sugerido")
        self.assertEqual(sug["produto_id"], "u")


@FONTE_COMPLETO
class ImagemTests(TestCase):
    def test_rejeita_svg_gif_e_animada(self):
        with self.assertRaises(Exception):
            validar_imagem(b"<svg xmlns='http://www.w3.org/2000/svg'></svg>")
        with self.assertRaises(Exception):
            validar_imagem(_gif())
        with self.assertRaises(Exception):
            validar_imagem(_webp_animado())
        jpeg, mime = validar_imagem(_jpeg())
        self.assertEqual(mime, "image/jpeg")
        self.assertTrue(jpeg.startswith(b"\xff\xd8"))
        png_ok, _mime_png = validar_imagem(_png())
        self.assertTrue(png_ok.startswith(b"\xff\xd8"))

    def test_zip_sem_extractall_recusa_caminho_e_estouro(self):
        fonte = Path("produtos/fotos_lote_util.py").read_text(encoding="utf-8")
        self.assertNotIn(".extractall(", fonte)
        self.assertNotIn("requests", fonte)
        self.assertNotIn("aplicar_importacao_cadastro", fonte)
        self.assertNotIn("gravar_slot_foto", fonte)
        self.assertIn("pacote gerado fora", fonte)
        bom = ler_zip(_zip([("pasta/ok.jpg", _jpeg()), ("../x.jpg", _jpeg()), ("__MACOSX/._ok.jpg", _jpeg())]))
        self.assertEqual([nome for nome, _ in bom], ["ok.jpg"])
        with self.assertRaises(Exception):
            with patch("produtos.fotos_lote_util.MAX_FOTOS", 1):
                ler_zip(_zip([("a.jpg", _jpeg()), ("b.jpg", _jpeg((1, 1, 1)))]))
        with self.assertRaises(Exception):
            with patch("produtos.fotos_lote_util.MAX_BYTES", 50):
                ler_zip(_zip([("a.jpg", _jpeg())]))
        entradas = montar_entradas([("foto.svg.jpg", b"<svg></svg>"), ("boa.jpg", _jpeg())])
        self.assertEqual(entradas[0]["erro"] != "", True)
        pasta = montar_entradas([("leia.txt", b"oi")] * 120 + [("boa.jpg", _jpeg())])
        self.assertEqual(len(pasta), 1)
        self.assertEqual(pasta.ignorados, 120)
        self.assertEqual(nome_estavel("pasta/sub/boa.jpg"), "boa.jpg")
        nomes = ["AREIA  PIPICAT.jpeg", "Outra Foto.webp", "shampoo.png"]
        self.assertEqual(casar_arquivo("areia pipicat.jpg", nomes), "AREIA  PIPICAT.jpeg")
        self.assertEqual(casar_arquivo("OUTRA  FOTO.PNG", nomes), "Outra Foto.webp")
        self.assertEqual(casar_arquivo("Shampoo.jpeg", nomes), "shampoo.png")
        self.assertEqual(casar_arquivo("nao tem.jpg", nomes), "")
        fotos_renan = ["Billy_Dog_Adulto_Carne.webp", "akiles adulto carne 18 azul.webp"]
        self.assertEqual(
            casar_arquivo("Akiles_Adulto_Carne_18_Azul.webp", fotos_renan),
            "akiles adulto carne 18 azul.webp",
        )
        self.assertEqual(casar_arquivo("Billy_Dog_Adulto_Carne", fotos_renan), "Billy_Dog_Adulto_Carne.webp")
        self.assertEqual(casar_arquivo("Ração Fictícia Cão Adulto", fotos_renan), "")

    def test_galeria_duvida_nao_e_vazia(self):
        self.assertEqual(avaliar_galeria({})[0], "vazia")
        self.assertEqual(avaliar_galeria({"delivery": {"imagem_base64": "abc"}})[0], "tem")
        self.assertEqual(avaliar_galeria({"delivery": {"imagem_url": "http://x"}})[0], "tem")
        self.assertEqual(avaliar_galeria({"delivery": {"imagens_extras": [{"imagem_base64": "abc"}]}})[0], "tem")
        self.assertEqual(avaliar_galeria({"delivery": "texto"})[0], "ilegivel")
        self.assertEqual(avaliar_galeria({"delivery": {"imagem_base64": 12}})[0], "ilegivel")
        self.assertEqual(avaliar_galeria("nao")[0], "ilegivel")


@FONTE_COMPLETO
class PlanilhaTests(TestCase):
    def test_assinatura_e_id_texto(self):
        pid = "12345678901234567890"
        _produto(pid, "Areia Pipicat 4kg", marca="Pipicat")
        blob = gerar_planilha("Racoes")
        wb = load_workbook(io.BytesIO(blob))
        self.assertEqual(wb.active["A1"].value, "SISVALE_FOTOS_V1")
        self.assertEqual(wb.active.title, "Fotos")
        self.assertEqual(wb.active["A3"].number_format, "@")
        self.assertEqual(str(wb.active["A3"].value), pid)
        mapa = ler_planilha(blob)
        self.assertEqual(mapa, {})
        wb.active["K3"] = "areia.jpg"
        buf = io.BytesIO()
        wb.save(buf)
        self.assertEqual(ler_planilha(buf.getvalue()), {"areia.jpg": pid})
        comercial = Workbook()
        comercial.active["A1"] = "Preço"
        comercial.active["B1"] = "NCM"
        cru = io.BytesIO()
        comercial.save(cru)
        with self.assertRaises(Exception) as ctx:
            ler_planilha(cru.getvalue())
        self.assertIn("não é a de fotos", str(ctx.exception))


@FONTE_COMPLETO
class GravacaoTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_user("caixa", password="caixa-teste")
        self.client = Client()
        self.client.login(username="caixa", password="caixa-teste")

    def _par(self, nome="pipicat areia 4kg.jpg"):
        return [(nome, _jpeg())]

    def test_resposta_textual_do_erp_nao_vira_chave_de_produto(self):
        from produtos.views import _extrair_id_produto_resposta_erp_salvar

        mensagem = '"PRODUTO ALTERADO COM SUCESSO. Produto GM6069 - Produto antigo"'
        self.assertIsNone(_extrair_id_produto_resposta_erp_salvar(mensagem))
        self.assertIsNone(_extrair_id_produto_resposta_erp_salvar({"Id": mensagem}))
        self.assertEqual(_extrair_id_produto_resposta_erp_salvar({"Id": "123456"}), "123456")
        self.assertEqual(
            _extrair_id_produto_resposta_erp_salvar({"Id": "699382cb4f504f3b9b7943be"}),
            "699382cb4f504f3b9b7943be",
        )

    def test_modal_e_pdv_leem_galeria_da_chave_antiga_pelo_id_erp(self):
        import base64

        pid = '"PRODUTO ALTERADO COM SUCESSO. Produto GM6069 - Produto antigo'
        erp = "6069"
        p = _produto(pid, "Luckcat filhote peixe 10 kg", codigo="0110")
        p.erp_produto_id = erp
        p.codigo_nfe = "GM0110-10"
        p.save(update_fields=["erp_produto_id", "codigo_nfe"])

        def imagem(cor):
            return base64.b64encode(_jpeg(cor)).decode("ascii")

        ov = ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=pid,
            codigo_nfe=p.codigo_nfe,
            cadastro_extras={"delivery": {"imagem_base64": imagem((20, 140, 60))}},
        )
        url_detalhe = reverse("api_produtos_cadastro_detalhe", args=[erp])

        def busca(**extra):
            resp = self.client.get("/api/buscar/", {"q": "GM0110-10", **extra})
            self.assertEqual(resp.status_code, 200)
            return next(x for x in resp.json()["produtos"] if x["id"] == erp)

        def confere_leituras(versao):
            detalhe = self.client.get(url_detalhe).json()["produto"]
            self.assertEqual(detalhe["id"], erp)
            self.assertEqual(detalhe["galeria_versao"], versao)
            card = busca(contexto="cadastro")
            self.assertEqual(card["galeria_versao"], versao)
            pdv = busca(wizard=1)
            self.assertEqual(pdv["id"], erp)
            for row in (detalhe, card, pdv):
                self.assertTrue(row["imagem_thumb"])
                self.assertEqual(self.client.get(row["imagem_thumb"]).status_code, 200)
            return card["galeria_versao"]

        def salvar(versao, cor):
            with self.captureOnCommitCallbacks(execute=True):
                return self.client.post(
                    "/api/produtos/gestao/overlay/",
                    {"produto_id": erp, "delivery": {
                        "foto_acao": "SUBSTITUIR", "galeria_versao": versao,
                        "imagem_base64": imagem(cor), "imagem_mime": "image/jpeg",
                    }},
                    content_type="application/json",
                )

        versao_antiga = versao_galeria(ov.cadastro_extras["delivery"])
        # Reproduz o modal da loja: lê pelo ID ERP e salva no overlay canônico.
        token_modal = self.client.get(url_detalhe).json()["produto"]["galeria_versao"]
        primeira = salvar(token_modal, (26, 40, 200))
        self.assertEqual(primeira.status_code, 200, primeira.content[:300])
        token_primeiro = primeira.json()["foto_galeria"]["versao"]
        self.assertNotEqual(token_primeiro, versao_antiga)
        segunda = salvar(confere_leituras(token_primeiro), (180, 90, 30))
        self.assertEqual(segunda.status_code, 200, segunda.content[:300])
        token_segundo = segunda.json()["foto_galeria"]["versao"]
        self.assertNotEqual(token_segundo, token_primeiro)
        confere_leituras(token_segundo)
        self.assertEqual(salvar(token_primeiro, (200, 30, 20)).status_code, 409)
        ov.refresh_from_db()
        self.assertEqual(versao_galeria(ov.cadastro_extras["delivery"]), token_segundo)
        self.assertFalse(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=erp).exists())

    def test_receber_nao_grava_e_gravar_so_a_foto(self):
        prod = _produto("u1", "Areia Pipicat 4kg", marca="Pipicat", preco="19.90")
        ov = ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="u1",
            cadastro_extras={
                "fiscal": {"ncm": "23099010"},
                "delivery": {"ativo": False, "obs_interna": "manter", "embalagens": [{"q": 1}]},
            },
        )
        antes = Produto.objects.count()
        lote = criar_lote(categoria="Racoes", pares=self._par(), mapa_planilha=None, usuario=self.user)
        ov.refresh_from_db()
        self.assertFalse(ov.cadastro_extras["delivery"].get("imagem_base64"))
        self.assertEqual(lote["itens"][0]["status"], "sugerido")
        self.assertEqual(Produto.objects.count(), antes)
        with patch("produtos.catalogo_delivery_util.normalizar_delivery", side_effect=AssertionError("nao")), \
             patch("produtos.fotos_produto_util.gravar_slot_foto", side_effect=AssertionError("nao")), \
             patch("produtos.cadastro_planilha_util.aplicar_importacao_cadastro", side_effect=AssertionError("nao")):
            vazio = None
            try:
                gravar_lote(lote_id=lote["lote_id"], chave="k-vazio", escolhas=[], usuario=self.user)
            except Exception as exc:
                vazio = str(exc)
            self.assertIn("Marque", vazio or "")
            res = gravar_lote(
                lote_id=lote["lote_id"],
                chave="k1",
                escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "u1"}],
                usuario=self.user,
            )
        self.assertEqual(res["gravados"], 1)
        self.assertEqual(res["itens_gravados"][0]["produto"], "Areia Pipicat 4kg")
        self.assertEqual(res["itens_gravados"][0]["arquivo"], "pipicat areia 4kg.jpg")
        ov.refresh_from_db()
        delivery = ov.cadastro_extras["delivery"]
        self.assertTrue(delivery["imagem_base64"])
        self.assertEqual(delivery["imagem_mime"], "image/jpeg")
        self.assertEqual(delivery["obs_interna"], "manter")
        self.assertEqual(delivery["embalagens"], [{"q": 1}])
        self.assertFalse(delivery["ativo"])
        self.assertEqual(ov.cadastro_extras["fiscal"]["ncm"], "23099010")
        prod.refresh_from_db()
        self.assertEqual(str(prod.preco_venda), "19.90")
        self.assertTrue(prod.ativo)
        self.assertEqual(Produto.objects.count(), antes)

    def test_quem_ja_tem_foto_url_extra_ou_ilegivel_fica_de_fora(self):
        _produto("t1", "Areia Pipicat 4kg", marca="Pipicat")
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="t1",
            cadastro_extras={"delivery": {"imagem_base64": "ja-tem", "imagem_mime": "image/jpeg"}},
        )
        lote = criar_lote(categoria="Racoes", pares=self._par(), mapa_planilha=None, usuario=self.user)
        self.assertEqual(lote["itens"][0]["produto_id"], "")
        res = gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-tem",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "t1"}],
            usuario=self.user,
        )
        self.assertEqual(res["gravados"], 0)
        self.assertEqual(res["pulados"], 1)
        self.assertEqual(res["itens_pulados"][0]["produto"], "Areia Pipicat 4kg")
        self.assertTrue(res["itens_pulados"][0]["motivo"])
        lote_nome = criar_lote(
            categoria="Racoes",
            pares=[("foto.jpg", _jpeg((8, 8, 8)))],
            mapa_planilha={"foto.jpg": "t1"},
            usuario=self.user,
        )
        item = lote_nome["itens"][0]
        self.assertEqual(item["status"], "ja_tem")
        self.assertEqual(item["produto_id"], "")
        self.assertIn("Areia Pipicat", item["motivo"])

    def test_trava_se_a_foto_apareceu_depois_da_sugestao(self):
        _produto("t2", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(categoria="Racoes", pares=self._par(), mapa_planilha=None, usuario=self.user)
        self.assertEqual(lote["itens"][0]["status"], "sugerido")
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="t2",
            cadastro_extras={"delivery": {"imagem_url": "http://loja/foto.jpg"}},
        )
        res = gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-tarde",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "t2"}],
            usuario=self.user,
        )
        self.assertEqual(res["gravados"], 0)
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="t2")
        self.assertEqual(ov.cadastro_extras["delivery"]["imagem_url"], "http://loja/foto.jpg")
        self.assertFalse(ov.cadastro_extras["delivery"].get("imagem_base64"))

    def test_recusa_fantasma_outra_categoria_e_catalogo_legado(self):
        _produto("ok1", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(categoria="Racoes", pares=self._par("foto.jpg"), mapa_planilha={"foto.jpg": "agro:vn:1"}, usuario=self.user)
        self.assertEqual(lote["itens"][0]["produto_id"], "")
        res = gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-vn",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "agro:vn:1"}],
            usuario=self.user,
        )
        self.assertEqual(res["gravados"], 0)
        self.assertFalse(Produto.objects.filter(produto_externo_id="agro:vn:1").exists())
        lote2 = criar_lote(categoria="Racoes", pares=self._par(), mapa_planilha=None, usuario=self.user)
        res2 = gravar_lote(
            lote_id=lote2["lote_id"],
            chave="k-outra",
            escolhas=[{"id": lote2["itens"][0]["id"], "produto_id": "nao-existe"}],
            usuario=self.user,
        )
        self.assertEqual(res2["gravados"], 0)
        with override_settings(AGRO_FONTE_CATALOGO="legacy"):
            r = self.client.get("/api/produtos/cadastro/fotos-lote/painel/")
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertTrue(body.get("ok"))
        self.assertFalse(body.get("catalogo_grava_postgres"))
        self.assertIn("Racoes", body.get("categorias") or [])

    def test_categoria_do_overlay_manda(self):
        _produto("med1", "Shampoo", categoria="Racoes", marca="Vet")
        ProdutoGestaoOverlayAgro.objects.create(produto_externo_id="med1", categoria="Medicamentos", nome="Shampoo Vet")
        from produtos.fotos_lote_util import painel

        racoes = painel("Racoes")
        meds = painel("Medicamentos")
        self.assertEqual([p["id"] for p in racoes["produtos"]], [])
        self.assertEqual([p["id"] for p in meds["produtos"]], ["med1"])

    def test_idempotente_e_desfaz_so_se_a_foto_for_a_mesma(self):
        prod = _produto("u2", "Areia Pipicat 4kg", marca="Pipicat", preco="8.00")
        lote = criar_lote(categoria="Racoes", pares=self._par(), mapa_planilha=None, usuario=self.user)
        escolha = [{"id": lote["itens"][0]["id"], "produto_id": "u2"}]
        a = gravar_lote(lote_id=lote["lote_id"], chave="igual", escolhas=escolha, usuario=self.user)
        b = gravar_lote(lote_id=lote["lote_id"], chave="igual", escolhas=escolha, usuario=self.user)
        self.assertEqual(a["gravados"], 1)
        self.assertTrue(b["repetido"])
        self.assertEqual(b["gravados"], 1)
        des = desfazer_lote(lote_id=lote["lote_id"], usuario=self.user)
        self.assertEqual(des["desfeitos"], 1)
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="u2")
        self.assertFalse(str(ov.cadastro_extras["delivery"].get("imagem_base64") or "").strip())
        prod.preco_venda = "30.00"
        prod.save(update_fields=["preco_venda"])
        lote2 = criar_lote(categoria="Racoes", pares=self._par("pipicat areia 4kg.png"), mapa_planilha=None, usuario=self.user)
        gravar_lote(
            lote_id=lote2["lote_id"],
            chave="k2",
            escolhas=[{"id": lote2["itens"][0]["id"], "produto_id": "u2"}],
            usuario=self.user,
        )
        ov.refresh_from_db()
        ov.cadastro_extras["delivery"]["imagem_base64"] = "trocada-por-outro"
        ov.save(update_fields=["cadastro_extras"])
        prod.preco_venda = "44.00"
        prod.save(update_fields=["preco_venda"])
        des2 = desfazer_lote(lote_id=lote2["lote_id"], usuario=self.user)
        self.assertEqual(des2["desfeitos"], 0)
        self.assertEqual(des2["mantidos"], 1)
        ov.refresh_from_db()
        self.assertEqual(ov.cadastro_extras["delivery"]["imagem_base64"], "trocada-por-outro")
        prod.refresh_from_db()
        self.assertEqual(str(prod.preco_venda), "44.00")

    def test_planilha_arquivo_que_nao_veio(self):
        _produto("u3", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(
            categoria="Racoes",
            pares=self._par(),
            mapa_planilha={"outra.jpg": "u3"},
            usuario=self.user,
        )
        motivos = [i["motivo"] for i in lote["itens"]]
        self.assertIn("Arquivo não veio", motivos)

    def test_planilha_acha_jpg_jpeg_png_webp_com_espaco_e_maiuscula(self):
        _produto("j1", "Areia Pipicat 4kg", marca="Pipicat")
        _produto("w1", "Racao Golden 15kg", marca="Golden")
        _produto("p1", "Shampoo Vet", marca="Vet")
        lote = criar_lote(
            categoria="Racoes",
            pares=[
                ("Racoes/AREIA  PIPICAT.jpeg", _jpeg()),
                ("Outra Foto.webp", _jpeg((2, 2, 2))),
                ("shampoo vet.png", _jpeg((3, 3, 3))),
                ("sem planilha.jpg", _jpeg((4, 4, 4))),
            ],
            mapa_planilha={
                "areia pipicat.jpg": "j1",
                "OUTRA  FOTO.PNG": "w1",
                "Shampoo Vet.webp": "p1",
                "nao esta na pasta.jpg": "j1",
            },
            usuario=self.user,
        )
        por_arq = {i["arquivo"]: i for i in lote["itens"]}
        self.assertEqual(por_arq["AREIA  PIPICAT.jpeg"]["produto_id"], "j1")
        self.assertEqual(por_arq["AREIA  PIPICAT.jpeg"]["confianca"], "planilha")
        self.assertEqual(por_arq["Outra Foto.webp"]["produto_id"], "w1")
        self.assertEqual(por_arq["Outra Foto.webp"]["confianca"], "planilha")
        self.assertEqual(por_arq["shampoo vet.png"]["produto_id"], "p1")
        self.assertEqual(por_arq["shampoo vet.png"]["confianca"], "planilha")
        self.assertIn("sem planilha.jpg", por_arq)
        self.assertEqual(por_arq["sem planilha.jpg"]["confianca"], "")
        self.assertEqual(
            [i["motivo"] for i in lote["itens"]].count("Arquivo não veio"),
            1,
        )

    def test_planilha_liga_arquivo_na_linha_e_nao_sugere_pelo_nome(self):
        _produto("adulto", "Ração Fictícia Cão Adulto 15kg", marca="Demo Local")
        _produto("filhote", "Ração Fictícia Cão Filhote 10kg", marca="Demo Local")
        lote = criar_lote(
            categoria="Racoes",
            pares=[
                ("Billy_Dog_Adulto_Carne.webp", _jpeg()),
                ("akiles adulto carne 18 azul.webp", _jpeg((2, 2, 2))),
                ("Ração Fictícia Cão Filhote 10kg.jpg", _jpeg((3, 3, 3))),
            ],
            mapa_planilha={
                "Akiles_Adulto_Carne_18_Azul.webp": "adulto",
                "Billy_Dog_Adulto_Carne": "filhote",
                "Ração Fictícia Cão Adulto": "gato",
            },
            usuario=self.user,
        )
        por_arq = {i["arquivo"]: i for i in lote["itens"]}
        self.assertEqual(por_arq["akiles adulto carne 18 azul.webp"]["produto_id"], "adulto")
        self.assertEqual(por_arq["akiles adulto carne 18 azul.webp"]["confianca"], "planilha")
        self.assertEqual(por_arq["Billy_Dog_Adulto_Carne.webp"]["produto_id"], "filhote")
        self.assertEqual(por_arq["Billy_Dog_Adulto_Carne.webp"]["confianca"], "planilha")
        self.assertEqual(por_arq["Billy_Dog_Adulto_Carne.webp"]["status"], "revisar")
        self.assertIn("fase", por_arq["Billy_Dog_Adulto_Carne.webp"]["motivo"].casefold())
        self.assertEqual(por_arq["akiles adulto carne 18 azul.webp"]["status"], "revisar")
        self.assertIn("peso", por_arq["akiles adulto carne 18 azul.webp"]["motivo"].casefold())
        fora = por_arq["Ração Fictícia Cão Filhote 10kg.jpg"]
        self.assertEqual(fora["produto_id"], "")
        self.assertEqual(fora["confianca"], "")
        self.assertEqual(fora["motivo"], "Não está na planilha")
        nao_veio = [i for i in lote["itens"] if i["motivo"] == "Arquivo não veio"]
        self.assertEqual(len(nao_veio), 1)
        self.assertEqual(nao_veio[0]["arquivo"], "Ração Fictícia Cão Adulto")

    def test_csrf_e_botao_so_na_lista(self):
        cru = Client(enforce_csrf_checks=True)
        cru.login(username="caixa", password="caixa-teste")
        r = cru.post("/api/produtos/cadastro/fotos-lote/receber/", {})
        self.assertEqual(r.status_code, 403)
        pagina = self.client.get("/produtos/cadastro-erp/")
        self.assertContains(pagina, 'id="cadastro-btn-fotos-lote"')
        self.assertContains(pagina, 'id="fotos-lote-modal"')
        self.assertContains(pagina, 'id="fotos-lote-resultado"')
        self.assertContains(pagina, "fotos_lote.js?v=20")
        self.assertContains(pagina, 'id="fotos-lote-categoria"')
        self.assertContains(pagina, 'id="fotos-lote-contagem"')
        fonte_js = Path("produtos/static/produtos/js/fotos_lote.js").read_text(encoding="utf-8")
        self.assertIn("PAINEL_CATEGORIAS_NAO_MEXER", fonte_js)
        inicio_painel = fonte_js.index("PAINEL_CATEGORIAS_NAO_MEXER")
        fim_painel = fonte_js.index("FIM PAINEL_CATEGORIAS_NAO_MEXER", inicio_painel)
        bloco_painel = fonte_js[inicio_painel:fim_painel]
        self.assertIn("function carregarPainel", bloco_painel)
        self.assertIn("function aplicarPainel", bloco_painel)
        self.assertIn("fotos-lote/painel/", bloco_painel)
        self.assertIn("fotos-lote-categoria", bloco_painel)
        self.assertNotIn("fotos-lote-ac-panel", bloco_painel)
        self.assertNotIn("Escolha um resultado", fonte_js)
        self.assertNotIn("fotos-lote-resultados", fonte_js)
        inicio_itens = fonte_js.index("function mostrarItens")
        fim_itens = fonte_js.index("function arquivosEscolhidos", inicio_itens)
        html_itens = fonte_js[inicio_itens:fim_itens]
        self.assertIn('class="fotos-lote-ac-panel hidden"', html_itens)
        self.assertIn("fotos-lote-ac-", html_itens)
        self.assertNotIn("fotos-lote-resultados", html_itens)
        self.assertNotIn("fotos-lote-categoria", html_itens)
        self.assertNotIn('<select id="\' + escapar(acPainelId)', html_itens)
        self.assertIn("/api/produtos/cadastro/fotos-lote/buscar/?q=", fonte_js)
        self.assertIn("&limit=300", fonte_js)
        self.assertIn("linha.dataset.produtoId", fonte_js)
        self.assertIn("fotos-lote-manual-selecao", fonte_js)
        self.assertIn("function variantesBuscaCompacta", fonte_js)
        self.assertIn("function buscarNoMotorComPalavrasCompactadas", fonte_js)
        self.assertIn("buscarNoMotorComPalavrasCompactadas(query, controller)", fonte_js)
        self.assertIn("p.codigo_nfe || p.codigo_gm || p.codigo", fonte_js)
        inicio_resultados = fonte_js.index("function mostrarResultadosBusca")
        fim_resultados = fonte_js.index("function buscarProdutosDaLinha", inicio_resultados)
        renderer_busca = fonte_js[inicio_resultados:fim_resultados]
        self.assertIn("renderFotosAcPainel(linha)", renderer_busca)
        self.assertIn("produtosBusca[id] = row", renderer_busca)
        self.assertIn("pdv-ac-row", fonte_js)
        self.assertIn("fotos-lote-ac-panel", fonte_js)
        self.assertIn("escolherAcLinha", fonte_js)
        self.assertNotIn("!p ||", renderer_busca)
        self.assertIn("Setas", renderer_busca)
        self.assertNotIn("Tab", renderer_busca)
        self.assertNotIn("Escolha um resultado", renderer_busca)
        self.assertNotIn("produtoTemFotoNaCategoria", renderer_busca)
        self.assertIn("fotos-lote-busca-wrap", fonte_js)
        detalhe = self.client.get("/produtos/cadastro-erp/produto/u1/")
        self.assertNotContains(detalhe, "cadastro-btn-fotos-lote")

    @override_settings(AGRO_FONTE_CATALOGO="agro_pg")
    def test_busca_gm0060_retorna_variantes_familia(self):
        p1 = _produto("gm060-var-1", "Racao teste 1kg", codigo="GM0060-1", marca="MarcaX")
        p2 = _produto("gm060-var-15", "Racao teste 15kg", codigo="GM0060-15", marca="MarcaX")
        ids_util = {r["id"] for r in buscar_produtos_catalogo("gm0060", limit=40)}
        self.assertIn(p1.produto_externo_id, ids_util)
        self.assertIn(p2.produto_externo_id, ids_util)
        r = self.client.get(
            "/api/produtos/cadastro/fotos-lote/buscar/",
            {"q": "gm0060", "limit": "40"},
        )
        self.assertEqual(r.status_code, 200)
        ids_api = {str(x.get("id")) for x in r.json().get("produtos", [])}
        self.assertIn(p1.produto_externo_id, ids_api)
        self.assertIn(p2.produto_externo_id, ids_api)

    @override_settings(AGRO_FONTE_CATALOGO="legacy")
    def test_painel_get_preenche_categorias_smoke(self):
        _produto("rac_modal_smoke", "Racao modal smoke", categoria="Racoes")
        r = self.client.get("/api/produtos/cadastro/fotos-lote/painel/")
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertTrue(body.get("ok"))
        self.assertIn("Racoes", body.get("categorias") or [])

    def test_variantes_busca_catalogo_e_api_fotos_lote_buscar(self):
        fonte_util = Path("produtos/fotos_lote_util.py").read_text(encoding="utf-8")
        self.assertIn("buscar_documentos_unificado", fonte_util)
        self.assertIn("contexto_cadastro=True", fonte_util)
        variantes = variantes_busca_catalogo("billydog")
        self.assertIn("billy dog", variantes)
        produto = _produto(
            "foto-busca-billy",
            "Ração Billy Dog Adulto 15kg",
            marca="Billy Dog",
            codigo="GM7777",
        )
        produto_meio = _produto(
            "foto-busca-tes",
            "Ração Teste Controle Adulto 3kg",
            marca="Marca teste",
            codigo="GM8888",
        )
        with override_settings(AGRO_FONTE_CATALOGO="agro_pg"):
            ids = {r["id"] for r in buscar_produtos_catalogo("billy", limit=40)}
            self.assertIn(produto.produto_externo_id, ids)
            ids_tes = {r["id"] for r in buscar_produtos_catalogo("cont", limit=40)}
            self.assertIn(produto_meio.produto_externo_id, ids_tes)
            PerfilUsuario.objects.get_or_create(
                user=self.user,
                defaults={"codigo_vendedor": "FLBY", "senha_rapida": "x", "ativo": True},
            )
            session = self.client.session
            session["gestao_pin_liberado"] = True
            session["pdv_operador_user_id"] = self.user.id
            session.save()
            resposta = self.client.get(
                "/api/produtos/cadastro/fotos-lote/buscar/",
                {"q": "billydog", "limit": 80},
            )
        self.assertEqual(resposta.status_code, 200)
        achados = {str(r.get("id")) for r in resposta.json().get("produtos", [])}
        self.assertIn(produto.produto_externo_id, achados)

    def test_busca_canonica_por_gm_e_vinculo_manual_na_foto(self):
        produto = _produto(
            "foto-busca-gm",
            "Ração Fictícia Cão Adulto 15kg",
            marca="Marca de teste",
            codigo="GM12345",
        )
        produto.codigo_barras = "7891234567890"
        produto.save(update_fields=["codigo_barras"])
        lote = criar_lote(
            categoria="Racoes",
            pares=self._par("adulto.jpg"),
            mapa_planilha=None,
            usuario=self.user,
        )

        with override_settings(AGRO_FONTE_CATALOGO="agro_pg"), patch(
            "produtos.views.obter_conexao_mongo", return_value=(None, None)
        ):
            for termo in ("GM12345", "7891234567890", "Racao Ficticia Cao Adulto"):
                resposta = self.client.get(
                    "/api/buscar/",
                    {
                        "q": termo,
                        "contexto": "cadastro",
                        "limit": 300,
                        "incluir_saldo": 0,
                    },
                )
                self.assertEqual(resposta.status_code, 200)
                encontrados = resposta.json().get("produtos", [])
                corresponde = any(
                    str(row.get("id")) == produto.produto_externo_id
                    for row in encontrados
                )
                self.assertTrue(corresponde, f"Busca não encontrou pelo termo {termo!r}")

        vinculo = escolher_produto(
            lote_id=lote["lote_id"],
            item_id=lote["itens"][0]["id"],
            produto_id=produto.produto_externo_id,
            usuario=self.user,
        )
        self.assertTrue(vinculo["ok"])
        self.assertEqual(vinculo["item"]["produto_id"], produto.produto_externo_id)
        self.assertEqual(vinculo["item"]["produto_nome"], produto.nome)

    def test_busca_exata_gm0066_e_billydog_nao_depende_da_categoria_do_lote(self):
        ferragem = _produto(
            "ferragens-gm0066",
            "Parafuso sextavado GM0066",
            categoria="Ferragens",
            codigo="GM0066",
        )
        variantes = [
            _produto(
                f"racao-gm0066-{sufixo}",
                f"Ração Billy Dog Sabor {sufixo} 15kg" if sufixo == "1" else f"Ração GM0066-{sufixo} 15kg",
                categoria="Racoes",
                marca="Billy Dog" if sufixo == "1" else "Marca de teste",
                codigo=f"GM0066-{sufixo}",
            )
            for sufixo in ("1", "2", "3", "4", "5")
        ]
        from produtos.fotos_lote_util import painel

        com_categoria = {p["id"] for p in painel("Racoes")["produtos"]}
        self.assertNotIn(ferragem.produto_externo_id, com_categoria)
        self.assertTrue({p.produto_externo_id for p in variantes}.issubset(com_categoria))

        with override_settings(AGRO_FONTE_CATALOGO="agro_pg"), patch(
            "produtos.views.obter_conexao_mongo", return_value=(None, None)
        ):
            por_gm = self.client.get(
                "/api/buscar/",
                {"q": "gm0066", "contexto": "cadastro", "limit": 300, "incluir_saldo": 0},
            )
            por_nome = self.client.get(
                "/api/buscar/",
                {"q": "billydog", "contexto": "cadastro", "limit": 300, "incluir_saldo": 0},
            )
            por_nome_separado = self.client.get(
                "/api/buscar/",
                {"q": "billy dog", "contexto": "cadastro", "limit": 300, "incluir_saldo": 0},
            )

        self.assertEqual(por_gm.status_code, 200)
        self.assertEqual(por_nome.status_code, 200)
        self.assertEqual(por_nome_separado.status_code, 200)
        gm_rows = por_gm.json().get("produtos", [])
        billy_rows = por_nome.json().get("produtos", [])
        billy_separado_ids = {
            str(row.get("id") or "")
            for row in por_nome_separado.json().get("produtos", [])
        }
        gm_ids = {str(row.get("id") or "") for row in gm_rows}
        billy_ids = {str(row.get("id") or "") for row in billy_rows}
        self.assertIn(ferragem.produto_externo_id, gm_ids)
        self.assertTrue({p.produto_externo_id for p in variantes}.issubset(gm_ids))
        self.assertNotIn(variantes[0].produto_externo_id, billy_ids)
        self.assertIn(variantes[0].produto_externo_id, billy_separado_ids)
        linha_ferragem = next(
            row for row in gm_rows if row.get("id") == ferragem.produto_externo_id
        )
        linha_billy = next(
            row
            for row in por_nome_separado.json().get("produtos", [])
            if row.get("id") == variantes[0].produto_externo_id
        )
        self.assertEqual(linha_ferragem.get("nome"), "Parafuso sextavado GM0066")
        self.assertEqual(linha_ferragem.get("codigo_nfe"), "GM0066")
        self.assertEqual(linha_ferragem.get("categoria"), "Ferragens")
        self.assertEqual(linha_billy.get("nome"), "Ração Billy Dog Sabor 1 15kg")
        self.assertEqual(linha_billy.get("codigo_nfe"), "GM0066-1")
        self.assertEqual(linha_billy.get("categoria"), "Racoes")

    def test_vinculo_e_gravacao_individual_aceitam_produto_de_outra_categoria(self):
        produto = _produto(
            "ferragens-alvo-foto",
            "Parafuso sextavado GM0066",
            categoria="Ferragens",
            codigo="GM0066",
        )
        lote = criar_lote(
            categoria="Racoes",
            pares=self._par("foto-ferragens.jpg"),
            mapa_planilha=None,
            usuario=self.user,
        )
        item_id = lote["itens"][0]["id"]

        vinculo = escolher_produto(
            lote_id=lote["lote_id"],
            item_id=item_id,
            produto_id=produto.produto_externo_id,
            usuario=self.user,
        )

        self.assertTrue(vinculo["ok"])
        self.assertEqual(vinculo["item"]["produto_id"], produto.produto_externo_id)
        self.assertEqual(vinculo["item"]["categoria"], "Ferragens")
        resultado = gravar_lote(
            lote_id=lote["lote_id"],
            chave="foto-ferragens-cross-category",
            escolhas=[{"id": item_id, "produto_id": produto.produto_externo_id}],
            usuario=self.user,
        )
        self.assertEqual(resultado["gravados"], 1)
        self.assertEqual(resultado["itens_gravados"][0]["produto_id"], produto.produto_externo_id)
        overlay = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id=produto.produto_externo_id)
        self.assertTrue(overlay.cadastro_extras["delivery"]["imagem_base64"])

    def test_modal_antigo_nao_apaga_a_foto_nova(self):
        _produto("u4", "Areia Pipicat 4kg", marca="Pipicat")
        jpeg = _jpeg()
        import base64

        b64 = base64.b64encode(jpeg).decode("ascii")
        ov = ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="u4",
            cadastro_extras={
                "fiscal": {"ncm": "23099010"},
                "delivery": {
                    "imagem_base64": b64,
                    "imagem_mime": "image/jpeg",
                    "descricao": "antes",
                    "ativo": False,
                    "obs_interna": "manter",
                },
            },
        )
        ov.refresh_from_db()
        atual = versao_galeria(ov.cadastro_extras["delivery"])
        corpo = {
            "produto_id": "u4",
            "delivery": {
                "descricao": "depois",
                "imagem_base64": "",
                "imagem_mime": "image/jpeg",
                "ativo": False,
                "galeria_versao": "modal-antigo",
            },
        }
        r = self.client.post(
            "/api/produtos/gestao/overlay/",
            data=__import__("json").dumps(corpo),
            content_type="application/json",
        )
        self.assertEqual(r.status_code, 200, r.content[:500])
        ov.refresh_from_db()
        self.assertEqual(ov.cadastro_extras["delivery"]["imagem_base64"], b64)
        self.assertEqual(ov.cadastro_extras["delivery"]["descricao"], "depois")
        self.assertEqual(ov.cadastro_extras["delivery"]["obs_interna"], "manter")
        self.assertEqual(ov.cadastro_extras["fiscal"]["ncm"], "23099010")
        self.assertFalse(ov.cadastro_extras["delivery"]["ativo"])
        corpo["delivery"]["galeria_versao"] = atual
        corpo["delivery"]["descricao"] = "limpa de proposito"
        r2 = self.client.post(
            "/api/produtos/gestao/overlay/",
            data=__import__("json").dumps(corpo),
            content_type="application/json",
        )
        self.assertEqual(r2.status_code, 200, r2.content[:500])
        ov.refresh_from_db()
        self.assertFalse(str(ov.cadastro_extras["delivery"].get("imagem_base64") or "").strip())
        self.assertEqual(ov.cadastro_extras["delivery"]["descricao"], "limpa de proposito")

    def test_salvar_nf_sem_delivery_nao_apaga_foto(self):
        _produto("nf-foto-keep", "Areia Pipicat 4kg", marca="Pipicat")
        jpeg = _jpeg()
        import base64

        b64 = base64.b64encode(jpeg).decode("ascii")
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="nf-foto-keep",
            cadastro_extras={"delivery": {"imagem_base64": b64, "imagem_mime": "image/jpeg"}},
        )
        r = self.client.post(
            "/api/produtos/gestao/overlay/",
            data=__import__("json").dumps(
                {
                    "produto_id": "nf-foto-keep",
                    "origem_entrada_nf": True,
                    "c_prod_nf": "ABC-99",
                }
            ),
            content_type="application/json",
        )
        self.assertEqual(r.status_code, 200, r.content[:400])
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="nf-foto-keep")
        self.assertEqual(ov.cadastro_extras["delivery"]["imagem_base64"], b64)

    def test_primeira_foto_com_foto_acao_substituir(self):
        _produto("cad-foto-nova", "Areia Pipicat 4kg", marca="Pipicat")
        jpeg = _jpeg()
        import base64

        b64 = base64.b64encode(jpeg).decode("ascii")
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id="cad-foto-nova",
            cadastro_extras={"delivery": {"ativo": False}},
        )
        r = self.client.post(
            "/api/produtos/gestao/overlay/",
            data=__import__("json").dumps(
                {
                    "produto_id": "cad-foto-nova",
                    "delivery": {
                        "ativo": False,
                        "imagem_base64": b64,
                        "imagem_mime": "image/jpeg",
                        "foto_acao": "SUBSTITUIR",
                    },
                }
            ),
            content_type="application/json",
        )
        self.assertEqual(r.status_code, 200, r.content[:500])
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="cad-foto-nova")
        self.assertTrue(str(ov.cadastro_extras["delivery"].get("imagem_base64") or "").strip())

    def test_modal_grava_primeira_foto_sem_overlay_e_reabre_apos_segunda_troca(self):
        pid = "cad-foto-sem-overlay"
        _produto(pid, "Areia Pipicat 4kg", marca="Pipicat")
        detalhe = reverse("api_produtos_cadastro_detalhe", args=[pid])
        produto = self.client.get(detalhe).json()["produto"]
        self.assertFalse(ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=pid).exists())
        payload = {
            "produto_id": pid,
            "delivery": {
                "foto_acao": "SUBSTITUIR",
                "galeria_versao": produto["galeria_versao"],
                "imagem_base64": base64.b64encode(_jpeg()).decode("ascii"),
            },
        }

        def salvar():
            return self.client.post("/api/produtos/gestao/overlay/", payload, content_type="application/json")

        primeira = salvar()
        self.assertEqual(primeira.status_code, 200, primeira.content[:500])
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id=pid)
        self.assertTrue(ov.cadastro_extras["delivery"].get("imagem_base64"))
        foto = primeira.json()["foto_galeria"]
        primeira_imagem = self.client.get(foto["url"])
        self.assertEqual(primeira_imagem.status_code, 200)
        payload["delivery"]["galeria_versao"] = foto["versao"]
        payload["delivery"]["imagem_base64"] = base64.b64encode(_jpeg((210, 80, 20))).decode("ascii")
        # Outra tela mexeu no cadastro, sem alterar a galeria.
        ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=pid).update(
            atualizado_em=datetime(2026, 12, 1, tzinfo=timezone.utc),
        )
        segunda = salvar()
        self.assertEqual(segunda.status_code, 200, segunda.content[:500])
        nova = segunda.json()["foto_galeria"]
        self.assertNotEqual(nova["versao"], foto["versao"])
        reaberto = self.client.get(detalhe).json()["produto"]
        self.assertEqual(reaberto["galeria_versao"], nova["versao"])
        self.assertEqual(self.client.get(reaberto["imagem_thumb"]).status_code, 200)
        thumbnail = self.client.get(nova["url"] + "&w=128")
        self.assertEqual(thumbnail.status_code, 200)
        imagem = self.client.get(nova["url"])
        self.assertEqual(imagem.status_code, 200)
        self.assertNotEqual(imagem.content, primeira_imagem.content)

    def test_modal_avisa_conflito_ou_imagem_invalida_sem_apagar_foto(self):
        pid = "cad-foto-conflito"
        _produto(pid, "Areia Pipicat 4kg", marca="Pipicat")
        existente = base64.b64encode(_jpeg()).decode("ascii")
        ov = ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=pid, cadastro_extras={"delivery": {"imagem_base64": existente}},
        )
        for acao in ("SUBSTITUIR", "REMOVER"):
            with self.subTest(acao=acao):
                resposta = self.client.post(
                    "/api/produtos/gestao/overlay/",
                    {"produto_id": pid, "delivery": {
                        "foto_acao": acao,
                        "galeria_versao": versao_galeria({}),
                        "imagem_base64": base64.b64encode(_jpeg((210, 80, 20))).decode("ascii"),
                    }},
                    content_type="application/json",
                )
                self.assertEqual(resposta.status_code, 409, resposta.content[:500])
                self.assertFalse(resposta.json()["ok"])
        resposta = self.client.post(
            "/api/produtos/gestao/overlay/",
            {"produto_id": pid, "delivery": {
                "foto_acao": "SUBSTITUIR",
                "galeria_versao": versao_galeria(ov.cadastro_extras["delivery"]),
                "imagem_base64": "!",
            }},
            content_type="application/json",
        )
        self.assertEqual(resposta.status_code, 400, resposta.content[:500])
        ov.refresh_from_db()
        self.assertEqual(ov.cadastro_extras["delivery"]["imagem_base64"], existente)


@FONTE
class ModoSimplificadoTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_user("simp", password="caixa-teste")

    def test_nao_sugere_automatico(self):
        _produto("u1", "Areia Pipicat 4kg", marca="Pipicat")
        lote = criar_lote(categoria="Racoes", pares=[("pipicat areia 4kg.jpg", _jpeg())], mapa_planilha=None, usuario=self.user)
        self.assertEqual(lote["itens"][0]["status"], "revisar")
        self.assertEqual(lote["itens"][0]["produto_id"], "")
        self.assertIn("lista", lote["itens"][0]["motivo"].casefold())

    def test_planilha_barrada_no_lote(self):
        _produto("u1", "Areia Pipicat 4kg", marca="Pipicat")
        with self.assertRaises(Exception) as ctx:
            criar_lote(
                categoria="Racoes",
                pares=[("foto.jpg", _jpeg())],
                mapa_planilha={"foto.jpg": "u1"},
                usuario=self.user,
            )
        self.assertIn("Planilha", str(ctx.exception))

    def test_gravar_manual_so_sem_foto(self):
        prod = _produto("u1", "Areia Pipicat 4kg", marca="Pipicat", preco="19.90")
        lote = criar_lote(categoria="Racoes", pares=[("pipicat areia 4kg.jpg", _jpeg())], mapa_planilha=None, usuario=self.user)
        res = gravar_lote(
            lote_id=lote["lote_id"],
            chave="k-simp",
            escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "u1"}],
            usuario=self.user,
        )
        self.assertEqual(res["gravados"], 1)
        prod.refresh_from_db()
        self.assertEqual(str(prod.preco_venda), "19.90")


@FONTE_COMPLETO
class ConcorrenciaTests(TransactionTestCase):
    def setUp(self):
        self.user = User.objects.create_user("caixa2", password="caixa-teste")

    def _lote(self, pid, nome_arquivo):
        _produto(pid, "Areia Pipicat 4kg", marca="Pipicat")
        return criar_lote(
            categoria="Racoes",
            pares=[(nome_arquivo, _jpeg())],
            mapa_planilha=None,
            usuario=self.user,
        )

    def test_dois_cliques_na_mesma_chave(self):
        if connection.vendor != "postgresql":
            self.skipTest("A trava é validada no PostgreSQL.")
        lote = self._lote("c1", "pipicat areia 4kg.jpg")
        escolha = [{"id": lote["itens"][0]["id"], "produto_id": "c1"}]

        def um():
            try:
                return gravar_lote(lote_id=lote["lote_id"], chave="duplo", escolhas=escolha, usuario=self.user)
            finally:
                connections.close_all()

        with ThreadPoolExecutor(max_workers=2) as pool:
            saidas = list(pool.map(lambda _: um(), range(2)))
        self.assertEqual(sorted(s["gravados"] for s in saidas), [1, 1])
        self.assertEqual(sum(1 for s in saidas if s.get("repetido")), 1)
        ov = ProdutoGestaoOverlayAgro.objects.get(produto_externo_id="c1")
        self.assertTrue(ov.cadastro_extras["delivery"]["imagem_base64"])
        self.assertEqual(FotoLoteItemAgro.objects.filter(lote_id=lote["lote_id"], status="gravado").count(), 1)

    def test_dois_lotes_no_mesmo_produto(self):
        if connection.vendor != "postgresql":
            self.skipTest("A trava é validada no PostgreSQL.")
        primeiro = self._lote("c2", "pipicat areia 4kg.jpg")
        segundo = criar_lote(
            categoria="Racoes",
            pares=[("pipicat areia 4kg.webp", _jpeg((9, 9, 9)))],
            mapa_planilha=None,
            usuario=self.user,
        )
        barreira = Barrier(2)

        def ponto():
            barreira.wait(timeout=15)

        def um(lote, chave):
            try:
                return gravar_lote(
                    lote_id=lote["lote_id"],
                    chave=chave,
                    escolhas=[{"id": lote["itens"][0]["id"], "produto_id": "c2"}],
                    usuario=self.user,
                )
            finally:
                connections.close_all()

        with patch("produtos.fotos_lote_util._ponto_concorrencia", side_effect=ponto):
            with ThreadPoolExecutor(max_workers=2) as pool:
                futuros = [
                    pool.submit(um, primeiro, "lote-a"),
                    pool.submit(um, segundo, "lote-b"),
                ]
                saidas = [f.result(timeout=20) for f in futuros]
        gravados = sum(s["gravados"] for s in saidas)
        pulados = sum(s["pulados"] for s in saidas)
        self.assertEqual(gravados, 1)
        self.assertEqual(pulados, 1)
