"""URL pública permanente /qr/ — imagem no Postgres, admin staff, cache-bust."""
from __future__ import annotations

import io

from django.contrib.auth import get_user_model
from django.test import Client, TestCase
from PIL import Image

from produtos.models import QrPublicoConteudoAgro
from produtos.qr_publico_util import (
    definir_redirect,
    garantir_conteudo_padrao,
    gravar_imagem,
    obter_conteudo,
)


def _jpeg(cor=(0, 100, 40), size=(120, 180)) -> bytes:
    im = Image.new("RGB", size, cor)
    buf = io.BytesIO()
    im.save(buf, format="JPEG", quality=85)
    return buf.getvalue()


class QrPublicoTests(TestCase):
    def setUp(self):
        User = get_user_model()
        self.staff = User.objects.create_user(
            username="qr_staff", password="x", is_staff=True
        )
        self.user = User.objects.create_user(username="qr_user", password="x")
        self.client = Client()

    def test_pagina_publica_sem_login_com_seed(self):
        row = garantir_conteudo_padrao()
        self.assertTrue(row.imagem)
        resp = self.client.get("/qr/")
        self.assertEqual(resp.status_code, 200)
        body = resp.content.decode("utf-8")
        self.assertIn("/qr/imagem/", body)
        self.assertIn("user-scalable=yes", body)
        self.assertIn("wa.me/5513997673389", body)
        self.assertIn("Como chegar", body)
        self.assertIn("maps/dir/", body)
        self.assertIn("destination=-24.702292,-48.002901", body)
        self.assertIn("dir_action=navigate", body)
        self.assertNotIn("entrar", body.lower())
        self.assertEqual(resp["Cache-Control"], "no-store")

    def test_imagem_etag_e_cache_bust(self):
        garantir_conteudo_padrao()
        row = obter_conteudo()
        resp = self.client.get("/qr/imagem/")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp["Content-Type"], "image/jpeg")
        self.assertTrue(resp.content[:2] == b"\xff\xd8")
        etag = resp["ETag"]
        resp2 = self.client.get("/qr/imagem/", HTTP_IF_NONE_MATCH=etag)
        self.assertEqual(resp2.status_code, 304)
        pagina = self.client.get("/qr/")
        self.assertIn(f"v={row.imagem_hash}", pagina.content.decode("utf-8"))

    def test_admin_exige_staff(self):
        resp = self.client.get("/qr/admin/")
        self.assertEqual(resp.status_code, 302)
        self.assertIn("/entrar/", resp["Location"])
        self.client.login(username="qr_user", password="x")
        resp = self.client.get("/qr/admin/")
        self.assertEqual(resp.status_code, 302)
        self.client.logout()
        self.client.login(username="qr_staff", password="x")
        resp = self.client.get("/qr/admin/")
        self.assertEqual(resp.status_code, 200)
        self.assertContains(resp, "QR do banner")

    def test_admin_troca_imagem_muda_hash(self):
        from django.core.files.uploadedfile import SimpleUploadedFile

        garantir_conteudo_padrao()
        antigo = obter_conteudo().imagem_hash
        ok, err = gravar_imagem(_jpeg((200, 80, 20)), "image/jpeg", usuario=self.staff)
        self.assertTrue(ok, err)
        novo = obter_conteudo().imagem_hash
        self.assertTrue(novo)
        self.assertNotEqual(antigo, novo)
        self.client.login(username="qr_staff", password="x")
        resp = self.client.post(
            "/qr/admin/",
            {
                "imagem": SimpleUploadedFile(
                    "nova.jpg", _jpeg((10, 10, 200)), content_type="image/jpeg"
                )
            },
        )
        self.assertEqual(resp.status_code, 200)
        self.assertContains(resp, "Imagem atualizada")
        self.assertNotEqual(obter_conteudo().imagem_hash, novo)

    def test_redirect_futuro_mesma_url(self):
        ok, err = definir_redirect("https://www.sistvale.com.br/catalogo/")
        self.assertTrue(ok, err)
        resp = self.client.get("/qr/")
        self.assertEqual(resp.status_code, 302)
        self.assertEqual(resp["Location"], "https://www.sistvale.com.br/catalogo/")
        # Volta para imagem
        QrPublicoConteudoAgro.objects.filter(chave="default").update(
            modo=QrPublicoConteudoAgro.MODO_IMAGEM
        )
        garantir_conteudo_padrao()
        resp = self.client.get("/qr/")
        self.assertEqual(resp.status_code, 200)
