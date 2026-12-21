"""Folha pronta no formato da loja (Postgres, sem dataUrl no documento)."""
from __future__ import annotations

from django.contrib.auth import get_user_model
from django.test import TestCase

from produtos.dispenser_a6_util import listar_biblioteca, upsert_documento, upsert_midia
from produtos.models import DispenserDocumentoAgro

PIXEL = (
    "data:image/png;base64,"
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


class DispenserProntasLojaFormatTest(TestCase):
    def setUp(self):
        User = get_user_model()
        self.user = User.objects.create_user("loja", password="x")

    def test_folha_loja_sem_dataurl_ainda_traz_midia_na_biblioteca(self):
        upsert_midia(
            tipo="logo",
            item_id="logo-golden-1",
            label="Golden",
            data_url=PIXEL,
        )
        upsert_midia(
            tipo="pet",
            item_id="pet-loja-adulto",
            label="Cão adulto",
            data_url=PIXEL,
        )
        row, err = upsert_documento(
            tipo="folha",
            nome="Golden adulto 15kg",
            payload={
                "v": 3,
                "kind": "folha",
                "sheet": {
                    "cat": "cao-adulto-medio",
                    "brand": "Golden",
                    "logoId": "logo-golden-1",
                    "logoLabel": "Golden",
                    "petId": "pet-loja-adulto",
                    "petLabel": "Cão adulto",
                    "petFile": "",
                    "protein": "26",
                    "flavors": "Frango\nArroz",
                },
                "items": None,
                "free": False,
            },
            thumb=PIXEL,
        )
        self.assertTrue(row)
        self.assertEqual(err, "")
        stored = DispenserDocumentoAgro.objects.get(tipo="folha", nome="Golden adulto 15kg")
        sheet = stored.payload["sheet"]
        self.assertNotIn("petDataUrl", sheet)
        self.assertNotIn("logoDataUrl", sheet)

        data = listar_biblioteca()
        folha = data["documentos"]["folha"]["Golden adulto 15kg"]
        self.assertEqual(folha["sheet"]["brand"], "Golden")
        self.assertEqual(folha["sheet"]["logoId"], "logo-golden-1")
        self.assertEqual(data["midias"]["logo"][0]["id"], "logo-golden-1")
        self.assertTrue(data["midias"]["logo"][0]["dataUrl"].startswith("data:image"))
        self.assertTrue(data["midias"]["pet"][0]["dataUrl"].startswith("data:image"))

    def test_studio_html_hidrata_folha_sem_foto_embutida(self):
        from pathlib import Path

        html = (
            Path(__file__).resolve().parent
            / "templates/produtos/dispenser_a6_studio.html"
        ).read_text(encoding="utf-8")
        self.assertIn("hydrateFolhaSheet", html)
        self.assertIn("folhaSheetFromModel", html)
        self.assertNotIn("delete sh.petDataUrl", html)
        self.assertIn("applyFolhaModel(n, folhaByName(n))", html)
        self.assertIn("function applyIngPhoto", html)
        self.assertIn('compressDataUrl(pet.dataUrl, 720, 0.72, "image/png")', html)
        self.assertIn('compressDataUrl(logo.dataUrl, 480, 0.8, "image/png")', html)
        self.assertIn("restoreActiveFolhaChrome", html)
        self.assertIn("function paintSheetBrand", html)
        self.assertIn("function patchActiveFolhaBrandRam", html)
        self.assertIn("paintSheetBrand(sheet)", html)
        self.assertIn("localStorage.removeItem(BRAND_BG_KEY)", html)
        self.assertNotIn("localStorage.setItem(BRAND_BG_KEY", html)
        self.assertNotIn("localStorage.setItem(BRAND_BORDER_KEY", html)

    def test_biblioteca_api_login(self):
        self.client.login(username="loja", password="x")
        upsert_documento(
            tipo="folha",
            nome="Robustus filhote",
            payload={
                "v": 3,
                "kind": "folha",
                "sheet": {"cat": "cao-filhote-pequeno", "brand": "Robustus Prime", "petId": "chihuahua"},
            },
            thumb=PIXEL,
        )
        r = self.client.get("/interno/dispenser-a6/api/biblioteca/")
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertTrue(body.get("ok"))
        self.assertIn("Robustus filhote", body["documentos"]["folha"])
        self.assertEqual(
            body["documentos"]["folha"]["Robustus filhote"]["sheet"]["brand"],
            "Robustus Prime",
        )
