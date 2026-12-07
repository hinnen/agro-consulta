"""Link curto permanente /centro — SSR 200, OG, Maps Centro."""
from __future__ import annotations

from django.test import Client, SimpleTestCase, override_settings

from produtos.link_curto_centro_util import (
    MAPS_ROTA_URL,
    OG_DESCRIPTION,
    OG_TITLE,
    PUBLIC_CANONICAL_URL,
)


@override_settings(STATIC_URL="/static/")
class LinkCurtoCentroTests(SimpleTestCase):
    def setUp(self):
        self.client = Client()

    def test_pagina_200_sem_login(self):
        for path in ("/centro", "/centro/"):
            with self.subTest(path=path):
                resp = self.client.get(path)
                self.assertEqual(resp.status_code, 200)
                body = resp.content.decode("utf-8")
                self.assertIn(OG_TITLE, body)
                self.assertIn(OG_DESCRIPTION, body)
                self.assertIn('property="og:type" content="website"', body)
                self.assertIn(f'property="og:url" content="{PUBLIC_CANONICAL_URL}"', body)
                self.assertIn('property="og:image"', body)
                self.assertIn("logo_agro_mais.png", body)
                # HTML escapa & → &amp; (correto em meta/href).
                self.assertIn("destination=-24.6939103,-48.0030368", body)
                self.assertIn("maps/dir/?api=1", body)
                self.assertIn("Abrir rota", body)
                self.assertIn("location.replace", body)
                self.assertIn('http-equiv="refresh"', body)
                self.assertNotIn("getCurrentPosition", body)
                self.assertNotIn("geolocation", body.lower())

    def test_destino_maps_centro_coords(self):
        self.assertIn("destination=-24.6939103,-48.0030368", MAPS_ROTA_URL)
        self.assertNotIn("origin=", MAPS_ROTA_URL)
