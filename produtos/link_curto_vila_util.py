"""Link curto permanente da unidade Vila Elias — /vila → Google Maps (rota GPS)."""
from __future__ import annotations

from django.templatetags.static import static

# URL pública impressa / compartilhada (sem www — pedido Renan).
PUBLIC_CANONICAL_URL = "https://sistvale.com.br/vila"

# Destino fixo Vila Elias (Joaquim Mauricio Grothe, 173).
# Fonte: config/settings.py LOJA_MAPS_ORIGEM_VILA / LOJA_MAPS_LINK_VILA
# (= coords do pin Maps da filial). Sem origin = Maps usa GPS do aparelho.
MAPS_DESTINO_LAT = "-24.7022751"
MAPS_DESTINO_LNG = "-48.0029425"
MAPS_ROTA_URL = (
    "https://www.google.com/maps/dir/?api=1"
    f"&destination={MAPS_DESTINO_LAT},{MAPS_DESTINO_LNG}"
)

OG_TITLE = "GM Agro Mais | Vila Elias"
OG_DESCRIPTION = (
    "Joaquim Mauricio Grothe, 173 – Vila Elias – Jacupiranga/SP. "
    "Toque para traçar sua rota."
)
# Mesma arte do /centro (logo da loja).
OG_IMAGE_STATIC = "produtos/img/logo_agro_mais.png"
OG_IMAGE_TYPE = "image/png"
OG_IMAGE_WIDTH = 912
OG_IMAGE_HEIGHT = 808


def maps_rota_vila_url() -> str:
    return MAPS_ROTA_URL


def og_image_public_url() -> str:
    """URL https absoluta da imagem OG (WhatsApp / preview)."""
    path = static(OG_IMAGE_STATIC)
    if path.startswith("http://") or path.startswith("https://"):
        return path
    if not path.startswith("/"):
        path = "/" + path
    return "https://sistvale.com.br" + path


def contexto_pagina() -> dict[str, str | int]:
    return {
        "canonical_url": PUBLIC_CANONICAL_URL,
        "maps_url": maps_rota_vila_url(),
        "og_title": OG_TITLE,
        "og_description": OG_DESCRIPTION,
        "og_url": PUBLIC_CANONICAL_URL,
        "og_image_url": og_image_public_url(),
        "og_image_type": OG_IMAGE_TYPE,
        "og_image_width": OG_IMAGE_WIDTH,
        "og_image_height": OG_IMAGE_HEIGHT,
    }
