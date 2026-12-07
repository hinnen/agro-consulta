"""Link curto permanente da unidade Centro — /centro → Google Maps (rota GPS)."""
from __future__ import annotations

from django.templatetags.static import static

# URL pública impressa / compartilhada (sem www — pedido Renan).
PUBLIC_CANONICAL_URL = "https://sistvale.com.br/centro"

# Destino fixo Centro (Av. Adhemar de Barros, 230). Sem origin = Maps usa GPS do aparelho.
MAPS_DESTINO_LAT = "-24.6939103"
MAPS_DESTINO_LNG = "-48.0030368"
MAPS_ROTA_URL = (
    "https://www.google.com/maps/dir/?api=1"
    f"&destination={MAPS_DESTINO_LAT},{MAPS_DESTINO_LNG}"
)

OG_TITLE = "GM Agro Mais | Centro"
OG_DESCRIPTION = (
    "Av. Adhemar de Barros, 230 – Jacupiranga/SP. Toque para traçar sua rota."
)
# Pedido não trouxe arte específica → logo existente da loja (static).
OG_IMAGE_STATIC = "produtos/img/logo_agro_mais.png"
OG_IMAGE_TYPE = "image/png"
OG_IMAGE_WIDTH = 912
OG_IMAGE_HEIGHT = 808


def maps_rota_centro_url() -> str:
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
        "maps_url": maps_rota_centro_url(),
        "og_title": OG_TITLE,
        "og_description": OG_DESCRIPTION,
        "og_url": PUBLIC_CANONICAL_URL,
        "og_image_url": og_image_public_url(),
        "og_image_type": OG_IMAGE_TYPE,
        "og_image_width": OG_IMAGE_WIDTH,
        "og_image_height": OG_IMAGE_HEIGHT,
    }
