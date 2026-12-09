"""URL pública permanente /qr/ — conteúdo no Postgres (sobrevive restart/deploy)."""
from __future__ import annotations

import hashlib
import io
from pathlib import Path
from typing import Any
from urllib.parse import quote

from django.conf import settings
from django.contrib.staticfiles.finders import find
from PIL import Image, UnidentifiedImageError

from produtos.models import QrPublicoConteudoAgro

CHAVE_PADRAO = "default"
IMAGEM_MAX_BYTES = 8_000_000
IMAGEM_MAX_LADO = (2400, 3600)
IMAGEM_JPEG_QUALITY = 90
SEED_STATIC = "produtos/img/qr_publico_padrao.jpg"
# Flyer v2 (Renan 03/12) — se a linha ainda tiver a seed antiga, troca sozinho.
SEED_TAG = "seed:aniversario-v2"
# Flyer HTML v3 (09/12) — página pública /qr/ = arquivo estático intacto (SHA do kit).
HTML_ANIVERSARIO_STATIC = "produtos/qr/aniversario-agro-mais.html"
HTML_ANIVERSARIO_SHA256 = (
    "61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087"
)
WHATSAPP_LOJA_E164 = "5513997673389"
WHATSAPP_TEXTO_PADRAO = (
    "Olá! Vi o aniversário da loja e gostaria de tirar uma dúvida."
)
# Rota GPS → ficha Google da loja (mostra "Gm Agro Mais", não só um ponto).
# Fonte: https://maps.app.goo.gl/13FdGDm6SGBfsto19
# Sem origin = Maps usa a localização atual do celular.
MAPS_LOJA_DESTINO = (
    "Gm Agro Mais | Vila Elias, Rua Joaquim Mauricio Grothe, 173, "
    "Jacupiranga - SP"
)
MAPS_COMO_CHEGAR_URL = (
    "https://www.google.com/maps/dir/?api=1"
    f"&destination={quote(MAPS_LOJA_DESTINO)}"
    "&travelmode=driving"
    "&dir_action=navigate"
)
_TIPOS_OK = {"image/jpeg", "image/png", "image/webp", "image/jpg"}


def whatsapp_loja_url(texto: str = WHATSAPP_TEXTO_PADRAO) -> str:
    msg = quote((texto or WHATSAPP_TEXTO_PADRAO).strip())
    return f"https://wa.me/{WHATSAPP_LOJA_E164}?text={msg}"


def maps_como_chegar_url() -> str:
    return MAPS_COMO_CHEGAR_URL


def _hash_bytes(blob: bytes) -> str:
    return hashlib.sha256(blob or b"").hexdigest()[:16]


def _caminho_seed() -> Path | None:
    found = find(SEED_STATIC)
    if found:
        return Path(found)
    local = Path(settings.BASE_DIR) / "produtos" / "static" / SEED_STATIC
    if local.is_file():
        return local
    return None


def caminho_html_aniversario() -> Path | None:
    """HTML final do flyer (kit Cursor) — bytes intactos, sem template Django."""
    found = find(HTML_ANIVERSARIO_STATIC)
    if found:
        return Path(found)
    local = Path(settings.BASE_DIR) / "produtos" / "static" / HTML_ANIVERSARIO_STATIC
    if local.is_file():
        return local
    return None


def ler_html_aniversario() -> bytes | None:
    path = caminho_html_aniversario()
    if path is None:
        return None
    return path.read_bytes()


def preparar_imagem(conteudo: bytes, content_type: str = "") -> tuple[bytes | None, str, str]:
    """Comprime preservando legibilidade. Retorno (bytes, mime, erro)."""
    if not conteudo:
        return None, "", "Envie uma imagem."
    if len(conteudo) > IMAGEM_MAX_BYTES:
        return None, "", "Imagem grande demais (máximo 8 MB)."
    tipo = (content_type or "").split(";")[0].strip().lower()
    if tipo and tipo not in _TIPOS_OK:
        return None, "", "Use JPG, PNG ou WebP."
    try:
        im = Image.open(io.BytesIO(conteudo))
        im.load()
    except (UnidentifiedImageError, OSError, ValueError):
        return None, "", "Não foi possível ler essa imagem."
    if im.mode not in ("RGB", "L"):
        im = im.convert("RGB")
    elif im.mode == "L":
        im = im.convert("RGB")
    # Flyer já pequeno: não reencoda se cabe e é JPEG — preserva nitidez do rodapé.
    w, h = im.size
    ja_jpeg = conteudo[:2] == b"\xff\xd8"
    cabe = w <= IMAGEM_MAX_LADO[0] and h <= IMAGEM_MAX_LADO[1]
    if ja_jpeg and cabe and len(conteudo) <= 1_500_000:
        return conteudo, "image/jpeg", ""
    im.thumbnail(IMAGEM_MAX_LADO, Image.Resampling.LANCZOS)
    out = io.BytesIO()
    im.save(out, format="JPEG", quality=IMAGEM_JPEG_QUALITY, optimize=True)
    return out.getvalue(), "image/jpeg", ""


def _eh_seed_antiga(row: QrPublicoConteudoAgro) -> bool:
    """True se ainda não marcou a seed v2 (ou está sem marca) e não é redirect/html custom."""
    if row.modo != QrPublicoConteudoAgro.MODO_IMAGEM:
        return False
    marca = (row.html_corpo or "").strip()
    if marca == SEED_TAG:
        return False
    # Sem marca = seed antiga / vazia. Se admin subiu outra arte, marca fica vazia
    # e atualizado_por preenchido → não sobrescreve.
    if marca.startswith("seed:") and marca != SEED_TAG:
        return True
    if not marca and row.atualizado_por_id is None:
        return True
    return False


def garantir_conteudo_padrao(*, forcar_seed: bool = False) -> QrPublicoConteudoAgro:
    """Garante a linha default; se imagem vazia ou seed antiga, carrega o flyer do static."""
    row, _ = QrPublicoConteudoAgro.objects.get_or_create(
        chave=CHAVE_PADRAO,
        defaults={
            "modo": QrPublicoConteudoAgro.MODO_IMAGEM,
            "titulo": "Aniversário da loja",
            "html_corpo": SEED_TAG,
        },
    )
    precisa = forcar_seed or not (row.imagem and bytes(row.imagem)) or _eh_seed_antiga(row)
    if not precisa:
        return row
    path = _caminho_seed()
    if path is None:
        return row
    raw = path.read_bytes()
    jpeg, mime, err = preparar_imagem(raw, "image/jpeg")
    if err or not jpeg:
        return row
    row.modo = QrPublicoConteudoAgro.MODO_IMAGEM
    row.imagem = jpeg
    row.imagem_mime = mime or "image/jpeg"
    row.imagem_hash = _hash_bytes(jpeg)
    row.html_corpo = SEED_TAG
    if not (row.titulo or "").strip():
        row.titulo = "Aniversário da loja"
    row.save(
        update_fields=[
            "modo",
            "imagem",
            "imagem_mime",
            "imagem_hash",
            "html_corpo",
            "titulo",
            "atualizado_em",
        ]
    )
    return row


def obter_conteudo() -> QrPublicoConteudoAgro:
    return garantir_conteudo_padrao()


def gravar_imagem(conteudo: bytes, content_type: str = "", usuario=None) -> tuple[bool, str]:
    jpeg, mime, err = preparar_imagem(conteudo, content_type)
    if err or not jpeg:
        return False, err or "Imagem inválida."
    row = garantir_conteudo_padrao()
    row.modo = QrPublicoConteudoAgro.MODO_IMAGEM
    row.imagem = jpeg
    row.imagem_mime = mime or "image/jpeg"
    row.imagem_hash = _hash_bytes(jpeg)
    # Upload manual: tira marca de seed para não sobrescrever depois.
    row.html_corpo = ""
    update = ["modo", "imagem", "imagem_mime", "imagem_hash", "html_corpo", "atualizado_em"]
    if usuario is not None and getattr(usuario, "is_authenticated", False):
        row.atualizado_por = usuario
        update.append("atualizado_por")
    row.save(update_fields=update)
    return True, ""


def definir_redirect(url: str, usuario=None) -> tuple[bool, str]:
    """Preparado para o futuro: /qr/ vira redirect sem mudar a URL impressa."""
    destino = (url or "").strip()
    if not destino.startswith(("http://", "https://")):
        return False, "Informe uma URL http(s) completa."
    row = garantir_conteudo_padrao()
    row.modo = QrPublicoConteudoAgro.MODO_REDIRECT
    row.redirect_url = destino[:500]
    update = ["modo", "redirect_url", "atualizado_em"]
    if usuario is not None and getattr(usuario, "is_authenticated", False):
        row.atualizado_por = usuario
        update.append("atualizado_por")
    row.save(update_fields=update)
    return True, ""


def resumo_admin(row: QrPublicoConteudoAgro | None = None) -> dict[str, Any]:
    row = row or obter_conteudo()
    blob = bytes(row.imagem) if row.imagem else b""
    return {
        "chave": row.chave,
        "modo": row.modo,
        "titulo": row.titulo or "Aniversário da loja",
        "tem_imagem": bool(blob),
        "imagem_hash": row.imagem_hash or "",
        "imagem_bytes": len(blob),
        "imagem_mime": row.imagem_mime or "",
        "redirect_url": row.redirect_url or "",
        "atualizado_em": row.atualizado_em,
        "atualizado_por": getattr(row.atualizado_por, "username", "") or "",
    }
