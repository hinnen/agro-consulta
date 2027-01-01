"""Catálogo delivery GM Agro — produtos marcados no cadastro → vitrine pública."""
from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Any

from django.db import transaction

from produtos.cliente_whatsapp_util import extrair_whatsapp_digits
from produtos.catalogo_frete import frete_catalogo_do_bairro
from produtos.catalogo_geo_util import (
    CIDADE_CATALOGO,
    UF_CATALOGO,
    bairro_catalogo,
    conferir_cobertura,
    validar_localizacao_catalogo,
)
from produtos.estoque_saldo_agro_util import mapa_saldos_operacionais_agro
from produtos.models import (
    CatalogoDeliveryCategoria,
    CatalogoDeliveryConfig,
    ClienteAgro,
    PedidoEntrega,
    Produto,
    ProdutoGestaoOverlayAgro,
    compor_endereco_resumo_cliente,
)
from produtos.pdv_racoes_util import parse_peso_racoes

# Árvore delivery: raiz + até 4 níveis filhos (total 5).
CATALOGO_MAX_NIVEIS = 5
COR_CARD_PADRAO = "#059669"


def normalizar_cor_categoria(valor: str) -> str:
    """Aceita #RGB / #RRGGBB. Vazio = sem cor própria."""
    v = (valor or "").strip()
    if not v:
        return ""
    if v.startswith("#"):
        v = v[1:]
    hexok = "0123456789abcdefABCDEF"
    if len(v) == 3 and all(c in hexok for c in v):
        v = "".join(c * 2 for c in v)
    if len(v) == 6 and all(c in hexok for c in v):
        return "#" + v.lower()
    return ""


def cor_card_categoria(valor: str) -> str:
    return normalizar_cor_categoria(valor) or COR_CARD_PADRAO


def url_imagem_categoria(cat: CatalogoDeliveryCategoria | None) -> str:
    if cat is None:
        return ""
    b64 = (getattr(cat, "imagem_base64", None) or "").strip()
    if not b64:
        return ""
    return f"/catalogo/cat-img/{int(cat.pk)}/?v={len(b64)}"


def salvar_cor_categoria(cat: CatalogoDeliveryCategoria, cor: str) -> None:
    cat.cor = normalizar_cor_categoria(cor)
    cat.save(update_fields=["cor"])

PESOS_GRADE_CATALOGO: list[dict[str, str]] = [
    {"key": "kg:1", "label": "Granel"},
    {"key": "kg:2.5", "label": "Saco 2,5 kg"},
    {"key": "kg:5", "label": "Saco 5 kg"},
    {"key": "kg:10", "label": "Saco 10 kg"},
    {"key": "kg:15", "label": "Saco 15 kg"},
    {"key": "kg:20", "label": "Saco 20 kg"},
    {"key": "kg:25", "label": "Saco 25 kg"},
]


def profundidade_categoria(cat: CatalogoDeliveryCategoria | None) -> int:
    """1 = raiz · 5 = folha máxima."""
    if cat is None:
        return 0
    n = 1
    seen: set[int] = set()
    cur: CatalogoDeliveryCategoria | None = cat
    while cur is not None and cur.parent_id:
        if cur.pk in seen:
            break
        seen.add(cur.pk)
        nxt = getattr(cur, "parent", None)
        if nxt is None:
            n += 1
            break
        cur = nxt
        n += 1
        if n > CATALOGO_MAX_NIVEIS + 2:
            break
    return n


def profundidade_por_parent_id(parent: CatalogoDeliveryCategoria | None) -> int:
    """Profundidade do *filho* se criado sob ``parent`` (None → nível 1)."""
    if parent is None:
        return 1
    return profundidade_categoria(parent) + 1


def _int_id(d: dict, key: str) -> int:
    try:
        v = int(d.get(key) or 0)
    except (TypeError, ValueError):
        return 0
    return v if v > 0 else 0


def _cadeia_de_folha(
    cats: dict[int, CatalogoDeliveryCategoria],
    *ids: int,
) -> list[CatalogoDeliveryCategoria | None]:
    """Resolve até 5 slots [raiz…folha] a partir dos ids informados (prefere o mais profundo)."""
    leaf = None
    for cid in ids:
        if cid and cid in cats:
            leaf = cats[cid]
            break
    chain: list[CatalogoDeliveryCategoria] = []
    seen: set[int] = set()
    cur = leaf
    while cur is not None and cur.pk not in seen:
        seen.add(cur.pk)
        chain.append(cur)
        pid = cur.parent_id
        cur = cats.get(pid) if pid else None
    chain.reverse()
    # Se o 1º não é raiz (parent_id set), tenta subir pelo mapa
    while chain and chain[0].parent_id and chain[0].parent_id in cats:
        pai = cats[chain[0].parent_id]
        if pai.pk in {c.pk for c in chain}:
            break
        chain.insert(0, pai)
    out: list[CatalogoDeliveryCategoria | None] = list(chain[:CATALOGO_MAX_NIVEIS])
    while len(out) < CATALOGO_MAX_NIVEIS:
        out.append(None)
    return out


def pesos_keys_do_item(item: dict) -> list[str]:
    """Chaves kg:* presentes no card (peso próprio + embalagens)."""
    chaves = [parse_peso_racoes(item.get("peso_texto") or "")]
    for e in item.get("embalagens") or []:
        chaves.append(
            e.get("peso_key") or parse_peso_racoes(e.get("peso_texto") or "") or parse_peso_racoes(e.get("rotulo") or "")
        )
    return list(dict.fromkeys(k for k in chaves if k and k.startswith("kg:")))


def path_slugs_do_item(item: dict) -> list[str]:
    path: list[str] = []
    for key in (
        "categoria_slug",
        "subcategoria_slug",
        "subcategoria2_slug",
        "subcategoria3_slug",
        "subcategoria4_slug",
    ):
        s = (item.get(key) or "").strip()
        if not s:
            break
        path.append(s)
    return path or ["_sem"]


class ErroPedidoCatalogo(Exception):
    def __init__(self, mensagem: str, status: int = 400):
        super().__init__(mensagem)
        self.mensagem = mensagem
        self.status = status


def _bool(v: Any, default: bool = False) -> bool:
    if isinstance(v, bool):
        return v
    if v is None:
        return default
    return str(v).strip().lower() in ("1", "true", "yes", "on", "sim", "s")


def _strip_data_url(raw: str) -> tuple[str, str]:
    """Retorna (base64, mime). Aceita data:image/...;base64,XXX ou base64 puro."""
    s = (raw or "").strip()
    mime = "image/jpeg"
    if s.startswith("data:") and ";base64," in s:
        head, _, b64 = s.partition(";base64,")
        mime = head.replace("data:", "").strip() or mime
        return b64.strip(), mime
    return s, mime


FOTO_PRODUTO_LADO = 1200
FOTO_PRODUTO_QUALIDADE = 82
FOTO_PRODUTO_FUNDO = (255, 255, 255)
# Leitura/gravação: tira faixa clara do quadrado antigo e preenche o lado (saco vertical).
FOTO_QUAD_REV = "f2"
FOTO_FAIXA_LIMIAR = 248


def _rgb_sobre_fundo(im, fundo: tuple[int, int, int] = FOTO_PRODUTO_FUNDO):
    from PIL import Image

    if im.mode in ("RGBA", "P", "LA"):
        canvas = Image.new("RGB", im.size, fundo)
        if im.mode == "P":
            im = im.convert("RGBA")
        if im.mode in ("RGBA", "LA"):
            canvas.paste(im, mask=im.split()[-1])
        else:
            canvas.paste(im)
        return canvas
    return im.convert("RGB")


def _cortar_faixa_clara(im, limiar: int = FOTO_FAIXA_LIMIAR):
    """Tira margem quase branca (quadrado antigo). Não corta o desenho do produto."""
    w, h = im.size
    if w < 8 or h < 8:
        return im
    mask = im.convert("L").point(lambda p, lim=limiar: 0 if p >= lim else 255)
    bbox = mask.getbbox()
    if not bbox:
        return im
    l, t, r, b = bbox
    cw, ch = r - l, b - t
    if cw < w * 0.12 or ch < h * 0.12:
        return im
    if cw >= w * 0.97 and ch >= h * 0.97:
        return im
    pad = 2
    l = max(0, l - pad)
    t = max(0, t - pad)
    r = min(w, r + pad)
    b = min(h, b + pad)
    return im.crop((l, t, r, b))


def _preencher_lado(im, lado: int):
    """Contain com aumento: o lado maior fica igual a ``lado`` (saco vertical preenche a altura)."""
    from PIL import Image

    w, h = im.size
    if w <= 0 or h <= 0:
        return im
    ratio = min(lado / float(w), lado / float(h))
    nw = max(1, int(round(w * ratio)))
    nh = max(1, int(round(h * ratio)))
    if (nw, nh) == (w, h):
        return im
    return im.resize((nw, nh), Image.Resampling.LANCZOS)


def foto_produto_quadrada(
    raw: bytes,
    *,
    lado: int = FOTO_PRODUTO_LADO,
    qualidade: int = FOTO_PRODUTO_QUALIDADE,
    fundo: tuple[int, int, int] = FOTO_PRODUTO_FUNDO,
) -> tuple[bytes, str]:
    """JPEG quadrado: produto inteiro; vertical encosta no topo e na base; faixa só nas laterais."""
    if not raw:
        return b"", "image/jpeg"
    lado = max(48, min(1200, int(lado or FOTO_PRODUTO_LADO)))
    try:
        from io import BytesIO

        from PIL import Image

        im = _rgb_sobre_fundo(Image.open(BytesIO(raw)), fundo)
        im = _cortar_faixa_clara(im)
        im = _preencher_lado(im, lado)
        canvas = Image.new("RGB", (lado, lado), fundo)
        x = (lado - im.width) // 2
        y = (lado - im.height) // 2
        canvas.paste(im, (x, y))
        buf = BytesIO()
        canvas.save(buf, format="JPEG", quality=int(qualidade or FOTO_PRODUTO_QUALIDADE), optimize=True)
        return buf.getvalue(), "image/jpeg"
    except Exception:
        return raw, "image/jpeg"


def comprimir_imagem_upload(
    raw: bytes,
    *,
    max_lado: int = 1200,
    qualidade: int = 82,
    quadrado: bool = False,
) -> tuple[bytes, str]:
    """
    Redimensiona e grava JPEG (mais leve no Postgres).
    ``quadrado=True``: contain + fundo (foto de produto). Sem Pillow: devolve o original.
    """
    if not raw:
        return b"", "image/jpeg"
    if quadrado:
        return foto_produto_quadrada(raw, lado=max_lado, qualidade=qualidade)
    try:
        from io import BytesIO

        from PIL import Image

        im = _rgb_sobre_fundo(Image.open(BytesIO(raw)))
        im.thumbnail((max_lado, max_lado), Image.Resampling.LANCZOS)
        buf = BytesIO()
        im.save(buf, format="JPEG", quality=qualidade, optimize=True)
        return buf.getvalue(), "image/jpeg"
    except Exception:
        return raw, "image/jpeg"


def _hex_rgb(valor: str, padrao: tuple[int, int, int] = (236, 253, 245)) -> tuple[int, int, int]:
    v = (valor or "").strip()
    if len(v) == 7 and v.startswith("#"):
        try:
            return int(v[1:3], 16), int(v[3:5], 16), int(v[5:7], 16)
        except ValueError:
            return padrao
    return padrao


def montar_imagem_og_preview(
    logo_bytes: bytes,
    *,
    cor_fundo: str = "#ecfdf5",
    faixa_texto: str = "Delivery de ração",
) -> bytes | None:
    """
    Cartão 1200×630 (WhatsApp/Facebook): logo centralizada sem cortar (contain)
    + faixa inferior com texto (ex.: Delivery de ração) para ficar óbvio no preview.
    """
    if not logo_bytes:
        return None
    try:
        from io import BytesIO
        from pathlib import Path

        from PIL import Image, ImageDraw, ImageFont

        w, h = 1200, 630
        faixa_h = 110
        canvas = Image.new("RGB", (w, h), _hex_rgb(cor_fundo))
        logo = Image.open(BytesIO(logo_bytes)).convert("RGBA")
        pad_x, pad_top = 96, 48
        max_w = w - 2 * pad_x
        max_h = h - faixa_h - pad_top - 36
        logo_fit = logo.copy()
        logo_fit.thumbnail((max_w, max_h), Image.Resampling.LANCZOS)
        x = (w - logo_fit.width) // 2
        y = pad_top + (max_h - logo_fit.height) // 2
        canvas.paste(logo_fit, (x, y), logo_fit)

        # Faixa inferior escura/esmeralda — texto grande legível no Zap
        draw = ImageDraw.Draw(canvas)
        draw.rectangle((0, h - faixa_h, w, h), fill=(4, 120, 87))  # emerald-700
        texto = (faixa_texto or "Delivery de ração").strip()[:48] or "Delivery de ração"
        font = None
        for fp in (
            "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
            str(Path("C:/Windows/Fonts/arialbd.ttf")),
            str(Path("C:/Windows/Fonts/segoeuib.ttf")),
        ):
            try:
                font = ImageFont.truetype(fp, 52)
                break
            except OSError:
                continue
        if font is None:
            font = ImageFont.load_default()
        bbox = draw.textbbox((0, 0), texto, font=font)
        tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
        tx = (w - tw) // 2
        ty = h - faixa_h + (faixa_h - th) // 2 - 4
        draw.text((tx, ty), texto, fill=(255, 255, 255), font=font)

        buf = BytesIO()
        canvas.save(buf, format="JPEG", quality=88, optimize=True)
        return buf.getvalue()
    except Exception:
        return None


def normalizar_embalagens(raw: Any) -> list[dict]:
    """Lista de {produto_id, rotulo} — máx. 6, sem duplicar id."""
    out: list[dict] = []
    seen: set[str] = set()
    if not isinstance(raw, list):
        return out
    for row in raw[:8]:
        if not isinstance(row, dict):
            continue
        pid = str(row.get("produto_id") or row.get("id") or "").strip()
        if not pid or pid in seen:
            continue
        seen.add(pid)
        rotulo = str(row.get("rotulo") or "").strip()[:40]
        out.append({"produto_id": pid, "rotulo": rotulo})
        if len(out) >= 6:
            break
    return out


def anexar_nomes_embalagens_delivery(delivery: dict | None) -> dict:
    """Preenche nome do produto em cada embalagem (mesmo dado do cadastro)."""
    if not isinstance(delivery, dict):
        return {}
    out = dict(delivery)
    embs = out.get("embalagens")
    if not isinstance(embs, list) or not embs:
        return out
    ids: list[str] = []
    for e in embs:
        if not isinstance(e, dict):
            continue
        pid = str(e.get("produto_id") or e.get("id") or "").strip()[:64]
        if pid:
            ids.append(pid)
    if not ids:
        return out
    ovs = {
        str(o.produto_externo_id): o
        for o in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=ids).only(
            "produto_externo_id", "nome"
        )
    }
    pgs = {
        str(p.produto_externo_id): p
        for p in Produto.objects.filter(produto_externo_id__in=ids).only("produto_externo_id", "nome")
    }
    novos = []
    for e in embs:
        if not isinstance(e, dict):
            continue
        row = dict(e)
        eid = str(row.get("produto_id") or row.get("id") or "").strip()[:64]
        if not str(row.get("nome") or "").strip():
            ov = ovs.get(eid)
            pg = pgs.get(eid)
            row["nome"] = ((ov.nome if ov else "") or (pg.nome if pg else "") or "").strip()
        novos.append(row)
    out["embalagens"] = novos
    return out


def rotulo_embalagem_padrao(
    *,
    rotulo: str = "",
    peso_texto: str = "",
    unidade: str = "",
    nome: str = "",
) -> str:
    r = (rotulo or "").strip()
    if r:
        return r[:40]
    peso = (peso_texto or "").strip()
    if peso:
        return peso[:40]
    un = (unidade or "").strip().upper()
    nome_u = (nome or "").upper()
    if un in ("KG", "G", "GR") or "GRANEL" in nome_u or un == "GRANEL":
        return "Granel"
    return (un or "UN")[:40]


_RE_PESO_KG_NOME = re.compile(
    r"(?i)(?<![0-9.,])(\d+(?:[.,]\d+)?)\s*k\s*g\b"
)
_RE_PESO_SO_NUM = re.compile(r"^\d+(?:[.,]\d+)?$")
_RE_GM_COD = re.compile(r"(?i)^GM[0-9]+[-_]?(.+)$")


def _fmt_peso_kg_num(raw: str) -> str:
    n = (raw or "").strip().replace(",", ".")
    if not n:
        return ""
    try:
        f = float(n)
    except ValueError:
        return ""
    if abs(f - round(f)) < 0.001:
        return f"{int(round(f))} kg"
    return f"{f:g} kg"


def peso_texto_de_etiqueta(peso_etiqueta: str = "") -> str:
    """«15» / «15kg» / «15 KG» → «15 kg». Vazio se não houver peso."""
    t = str(peso_etiqueta or "").strip()
    if not t:
        return ""
    if _RE_PESO_SO_NUM.fullmatch(t):
        return _fmt_peso_kg_num(t)
    m = _RE_PESO_KG_NOME.search(t)
    if m:
        return _fmt_peso_kg_num(m.group(1))
    return t[:40]


def peso_texto_de_nome(nome: str = "") -> str:
    m = _RE_PESO_KG_NOME.search(str(nome or ""))
    if not m:
        return ""
    return _fmt_peso_kg_num(m.group(1))


def peso_texto_de_codigo_gm(codigo: str = "") -> str:
    """GM0023-15 / GM0023-15S → «15 kg». Só lê código GM; não inventa peso."""
    cod = str(codigo or "").strip()
    if not cod:
        return ""
    m = _RE_GM_COD.match(cod)
    if not m:
        return ""
    suf = (m.group(1) or "").strip()
    if not suf:
        return ""
    from produtos.catalogo_nome_util import _sufixo_gm_para_nome

    out = (_sufixo_gm_para_nome(suf) or "").strip()
    if not out:
        return ""
    # «15kg» → «15 kg»
    m2 = _RE_PESO_KG_NOME.fullmatch(out) or _RE_PESO_KG_NOME.search(out)
    if m2:
        return _fmt_peso_kg_num(m2.group(1))
    if _RE_PESO_SO_NUM.fullmatch(out):
        return _fmt_peso_kg_num(out)
    # Sufixo não-numérico (ex. texto) — não usar como peso de embalagem
    return ""


def inferir_peso_texto_vinculo(
    *,
    peso_etiqueta: str = "",
    nome: str = "",
    codigo_gm: str = "",
    delivery_peso: str = "",
) -> str:
    """Peso do tamanho: cadastro (etiqueta → nome → GM) vence o Delivery velho.

    Evita o bug de gravar «1 kg» em tudo quando o Delivery.peso_texto está
    errado/atrasado e o cadastro já tem 15 kg (nome, etiqueta ou GM-15).
    """
    # Etiqueta e GM são sinais fortes; nome pode trazer «1Kg» velho/errado.
    for cand in (
        peso_texto_de_etiqueta(peso_etiqueta),
        peso_texto_de_codigo_gm(codigo_gm),
        peso_texto_de_nome(nome),
    ):
        if cand:
            return cand[:40]
    return str(delivery_peso or "").strip()[:40]


def peso_e_rotulo_tamanho_delivery(
    d: dict, *, rotulo: str, peso_etiqueta: str, nome: str, codigo: str, unidade: str,
) -> tuple[str, str]:
    """Peso digitado no Delivery prevalece; sem ele, vale a apresentação legada."""
    manual = str(d.get("peso_texto") or "").strip()
    peso = manual or inferir_peso_texto_vinculo(peso_etiqueta=peso_etiqueta, nome=nome, codigo_gm=codigo)
    return peso, rotulo_embalagem_padrao(
        rotulo=manual or rotulo, peso_texto=peso, unidade=unidade, nome=nome,
    )


def ordem_tamanho_delivery(d: dict) -> int:
    # Versões anteriores da Lista do Delivery gravavam na ordem geral do card.
    return _int_id(d, "ordem_tamanho" if "ordem_tamanho" in d else "ordem")


def ordenar_tamanhos_delivery(tamanhos: list[dict]) -> list[dict]:
    """Ordem positiva sobe; 0 (automática) e empates mantêm a sequência do vínculo."""
    return sorted(tamanhos, key=lambda t: (not t["ordem"], t["ordem"]))


def id_card_delivery(pid: str) -> str:
    """Número ERP e texto quebrado da mesma ficha viram a chave do overlay. Não grava."""
    s = str(pid or "").strip()[:64]
    if not s:
        return ""
    from produtos.produto_id_alias_util import chave_overlay_canonica

    return chave_overlay_canonica(s) or s


def embalagens_do_card_delivery(pid: str, d: dict) -> list[dict]:
    embs = list(d.get("embalagens") or [])
    if not any(e["produto_id"] == pid for e in embs):
        embs.insert(0, {"produto_id": pid, "rotulo": ""})
    return embs[:6]


def embalagens_canonicas_delivery(pid: str, d: dict) -> list[dict]:
    """Mesma lista do card, com cada tamanho na chave da ficha. Só leitura."""
    dono = id_card_delivery(pid) or str(pid or "").strip()
    out: list[dict] = []
    seen: set[str] = set()
    for e in embalagens_do_card_delivery(dono, d):
        if not isinstance(e, dict):
            continue
        eid = id_card_delivery(e.get("produto_id") or e.get("id") or "")
        if not eid or eid in seen:
            continue
        seen.add(eid)
        out.append({**e, "produto_id": eid})
    if not any(e["produto_id"] == dono for e in out):
        out.insert(0, {"produto_id": dono, "rotulo": ""})
    return out[:6]


def _comprimir_imagem_base64_delivery(b64: str, mime: str) -> tuple[str, str]:
    """Reencoda JPEG compacto para caber no JSON do overlay (e no PDV)."""
    import base64

    b64 = str(b64 or "").strip().replace("\n", "").replace(" ", "")
    mime = str(mime or "image/jpeg").strip()[:80] or "image/jpeg"
    if not b64:
        return "", "image/jpeg"
    try:
        raw = base64.b64decode(b64, validate=False)
    except Exception:
        return "", "image/jpeg"
    if not raw:
        return "", "image/jpeg"

    for lado, qual in (
        (FOTO_PRODUTO_LADO, FOTO_PRODUTO_QUALIDADE),
        (900, 78),
        (720, 72),
    ):
        out, mime_out = foto_produto_quadrada(raw, lado=lado, qualidade=qual)
        if not out:
            continue
        b64_out = base64.b64encode(out).decode("ascii")
        if len(b64_out) <= 900_000:
            return b64_out, str(mime_out or "image/jpeg")
    return "", "image/jpeg"


def normalizar_imagens_extras_delivery(raw: Any, *, processar: bool = False) -> list[dict]:
    """Até 3 fotos extras ``{imagem_base64, imagem_mime}`` (slots podem ficar vazios)."""
    out: list[dict] = []
    items = raw if isinstance(raw, list) else []
    for item in items[:3]:
        if not isinstance(item, dict):
            out.append({"imagem_base64": "", "imagem_mime": "image/jpeg"})
            continue
        b64_in = str(item.get("imagem_base64") or "").strip()
        b64, mime_guess = _strip_data_url(b64_in)
        mime = (
            str(item.get("imagem_mime") or mime_guess or "image/jpeg").strip()[:40]
            or "image/jpeg"
        )
        if processar and b64:
            b64, mime = _comprimir_imagem_base64_delivery(b64, mime)
        out.append({"imagem_base64": b64, "imagem_mime": mime})
    while len(out) < 3:
        out.append({"imagem_base64": "", "imagem_mime": "image/jpeg"})
    return out[:3]


def data_url_imagem_delivery_de_overlay(ov) -> str:
    """URL data: da foto Delivery no overlay (legado / fallback)."""
    if ov is None:
        return ""
    return _imagem_data_url(delivery_de_extras(getattr(ov, "cadastro_extras", None) or {}))


def aplicar_imagem_delivery_no_row(row: dict, ov) -> None:
    """Se o overlay tiver foto, usa URL HTTP da principal (lista leve — sem base64)."""
    if not isinstance(row, dict) or ov is None:
        return
    d = delivery_de_extras(getattr(ov, "cadastro_extras", None) or {})
    if not str(d.get("imagem_base64") or "").strip():
        return
    pid = str(
        getattr(ov, "produto_externo_id", "")
        or row.get("id")
        or row.get("produto_externo_id")
        or ""
    ).strip()[:64]
    if not pid:
        url = _imagem_data_url(d)
        if url:
            row["imagem"] = url
        return
    try:
        from produtos.fotos_produto_util import url_foto_produto, versao_galeria

        v = versao_galeria(d, getattr(ov, "atualizado_em", None))
        row["imagem"] = url_foto_produto(pid, 0, v=v)
        row["imagem_thumb"] = url_foto_produto(pid, 0, v=v, w=128)
        n_extra = 0
        extras = d.get("imagens_extras") if isinstance(d.get("imagens_extras"), list) else []
        for item in extras[:3]:
            if isinstance(item, dict) and str(item.get("imagem_base64") or "").strip():
                n_extra += 1
        row["fotos_n"] = 1 + n_extra
    except Exception:
        url = _imagem_data_url(d)
        if url:
            row["imagem"] = url


def normalizar_delivery(raw: Any, *, processar_imagem: bool = False) -> dict:
    """Sanitiza delivery do overlay.

    ``processar_imagem=True`` só no save (comprime). Na leitura não apaga foto grande.
    Inclui ``imagens_extras`` (até 3) — galeria além da principal.
    """
    d = raw if isinstance(raw, dict) else {}
    titulo = str(d.get("titulo") or "").strip()[:200]
    descricao = str(d.get("descricao") or "").strip()[:2000]
    try:
        ordem = int(d.get("ordem") or 0)
    except (TypeError, ValueError):
        ordem = 0
    ordem = max(0, min(ordem, 9999))
    peso = str(d.get("peso_texto") or "").strip()[:40]
    nutricao = str(d.get("nutricao") or "").strip()[:2000]
    imagem_url = str(d.get("imagem_url") or "").strip()[:300]
    b64_in = str(d.get("imagem_base64") or "").strip()
    b64, mime_guess = _strip_data_url(b64_in)
    mime = str(d.get("imagem_mime") or mime_guess or "image/jpeg").strip()[:40] or "image/jpeg"
    if processar_imagem and b64:
        b64, mime = _comprimir_imagem_base64_delivery(b64, mime)
    cat_id = _int_id(d, "categoria_id")
    sub_id = _int_id(d, "subcategoria_id")
    sub2_id = _int_id(d, "subcategoria2_id")
    sub3_id = _int_id(d, "subcategoria3_id")
    sub4_id = _int_id(d, "subcategoria4_id")
    embalagens = normalizar_embalagens(d.get("embalagens"))
    # Extras: no save do cadastro sem a chave, quem chama deve preservar (views overlay).
    imagens_extras: list = []
    if "imagens_extras" in d:
        imagens_extras = normalizar_imagens_extras_delivery(
            d.get("imagens_extras"), processar=processar_imagem
        )
    out = {
        "ativo": _bool(d.get("ativo")),
        "titulo": titulo,
        "descricao": descricao,
        "ordem": ordem,
        "destaque": _bool(d.get("destaque")),
        "permitir_estoque_negativo": _bool(d.get("permitir_estoque_negativo")),
        "peso_texto": peso,
        "nutricao": nutricao,
        "imagem_url": imagem_url,
        "imagem_base64": b64,
        "imagem_mime": mime,
        "categoria_id": cat_id,
        "subcategoria_id": sub_id,
        "subcategoria2_id": sub2_id,
        "subcategoria3_id": sub3_id,
        "subcategoria4_id": sub4_id,
        "embalagens": embalagens,
    }
    if "imagens_extras" in d:
        out["imagens_extras"] = imagens_extras
    if "ordem_tamanho" in d:
        out["ordem_tamanho"] = min(_int_id(d, "ordem_tamanho"), 9999)
    # Só a escolha nova. O falso antigo de permitir_estoque_negativo não entra aqui.
    if "vender_sem_estoque" in d:
        raw_v = d.get("vender_sem_estoque")
        out["vender_sem_estoque"] = (
            raw_v
            if isinstance(raw_v, bool)
            else str(raw_v or "").strip().lower() in ("1", "true", "sim", "on", "yes")
        )
    return out


def vender_sem_estoque(d: Any) -> bool:
    """Padrão liberado. Só desliga quando a escolha nova foi gravada como falsa."""
    if not isinstance(d, dict) or "vender_sem_estoque" not in d:
        return True
    return bool(d.get("vender_sem_estoque"))


def delivery_de_extras(cadastro_extras: Any) -> dict:
    if not isinstance(cadastro_extras, dict):
        return normalizar_delivery({})
    return normalizar_delivery(cadastro_extras.get("delivery"))


def obter_config_catalogo() -> CatalogoDeliveryConfig:
    cfg, _ = CatalogoDeliveryConfig.objects.get_or_create(pk=1)
    return cfg


def _fmt_total(valor: Decimal) -> str:
    return f"R$ {valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _imagem_data_url(d: dict) -> str:
    b64 = (d.get("imagem_base64") or "").strip()
    if not b64:
        return ""
    mime = (d.get("imagem_mime") or "image/jpeg").strip() or "image/jpeg"
    return f"data:{mime};base64,{b64}"


def _versao_foto_vitrine(ov) -> str:
    """Token da foto sem ler o base64. Muda quando o cadastro grava de novo."""
    import hashlib

    quando = getattr(ov, "atualizado_em", None) if ov is not None else None
    bruto = quando.isoformat() if quando is not None else ""
    return hashlib.md5(bruto.encode()).hexdigest()[:10]


def _overlays_catalogo_sem_foto(*, ids: list[str] | None = None, somente_ativos: bool = False) -> list[ProdutoGestaoOverlayAgro]:
    """Overlay da vitrine sem o base64 da foto. A foto continua no banco, para a URL própria."""
    from django.db import connection

    sql = """
        SELECT id, produto_externo_id, nome, marca, unidade, codigo_nfe, peso_etiqueta,
               preco_venda, descricao, ativo_exibicao, atualizado_em,
               CASE
                 WHEN cadastro_extras ? 'delivery' THEN
                   (cadastro_extras - 'delivery') || jsonb_build_object(
                     'delivery',
                     (
                       ((cadastro_extras -> 'delivery') - 'imagem_base64' - 'imagens_extras')
                       || jsonb_build_object(
                         'imagens_extras',
                         COALESCE((
                           SELECT jsonb_agg(
                             jsonb_build_object(
                               'imagem_base64',
                               CASE WHEN COALESCE(elem->>'imagem_base64', '') <> '' THEN '1' ELSE '' END
                             )
                           )
                           FROM jsonb_array_elements(
                             CASE
                               WHEN jsonb_typeof(cadastro_extras -> 'delivery' -> 'imagens_extras') = 'array'
                               THEN cadastro_extras -> 'delivery' -> 'imagens_extras'
                               ELSE '[]'::jsonb
                             END
                           ) elem
                         ), '[]'::jsonb)
                       )
                     )
                   )
                 ELSE cadastro_extras
               END,
               COALESCE(cadastro_extras -> 'delivery' ->> 'imagem_base64', '') <> ''
        FROM produtos_produtogestaooverlayagro
    """
    params: list = []
    if ids is None:
        sql += " WHERE cadastro_extras ? 'delivery' AND cadastro_extras <> '{}'::jsonb"
        if somente_ativos:
            sql += (
                " AND lower(COALESCE(cadastro_extras -> 'delivery' ->> 'ativo', ''))"
                " IN ('true', 't', '1', 'yes', 'on', 'sim', 's')"
            )
    else:
        if not ids:
            return []
        sql += " WHERE produto_externo_id = ANY(%s)"
        params.append(list(ids))
    out: list[ProdutoGestaoOverlayAgro] = []
    with connection.cursor() as cur:
        cur.execute(sql, params)
        for row in cur.fetchall():
            extras = row[11]
            if isinstance(extras, str):
                import json

                try:
                    extras = json.loads(extras)
                except json.JSONDecodeError:
                    extras = {}
            if not isinstance(extras, dict):
                extras = {}
            ov = ProdutoGestaoOverlayAgro(
                id=row[0],
                produto_externo_id=row[1] or "",
                nome=row[2] or "",
                marca=row[3] or "",
                unidade=row[4] or "",
                codigo_nfe=row[5] or "",
                peso_etiqueta=row[6] or "",
                preco_venda=row[7],
                descricao=row[8] or "",
                ativo_exibicao=row[9],
                atualizado_em=row[10],
                cadastro_extras=extras,
            )
            ov._tem_foto_vitrine = bool(row[12])
            out.append(ov)
    return out


def _urls_imagem_produto_catalogo(pid: str, d: dict, ov=None) -> tuple[str, str]:
    """(miniatura card, foto do painel). Sem base64 no JSON da vitrine."""
    tem_foto = bool(str(d.get("imagem_base64") or "").strip()) or bool(
        getattr(ov, "_tem_foto_vitrine", False) if ov is not None else False
    )
    if not tem_foto:
        return "", ""
    pid = str(pid or "").strip()[:64]
    if not pid:
        u = _imagem_data_url(d)
        return u, u
    try:
        from produtos.fotos_produto_util import url_foto_produto, versao_galeria

        if str(d.get("imagem_base64") or "").strip():
            v = versao_galeria(d, getattr(ov, "atualizado_em", None) if ov else None)
        else:
            v = _versao_foto_vitrine(ov)
        # Card ~76px CSS → 192px cobre 2x/3x. Painel/zoom → 1200 (arquivo salvo).
        thumb = url_foto_produto(pid, 0, v=v, w=192)
        full = url_foto_produto(pid, 0, v=v, w=1200)
        return thumb, full
    except Exception:
        u = _imagem_data_url(d)
        return u, u


def urls_galeria_catalogo(pid: str, d: dict, ov=None) -> list[str]:
    """URLs leves da foto principal e das extras. Sem base64."""
    _thumb, full = _urls_imagem_produto_catalogo(pid, d, ov)
    fotos = [full] if full else []
    extras = d.get("imagens_extras") if isinstance(d.get("imagens_extras"), list) else []
    if not extras:
        return fotos
    try:
        from produtos.fotos_produto_util import url_foto_produto, versao_galeria

        v = versao_galeria(d, getattr(ov, "atualizado_em", None) if ov else None)
        pid = str(pid or "").strip()[:64]
        for i, item in enumerate(extras[:3], start=1):
            if isinstance(item, dict) and str(item.get("imagem_base64") or "").strip():
                fotos.append(url_foto_produto(pid, i, v=v, w=1200))
    except Exception:
        pass
    return fotos


def _url_imagem_produto_leve(pid: str, d: dict, ov=None) -> str:
    """Compat: URL da miniatura do card."""
    return _urls_imagem_produto_catalogo(pid, d, ov)[0]


def item_teste_vitrine(nome: str, marca: str = "") -> bool:
    """Item de ensaio publicado por engano. Não entra na vitrine nem no pedido."""
    n = " ".join((nome or "").strip().lower().split())
    m = " ".join((marca or "").strip().lower().split())
    if n == "teste" or n.startswith("teste "):
        return True
    if "titulo na vitrine" in n or "título na vitrine" in n:
        return True
    if m == "teste" or m.startswith("teste "):
        return True
    return False


def _saldo_centros_do_mapa(info: dict | None) -> tuple[float, float]:
    """Lê saldo operacional do mapa (saldo_centro/saldo_vila), com fallback legado."""
    info = info or {}
    try:
        centro = float(
            info.get("saldo_centro", info.get("centro", 0)) or 0
        )
    except (TypeError, ValueError):
        centro = 0.0
    try:
        vila = float(info.get("saldo_vila", info.get("vila", 0)) or 0)
    except (TypeError, ValueError):
        vila = 0.0
    return centro, vila


def cadastro_permite_vitrine_delivery(
    *,
    ov: ProdutoGestaoOverlayAgro | None = None,
    pg: Produto | None = None,
) -> bool:
    """Inativo no cadastro não entra na vitrine, mesmo com delivery.ativo ligado."""
    if ov is not None and ov.ativo_exibicao is False:
        return False
    if pg is not None:
        if bool(getattr(pg, "cadastro_inativo", False)):
            return False
        if getattr(pg, "ativo", True) is False:
            return False
    return True


def mapa_pais_cards_delivery(cards: list[dict]) -> dict[str, str]:
    """Resolve vínculos repetidos/recíprocos pela mesma prioridade da vitrine."""
    pais: dict[str, str] = {}
    ancoras: set[str] = set()
    for card in sorted(cards, key=lambda x: (not x["destaque"], x["ordem"], x["nome"].lower(), x["id"])):
        pid = card["id"]
        if pid in pais:
            continue
        for tamanho in card["embalagens"]:
            eid = tamanho["produto_id"]
            if eid == pid or eid in ancoras or eid in pais:
                continue
            pais[eid] = pid
            ancoras.add(pid)
    return pais


def mapa_pais_overlays_delivery(candidatos, overlays, produtos) -> dict[str, str]:
    from produtos.produto_id_alias_util import memo_ids_loja, preparar_ids_loja

    candidatos = list(candidatos)
    with memo_ids_loja():
        pids = {str(ov.produto_externo_id) for ov, _d in candidatos}
        for _ov, d in candidatos:
            pids.update(str(e.get("produto_id") or "").strip() for e in d.get("embalagens") or [])
        preparar_ids_loja([p for p in pids if p])
        return _mapa_pais_overlays_delivery(candidatos, overlays, produtos)


def _mapa_pais_overlays_delivery(candidatos, overlays, produtos) -> dict[str, str]:
    cards = []
    for ov, d in candidatos:
        pid = str(ov.produto_externo_id)
        pg = produtos.get(pid)
        if not d.get("ativo") or not cadastro_permite_vitrine_delivery(ov=ov, pg=pg):
            continue
        nome = (d.get("titulo") or ov.nome or (pg.nome if pg else "") or "Produto").strip()
        marca = (ov.marca or (pg.marca if pg else "") or "").strip()
        if item_teste_vitrine(nome, marca):
            continue
        pid = id_card_delivery(pid) or pid
        embs = [
            e for e in embalagens_canonicas_delivery(pid, d)
            if cadastro_permite_vitrine_delivery(
                ov=overlays.get(e["produto_id"]), pg=produtos.get(e["produto_id"]),
            )
        ]
        if embs:
            cards.append({
                "id": pid, "nome": nome, "ordem": d["ordem"],
                "destaque": d["destaque"], "embalagens": embs,
            })
    return mapa_pais_cards_delivery(cards)


def listar_itens_catalogo(*, incluir_ocultos_estoque: bool = False) -> list[dict]:
    from produtos.produto_id_alias_util import memo_ids_loja

    with memo_ids_loja():
        return _listar_itens_catalogo(incluir_ocultos_estoque=incluir_ocultos_estoque)


def _listar_itens_catalogo(*, incluir_ocultos_estoque: bool) -> list[dict]:
    """Produtos com delivery.ativo no overlay; aplica regra de estoque + famílias de embalagem."""
    # Sem teto silencioso: só overlays com bloco delivery (legado permanece filtrado em Python).
    overlays = _overlays_catalogo_sem_foto(somente_ativos=True)
    candidatos: list[tuple[ProdutoGestaoOverlayAgro, dict]] = []
    emb_ids_extra: set[str] = set()
    forcar_por_id: dict[str, bool] = {}
    for ov in overlays:
        ex = ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else {}
        d = delivery_de_extras(ex)
        forcar_por_id[str(ov.produto_externo_id)] = vender_sem_estoque(d)
        if not d.get("ativo"):
            continue
        candidatos.append((ov, d))
        for emb in d.get("embalagens") or []:
            pid_e = str(emb.get("produto_id") or "").strip()
            if pid_e:
                emb_ids_extra.add(pid_e)

    if not candidatos:
        return []

    cats = {
        c.pk: c
        for c in CatalogoDeliveryCategoria.objects.filter(ativo=True).select_related(
            "parent",
            "parent__parent",
            "parent__parent__parent",
            "parent__parent__parent__parent",
        )
    }

    pids_cand = [str(ov.produto_externo_id) for ov, _ in candidatos]
    pids_all = list({*pids_cand, *emb_ids_extra})
    from produtos.produto_id_alias_util import preparar_ids_loja

    preparar_ids_loja(pids_all)
    overlays_by_pid = {
        str(ov.produto_externo_id): ov
        for ov, _ in candidatos
    }
    # Overlays dos irmãos que não estão em candidatos
    from produtos.produto_id_alias_util import produtos_e_overlays_por_ids

    produtos_alias, overlays_alias = produtos_e_overlays_por_ids(
        pids_all, overlays_prontos=overlays_by_pid
    )
    overlays_by_pid.update(overlays_alias)
    missing = [p for p in emb_ids_extra if p not in overlays_by_pid]
    if missing:
        for ov in _overlays_catalogo_sem_foto(ids=missing):
            overlays_by_pid[str(ov.produto_externo_id)] = ov

    produtos_pg = {
        str(p.produto_externo_id): p
        for p in Produto.objects.filter(produto_externo_id__in=pids_all)
    }
    produtos_pg.update(produtos_alias)
    ativos: list[tuple[ProdutoGestaoOverlayAgro, dict]] = []
    for ov, d in candidatos:
        pid = str(ov.produto_externo_id)
        if not cadastro_permite_vitrine_delivery(ov=ov, pg=produtos_pg.get(pid)):
            continue
        ativos.append((ov, d))

    if not ativos:
        return []
    pais = mapa_pais_overlays_delivery(ativos, overlays_by_pid, produtos_pg)
    try:
        saldos = mapa_saldos_operacionais_agro(pids_all)
    except Exception:
        import logging

        logging.getLogger(__name__).exception(
            "catalogo listar_itens: falha ao ler saldo operacional (sem PII)"
        )
        saldos = {}

    def _meta_produto(pid: str) -> dict:
        ov = overlays_by_pid.get(pid)
        pg = produtos_pg.get(pid)
        d_ov = delivery_de_extras(ov.cadastro_extras if ov else {})
        nome_cad = (
            (ov.nome if ov else "") or (pg.nome if pg else "") or ""
        ).strip()
        nome = (
            (d_ov.get("titulo") or "")
            or nome_cad
            or "Produto"
        ).strip()
        unidade = (
            (ov.unidade if ov else "") or (pg.unidade if pg else "") or "UN"
        ).strip() or "UN"
        codigo = (
            (ov.codigo_nfe if ov else "")
            or (getattr(pg, "codigo_nfe", "") if pg else "")
            or ""
        ).strip()
        peso_etiq = (ov.peso_etiqueta if ov else "") or ""
        preco = ov.preco_venda if ov is not None else None
        if preco is None and pg is not None:
            preco = pg.preco_venda
        try:
            preco_f = float(preco or 0)
        except (TypeError, ValueError):
            preco_f = 0.0
        centro, vila = _saldo_centros_do_mapa(saldos.get(pid))
        return {
            "id": pid,
            "codigo": codigo,
            "nome": nome,
            "nome_cadastro": nome_cad,
            "preco": round(preco_f, 2),
            "unidade": unidade,
            "peso_etiqueta": peso_etiq,
            "delivery": d_ov,
            "saldo_total": round(centro + vila, 3),
            "saldo_centro": round(centro, 3),
            "saldo_vila": round(vila, 3),
        }

    itens: list[dict] = []
    for ov, d in ativos:
        pid = str(ov.produto_externo_id)
        if pid in pais:
            continue
        meta = _meta_produto(pid)
        pg = produtos_pg.get(pid)
        nome = meta["nome"]
        desc = (d.get("descricao") or ov.descricao or (pg.descricao if pg else "") or "").strip()
        marca = (ov.marca or (pg.marca if pg else "") or "").strip()
        unidade = meta["unidade"]
        preco_f = meta["preco"]

        saldo_total = meta["saldo_total"]
        forcar = vender_sem_estoque(d)
        if incluir_ocultos_estoque:
            pass

        cat_id = int(d.get("categoria_id") or 0)
        sub_id = int(d.get("subcategoria_id") or 0)
        sub2_id = int(d.get("subcategoria2_id") or 0)
        sub3_id = int(d.get("subcategoria3_id") or 0)
        sub4_id = int(d.get("subcategoria4_id") or 0)
        cadeia = _cadeia_de_folha(cats, sub4_id, sub3_id, sub2_id, sub_id, cat_id)
        cat, sub, sub2, sub3, sub4 = cadeia
        cat_id = cat.pk if cat else 0
        sub_id = sub.pk if sub else 0
        sub2_id = sub2.pk if sub2 else 0
        sub3_id = sub3.pk if sub3 else 0
        sub4_id = sub4.pk if sub4 else 0

        emb_raw = embalagens_canonicas_delivery(pid, d)

        embalagens: list[dict] = []
        seen_e: set[str] = set()
        for e in emb_raw:
            eid = str(e.get("produto_id") or "").strip()
            if not eid or eid in seen_e or (eid != pid and pais.get(eid) != pid):
                continue
            # Tamanho vinculado inativo no cadastro não aparece no card.
            if eid != pid and not cadastro_permite_vitrine_delivery(
                ov=overlays_by_pid.get(eid),
                pg=produtos_pg.get(eid),
            ):
                continue
            seen_e.add(eid)
            m = _meta_produto(eid)
            peso, rotulo = peso_e_rotulo_tamanho_delivery(
                m["delivery"],
                rotulo=str(e.get("rotulo") or ""),
                peso_etiqueta=m["peso_etiqueta"],
                codigo=m["codigo"],
                unidade=m["unidade"],
                nome=m.get("nome_cadastro") or m["nome"],
            )
            emb_forcar = vender_sem_estoque(m["delivery"])
            peso_key = "kg:1" if rotulo.strip().casefold() == "granel" else (
                parse_peso_racoes(peso) or parse_peso_racoes(rotulo) or parse_peso_racoes(
                    inferir_peso_texto_vinculo(
                        peso_etiqueta=m["peso_etiqueta"], nome=m["nome_cadastro"], codigo_gm=m["codigo"],
                    )
                )
            )
            embalagens.append(
                {
                    "id": eid,
                    "produto_id": eid,
                    "codigo": m["codigo"],
                    "rotulo": rotulo,
                    "preco": m["preco"],
                    "nome": (m.get("nome_cadastro") or m["nome"]),
                    "unidade": m["unidade"],
                    "peso_texto": peso,
                    "peso_key": peso_key or "",
                    "ordem": ordem_tamanho_delivery(m["delivery"]),
                    "saldo_total": m["saldo_total"],
                    "esgotado": (not emb_forcar) and float(m["saldo_total"] or 0) <= 0,
                }
            )

        if not embalagens:
            embalagens = [
                {
                    "id": pid,
                    "produto_id": pid,
                    "codigo": meta["codigo"],
                    "rotulo": rotulo_embalagem_padrao(
                        peso_texto=d.get("peso_texto") or "",
                        unidade=unidade,
                        nome=nome,
                    ),
                    "preco": preco_f,
                    "nome": nome,
                    "unidade": unidade,
                    "peso_texto": d.get("peso_texto") or "",
                    "ordem": ordem_tamanho_delivery(d),
                    "saldo_total": saldo_total,
                    "esgotado": (not forcar) and float(saldo_total or 0) <= 0,
                }
            ]

        thumb_u, full_u = _urls_imagem_produto_catalogo(pid, d, ov)
        fallback_http = (
            d.get("imagem_url") if str(d.get("imagem_url") or "").startswith("http") else ""
        )
        item_row = {
            "id": pid,
            "codigo": meta["codigo"],
            "nome": nome,
            "titulo": (d.get("titulo") or "").strip(),
            "descricao": desc,
            "nutricao": (d.get("nutricao") or "").strip(),
            "preco": round(preco_f, 2),
            "marca": marca,
            "categoria_id": cat_id,
            "categoria_nome": (cat.nome if cat else "") or "",
            "categoria_slug": (cat.slug if cat else "") or "",
            "subcategoria_id": sub_id,
            "subcategoria_nome": (sub.nome if sub else "") or "",
            "subcategoria_slug": (sub.slug if sub else "") or "",
            "subcategoria2_id": sub2_id,
            "subcategoria2_nome": (sub2.nome if sub2 else "") or "",
            "subcategoria2_slug": (sub2.slug if sub2 else "") or "",
            "subcategoria3_id": sub3_id,
            "subcategoria3_nome": (sub3.nome if sub3 else "") or "",
            "subcategoria3_slug": (sub3.slug if sub3 else "") or "",
            "subcategoria4_id": sub4_id,
            "subcategoria4_nome": (sub4.nome if sub4 else "") or "",
            "subcategoria4_slug": (sub4.slug if sub4 else "") or "",
            "peso_texto": d.get("peso_texto") or "",
            "destaque": bool(d.get("destaque")),
            "ordem": int(d.get("ordem") or 0),
            "saldo_total": round(saldo_total, 3),
            "saldo_centro": round(float(meta.get("saldo_centro") or 0), 3),
            "saldo_vila": round(float(meta.get("saldo_vila") or 0), 3),
            "permitir_estoque_negativo": forcar,
            "esgotado": all(bool(e.get("esgotado")) for e in embalagens) if embalagens else ((not forcar) and saldo_total <= 0),
            "imagem": thumb_u or fallback_http,
            "imagem_full": full_u or thumb_u or fallback_http,
            "fotos": urls_galeria_catalogo(pid, d, ov),
            "unidade": unidade,
            "embalagens": ordenar_tamanhos_delivery(embalagens),
        }
        item_row["path_slugs"] = path_slugs_do_item(item_row)
        item_row["path"] = "/".join(item_row["path_slugs"])
        item_row["peso_keys"] = pesos_keys_do_item(item_row)
        precos_emb = []
        for emb in item_row["embalagens"]:
            try:
                precos_emb.append(round(float(emb.get("preco") or 0), 2))
            except (TypeError, ValueError):
                continue
        precos_ok = []
        for emb in item_row["embalagens"]:
            if emb.get("esgotado"):
                continue
            try:
                n_ok = round(float(emb.get("preco") or 0), 2)
            except (TypeError, ValueError):
                continue
            if n_ok > 0:
                precos_ok.append(n_ok)
        base_precos = precos_ok or precos_emb
        item_row["preco_desde"] = len(item_row["embalagens"]) > 1 and len(base_precos) > 1
        item_row["preco_lista"] = min(base_precos) if base_precos else round(preco_f, 2)
        if item_teste_vitrine(item_row.get("nome") or "", item_row.get("marca") or ""):
            continue
        itens.append(item_row)

    from .delivery_ficha import aplicar
    aplicar(itens)
    itens.sort(
        key=lambda x: (
            not x["destaque"],
            x.get("categoria_nome") or "ÿ",
            x.get("subcategoria_nome") or "",
            x.get("subcategoria2_nome") or "",
            x.get("subcategoria3_nome") or "",
            x.get("subcategoria4_nome") or "",
            x["ordem"],
            x["nome"].lower(),
            str(x.get("id") or ""),
        )
    )
    return itens


def listar_produtos_delivery_para_vinculo(*, q: str = "", limite: int = 40) -> list[dict]:
    """Busca outros tamanhos com o mesmo motor do PDV/cadastro (nome + código GM)."""
    termo = (q or "").strip()
    if len(termo) < 2:
        return []
    lim = max(1, min(int(limite or 40), 80))
    from produtos.busca_produtos_mongo import buscar_produtos_motor_pdv

    try:
        docs = buscar_produtos_motor_pdv(termo, limit=max(lim * 2, 40))
    except Exception:
        docs = []
    if not docs:
        return []

    ordered: list[tuple[str, dict]] = []
    seen: set[str] = set()
    for doc in docs:
        pid = str(doc.get("Id") or doc.get("_id") or "").strip()
        if not pid or pid.lower() == "none" or pid in seen:
            continue
        seen.add(pid)
        ordered.append((pid, doc))
        if len(ordered) >= lim:
            break
    if not ordered:
        return []

    ov_by_id: dict[str, ProdutoGestaoOverlayAgro] = {
        str(ov.produto_externo_id): ov
        for ov in ProdutoGestaoOverlayAgro.objects.filter(
            produto_externo_id__in=[pid for pid, _ in ordered]
        )
    }

    out: list[dict] = []
    for pid, doc in ordered:
        ov = ov_by_id.get(pid)
        d = delivery_de_extras(ov.cadastro_extras) if ov is not None else {}
        nome_cad = (
            str(doc.get("Nome") or "").strip()
            or (ov.nome if ov is not None else "")
            or ""
        ).strip()
        # Busca de vínculo: nome do cadastro (não o título da vitrine, que pode estar velho).
        nome = nome_cad or (d.get("titulo") or "").strip() or pid
        codigo = str(
            doc.get("CodigoNFe")
            or doc.get("Codigo")
            or (ov.codigo_nfe if ov is not None else "")
            or ""
        ).strip()
        peso_etiq = str(getattr(ov, "peso_etiqueta", "") or "").strip() if ov is not None else ""
        preco_raw = doc.get("ValorVenda")
        if preco_raw in (None, "") and ov is not None:
            preco_raw = ov.preco_venda
        try:
            preco_f = float(preco_raw or 0)
        except (TypeError, ValueError):
            preco_f = 0.0
        unidade = str(doc.get("Unidade") or "").strip()
        if not unidade and ov is not None:
            unidade = (ov.unidade or "").strip()
        peso_txt = inferir_peso_texto_vinculo(
            peso_etiqueta=peso_etiq,
            nome=nome_cad or nome,
            codigo_gm=codigo,
            delivery_peso=(d.get("peso_texto") or "").strip(),
        )
        out.append(
            {
                "id": pid,
                "nome": nome,
                "codigo": codigo,
                "preco": round(preco_f, 2),
                "peso_texto": peso_txt,
                "unidade": unidade or "UN",
            }
        )
    return out


def listar_categorias_arvore(*, so_ativas: bool = True) -> list[dict]:
    """Categorias raiz → filhos recursivos (até 5 níveis) para gestão e selects."""
    qs = CatalogoDeliveryCategoria.objects.all().order_by("ordem", "nome")
    if so_ativas:
        qs = qs.filter(ativo=True)
    by_parent: dict[int | None, list] = {}
    for c in qs:
        by_parent.setdefault(c.parent_id, []).append(c)

    def _node(c, *, profundidade: int = 1) -> dict:
        filhos = []
        if profundidade < CATALOGO_MAX_NIVEIS:
            filhos = [
                _node(f, profundidade=profundidade + 1)
                for f in by_parent.get(c.pk, [])
            ]
        return {
            "id": c.pk,
            "nome": c.nome,
            "slug": c.slug,
            "ordem": c.ordem,
            "ativo": c.ativo,
            "nivel": profundidade,
            "cor": normalizar_cor_categoria(getattr(c, "cor", "") or ""),
            "imagem": url_imagem_categoria(c),
            "filhos": filhos,
        }

    return [_node(c, profundidade=1) for c in by_parent.get(None, [])]


def opcoes_pai_categoria(*, so_ativas: bool = True) -> list[dict]:
    """Opções do select «pai» na gestão: até nível 4 (filho vira nível 5)."""
    out: list[dict] = []

    def _walk(nodes: list[dict], prefix: str, nivel: int) -> None:
        for n in nodes:
            if nivel >= CATALOGO_MAX_NIVEIS:
                continue
            label = f"Nível {nivel + 1} de: {prefix}{n['nome']}" if prefix else f"Sub de: {n['nome']}"
            if nivel == 1:
                label = f"Sub de: {n['nome']}"
            elif nivel == 2:
                label = f"Nível 3 de: {prefix}{n['nome']}"
            elif nivel == 3:
                label = f"Nível 4 de: {prefix}{n['nome']}"
            elif nivel == 4:
                label = f"Nível 5 de: {prefix}{n['nome']}"
            out.append({"id": n["id"], "label": label})
            filhos = n.get("filhos") or []
            if filhos and nivel < CATALOGO_MAX_NIVEIS - 1:
                _walk(filhos, f"{prefix}{n['nome']} › ", nivel + 1)

    _walk(listar_categorias_arvore(so_ativas=so_ativas), "", 1)
    return out


_DELIVERY_CAT_ID_KEYS = (
    "categoria_id",
    "subcategoria_id",
    "subcategoria2_id",
    "subcategoria3_id",
    "subcategoria4_id",
)


def ids_subarvore_categoria(raiz_pk: int) -> set[int]:
    """PK da categoria + todos os descendentes."""
    raiz_pk = int(raiz_pk or 0)
    if raiz_pk <= 0:
        return set()
    by_parent: dict[int | None, list[int]] = {}
    for c in CatalogoDeliveryCategoria.objects.all().only("pk", "parent_id"):
        by_parent.setdefault(c.parent_id, []).append(int(c.pk))
    out: set[int] = set()
    stack = [raiz_pk]
    while stack:
        cur = stack.pop()
        if cur in out:
            continue
        out.add(cur)
        stack.extend(by_parent.get(cur, []))
    return out


def limpar_refs_delivery_categorias(ids: set[int]) -> int:
    """Zera IDs de categoria Delivery no overlay dos produtos que apontavam para eles."""
    ids = {int(x) for x in (ids or set()) if int(x or 0) > 0}
    if not ids:
        return 0
    n = 0
    for ov in ProdutoGestaoOverlayAgro.objects.iterator(chunk_size=200):
        ex = ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else None
        if not ex:
            continue
        d = ex.get("delivery")
        if not isinstance(d, dict):
            continue
        mudou = False
        for k in _DELIVERY_CAT_ID_KEYS:
            try:
                cur = int(d.get(k) or 0)
            except (TypeError, ValueError):
                cur = 0
            if cur in ids:
                d[k] = 0
                mudou = True
        if not mudou:
            continue
        ex = dict(ex)
        ex["delivery"] = normalizar_delivery(d, processar_imagem=False)
        ov.cadastro_extras = ex
        ov.save(update_fields=["cadastro_extras", "atualizado_em"])
        n += 1
    return n


def excluir_categoria_catalogo(pk: int) -> dict[str, Any]:
    """
    Apaga categoria (e filhos via CASCADE) e limpa vínculos nos produtos.
    Retorna resumo; ValueError se não existir.
    """
    try:
        pk = int(pk or 0)
    except (TypeError, ValueError):
        pk = 0
    cat = CatalogoDeliveryCategoria.objects.filter(pk=pk).first()
    if cat is None:
        raise ValueError("Categoria não encontrada.")
    nome = (cat.nome or "").strip() or f"#{pk}"
    n_filhos = CatalogoDeliveryCategoria.objects.filter(parent_id=pk).count()
    ids = ids_subarvore_categoria(pk)
    n_limpos = limpar_refs_delivery_categorias(ids)
    cat.delete()
    return {
        "ok": True,
        "id": pk,
        "nome": nome,
        "n_apagadas": len(ids),
        "n_filhos_diretos": n_filhos,
        "produtos_limpos": n_limpos,
    }


def salvar_foto_categoria(cat: CatalogoDeliveryCategoria, raw_b64: str, mime: str = "") -> None:
    """Grava foto do card (limite ~1,2 MB de arquivo ≈ ~1,6 MB base64)."""
    b64, mime_guess = _strip_data_url(raw_b64 or "")
    mime_final = (mime or mime_guess or "image/jpeg").strip()[:40] or "image/jpeg"
    if len(b64) > 1_700_000:
        b64 = ""
        mime_final = "image/jpeg"
    cat.imagem_base64 = b64
    cat.imagem_mime = mime_final if b64 else "image/jpeg"
    cat.save(update_fields=["imagem_base64", "imagem_mime"])


def data_url_imagem_categoria(cat: CatalogoDeliveryCategoria | None) -> str:
    if cat is None:
        return ""
    b64 = (getattr(cat, "imagem_base64", None) or "").strip()
    if not b64:
        return ""
    mime = (getattr(cat, "imagem_mime", None) or "image/jpeg").strip() or "image/jpeg"
    return f"data:{mime};base64,{b64}"


def salvar_logo_loja(cfg: CatalogoDeliveryConfig, raw_b64: str, mime: str = "") -> None:
    """Grava logotipo da loja (limite ~1,2 MB de arquivo ≈ ~1,6 MB base64)."""
    b64, mime_guess = _strip_data_url(raw_b64 or "")
    mime_final = (mime or mime_guess or "image/png").strip()[:40] or "image/png"
    if len(b64) > 1_700_000:
        b64 = ""
        mime_final = "image/png"
    cfg.logo_base64 = b64
    cfg.logo_mime = mime_final if b64 else "image/png"
    cfg.save(update_fields=["logo_base64", "logo_mime"])


def mais_pedidos_catalogo(itens: list[dict], *, limite: int = 8) -> tuple[list[dict], str]:
    """Faixa da primeira tela. Usa pedidos do catálogo; se não houver, os destaques."""
    from produtos.models import PedidoEntrega

    cont: dict[str, int] = {}
    pedidos = (
        PedidoEntrega.objects.filter(origem="catalogo")
        .exclude(status=PedidoEntrega.Status.CANCELADO)
        .order_by("-id")[:300]
    )
    for ped in pedidos:
        linhas = ped.itens_json if isinstance(ped.itens_json, list) else []
        for linha in linhas:
            if not isinstance(linha, dict):
                continue
            pid = str(linha.get("produto_id") or "").strip()
            if not pid:
                continue
            try:
                qtd = float(linha.get("qtd") or 1)
            except (TypeError, ValueError):
                qtd = 1
            cont[pid] = cont.get(pid, 0) + max(qtd, 0)
    rank: list[tuple[int, dict]] = []
    for it in itens:
        score = cont.get(it["id"], 0)
        for emb in it.get("embalagens") or []:
            score += cont.get(str(emb.get("id") or ""), 0)
        if it.get("destaque"):
            score += 1
        rank.append((score, it))
    rank.sort(key=lambda par: (-par[0], (par[1].get("nome") or "").lower()))
    com_pedido = [it for score, it in rank if score > (1 if it.get("destaque") else 0)]
    if com_pedido:
        return com_pedido[:limite], "Mais pedidos"
    destaques = [it for it in itens if it.get("destaque") and not it.get("esgotado")]
    if destaques:
        return destaques[:limite], "Destaques"
    vivos = [it for it in itens if not it.get("esgotado")] or itens
    return vivos[:limite], "Mais pedidos"


def cards_home_catalogo(itens: list[dict]) -> list[dict]:
    """
    Cards da tela inicial: categorias raiz ativas + opcional «Outros».
    Contagem de produtos por categoria.
    """
    contagem: dict[str, int] = {}
    for it in itens:
        ck = it.get("categoria_slug") or "_sem"
        contagem[ck] = contagem.get(ck, 0) + 1
    cards = []
    for c in listar_categorias_arvore(so_ativas=True):
        cards.append(
            {
                "id": c["id"],
                "slug": c["slug"],
                "nome": c["nome"],
                "imagem": c.get("imagem") or "",
                "cor": c.get("cor") or "",
                "qtd": contagem.get(c["slug"], 0),
            }
        )
    q_sem = contagem.get("_sem", 0)
    if q_sem:
        cards.append(
            {
                "id": 0,
                "slug": "_sem",
                "nome": "Outros",
                "imagem": "",
                "cor": "",
                "qtd": q_sem,
            }
        )
    return cards


def arvore_navegacao_catalogo(itens: list[dict]) -> list[dict]:
    """
    Árvore mobile recursiva (até 5 níveis).
    Contagens por prefixo de path + ``qtd_exata`` (produto para neste nó).
    """
    paths = [path_slugs_do_item(it) for it in itens]

    def _conta_prefixo(prefix: tuple[str, ...]) -> int:
        n = 0
        plen = len(prefix)
        for p in paths:
            if len(p) >= plen and tuple(p[:plen]) == prefix:
                n += 1
        return n

    def _conta_exata(prefix: tuple[str, ...]) -> int:
        n = 0
        for p in paths:
            if tuple(p) == prefix:
                n += 1
        return n

    def _montar_no(node: dict, prefix: tuple[str, ...]) -> dict:
        slug = node["slug"]
        aqui = prefix + (slug,)
        filhos_out = []
        for f in node.get("filhos") or []:
            filhos_out.append(_montar_no(f, aqui))
        # Slugs de produtos mais profundos que não estão na árvore cadastrada
        conhecidos = {x["slug"] for x in filhos_out}
        extras: dict[str, int] = {}
        plen = len(aqui)
        for p in paths:
            if len(p) > plen and tuple(p[:plen]) == aqui:
                nxt = p[plen]
                if nxt not in conhecidos:
                    extras[nxt] = extras.get(nxt, 0) + 1
        for slug_e, q in sorted(extras.items()):
            filhos_out.append(
                {
                    "id": 0,
                    "slug": slug_e,
                    "nome": slug_e,
                    "qtd": q,
                    "qtd_exata": _conta_exata(aqui + (slug_e,)),
                    "imagem": "",
                    "cor": "",
                    "filhos": [],
                }
            )
        return {
            "id": node.get("id") or 0,
            "slug": slug,
            "nome": node["nome"],
            "qtd": _conta_prefixo(aqui),
            "qtd_exata": _conta_exata(aqui),
            "imagem": node.get("imagem") or "",
            "cor": node.get("cor") or "",
            "filhos": filhos_out,
        }

    out = []
    for c in listar_categorias_arvore(so_ativas=True):
        out.append(_montar_no(c, ()))

    # Produtos sem categoria cadastrada
    q_sem = _conta_prefixo(("_sem",))
    if q_sem:
        filhos_sem = []
        extras_sem: dict[str, int] = {}
        for p in paths:
            if p and p[0] == "_sem" and len(p) > 1:
                extras_sem[p[1]] = extras_sem.get(p[1], 0) + 1
        for slug_e, q in sorted(extras_sem.items()):
            filhos_sem.append(
                {
                    "id": 0,
                    "slug": slug_e,
                    "nome": slug_e,
                    "qtd": q,
                    "qtd_exata": _conta_exata(("_sem", slug_e)),
                    "filhos": [],
                }
            )
        out.append(
            {
                "id": 0,
                "slug": "_sem",
                "nome": "Outros",
                "qtd": q_sem,
                "qtd_exata": _conta_exata(("_sem",)),
                "filhos": filhos_sem,
            }
        )
    return out


def slugify_categoria(nome: str, *, exclude_pk: int | None = None) -> str:
    from django.utils.text import slugify

    base = slugify(nome)[:80] or "categoria"
    slug = base
    n = 2
    while True:
        qs = CatalogoDeliveryCategoria.objects.filter(slug=slug)
        if exclude_pk:
            qs = qs.exclude(pk=exclude_pk)
        if not qs.exists():
            return slug
        slug = f"{base}-{n}"[:90]
        n += 1


def agrupar_itens_por_categoria(itens: list[dict]) -> list[dict]:
    """Seções da vitrine: uma por categoria raiz, produtos flat (filtro via data-path)."""
    ordem_cat: list[str] = []
    mapa: dict[str, dict] = {}
    for it in itens:
        ck = it.get("categoria_slug") or "_sem"
        cn = it.get("categoria_nome") or "Outros"
        if ck not in mapa:
            mapa[ck] = {
                "slug": ck,
                "nome": cn,
                "produtos": [],
            }
            ordem_cat.append(ck)
        mapa[ck]["produtos"].append(it)
    return [
        {
            "slug": mapa[ck]["slug"],
            "nome": mapa[ck]["nome"],
            "produtos": mapa[ck]["produtos"],
        }
        for ck in ordem_cat
    ]


def _montar_endereco_linha(
    *,
    logradouro: str,
    numero: str,
    bairro: str,
    cidade: str,
    uf: str,
    cep: str = "",
) -> str:
    return compor_endereco_resumo_cliente(cep, uf, cidade, bairro, logradouro, numero, "")


def _vincular_cliente_catalogo(
    *,
    nome: str,
    telefone: str,
) -> ClienteAgro | None:
    """Liga o pedido ao cadastro pelo WhatsApp sem sobrescrever dados do cliente.

    Visitante do catálogo grava nome/endereço no próprio PedidoEntrega.
    Cadastro existente só é reaproveitado para vínculo interno da loja.
    """
    from .catalogo_conferencia import vincular

    return vincular(nome, telefone)[0]


# Compat: nome antigo usado em testes/chamadas internas.
def _upsert_cliente_catalogo(
    *,
    nome: str,
    telefone: str,
    endereco: str = "",
    plus_code: str = "",
    logradouro: str = "",
    numero: str = "",
    bairro: str = "",
    cidade: str = "",
    uf: str = "",
    cep: str = "",
    maps_url: str = "",
) -> ClienteAgro | None:
    return _vincular_cliente_catalogo(nome=nome, telefone=telefone)


def criar_pedido_catalogo_delivery(payload: dict[str, Any], *, cobertura=(), fretes_bairro=None) -> PedidoEntrega:
    def texto(campo, limite):
        valor = payload.get(campo)
        if valor is None:
            return ""
        if not isinstance(valor, str) or re.search(r"[\x00\ud800-\udfff]", valor) or len(valor.strip()) > limite:
            raise ErroPedidoCatalogo("Confira os dados preenchidos no pedido.")
        return valor.strip()

    cliente_nome = texto("cliente_nome", 300)
    telefone = texto("telefone", 40)
    if not cliente_nome:
        raise ErroPedidoCatalogo("Informe seu nome.")
    if not re.fullmatch(r"[0-9+().\s-]+", telefone):
        raise ErroPedidoCatalogo("Informe um telefone com DDD.")
    telefone = extrair_whatsapp_digits(telefone)
    if len(telefone) in (12, 13) and telefone.startswith("55"):
        telefone = telefone[2:]
    if len(telefone) not in (10, 11) or telefone[0] == "0":
        raise ErroPedidoCatalogo("Informe um telefone com DDD.")

    plus_code = texto("plus_code", 120)
    geo_token = texto("localizacao_token", 4096)
    logradouro = texto("logradouro", 300)
    numero = texto("numero", 30)
    bairro = texto("bairro", 120)
    cidade = texto("cidade", 120)
    uf = texto("uf", 2).upper() or "SP"
    cep = texto("cep", 12)
    maps_url = ""
    if geo_token:
        try:
            local = validar_localizacao_catalogo(geo_token)
            if not local.get("regiao_conferida"):
                raise ValueError("Atualize a localização ou preencha o endereço manualmente.")
        except ValueError as exc:
            raise ErroPedidoCatalogo(str(exc)) from exc
        plus_code = local["plus_code"]
        maps_url = local["maps_url"]
        cidade, uf = local["cidade"], local["uf"]
        bairro = bairro_catalogo(local["bairro"]) or bairro
        logradouro, numero, cep = local["logradouro"], local["numero"], local["cep"]
    elif plus_code:
        raise ErroPedidoCatalogo("Atualize a localização ou preencha o endereço manualmente.")
    elif not (logradouro and numero):
        raise ErroPedidoCatalogo("Informe a rua, estrada ou sítio e o número, ou use a localização.")

    bairro = bairro_catalogo(bairro)
    if not bairro:
        raise ErroPedidoCatalogo("Selecione um bairro ou localidade de Jacupiranga.")
    try:
        conferir_cobertura(cobertura, uf=uf, cidade=cidade, bairro=bairro)
    except ValueError as exc:
        raise ErroPedidoCatalogo(str(exc), 422) from exc
    destino = dict(logradouro=logradouro, numero=numero, complemento=texto("complemento", 200),
                   bairro=bairro, cidade=CIDADE_CATALOGO, uf=UF_CATALOGO, cep=cep)
    endereco = compor_endereco_resumo_cliente(**destino)
    if len(endereco) > 500:
        raise ErroPedidoCatalogo("Reduza o endereço ou o complemento.")

    forma = texto("forma_pagamento", 40)
    if forma not in {"PIX", "Dinheiro", "Cartão"}:
        raise ErroPedidoCatalogo("Escolha uma forma de pagamento disponível.")
    obs = texto("observacoes", 2000)
    raw_itens = payload.get("itens")
    if not isinstance(raw_itens, list) or not raw_itens:
        raise ErroPedidoCatalogo("Carrinho vazio.")
    if len(raw_itens) > 100:
        raise ErroPedidoCatalogo("O carrinho aceita até 100 produtos diferentes.")

    troco_precisa = None
    troco_para = None
    if forma == "Dinheiro":
        tp = payload.get("troco_precisa")
        if tp is True or tp in ("true", "1"):
            troco_precisa = True
        else:
            troco_precisa = False

    medidas = {}
    qtd_map: dict[str, int] = {}
    for linha in raw_itens:
        if not isinstance(linha, dict):
            raise ErroPedidoCatalogo("Itens inválidos no carrinho.")
        pid = linha.get("produto_id")
        qtd = linha.get("qtd")
        if (
            not isinstance(pid, str) or not pid.strip() or len(pid) > 128 or "\x00" in pid
            or type(qtd) is not int or not 1 <= qtd <= 99
        ):
            raise ErroPedidoCatalogo("Itens inválidos no carrinho.")
        pid = pid.strip()
        if pid in medidas or linha.get('medida') is not None:
            if pid in qtd_map or qtd != 1 or not isinstance(linha.get('medida'),dict):
                raise ErroPedidoCatalogo("Confira o item a granel.")
            medidas[pid] = linha['medida']
        qtd_map[pid] = qtd_map.get(pid, 0) + qtd
        if qtd_map[pid] > 99:
            raise ErroPedidoCatalogo("O carrinho aceita até 99 unidades de um mesmo produto.")

    catalogo = {}
    for item in listar_itens_catalogo(incluir_ocultos_estoque=False):
        for sku in item.get("embalagens") or [item]:
            eid = str(sku.get("id") or sku.get("produto_id") or "").strip()
            if eid:
                catalogo[eid] = {
                    "nome": sku.get("nome") or item.get("nome") or eid,
                    "preco": sku.get("preco"),
                    "granel": bool(sku.get("granel")),
                    "codigo": sku.get("codigo") or "",
                    "unidade": sku.get("unidade") or item.get("unidade") or "UN",
                    "esgotado": bool(sku.get("esgotado")),
                }

    for pid in qtd_map:
        if catalogo.get(pid, {}).get("esgotado"):
            raise ErroPedidoCatalogo("Tem item esgotado no carrinho. Atualize a página.")
        if pid not in catalogo:
            raise ErroPedidoCatalogo(
                "Algum item saiu do catálogo ou está sem estoque. Atualize a página."
            )

    itens_json: list[dict] = []
    total = Decimal("0")
    for pid, qtd in qtd_map.items():
        item = catalogo[pid]
        try:
            preco = Decimal(str(item["preco"]))
        except (InvalidOperation, KeyError):
            raise ErroPedidoCatalogo("Um item está com preço indisponível. Atualize a página.") from None
        if not preco.is_finite() or preco < 0:
            raise ErroPedidoCatalogo("Um item está com preço indisponível. Atualize a página.")
        linha_total = (preco * qtd).quantize(Decimal("0.01"))
        extra = {}
        if pid in medidas:
            from .delivery_travas import VALOR_LIBERADO
            if medidas[pid].get("modo") == "brl" and not VALOR_LIBERADO:
                raise ErroPedidoCatalogo("Compra por valor ainda não liberada. Use a opção por peso.")
            if not item.get("granel"):
                raise ErroPedidoCatalogo("Essa embalagem não é a granel.")
            from .delivery_granel import calcular
            m = medidas[pid]
            preco_centavos = int((preco * 100).quantize(Decimal("1")))
            try:
                g, cent = calcular(m, preco_centavos)
            except ValueError as exc:
                raise ErroPedidoCatalogo(str(exc)) from exc
            bruto = (g * preco_centavos + 500) // 1000
            qtd = g / 1000
            linha_total = Decimal(cent) / 100
            item["unidade"] = "KG"
            extra = dict(
                gramas=g,
                modo=m["modo"],
                valor_centavos=cent,
                peso_aproximado=m["modo"] == "brl",
                entrada=m["entrada"],
                preco_centavos=preco_centavos,
                bruto_centavos=bruto,
                desconto_centavos=bruto - cent,
            )
        total += linha_total
        itens_json.append(
            {
                "produto_id": pid,
                "codigo_gm": item["codigo"],
                "nome": item["nome"],
                "qtd": qtd,
                "preco": float(preco),
                "total": float(linha_total),
                **extra,
                "unidade": item.get("unidade") or "UN",
            }
        )

    frete = frete_catalogo_do_bairro(fretes_bairro, bairro)
    if "frete_centavos" in payload:
        exibido = payload["frete_centavos"]
        esperado = int(frete * 100) if frete is not None else None
        if (exibido is not None and type(exibido) is not int) or exibido != esperado:
            raise ErroPedidoCatalogo("O frete mudou. Atualize a página para conferir o novo valor.", 409)
    total += frete or Decimal("0")

    if troco_precisa:
        bruto = texto("troco_para", 24).replace("R$", "").replace(" ", "")
        if "," in bruto and "." in bruto:
            bruto = bruto.replace(".", "").replace(",", ".")
        else:
            bruto = bruto.replace(",", ".")
        if not re.fullmatch(r"[0-9]+(?:\.[0-9]{1,2})?", bruto):
            raise ErroPedidoCatalogo("Informe o troco para quanto.")
        try:
            troco_para = Decimal(bruto)
        except (InvalidOperation, TypeError, ValueError):
            raise ErroPedidoCatalogo("Informe o troco para quanto.")
        if troco_para <= total:
            raise ErroPedidoCatalogo("O troco precisa ser maior que o total do pedido.")
        nota = "Troco para " + _fmt_total(troco_para) + "."
        obs = (nota + (" " + obs if obs else "")).strip()[:2000]

    with transaction.atomic():
        from .catalogo_conferencia import vincular
        cli, novo = vincular(cliente_nome, telefone)
        # Não reaproveitar endereço do cadastro antigo só pela coincidência do telefone:
        # o pedido usa o que a pessoa digitou nesta tentativa.
        pedido = PedidoEntrega.objects.create(
            status=PedidoEntrega.Status.PENDENTE,
            origem="catalogo",
            frete_catalogo=frete,
            cliente_agro=cli,
            conferencia_catalogo={"pedido": destino, "novo": novo},
            cliente_nome=cliente_nome,
            telefone=telefone,
            endereco_linha=endereco,
            plus_code=plus_code,
            maps_url_manual=maps_url,
            itens_json=itens_json,
            total_texto=_fmt_total(total),
            operador="Catálogo delivery",
            observacoes=obs,
            forma_pagamento=forma,
            troco_precisa=troco_precisa,
            aguarda_pagamento_pdv=True,
        )
    return pedido


def cliente_catalogo_json(cli: ClienteAgro) -> dict:
    end = (cli.endereco or "").strip() or compor_endereco_resumo_cliente(
        cli.cep, cli.uf, cli.cidade, cli.bairro, cli.logradouro, cli.numero, cli.complemento
    )
    return {
        "nome": cli.nome,
        "telefone": cli.whatsapp,
        "endereco_linha": end,
        "plus_code": (cli.plus_code or "").strip(),
        "maps_url": (cli.maps_url_manual or "").strip(),
        "logradouro": (cli.logradouro or "").strip(),
        "numero": (cli.numero or "").strip(),
        "bairro": (cli.bairro or "").strip(),
        "cidade": (cli.cidade or "").strip(),
        "uf": (cli.uf or "SP").strip() or "SP",
        "cep": (cli.cep or "").strip(),
    }
