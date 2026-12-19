"""Fotos em lote no cadastro — só sugere; grava depois da conferência, só em ficha sem foto.

Pasta, ZIP e planilha chegam em ``montar_entradas`` com nome de arquivo estável.
Fase seguinte, sem implementar: um pacote gerado fora, inclusive por IA, entra
nesse mesmo formato. Sem busca na internet, sem API e sem gravar antes da
conferência do operador.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import re
import unicodedata
import zipfile
from datetime import datetime, timedelta
from typing import Any

from django.db import IntegrityError, transaction
from django.utils import timezone

MAX_FOTOS = 100
MAX_BYTES = 32 * 1024 * 1024
MAX_DESCOMPACTADO = 80 * 1024 * 1024
MAX_ARQUIVO = 8 * 1024 * 1024
MAX_ENTRADAS_ZIP = 150
MAX_COMPONENTES = 5
MAX_EXPANSAO = 200
MAX_PIXELS = 12_000_000
MAX_LADO = 6000
MAX_WEBP_BYTES = 180_000
MAX_JPEG_BYTES = 675_000
PREVIEW_MINUTOS = 60
EXT_OK = {".jpg", ".jpeg", ".png", ".webp"}
ASSINATURA = "SISVALE_FOTOS_V1"
ASSINATURA_VELHA = "AGRO-FOTOS-LOTE-1"
AVISO_PLANILHA = "NAO-E-ATUALIZACAO-COMERCIAL"
SALT_PLANILHA = "sisvale-fotos-v1"
VALIDADE_PLANILHA_S = 7 * 24 * 3600
COLUNAS_PLANILHA = [
    "ID",
    "GM",
    "EAN",
    "Produto",
    "Marca",
    "Categoria",
    "Unidade",
    "Peso",
    "Situação",
    "Nome sugerido",
    "Arquivo",
    "Vínculo",
]

_STOP = {
    "de", "da", "do", "das", "dos", "e", "com", "para", "em", "a", "o", "os", "as",
    "kg", "g", "gr", "ml", "l", "un", "und", "unds",
}
_FASES = {
    "filhote": "filhote",
    "filhotes": "filhote",
    "puppy": "filhote",
    "junior": "junior",
    "adulto": "adulto",
    "adultos": "adulto",
    "adult": "adulto",
    "senior": "senior",
    "idoso": "senior",
    "idosos": "senior",
}
_CHAVES_FOTO = ("imagem_base64", "imagem_mime", "imagem_url", "imagens_extras")


class FotoLoteErro(Exception):
    def __init__(self, mensagem: str, status: int = 400):
        super().__init__(mensagem)
        self.mensagem = mensagem
        self.status = status


def catalogo_postgres_ligado() -> bool:
    from produtos.agro_fonte_config import agro_catalogo_usa_postgres

    return bool(agro_catalogo_usa_postgres())


def fotos_lote_modo_simplificado() -> bool:
    """Versão segura para loja: pasta/ZIP + escolha manual; sem planilha, sugestão nem desfazer."""
    from django.conf import settings

    return bool(getattr(settings, "FOTOS_LOTE_MODO_SIMPLIFICADO", True))


def _item_escolha_manual() -> dict:
    return {
        "produto_id": "",
        "status": "revisar",
        "motivo": "Escolha o produto na lista.",
        "confianca": "",
    }


def _exigir_postgres() -> None:
    if not catalogo_postgres_ligado():
        raise FotoLoteErro(
            "Fotos em lote só grava quando o catálogo está no Agro. Aqui está desligado.",
            403,
        )


def nome_estavel(nome: str) -> str:
    """Nome do arquivo, sem pasta. É a chave da planilha e de um pacote futuro."""
    bruto = str(nome or "").replace("\\", "/").strip()
    base = bruto.split("/")[-1].strip()
    if not base or base in {".", ".."} or ".." in base:
        return ""
    return base[:180]


_EXT_FOTO = (".jpeg", ".jpg", ".png", ".webp")


def _normalizar_arquivo(nome: str) -> str:
    """Mesmo arquivo: maiúscula, acento, espaço, underline ou hífen não separam."""
    s = nome_estavel(nome)
    n = unicodedata.normalize("NFKD", s)
    n = "".join(ch for ch in n if not unicodedata.combining(ch))
    n = n.casefold().replace("_", " ").replace("-", " ")
    for espaco in ("\u00a0", "\u2007", "\u202f", "\u2009", "\u3000"):
        n = n.replace(espaco, " ")
    return re.sub(r"\s+", "", n)


def _ext_foto(chave: str) -> str:
    for ext in _EXT_FOTO:
        if chave.endswith(ext):
            return ext
    return ""


def _stem_foto(chave: str) -> str:
    ext = _ext_foto(chave)
    return chave[: -len(ext)] if ext else chave


def casar_arquivo(nome_planilha: str, nomes: list[str]) -> str:
    """Nome da pasta que fecha com a coluna Arquivo. Vazio se não achou.

    Casa o nome do arquivo, não o nome do produto. Maiúscula, acento, espaço,
    underline, hífen e .jpg/.jpeg/.png/.webp não separam o mesmo arquivo.
    """
    chave = _normalizar_arquivo(nome_planilha)
    if not chave or not nomes:
        return ""
    por_chave: dict[str, list[str]] = {}
    por_stem: dict[str, list[str]] = {}
    for nome in nomes:
        k = _normalizar_arquivo(nome)
        if not k:
            continue
        por_chave.setdefault(k, []).append(nome)
        por_stem.setdefault(_stem_foto(k), []).append(nome)
    exatos = por_chave.get(chave) or []
    if exatos:
        return exatos[0]
    candidatos = list(por_stem.get(_stem_foto(chave)) or [])
    if not candidatos:
        return ""
    if _ext_foto(chave) in {".jpg", ".jpeg"}:
        familia = [n for n in candidatos if _ext_foto(_normalizar_arquivo(n)) in {".jpg", ".jpeg"}]
        if familia:
            return familia[0]
    if len(candidatos) == 1:
        return candidatos[0]
    return ""


def norm(texto: str) -> str:
    n = unicodedata.normalize("NFKD", str(texto or ""))
    n = "".join(ch for ch in n if not unicodedata.combining(ch))
    n = n.lower().replace("_", " ").replace("/", " ")
    n = re.sub(r"\s+", " ", n).strip()
    return n


def _num_key(valor: str) -> str:
    s = valor.replace(",", ".")
    if "." in s:
        inteiro, frac = s.split(".", 1)
        frac = frac.rstrip("0")
        return inteiro if not frac else f"{inteiro}.{frac}"
    return s


def numeros(texto: str) -> tuple[str, ...]:
    achados = re.findall(r"\d+(?:[.,]\d+)?", norm(texto))
    return tuple(sorted({_num_key(x) for x in achados}))


_PESO_RE = re.compile(r"(?<![\d])(\d+(?:[.,]\d+)?)\s*(kg|g|gr|ml|l)\b", re.I)
_PARES_CONFLITO = (
    ("frango", "carne"),
    ("frango", "peixe"),
    ("carne", "peixe"),
    ("cordeiro", "frango"),
    ("cordeiro", "carne"),
    ("filhote", "adulto"),
    ("filhote", "senior"),
    ("adulto", "senior"),
    ("granel", "fechado"),
    ("kit", "individual"),
    ("pequeno", "grande"),
    ("mini", "maxi"),
    ("azul", "vermelho"),
    ("cao", "gato"),
)


def pesos_explicitos(texto: str) -> tuple[tuple[str, str], ...]:
    """Peso só com unidade escrita. 15 sem unidade não é 15 kg nem 15 g."""
    achados = []
    for m in _PESO_RE.finditer(norm(texto)):
        unidade = m.group(2).lower()
        if unidade == "gr":
            unidade = "g"
        achados.append((_num_key(m.group(1)), unidade))
    return tuple(sorted(set(achados)))


_GENERICOS = {"racao", "alimento", "comida", "foto", "img", "imagem"}
_MIMES_PADRAO = {"image/jpeg", "image/jpg", "image/png", "image/webp"}


def _tokens_conflitam(a: str, b: str) -> bool:
    """Conflito só quando cada lado tem um sabor e não o outro.

    Carne e frango no mesmo nome não briga com carne e frango.
    """
    ta, tb = set(_tokens(a)), set(_tokens(b))
    for x, y in _PARES_CONFLITO:
        so_x = x in ta and y not in ta
        so_y = y in ta and x not in ta
        outro_x = x in tb and y not in tb
        outro_y = y in tb and x not in tb
        if (so_x and outro_y) or (so_y and outro_x):
            return True
    return False


def fases(texto: str) -> tuple[str, ...]:
    achou = []
    for tok in norm(texto).split():
        if tok in _FASES:
            achou.append(_FASES[tok])
    return tuple(sorted(set(achou)))


def _contem_frase(texto: str, frase: str) -> bool:
    if not frase:
        return False
    return f" {frase} " in f" {texto} "


def marcas_parecidas(a: str, b: str) -> bool:
    """Marca parecida, mas não igual, não gruda sozinha."""
    aa, bb = norm(a), norm(b)
    if not aa or not bb or aa == bb:
        return False
    if aa.startswith(bb) or bb.startswith(aa):
        return True
    ta, tb = aa.split(), bb.split()
    if ta and tb and ta[0] == tb[0] and len(ta[0]) >= 3:
        return True
    if min(len(aa), len(bb)) < 4:
        return False
    return _ratio(aa, bb) >= 0.86


def _ratio(a: str, b: str) -> float:
    if a == b:
        return 1.0
    if not a or not b:
        return 0.0
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        cur = [i]
        for j, cb in enumerate(b, 1):
            cur.append(min(cur[j - 1] + 1, prev[j] + 1, prev[j - 1] + (ca != cb)))
        prev = cur
    dist = prev[-1]
    return 1.0 - (dist / max(len(a), len(b)))


def _tokens(texto: str) -> list[str]:
    return [t for t in norm(texto).split() if t]


def _stem(nome: str) -> str:
    base = nome_estavel(nome)
    stem = re.sub(r"\.(jpg|jpeg|png|webp)$", "", base, flags=re.I)
    return norm(stem)


def _significativos(texto: str, marca: str = "") -> set[str]:
    marca_toks = set(_tokens(marca))
    out = set()
    for tok in _tokens(texto):
        if tok in _STOP or tok in _FASES or tok in marca_toks:
            continue
        if re.fullmatch(r"\d+(?:[.,]\d+)?(kg|g|gr|ml|l)?", tok):
            continue
        out.add(tok)
    return out


def _ext_ok(nome: str) -> bool:
    base = nome_estavel(nome).lower()
    return any(base.endswith(ext) for ext in EXT_OK)


def _ponto_concorrencia() -> None:
    """Gancho de teste. No ar não faz nada."""
    return None


_CHAVES_DELIVERY_TEXTO = {
    "ativo", "obs_interna", "embalagens", "descricao", "titulo", "peso_texto",
    "permitir_estoque_negativo", "destaque", "ordem", "categoria_id",
    "subcategoria_id", "subcategoria2_id", "subcategoria3_id", "subcategoria4_id",
    "galeria_versao", "foto_acao",
}
_MSG_REVISAR = "Cadastro da foto não deu para ler — ficou de fora"


def _valor_parece_imagem(valor: Any) -> bool:
    if isinstance(valor, str) and valor.strip():
        return True
    if isinstance(valor, (bytes, bytearray)) and valor:
        return True
    if isinstance(valor, dict):
        for chave in ("imagem_base64", "imagem_url", "url", "base64", "src", "data"):
            if _valor_parece_imagem(valor.get(chave)):
                return True
    if isinstance(valor, list):
        return any(_valor_parece_imagem(x) for x in valor)
    return False


def avaliar_galeria(extras: Any) -> tuple[str, str]:
    """vazia, tem (ocupada) ou ilegivel (revisar). Chave inválida não é vazio."""
    if extras is None or extras == {}:
        return "vazia", ""
    if not isinstance(extras, dict):
        return "ilegivel", _MSG_REVISAR
    if "delivery" not in extras:
        return "vazia", ""
    delivery = extras.get("delivery")
    if delivery == {}:
        return "vazia", ""
    if not isinstance(delivery, dict):
        return "ilegivel", _MSG_REVISAR
    b64 = delivery.get("imagem_base64", None)
    if "imagem_base64" in delivery and b64 is None:
        return "ilegivel", _MSG_REVISAR
    if isinstance(b64, str) and b64.strip():
        return "tem", "Já tem foto"
    if b64 not in (None, "") and not isinstance(b64, str):
        return "ilegivel", _MSG_REVISAR
    url = delivery.get("imagem_url", None)
    if "imagem_url" in delivery and url is None:
        return "ilegivel", _MSG_REVISAR
    if isinstance(url, str) and url.strip():
        return "tem", "Já tem endereço de foto"
    if url not in (None, "") and not isinstance(url, str):
        return "ilegivel", _MSG_REVISAR
    if "imagens_extras" in delivery:
        extras_foto = delivery.get("imagens_extras")
        if extras_foto is None or extras_foto == "":
            return "ilegivel", _MSG_REVISAR
        if extras_foto == []:
            pass
        elif not isinstance(extras_foto, list):
            return "ilegivel", _MSG_REVISAR
        elif len(extras_foto) > 12:
            return "ilegivel", _MSG_REVISAR
        else:
            for item in extras_foto:
                if item is None or item == "" or item == {}:
                    return "ilegivel", _MSG_REVISAR
                if not isinstance(item, dict):
                    return "ilegivel", _MSG_REVISAR
                eb = item.get("imagem_base64")
                eu = item.get("imagem_url") if "imagem_url" in item else item.get("url")
                if eb is None and "imagem_base64" in item:
                    return "ilegivel", _MSG_REVISAR
                if isinstance(eb, str) and eb.strip():
                    return "tem", "Já tem foto extra"
                if eb not in (None, "") and not isinstance(eb, str):
                    return "ilegivel", _MSG_REVISAR
                if isinstance(eu, str) and eu.strip():
                    return "tem", "Já tem foto extra"
                if eu not in (None, "") and not isinstance(eu, str):
                    return "ilegivel", _MSG_REVISAR
                if not (isinstance(eb, str) and eb.strip()) and not (isinstance(eu, str) and eu.strip()):
                    if _valor_parece_imagem(item):
                        return "ilegivel", _MSG_REVISAR
    mime = delivery.get("imagem_mime", None)
    if "imagem_mime" in delivery and mime is None:
        return "ilegivel", _MSG_REVISAR
    if mime is not None and not isinstance(mime, str):
        return "ilegivel", _MSG_REVISAR
    if isinstance(mime, str) and mime.strip() and not (isinstance(b64, str) and b64.strip()):
        if mime.strip().lower() not in _MIMES_PADRAO:
            return "ilegivel", _MSG_REVISAR
    for chave, valor in delivery.items():
        if chave in _CHAVES_FOTO or chave in _CHAVES_DELIVERY_TEXTO:
            continue
        if valor not in (None, "", [], {}):
            return "ilegivel", _MSG_REVISAR
    return "vazia", ""


def _texto_nome_peso(prod: dict) -> str:
    return f"{prod.get('nome') or ''} {prod.get('peso') or ''}"


def _codigos(prod: dict) -> list[str]:
    vistos = []
    for chave in ("codigo_nfe", "codigo", "codigo_barras"):
        valor = str(prod.get(chave) or "").strip()
        if valor and valor not in vistos:
            vistos.append(valor)
    return vistos


def _token_e_codigo(token: str, codigo: str) -> bool:
    a = norm(token).replace(" ", "")
    b = norm(codigo).replace(" ", "")
    if not a or a != b:
        return False
    if re.search(r"[a-z]", b):
        return len(b) >= 4
    return len(re.sub(r"\D", "", b)) >= 8


def _marca_ok_nome(arquivo: str, prod: dict, todos: list[dict]) -> bool:
    minha = norm(str(prod.get("marca") or ""))
    outras = [
        norm(str(p.get("marca") or ""))
        for p in todos
        if p.get("id") != prod.get("id") and norm(str(p.get("marca") or ""))
    ]
    if not minha:
        return not any(o and _contem_frase(arquivo, o) for o in outras)
    if not _contem_frase(arquivo, minha):
        return False
    for outra in outras:
        if not marcas_parecidas(minha, outra):
            continue
        if _contem_frase(arquivo, outra):
            if minha.startswith(outra + " ") and len(minha) > len(outra):
                continue
            return False
        if outra.startswith(minha):
            return False
        return False
    return True


def _especificos(texto: str, marca: str = "", codigo: str = "") -> set[str]:
    saida = _significativos(texto, marca) - _GENERICOS
    cod = norm(codigo).replace(" ", "")
    if cod:
        saida = {tok for tok in saida if tok.replace(" ", "") != cod}
    return saida


def _nome_ok(arquivo: str, prod: dict) -> bool:
    texto = _texto_nome_peso(prod)
    if _tokens_conflitam(arquivo, texto):
        return False
    if pesos_explicitos(arquivo) != pesos_explicitos(texto):
        return False
    if fases(arquivo) != fases(texto):
        return False
    marca = str(prod.get("marca") or "")
    if _especificos(texto, marca) != _especificos(arquivo, marca):
        return False
    if not _especificos(texto, marca) and not norm(marca):
        return False
    return True


def _codigo_ok(arquivo: str, prod: dict, todos: list[dict]) -> str:
    tokens = _tokens(arquivo)
    codigo_bateu = ""
    for codigo in _codigos(prod):
        if any(_token_e_codigo(tok, codigo) for tok in tokens):
            codigo_bateu = codigo
            break
    if not codigo_bateu:
        return ""
    texto = _texto_nome_peso(prod)
    if _tokens_conflitam(arquivo, texto):
        return ""
    if pesos_explicitos(arquivo) != pesos_explicitos(texto):
        return ""
    if fases(arquivo) and fases(arquivo) != fases(texto):
        return ""
    marca = str(prod.get("marca") or "")
    do_arquivo = _especificos(arquivo, marca, codigo_bateu)
    if do_arquivo and do_arquivo != _especificos(texto, marca, codigo_bateu):
        return ""
    extras_num = set(numeros(arquivo)) - set(numeros(codigo_bateu))
    if not extras_num <= set(numeros(_texto_nome_peso(prod))):
        return ""
    minha = norm(str(prod.get("marca") or ""))
    for outro in todos:
        if outro.get("id") == prod.get("id"):
            continue
        marca = norm(str(outro.get("marca") or ""))
        if not marca or marca == minha:
            continue
        if _contem_frase(arquivo, marca):
            return ""
    return codigo_bateu


def sugerir_produto(nome_arquivo: str, produtos: list[dict]) -> dict:
    """Sugere um produto. Não grava. Quem já tem foto não cede o lugar a outra variação."""
    arquivo = _stem(nome_arquivo)
    todos = list(produtos)
    codigos = []
    nomes = []
    for prod in todos:
        if _codigo_ok(arquivo, prod, todos):
            codigos.append(prod)
        if _nome_ok(arquivo, prod) and _marca_ok_nome(arquivo, prod, todos):
            nomes.append(prod)
    escolhido = None
    confianca = ""
    if len(codigos) == 1 and (not nomes or nomes == codigos):
        escolhido = codigos[0]
        confianca = "codigo"
    elif len(codigos) == 1 and nomes and nomes != codigos:
        escolhido = None
    elif len(nomes) == 1 and not codigos:
        escolhido = nomes[0]
        confianca = "nome"
    if escolhido is not None:
        if escolhido.get("situacao") not in (None, "", "vazia"):
            return {
                "produto_id": "",
                "produto_nome": escolhido.get("nome") or "",
                "confianca": "",
                "status": "revisar",
                "marcado": False,
                "motivo": "A variação certa já tem foto. Não passei para outra.",
            }
        return {
            "produto_id": escolhido["id"],
            "produto_nome": escolhido["nome"],
            "confianca": confianca,
            "status": "sugerido",
            "marcado": False,
            "motivo": "Confira a miniatura e grave",
        }
    dicas = (codigos or nomes or todos)[:5]
    return {
        "produto_id": "",
        "produto_nome": "",
        "confianca": "",
        "status": "revisar",
        "marcado": False,
        "motivo": "Confira na mão — o nome não fecha sozinho",
        "dicas": [{"id": p["id"], "nome": p["nome"], "marca": p.get("marca") or ""} for p in dicas],
    }


def _webp_simples(raw: bytes) -> bool:
    if len(raw) < 16 or raw[:4] != b"RIFF" or raw[8:12] != b"WEBP":
        return False
    return raw[12:16] == b"VP8 "


def _assinatura_imagem_binaria(raw: bytes) -> bool:
    """PNG/JPEG/WEBP — metadado XML no meio do arquivo não vira SVG."""
    if len(raw) < 12:
        return False
    if raw[:8] == b"\x89PNG\r\n\x1a\n":
        return True
    if raw[:3] == b"\xff\xd8\xff":
        return True
    return raw[:4] == b"RIFF" and raw[8:12] == b"WEBP"


def validar_imagem(raw: bytes) -> tuple[bytes, str]:
    """JPG, PNG ou WEBP parado. Sem SVG, sem animação, sem serviço externo."""
    if not raw:
        raise FotoLoteErro("Foto vazia.")
    if len(raw) > MAX_ARQUIVO:
        raise FotoLoteErro("Foto grande demais.")
    if not _assinatura_imagem_binaria(raw):
        head = raw[:400].lstrip().lower()
        if head.startswith(b"<") or b"<svg" in head or b"<?xml" in head:
            raise FotoLoteErro("SVG não entra.")
    try:
        from PIL import Image
    except Exception as exc:
        raise FotoLoteErro("Não consegui ler a foto.") from exc
    try:
        im = Image.open(io.BytesIO(raw))
        largura, altura = im.size
    except Exception as exc:
        raise FotoLoteErro("Não consegui ler a foto.") from exc
    if largura > MAX_LADO or altura > MAX_LADO or largura * altura > MAX_PIXELS:
        raise FotoLoteErro("Foto grande demais.")
    try:
        im.verify()
        im = Image.open(io.BytesIO(raw))
        im.load()
    except Exception as exc:
        raise FotoLoteErro("Não consegui ler a foto.") from exc
    formato = (im.format or "").upper()
    if formato not in {"JPEG", "PNG", "WEBP"}:
        raise FotoLoteErro("Use JPG, PNG ou WEBP.")
    quadros = getattr(im, "n_frames", 1) or 1
    if quadros > 1 or getattr(im, "is_animated", False):
        raise FotoLoteErro("Foto animada não entra.")
    if (
        formato == "WEBP"
        and _webp_simples(raw)
        and quadros == 1
        and largura <= 1024
        and altura <= 1024
        and len(raw) <= MAX_WEBP_BYTES
    ):
        return raw, "image/webp"
    if im.mode in ("RGBA", "P", "LA"):
        fundo = Image.new("RGB", im.size, (255, 255, 255))
        if im.mode == "P":
            im = im.convert("RGBA")
        if im.mode in ("RGBA", "LA"):
            fundo.paste(im, mask=im.split()[-1])
        else:
            fundo.paste(im)
        im = fundo
    else:
        im = im.convert("RGB")
    im.thumbnail((900, 900), Image.Resampling.LANCZOS)
    buf = io.BytesIO()
    im.save(buf, format="JPEG", quality=78, optimize=True)
    saida = buf.getvalue()
    if not saida or len(saida) > MAX_JPEG_BYTES:
        raise FotoLoteErro("Não consegui ler a foto.")
    return saida, "image/jpeg"


def _miniatura(jpeg: bytes) -> str:
    try:
        from PIL import Image
    except Exception:
        return ""
    im = Image.open(io.BytesIO(jpeg))
    im = im.convert("RGB")
    im.thumbnail((96, 96), Image.Resampling.LANCZOS)
    buf = io.BytesIO()
    im.save(buf, format="JPEG", quality=60, optimize=True)
    return base64.b64encode(buf.getvalue()).decode("ascii")


class _ListaComConta(list):
    ignorados = 0


def _caminho_zip_original(nome: str) -> str:
    """Recusa absoluto e atalho antes de reduzir ao nome do arquivo."""
    bruto = str(nome or "").strip()
    if not bruto:
        return "vazio"
    if bruto.startswith("/") or bruto.startswith("\\") or re.match(r"^[A-Za-z]:", bruto):
        return "absoluto"
    partes = [p for p in bruto.replace("\\", "/").split("/") if p not in ("", ".")]
    if any(p == ".." for p in partes):
        return "subida"
    if len(partes) > MAX_COMPONENTES:
        return "fundo"
    return ""


def _zip_eh_link(info: zipfile.ZipInfo) -> bool:
    modo = (info.external_attr >> 16) & 0o170000
    return modo == 0o120000


def ler_zip(blob: bytes) -> list[tuple[str, bytes]]:
    """Lê o ZIP na memória, sem gravar arquivo no disco e sem extractall."""
    if not blob:
        raise FotoLoteErro("ZIP vazio.")
    if len(blob) > MAX_BYTES:
        raise FotoLoteErro("O ZIP passou de 32 MB.")
    try:
        arquivo = zipfile.ZipFile(io.BytesIO(blob))
    except zipfile.BadZipFile as exc:
        raise FotoLoteErro("ZIP inválido.") from exc
    infos = [i for i in arquivo.infolist() if not i.is_dir()]
    if len(infos) > MAX_ENTRADAS_ZIP:
        raise FotoLoteErro("ZIP com arquivos demais.")
    descompactado = sum(i.file_size for i in infos)
    if descompactado > MAX_DESCOMPACTADO or descompactado > MAX_BYTES * MAX_EXPANSAO:
        raise FotoLoteErro("O ZIP passou de 32 MB.")
    if blob and descompactado > len(blob) * MAX_EXPANSAO:
        raise FotoLoteErro("O ZIP passou de 32 MB.")
    saida: _ListaComConta = _ListaComConta()
    ignorados = 0
    for info in infos:
        if _zip_eh_link(info):
            raise FotoLoteErro("ZIP inválido.")
        motivo = _caminho_zip_original(info.filename)
        if motivo == "absoluto":
            raise FotoLoteErro("ZIP inválido.")
        if motivo:
            ignorados += 1
            continue
        nome = _nome_zip_seguro(info.filename)
        if not nome or not _ext_ok(nome):
            ignorados += 1
            continue
        if info.file_size > MAX_ARQUIVO:
            raise FotoLoteErro(f"{nome} é grande demais.")
        saida.append((nome, arquivo.read(info)))
        if len(saida) > MAX_FOTOS:
            raise FotoLoteErro("No máximo 100 fotos.")
    if not saida:
        raise FotoLoteErro("O ZIP não tem foto JPG, PNG ou WEBP.")
    saida.ignorados = ignorados
    return saida


def _nome_zip_seguro(nome: str) -> str:
    bruto = str(nome or "").replace("\\", "/").strip()
    if _caminho_zip_original(bruto):
        return ""
    if not bruto or bruto.endswith("/"):
        return ""
    partes = [p for p in bruto.split("/") if p not in ("", ".")]
    if any(p == ".." for p in partes):
        return ""
    base = partes[-1] if partes else ""
    if not base or base.startswith(".") or base.upper().startswith("__MACOSX"):
        return ""
    return nome_estavel(base)


def montar_entradas(pares: list[tuple[str, bytes]]) -> list[dict]:
    """Única entrada do lote.

    Pasta, ZIP e planilha entregam (nome estável, bytes). Um pacote de fora,
    inclusive feito por IA, usa este mesmo formato numa fase seguinte — não
    implementada. Não busca imagem na internet e não grava aqui.
    """
    fotos: list[tuple[str, bytes]] = []
    ignorados = 0
    for nome_bruto, raw in pares:
        nome = nome_estavel(nome_bruto)
        if not nome or not _ext_ok(nome):
            ignorados += 1
            continue
        fotos.append((nome, raw))
    if len(fotos) > MAX_FOTOS:
        raise FotoLoteErro("No máximo 100 fotos.")
    total = 0
    entradas = _ListaComConta()
    entradas.ignorados = ignorados
    vistos: dict[str, int] = {}
    shas: dict[str, int] = {}
    preparados = []
    for nome, raw in fotos:
        origem = nome
        chave = nome.casefold()
        vistos[chave] = vistos.get(chave, 0) + 1
        total += len(raw or b"")
        if total > MAX_DESCOMPACTADO:
            raise FotoLoteErro("Passou de 32 MB.")
        sha_original = hashlib.sha256(raw or b"").hexdigest()
        try:
            preparado, mime = validar_imagem(raw)
        except FotoLoteErro as exc:
            nome_db = nome if vistos[chave] == 1 else f"{nome} · repetido {vistos[chave]}"[:180]
            entradas.append(
                {
                    "nome": nome_db,
                    "origem": origem,
                    "erro": exc.mensagem,
                    "jpeg": b"",
                    "mime": "",
                    "miniatura": "",
                    "sha": "",
                    "sha_original": sha_original,
                    "duplicata": vistos[chave] > 1,
                }
            )
            continue
        sha = hashlib.sha256(preparado).hexdigest()
        shas[sha] = shas.get(sha, 0) + 1
        nome_db = nome if vistos[chave] == 1 else f"{nome} · repetido {vistos[chave]}"[:180]
        preparados.append(
            {
                "nome": nome_db,
                "origem": origem,
                "erro": "",
                "jpeg": preparado,
                "mime": mime,
                "miniatura": _miniatura(preparado),
                "sha": sha,
                "sha_original": sha_original,
                "duplicata": vistos[chave] > 1 or shas[sha] > 1,
                "chave_nome": chave,
            }
        )
    nomes_repetidos = {k for k, n in vistos.items() if n > 1}
    shas_repetidos = {s for s, n in shas.items() if n > 1}
    for item in preparados:
        if item["chave_nome"] in nomes_repetidos or item["sha"] in shas_repetidos:
            item["duplicata"] = True
            item["erro"] = "Arquivo repetido. Resolva na prévia antes de gravar."
        entradas.append(item)
    if not entradas:
        raise FotoLoteErro("Nenhuma foto JPG, PNG ou WEBP.")
    return entradas


def ler_upload(arq) -> bytes:
    pedacos = []
    total = 0
    for pedaco in arq.chunks():
        total += len(pedaco)
        if total > MAX_BYTES:
            raise FotoLoteErro("Passou de 32 MB.")
        pedacos.append(pedaco)
    return b"".join(pedacos)


def _ids_associados(prod) -> set[str]:
    ids = set()
    for valor in (getattr(prod, "produto_externo_id", ""), getattr(prod, "erp_produto_id", "")):
        texto = str(valor or "").strip()
        if texto:
            ids.add(texto)
    return ids


def _algum_id_com_foto(ids: set[str], overlays: dict, pid_atual: str, travar: bool = False) -> bool:
    from produtos.models import ProdutoGestaoOverlayAgro

    outros = [i for i in ids if i and i != pid_atual]
    if not outros:
        return False
    faltam = [i for i in outros if i not in overlays]
    if faltam:
        qs = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=faltam)
        if travar:
            qs = qs.select_for_update()
        for ov in qs:
            overlays[ov.produto_externo_id] = ov
    for i in outros:
        ov = overlays.get(i)
        if ov is None:
            continue
        if not isinstance(getattr(ov, "cadastro_extras", None), dict):
            if getattr(ov, "cadastro_extras", None) not in (None, "", {}):
                return True
            continue
        situacao, _motivo = avaliar_galeria(ov.cadastro_extras)
        if situacao != "vazia":
            return True
    return False


def _produtos_categoria(
    categoria: str,
    empresa_id: int | None = None,
    *,
    produto_ids: set[str] | None = None,
) -> list[dict]:
    from produtos.cadastro_overlay_orfao_util import eh_id_overlay_sintetico_validade
    from produtos.catalogo_agro import queryset_catalogo_ativos
    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    cat = str(categoria or "").strip()
    if not cat and produto_ids is None:
        return []
    if produto_ids is None:
        ids = set(
            queryset_catalogo_ativos()
            .filter(categoria__iexact=cat)
            .values_list("produto_externo_id", flat=True)
        )
        ids |= set(
            ProdutoGestaoOverlayAgro.objects.filter(categoria__iexact=cat).values_list(
                "produto_externo_id", flat=True
            )
        )
    else:
        solicitados = {str(x or "").strip() for x in produto_ids if str(x or "").strip()}
        ids = set(
            queryset_catalogo_ativos()
            .filter(produto_externo_id__in=solicitados)
            .values_list("produto_externo_id", flat=True)
        )
    ids = {str(x or "").strip() for x in ids if str(x or "").strip()}
    if not ids:
        return []
    produtos = list(Produto.objects.filter(produto_externo_id__in=list(ids)))
    overlays = {
        ov.produto_externo_id: ov
        for ov in ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id__in=list(ids))
    }
    saida = []
    for prod in produtos:
        pid = str(prod.produto_externo_id or "").strip()
        if not pid or eh_id_overlay_sintetico_validade(pid):
            continue
        if prod.cadastro_inativo or not prod.ativo:
            continue
        ov = overlays.get(pid)
        if ov is not None and ov.ativo_exibicao is False:
            continue
        if empresa_id not in (None, "") and prod.empresa_id not in (None, "", int(empresa_id)):
            continue
        ids_irmaos = _ids_associados(prod)
        if _algum_id_com_foto(ids_irmaos, overlays, pid):
            situacao_irma = "tem"
        else:
            situacao_irma = ""
        cat_ef = (ov.categoria or "").strip() if ov and (ov.categoria or "").strip() else (prod.categoria or "").strip()
        nome = (ov.nome or "").strip() if ov and (ov.nome or "").strip() else (prod.nome or "").strip()
        marca = (ov.marca or "").strip() if ov and (ov.marca or "").strip() else (prod.marca or "").strip()
        codigo = (
            (ov.codigo_nfe or "").strip()
            if ov and (ov.codigo_nfe or "").strip()
            else (prod.codigo_nfe or prod.codigo_interno or "").strip()
        )
        barras = (
            (ov.codigo_barras or "").strip()
            if ov and (ov.codigo_barras or "").strip()
            else (prod.codigo_barras or "").strip()
        )
        peso = (ov.peso_etiqueta or "").strip() if ov else ""
        extras = ov.cadastro_extras if ov and isinstance(ov.cadastro_extras, dict) else {}
        if ov and not isinstance(ov.cadastro_extras, dict) and ov.cadastro_extras not in (None, ""):
            situacao, motivo = "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
        else:
            situacao, motivo = avaliar_galeria(extras if ov else {})
        if situacao == "vazia" and situacao_irma == "tem":
            situacao, motivo = "tem", "Já tem foto em outro código deste produto"
        if cat and cat_ef.casefold() != cat.casefold():
            continue
        saida.append(
            {
                "id": pid,
                "pk": prod.pk,
                "empresa_id": prod.empresa_id,
                "erp_produto_id": str(prod.erp_produto_id or "").strip(),
                "nome": nome,
                "marca": marca,
                "codigo": codigo,
                "codigo_nfe": codigo,
                "codigo_barras": barras,
                "peso": peso,
                "unidade": (ov.unidade or "").strip() if ov and (ov.unidade or "").strip() else (prod.unidade or ""),
                "categoria": cat_ef,
                "situacao": situacao,
                "motivo_foto": motivo,
            }
        )
    saida.sort(key=lambda r: (r["nome"].casefold(), r["id"]))
    return saida


def variantes_busca_catalogo(termo: str) -> list[str]:
    """Consultas alternativas para nome grudado (ex. billydog → billy dog)."""
    bruto = str(termo or "").strip()
    if not bruto:
        return []
    n = unicodedata.normalize("NFKD", bruto)
    n = "".join(ch for ch in n if not unicodedata.combining(ch))
    compacto = re.sub(r"[^a-z0-9]", "", n.casefold())
    ordem = [bruto]
    vistos = {bruto.casefold()}
    if not re.fullmatch(r"[a-z]{5,}", compacto):
        return ordem
    for corte in (round(len(compacto) * 0.6), round(len(compacto) * 0.4)):
        if corte < 3 or len(compacto) - corte < 2:
            continue
        variante = f"{compacto[:corte]} {compacto[corte:]}"
        chave = variante.casefold()
        if chave in vistos:
            continue
        vistos.add(chave)
        ordem.append(variante)
    return ordem


def _row_fotos_lote_de_doc_motor(doc: dict) -> dict:
    """Formata documento do motor unificado para o JSON do ``fotos_lote.js``."""
    from produtos.mongo_index_codigos import INDEX_CODIGOS_CAMPO

    pid = str(doc.get("Id") or doc.get("_id") or doc.get("id") or "").strip()
    codigo_nfe = str(
        doc.get("CodigoNFe") or doc.get("codigo_nfe") or doc.get("codigo_gm") or ""
    ).strip()
    codigo = str(doc.get("Codigo") or doc.get("codigo") or codigo_nfe).strip()
    ix = doc.get(INDEX_CODIGOS_CAMPO) or doc.get("index_codigos") or []
    nome = str(doc.get("Nome") or doc.get("nome") or "").strip()
    marca = str(doc.get("Marca") or doc.get("marca") or "").strip()
    barras = str(
        doc.get("CodigoBarras") or doc.get("codigo_barras") or doc.get("EAN_NFe") or ""
    ).strip()
    busca = str(doc.get("BuscaTexto") or doc.get("busca_texto") or "").strip()
    if not busca:
        busca = " ".join(x for x in (nome, marca, codigo, codigo_nfe, barras) if x)
    return {
        "id": pid,
        "nome": nome,
        "marca": marca,
        "codigo": codigo,
        "codigo_nfe": codigo_nfe or codigo,
        "codigo_gm": codigo_nfe or codigo,
        "codigo_barras": barras,
        "categoria": str(
            doc.get("NomeCategoria") or doc.get("Categoria") or doc.get("categoria") or ""
        ).strip(),
        "busca_texto": busca,
        "index_codigos": list(ix) if isinstance(ix, list) else [],
    }


def _enriquecer_rows_fotos_lote_postgres(rows: list[dict]) -> list[dict]:
    """``busca_texto`` / índices completos vêm do overlay PG — igual Gestão / cadastro."""
    from produtos import catalogo_agro as cat_agro
    from produtos.agro_fonte_config import agro_catalogo_usa_postgres
    from produtos.cadastro_busca_codigo_util import qs_produtos_catalogo_por_ids_externos

    if not rows or not agro_catalogo_usa_postgres():
        return rows
    ids = [str(r.get("id") or "").strip() for r in rows]
    ids = [x for x in ids if x]
    if not ids:
        return rows
    qs = cat_agro.queryset_catalogo_ativos()
    chunk = list(qs_produtos_catalogo_por_ids_externos(qs, ids))
    if not chunk:
        return rows
    by_id = {str(r.get("id") or "").strip(): r for r in cat_agro._rows_de_produtos(chunk)}
    out: list[dict] = []
    for row in rows:
        pid = str(row.get("id") or "").strip()
        out.append(by_id.get(pid, row))
    return out


def buscar_produtos_catalogo(termo: str, *, limit: int = 80) -> list[dict]:
    """Mesmo motor da Gestão / ``api_buscar`` (cadastro) — substring, tokens, GM/EAN."""
    from produtos.busca_filtro_pdv_util import ordenar_rows_api_estilo_pdv
    from produtos.motor_busca_unificado_util import buscar_documentos_unificado
    from produtos.views import obter_conexao_mongo

    lim = max(1, min(int(limit or 80), 300))
    client, db = obter_conexao_mongo()
    achados: list[dict] = []
    vistos: set[str] = set()
    for consulta in variantes_busca_catalogo(termo):
        docs = buscar_documentos_unificado(
            consulta,
            db,
            client,
            limit=lim,
            contexto_cadastro=True,
        )
        for doc in docs:
            row = _row_fotos_lote_de_doc_motor(doc)
            pid = str(row.get("id") or "").strip()
            if not pid or pid in vistos:
                continue
            vistos.add(pid)
            achados.append(row)
            if len(achados) >= lim:
                break
        if len(achados) >= lim:
            break
    if not achados:
        return []
    achados = _enriquecer_rows_fotos_lote_postgres(achados)
    bruto = str(termo or "").strip()
    if bruto:
        from produtos.busca_filtro_pdv_util import filtrar_rows_api_estilo_pdv

        achados = filtrar_rows_api_estilo_pdv(achados, bruto)
        achados = ordenar_rows_api_estilo_pdv(achados, bruto)
    return achados[:lim]


def listar_categorias() -> list[str]:
    from produtos.catalogo_agro import queryset_catalogo_ativos
    from produtos.models import ProdutoGestaoOverlayAgro

    cats = set()
    for valor in queryset_catalogo_ativos().exclude(categoria="").values_list("categoria", flat=True).distinct():
        if str(valor or "").strip():
            cats.add(str(valor).strip())
    for valor in ProdutoGestaoOverlayAgro.objects.exclude(categoria="").values_list("categoria", flat=True).distinct():
        if str(valor or "").strip():
            cats.add(str(valor).strip())
    return sorted(cats, key=str.casefold)


def painel(categoria: str = "", empresa_id: int | None = None) -> dict:
    """Leitura do painel (categorias/lista). Não exige ``agro_pg`` — gravar/receber sim."""
    cat = str(categoria or "").strip()
    produtos = _produtos_categoria(cat, empresa_id=empresa_id) if cat else []
    grava_pg = catalogo_postgres_ligado()
    return {
        "ok": True,
        "ligado": grava_pg,
        "catalogo_grava_postgres": grava_pg,
        "modo_simplificado": fotos_lote_modo_simplificado(),
        "categorias": listar_categorias(),
        "categoria": cat,
        "com_foto": sum(1 for p in produtos if p["situacao"] == "tem"),
        "sem_foto": sum(1 for p in produtos if p["situacao"] == "vazia"),
        "nao_leu": sum(1 for p in produtos if p["situacao"] == "ilegivel"),
        "produtos": [
            {
                "id": p["id"],
                "nome": p["nome"],
                "marca": p["marca"],
                "codigo": p["codigo"],
                "codigo_barras": p.get("codigo_barras") or "",
                "tem_foto": p["situacao"] != "vazia",
                "situacao": p["situacao"],
            }
            for p in produtos
        ],
    }


def _celula_texto(valor: Any) -> str:
    if valor is None:
        return ""
    if isinstance(valor, bool):
        return ""
    if isinstance(valor, int):
        return str(valor)
    if isinstance(valor, float):
        if valor.is_integer():
            return str(int(valor))
        return str(valor).strip()
    return str(valor).strip()


def _nome_sugerido_arquivo(pk: int, pid: str) -> str:
    trecho = hashlib.sha256(str(pid).encode("utf-8")).hexdigest()[:12]
    return f"P-{pk}-{trecho}.webp"


def _payload_vinculo(prod: dict, categoria: str) -> dict:
    return {
        "empresa": prod.get("empresa_id") or 0,
        "pk": prod.get("pk"),
        "pid": str(prod.get("id") or ""),
        "gm": str(prod.get("codigo") or ""),
        "ean": str(prod.get("codigo_barras") or ""),
        "nome": str(prod.get("nome") or ""),
        "marca": str(prod.get("marca") or ""),
        "categoria": categoria,
        "unidade": str(prod.get("unidade") or ""),
        "peso": str(prod.get("peso") or ""),
        "situacao": "vazia" if prod.get("situacao") == "vazia" else "tem",
    }


def _assinar_linha(prod: dict, categoria: str) -> str:
    from django.core.signing import dumps

    return dumps(_payload_vinculo(prod, categoria), salt=SALT_PLANILHA)


def gerar_planilha(categoria: str, empresa_id: int | None = None) -> bytes:
    _exigir_postgres()
    cat = str(categoria or "").strip()
    if not cat:
        raise FotoLoteErro("Escolha a categoria.")
    from openpyxl import Workbook

    produtos = _produtos_categoria(cat, empresa_id=empresa_id)
    wb = Workbook()
    ws = wb.active
    ws.title = "Fotos"
    ws["A1"] = ASSINATURA
    ws["B1"] = AVISO_PLANILHA
    ws["C1"] = "Só preencha Arquivo. Não altera preço nem estoque."
    for col, titulo in enumerate(COLUNAS_PLANILHA, 1):
        ws.cell(2, col, titulo)
    for i, prod in enumerate(produtos, 3):
        situacao = "Com foto" if prod["situacao"] != "vazia" else "Sem foto"
        valores = [
            str(prod["id"]),
            str(prod.get("codigo") or ""),
            str(prod.get("codigo_barras") or ""),
            prod["nome"],
            prod.get("marca") or "",
            cat,
            str(prod.get("unidade") or ""),
            str(prod.get("peso") or ""),
            situacao,
            _nome_sugerido_arquivo(int(prod["pk"]), str(prod["id"])),
            "",
            _assinar_linha(prod, cat),
        ]
        for col, valor in enumerate(valores, 1):
            cel = ws.cell(i, col, valor)
            if col in (1, 2, 3, 11):
                cel.number_format = "@"
    ultima = max(2, 2 + len(produtos))
    ws.auto_filter.ref = f"A2:L{ultima}"
    ws.freeze_panes = "A3"
    ws.column_dimensions["A"].width = 28
    ws.column_dimensions["K"].width = 36
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _planilha_rejeitada(mensagem: str) -> None:
    raise FotoLoteErro(
        mensagem
        or "Esta planilha não é a de fotos. Baixe a planilha desta tela. Ela não altera preço nem estoque."
    )


def ler_planilha(blob: bytes) -> dict[str, str]:
    """Só a coluna Arquivo. O vínculo assinado é revalidado. Não é atualização comercial."""
    if not blob:
        raise FotoLoteErro("Planilha vazia.")
    from django.core.signing import BadSignature, SignatureExpired, loads
    from openpyxl import load_workbook

    try:
        wb = load_workbook(io.BytesIO(blob), read_only=False, data_only=False)
    except Exception as exc:
        raise FotoLoteErro("Não consegui abrir a planilha.") from exc
    if list(wb.sheetnames) != ["Fotos"]:
        _planilha_rejeitada(
            "Esta planilha não é a de fotos. Baixe a planilha desta tela. Ela não altera preço nem estoque."
        )
    ws = wb["Fotos"]
    if _celula_texto(ws["A1"].value) != ASSINATURA or AVISO_PLANILHA not in _celula_texto(ws["B1"].value):
        _planilha_rejeitada(
            "Esta planilha não é a de fotos. Baixe a planilha desta tela. Ela não altera preço nem estoque."
        )
    cab = [_celula_texto(ws.cell(2, col).value) for col in range(1, len(COLUNAS_PLANILHA) + 1)]
    if cab != COLUNAS_PLANILHA:
        _planilha_rejeitada("A planilha de fotos foi alterada. Baixe de novo nesta tela.")
    mapa: dict[str, str] = {}
    vistos_pid: set[str] = set()
    vistos_arq: set[str] = set()
    for linha in ws.iter_rows(min_row=3, max_col=len(COLUNAS_PLANILHA)):
        if any(getattr(cel, "data_type", "") == "f" for cel in linha):
            _planilha_rejeitada("A planilha de fotos não aceita fórmula.")
        textos = [_celula_texto(cel.value) for cel in linha]
        if not any(textos):
            continue
        if any(t.startswith("=") or t.startswith("[") for t in textos):
            _planilha_rejeitada("A planilha de fotos não aceita fórmula.")
        pid, gm, ean, nome, marca, categoria, unidade, peso, situacao, _sugerido, arquivo, vinculo = textos
        arq = nome_estavel(arquivo)
        if not vinculo and not arq:
            _planilha_rejeitada("A planilha de fotos foi alterada. Baixe de novo nesta tela.")
        if not vinculo:
            _planilha_rejeitada("A planilha de fotos foi alterada. Baixe de novo nesta tela.")
        try:
            dados = loads(vinculo, salt=SALT_PLANILHA, max_age=VALIDADE_PLANILHA_S)
        except SignatureExpired:
            _planilha_rejeitada("A planilha de fotos venceu. Baixe de novo nesta tela.")
        except BadSignature:
            _planilha_rejeitada("A planilha de fotos foi alterada. Baixe de novo nesta tela.")
        if not isinstance(dados, dict):
            _planilha_rejeitada("A planilha de fotos foi alterada. Baixe de novo nesta tela.")
        if str(dados.get("pid") or "") != pid or str(dados.get("gm") or "") != gm:
            _planilha_rejeitada("A planilha de fotos foi alterada. Baixe de novo nesta tela.")
        if not _produto_ainda_bate(dados, pid, gm, ean, nome, marca, categoria, unidade, peso, situacao):
            _planilha_rejeitada("A planilha de fotos não bate mais com o cadastro. Baixe de novo.")
        if not arq:
            continue
        chave = arq.casefold()
        if chave in vistos_arq or pid in vistos_pid:
            _planilha_rejeitada("A planilha de fotos tem produto ou arquivo repetido.")
        vistos_arq.add(chave)
        vistos_pid.add(pid)
        mapa[chave] = pid
    return mapa


def _produto_ainda_bate(dados: dict, pid, gm, ean, nome, marca, categoria, unidade, peso, situacao) -> bool:
    from produtos.models import Produto

    esperado = {
        "pid": pid,
        "gm": gm,
        "ean": ean,
        "nome": nome,
        "marca": marca,
        "categoria": categoria,
        "unidade": unidade,
        "peso": peso,
        "situacao": "vazia" if situacao == "Sem foto" else "tem" if situacao == "Com foto" else situacao,
    }
    for chave in ("pid", "gm", "ean", "nome", "marca", "categoria", "unidade", "peso"):
        if str(dados.get(chave) or "") != str(esperado[chave] or ""):
            return False
    if str(dados.get("situacao") or "") != esperado["situacao"] and str(dados.get("situacao") or "") not in {"", esperado["situacao"]}:
        if str(dados.get("situacao") or "") != esperado["situacao"]:
            return False
    pk = dados.get("pk")
    try:
        prod = Produto.objects.get(pk=pk)
    except (Produto.DoesNotExist, ValueError, TypeError):
        return False
    if str(prod.produto_externo_id or "") != pid:
        return False
    if (dados.get("empresa") or 0) != (prod.empresa_id or 0):
        return False
    from produtos.models import ProdutoGestaoOverlayAgro

    ov = ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=pid).first()
    nome = (ov.nome or "").strip() if ov and (ov.nome or "").strip() else (prod.nome or "").strip()
    marca = (ov.marca or "").strip() if ov and (ov.marca or "").strip() else (prod.marca or "").strip()
    unidade = (ov.unidade or "").strip() if ov and (ov.unidade or "").strip() else (prod.unidade or "")
    peso = (ov.peso_etiqueta or "").strip() if ov else ""
    codigo = (
        (ov.codigo_nfe or "").strip()
        if ov and (ov.codigo_nfe or "").strip()
        else (prod.codigo_nfe or prod.codigo_interno or "").strip()
    )
    barras = (
        (ov.codigo_barras or "").strip()
        if ov and (ov.codigo_barras or "").strip()
        else (prod.codigo_barras or "").strip()
    )
    atual = {
        "gm": codigo,
        "ean": barras,
        "nome": nome,
        "marca": marca,
        "unidade": str(unidade or ""),
        "peso": peso,
    }
    for chave, valor in atual.items():
        if str(dados.get(chave) or "") != str(valor or ""):
            return False
    return True


def _item_publico(item) -> dict:
    conf = item.confirmacao if isinstance(getattr(item, "confirmacao", None), dict) else {}
    return {
        "id": item.id,
        "arquivo": item.nome_arquivo,
        "produto_id": item.produto_externo_id,
        "produto_nome": conf.get("nome") or "",
        "marca": conf.get("marca") or "",
        "codigo": conf.get("gm") or "",
        "ean": conf.get("ean") or "",
        "peso": conf.get("peso") or "",
        "unidade": conf.get("unidade") or "",
        "categoria": conf.get("categoria") or "",
        "situacao_galeria": conf.get("situacao") or "",
        "status": item.status,
        "motivo": item.motivo,
        "confianca": item.confianca,
        "marcado": False,
        "miniatura": f"data:image/jpeg;base64,{item.miniatura_b64}" if item.miniatura_b64 else "",
    }


def _fase_diferente(arquivo: str, prod: dict) -> bool:
    do_arquivo = fases(arquivo)
    do_produto = fases(_texto_nome_peso(prod))
    return bool(do_arquivo and do_produto and do_arquivo != do_produto)


def _peso_diferente(arquivo: str, prod: dict) -> bool:
    do_arquivo = pesos_explicitos(arquivo)
    do_produto = pesos_explicitos(_texto_nome_peso(prod))
    if not do_arquivo and not do_produto:
        return False
    return do_arquivo != do_produto


def _motivo_conflito(arquivo: str, prod: dict) -> str:
    if _fase_diferente(arquivo, prod):
        return "O arquivo e o produto não são a mesma fase. Confira antes de gravar."
    if _peso_diferente(arquivo, prod):
        return "O peso do arquivo não é o do produto. Confira antes de gravar."
    return ""


def _confirmacao_de(prod: dict | None, entrada: dict, categoria: str) -> dict:
    base = prod or {}
    return {
        "produto_id": str(base.get("id") or ""),
        "pk": base.get("pk"),
        "empresa_id": base.get("empresa_id"),
        "erp_produto_id": str(base.get("erp_produto_id") or ""),
        "nome": str(base.get("nome") or ""),
        "marca": str(base.get("marca") or ""),
        "gm": str(base.get("codigo") or ""),
        "ean": str(base.get("codigo_barras") or ""),
        "peso": str(base.get("peso") or ""),
        "unidade": str(base.get("unidade") or ""),
        "categoria": categoria,
        "situacao": str(base.get("situacao") or ""),
        "sha": str(entrada.get("sha") or ""),
        "sha_original": str(entrada.get("sha_original") or ""),
        "mime": str(entrada.get("mime") or ""),
    }


def criar_lote(*, categoria: str, pares: list[tuple[str, bytes]], mapa_planilha: dict[str, str] | None, usuario, ignorados_extra: int = 0, operador_user_id: int | None = None, empresa_id: int | None = None) -> dict:
    _exigir_postgres()
    cat = str(categoria or "").strip()
    if not cat:
        raise FotoLoteErro("Escolha a categoria.")
    simples = fotos_lote_modo_simplificado()
    if simples and mapa_planilha:
        raise FotoLoteErro(
            "Planilha desligada nesta versão. Use pasta, fotos ou ZIP e escolha o produto na lista."
        )
    entradas = montar_entradas(pares)
    ignorados = int(getattr(entradas, "ignorados", 0) or 0) + int(ignorados_extra or 0)
    produtos = _produtos_categoria(cat, empresa_id=empresa_id)
    por_id = {p["id"]: p for p in produtos}
    from produtos.models import FotoLoteAgro, FotoLoteEventoAgro, FotoLoteItemAgro

    mapa = mapa_planilha or {}
    ligacao: dict[int, str] = {}
    achados: set[str] = set()
    livres = list(range(len(entradas)))
    for arq, pid in mapa.items():
        nomes_livres = [entradas[i].get("origem") or entradas[i]["nome"] for i in livres]
        escolhido = casar_arquivo(arq, nomes_livres)
        if not escolhido:
            continue
        pos = nomes_livres.index(escolhido)
        idx = livres.pop(pos)
        ligacao[idx] = str(pid or "").strip()
        achados.add(arq)
    sem_planilha = {
        "produto_id": "",
        "status": "revisar",
        "motivo": "Não está na planilha",
        "confianca": "",
    }
    with transaction.atomic():
        reais = {p.get("empresa_id") for p in produtos if p.get("empresa_id") not in (None, "")}
        empresa_lote = empresa_id
        if empresa_lote is None and len(reais) > 1:
            raise FotoLoteErro("Esta categoria mistura empresas. Não gravei.")
        if empresa_lote is None and len(reais) == 1:
            empresa_lote = next(iter(reais))
        lote = FotoLoteAgro.objects.create(
            categoria=cat,
            usuario=usuario if getattr(usuario, "is_authenticated", False) else None,
            operador_user_id=operador_user_id,
            empresa_id=empresa_lote,
            expira_em=timezone.now() + timedelta(minutes=PREVIEW_MINUTOS),
        )
        for idx, entrada in enumerate(entradas):
            if entrada.get("duplicata"):
                FotoLoteItemAgro.objects.create(
                    lote=lote,
                    nome_arquivo=entrada["nome"],
                    status="duplicata",
                    motivo=(entrada.get("erro") or "Arquivo repetido. Resolva na prévia antes de gravar.")[:200],
                    sha_original=entrada.get("sha_original") or "",
                    imagem_sha="",
                )
                continue
            if entrada["erro"]:
                FotoLoteItemAgro.objects.create(
                    lote=lote,
                    nome_arquivo=entrada["nome"],
                    status="bloqueado",
                    motivo=entrada["erro"][:200],
                    sha_original=entrada.get("sha_original") or "",
                )
                continue
            pid_plan = ligacao.get(idx) or ""
            if simples:
                sug = _item_escolha_manual()
            elif pid_plan:
                sug = _sugerir_planilha(pid_plan, por_id)
                conflito = _motivo_conflito(entrada["nome"], por_id.get(pid_plan) or {})
                if sug.get("status") == "sugerido" and conflito:
                    sug = dict(sug)
                    sug["status"] = "revisar"
                    sug["motivo"] = conflito
            elif mapa:
                sug = sem_planilha
            else:
                sug = sugerir_produto(entrada["nome"], produtos)
            prod_conf = por_id.get(sug.get("produto_id") or "") or por_id.get(pid_plan) or {}
            FotoLoteItemAgro.objects.create(
                lote=lote,
                nome_arquivo=entrada["nome"],
                produto_externo_id=sug.get("produto_id") or "",
                produto_pk=prod_conf.get("pk"),
                status=sug.get("status") or "revisar",
                motivo=(sug.get("motivo") or "")[:200],
                confianca=sug.get("confianca") or "",
                imagem=entrada["jpeg"] or None,
                imagem_sha=entrada["sha"],
                sha_original=entrada.get("sha_original") or "",
                miniatura_b64=entrada["miniatura"],
                confirmacao=_confirmacao_de(prod_conf if sug.get("produto_id") else prod_conf, entrada, cat),
            )
        if not simples:
            for arq in mapa:
                if arq in achados:
                    continue
                FotoLoteItemAgro.objects.create(
                    lote=lote,
                    nome_arquivo=str(arq)[:180],
                    status="revisar",
                    motivo="Arquivo não veio",
                )
        FotoLoteEventoAgro.objects.create(
            lote=lote,
            tipo="recebeu",
            detalhe={"n": lote.itens.count(), "categoria": cat, "modo_simplificado": simples},
            usuario=lote.usuario,
        )
        if not simples:
            from collections import Counter

            contagem = Counter(
                pid for pid in lote.itens.filter(status="sugerido").values_list("produto_externo_id", flat=True) if pid
            )
            iguais = [pid for pid, n in contagem.items() if n > 1]
            if iguais:
                lote.itens.filter(produto_externo_id__in=iguais, status="sugerido").update(
                    status="revisar",
                    motivo="Duas fotos para o mesmo produto. Escolha uma.",
                )
    itens = [_item_publico(it) for it in lote.itens.order_by("id")]
    return {
        "ok": True,
        "lote_id": lote.id,
        "categoria": cat,
        "itens": itens,
        "gravado": False,
        "ignorados": ignorados,
    }


def _sugerir_planilha(pid: str, por_id: dict[str, dict]) -> dict:
    from produtos.cadastro_overlay_orfao_util import eh_id_overlay_sintetico_validade

    pid = str(pid or "").strip()
    if eh_id_overlay_sintetico_validade(pid):
        return {"produto_id": "", "status": "revisar", "motivo": "Esse código não é ficha de produto", "confianca": ""}
    prod = por_id.get(pid)
    if prod is None:
        return {"produto_id": "", "status": "revisar", "motivo": "Não está nesta categoria", "confianca": ""}
    if prod["situacao"] != "vazia":
        motivo = prod["motivo_foto"] or "Já tem foto"
        nome = str(prod.get("nome") or "").strip()
        if nome:
            motivo = f"{motivo} — {nome}"
        return {
            "produto_id": "",
            "status": "ja_tem" if prod["situacao"] == "tem" else "bloqueado",
            "motivo": motivo,
            "confianca": "",
        }
    return {
        "produto_id": pid,
        "status": "sugerido",
        "motivo": "Veio da planilha — confira e grave",
        "confianca": "planilha",
    }


def _sha_b64(b64: str) -> str:
    return hashlib.sha256(str(b64 or "").encode("ascii", errors="ignore")).hexdigest()


def _xmin_linha(modelo, pk: int) -> str:
    from django.db import connection

    if connection.vendor != "postgresql" or not pk:
        return ""
    tabela = modelo._meta.db_table
    with connection.cursor() as cursor:
        cursor.execute(f"SELECT xmin::text FROM {tabela} WHERE id = %s", [pk])
        linha = cursor.fetchone()
    return str(linha[0]) if linha else ""


def _nome_efetivo(prod, ov) -> str:
    if ov is not None and (ov.nome or "").strip():
        return (ov.nome or "").strip()
    return (prod.nome or "").strip()


def _campo_efetivo(prod, ov, campo: str) -> str:
    if campo == "nome":
        return _nome_efetivo(prod, ov)
    if campo == "marca":
        if ov is not None and (ov.marca or "").strip():
            return (ov.marca or "").strip()
        return (prod.marca or "").strip()
    if campo == "categoria":
        if ov is not None and (ov.categoria or "").strip():
            return (ov.categoria or "").strip()
        return (prod.categoria or "").strip()
    if campo == "unidade":
        if ov is not None and (ov.unidade or "").strip():
            return (ov.unidade or "").strip()
        return str(prod.unidade or "")
    if campo == "peso":
        return (ov.peso_etiqueta or "").strip() if ov is not None else ""
    if campo == "gm":
        if ov is not None and (ov.codigo_nfe or "").strip():
            return (ov.codigo_nfe or "").strip()
        return (prod.codigo_nfe or prod.codigo_interno or "").strip()
    if campo == "ean":
        if ov is not None and (ov.codigo_barras or "").strip():
            return (ov.codigo_barras or "").strip()
        return (prod.codigo_barras or "").strip()
    return ""


def _ficha_mudou(prod, ov, conf: dict) -> str:
    """Recusa se peso, código ou nome mudaram depois da conferência. Não cria ficha."""
    if not conf:
        return ""
    pares = (
        ("nome", "O nome mudou depois da conferência"),
        ("marca", "A marca mudou depois da conferência"),
        ("categoria", "A categoria mudou depois da conferência"),
        ("unidade", "A unidade mudou depois da conferência"),
        ("peso", "O peso mudou depois da conferência"),
        ("gm", "O código mudou depois da conferência"),
        ("ean", "O código de barras mudou depois da conferência"),
    )
    for campo, mensagem in pares:
        if campo not in conf and campo not in ("nome",):
            continue
        if campo == "nome" and not conf.get("nome"):
            continue
        if str(conf.get(campo) or "") != _campo_efetivo(prod, ov, campo):
            return mensagem
    return ""


def _gravar_um(pid: str, blob: bytes, mime: str, usuario, confirmacao: dict | None = None) -> tuple[str, str, dict]:
    from produtos.cadastro_overlay_orfao_util import eh_id_overlay_sintetico_validade
    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    pid = str(pid or "").strip()
    if not pid or len(pid) > 64 or eh_id_overlay_sintetico_validade(pid):
        return "bloqueado", "Esse código não é ficha de produto", {}
    conf = confirmacao if isinstance(confirmacao, dict) else {}
    digest = hashlib.sha256(blob).hexdigest()
    if conf.get("sha") and conf.get("sha") != digest:
        return "bloqueado", "A foto mudou depois da conferência", {}
    _ponto_concorrencia()
    travados = list(Produto.objects.select_for_update().filter(produto_externo_id=pid))
    if len(travados) != 1:
        return "bloqueado", "Produto não está no Agro" if not travados else "Cadastro ambíguo — ficou de fora", {}
    prod = travados[0]
    if prod.cadastro_inativo or not prod.ativo:
        return "bloqueado", "Cadastro inativo — ficou de fora", {}
    if conf.get("pk") and int(conf["pk"]) != int(prod.pk):
        return "bloqueado", "A ficha mudou depois da conferência", {}
    if conf.get("empresa_id") not in (None, "") and conf.get("empresa_id") != prod.empresa_id:
        return "bloqueado", "Este produto é de outra empresa", {}
    ov = ProdutoGestaoOverlayAgro.objects.select_for_update().filter(produto_externo_id=pid).first()
    if ov is not None and ov.ativo_exibicao is False:
        return "bloqueado", "Cadastro oculto — ficou de fora", {}
    mudou = _ficha_mudou(prod, ov, conf)
    if mudou:
        return "bloqueado", mudou, {}
    irmaos = _ids_associados(prod)
    if _algum_id_com_foto(irmaos, {pid: ov} if ov is not None else {}, pid, travar=True):
        return "pulado", "Já tem foto em outro código deste produto", {}
    if ov is not None:
        bruto_antes = ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else {}
        if avaliar_galeria(bruto_antes)[0] != "vazia":
            return "pulado", avaliar_galeria(bruto_antes)[1] or "Já tem foto", {}
    if ov is None:
        try:
            with transaction.atomic():
                ov = ProdutoGestaoOverlayAgro.objects.create(
                    produto_externo_id=pid,
                    usuario=usuario if getattr(usuario, "is_authenticated", False) else None,
                )
        except IntegrityError:
            ov = ProdutoGestaoOverlayAgro.objects.select_for_update().get(produto_externo_id=pid)
        else:
            ov = ProdutoGestaoOverlayAgro.objects.select_for_update().get(pk=ov.pk)
    if not isinstance(ov.cadastro_extras, dict) and ov.cadastro_extras not in (None, "", {}):
        return "bloqueado", "Cadastro da foto não deu para ler — ficou de fora", {}
    bruto = ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else {}
    situacao, motivo = avaliar_galeria(bruto)
    if situacao != "vazia":
        return "pulado", motivo or "Já tem foto", {}
    ex = dict(bruto)
    delivery_existia = "delivery" in ex
    delivery = ex.get("delivery")
    chaves_antes = {}
    if delivery is None:
        delivery = {}
    elif isinstance(delivery, dict):
        delivery = dict(delivery)
        for chave in _CHAVES_FOTO:
            if chave in delivery:
                chaves_antes[chave] = delivery[chave]
    else:
        return "bloqueado", "Cadastro da foto não deu para ler — ficou de fora", {}
    b64 = base64.b64encode(blob).decode("ascii")
    mime_final = mime if mime in {"image/jpeg", "image/webp", "image/png"} else "image/jpeg"
    delivery["imagem_base64"] = b64
    delivery["imagem_mime"] = mime_final
    ex["delivery"] = delivery
    ov.cadastro_extras = ex
    ov.save(update_fields=["cadastro_extras", "atualizado_em"])
    ov.refresh_from_db()
    recibo = {
        "produto_pk": prod.pk,
        "produto_externo_id": pid,
        "empresa_id": prod.empresa_id,
        "overlay_pk": ov.pk,
        "delivery_existia": delivery_existia,
        "chaves_antes": chaves_antes,
        "chaves_gravadas": ["imagem_base64", "imagem_mime"],
        "nome_depois": _nome_efetivo(prod, ov),
        "sha_inserido": _sha_b64(b64),
        "mime": mime_final,
        "xmin": _xmin_linha(ProdutoGestaoOverlayAgro, ov.pk),
        "atualizado_em": ov.atualizado_em.isoformat() if ov.atualizado_em else "",
    }
    return "gravado", recibo["sha_inserido"], recibo


def _digest_escolhas(lote, escolhas: list[dict]) -> str:
    itens = []
    for escolha in escolhas:
        if not isinstance(escolha, dict):
            continue
        try:
            item_id = int(escolha.get("id") or 0)
        except (TypeError, ValueError):
            item_id = 0
        itens.append({"id": item_id, "produto_id": str(escolha.get("produto_id") or "").strip()})
    itens.sort(key=lambda row: (row["id"], row["produto_id"]))
    shas = [str(s or "") for s in lote.itens.order_by("id").values_list("imagem_sha", flat=True)]
    return hashlib.sha256(
        json.dumps({"itens": itens, "shas": shas}, sort_keys=True).encode("utf-8")
    ).hexdigest()


def _lote_do_operador(lote, operador_user_id, empresa_id):
    if operador_user_id:
        if not lote.operador_user_id or int(operador_user_id) != int(lote.operador_user_id):
            raise FotoLoteErro("Lote não encontrado.", 404)
    if empresa_id not in (None, "") and lote.empresa_id not in (None, "") and int(empresa_id) != int(lote.empresa_id):
        raise FotoLoteErro("Lote não encontrado.", 404)


def escolher_produto(*, lote_id: int, item_id: int, produto_id: str, usuario, operador_user_id: int | None = None, empresa_id: int | None = None) -> dict:
    """O operador escolhe o produto na mão. A gravação continua exigindo essa escolha."""
    _exigir_postgres()
    from produtos.models import FotoLoteAgro

    pid = str(produto_id or "").strip()
    if not pid or len(pid) > 64:
        raise FotoLoteErro("Escolha o produto na lista.")
    with transaction.atomic():
        lote = FotoLoteAgro.objects.select_for_update().filter(pk=lote_id).first()
        if lote is None:
            raise FotoLoteErro("Lote não encontrado.", 404)
        _lote_do_operador(lote, operador_user_id, empresa_id)
        if (lote.resultado or {}).get("fechado"):
            raise FotoLoteErro("Este lote já foi gravado.")
        item = lote.itens.select_for_update().filter(pk=item_id).first()
        if item is None or not item.imagem or item.status in {"bloqueado", "duplicata", "gravado"}:
            raise FotoLoteErro("Esta foto não pode trocar de produto.")
        produtos = {
            p["id"]: p
            for p in _produtos_categoria(
                "",
                empresa_id=lote.empresa_id or empresa_id,
                produto_ids={pid},
            )
        }
        prod = produtos.get(pid)
        if prod is None:
            raise FotoLoteErro("Esse produto não está no catálogo ativo desta loja.")
        if prod.get("situacao") != "vazia":
            raise FotoLoteErro("Esse produto já tem foto.")
        if lote.empresa_id not in (None, "") and prod.get("empresa_id") not in (None, "", lote.empresa_id):
            raise FotoLoteErro("Esse produto é de outra empresa.")
        item.produto_externo_id = pid
        item.produto_pk = prod.get("pk")
        item.status = "sugerido"
        item.confianca = "manual"
        item.motivo = "Escolhido na mão. Confira e grave."
        item.confirmacao = _confirmacao_de(prod, {
            "sha": item.imagem_sha,
            "sha_original": item.sha_original,
            "mime": (item.confirmacao or {}).get("mime") if isinstance(item.confirmacao, dict) else "",
        }, str(prod.get("categoria") or lote.categoria))
        item.save()
        if lote.chave_gravacao and not (lote.resultado or {}).get("fechado"):
            lote.chave_gravacao = None
            lote.conteudo_sha = ""
            lote.save(update_fields=["chave_gravacao", "conteudo_sha", "atualizado_em"])
    return {"ok": True, "item": _item_publico(item)}


def gravar_lote(*, lote_id: int, chave: str, escolhas: list[dict], usuario, operador_user_id: int | None = None, empresa_id: int | None = None) -> dict:
    """Grava só o destino conferido no servidor, um item por vez."""
    _exigir_postgres()
    import time

    chave = str(chave or "").strip()[:64]
    if not chave:
        raise FotoLoteErro("Confirme de novo para gravar.")
    from produtos.models import FotoLoteAgro, FotoLoteEventoAgro

    escolhas_ok = [
        e for e in (escolhas or [])
        if isinstance(e, dict) and str(e.get("produto_id") or "").strip()
    ]
    if not escolhas_ok:
        raise FotoLoteErro("Marque quem vai receber a foto.")
    with transaction.atomic():
        lote = FotoLoteAgro.objects.select_for_update().filter(pk=lote_id).first()
        if lote is None:
            raise FotoLoteErro("Lote não encontrado.", 404)
        _lote_do_operador(lote, operador_user_id, empresa_id)
        if lote.status == FotoLoteAgro.Status.DESFEITO:
            raise FotoLoteErro("Este lote já foi desfeito.")
        if lote.expira_em and timezone.now() > lote.expira_em and not lote.chave_gravacao:
            raise FotoLoteErro("A conferência venceu. Confira de novo.")
        digest = _digest_escolhas(lote, escolhas_ok)
        resultado_atual = dict(lote.resultado or {})
        if lote.chave_gravacao:
            if lote.conteudo_sha and lote.conteudo_sha != digest:
                raise FotoLoteErro("Esta confirmação já foi usada com outro conteúdo.", 409)
            if resultado_atual.get("fechado"):
                pronto = dict(resultado_atual or {"ok": True})
                pronto["repetido"] = True
                return pronto
            proc = resultado_atual.get("processando_em") or ""
            fresco = False
            if proc:
                try:
                    quando = datetime.fromisoformat(proc)
                    if timezone.is_naive(quando):
                        quando = timezone.make_aware(quando, timezone.get_current_timezone())
                    fresco = (timezone.now() - quando).total_seconds() < 20
                except (TypeError, ValueError):
                    fresco = False
            if fresco:
                em_andamento = True
            else:
                em_andamento = False
                resultado_atual["processando_em"] = timezone.now().isoformat()
                lote.resultado = resultado_atual
                lote.save(update_fields=["resultado", "atualizado_em"])
        else:
            em_andamento = False
            lote.chave_gravacao = chave
            lote.conteudo_sha = digest
            resultado_atual["processando_em"] = timezone.now().isoformat()
            lote.resultado = resultado_atual
            try:
                lote.save(update_fields=["chave_gravacao", "conteudo_sha", "resultado", "atualizado_em"])
            except IntegrityError as exc:
                raise FotoLoteErro("Não deu para usar esta confirmação.", 409) from exc
    if em_andamento:
        retomou = False
        for _ in range(80):
            time.sleep(0.05)
            lote = FotoLoteAgro.objects.filter(pk=lote_id).first()
            res = (lote.resultado or {}) if lote else {}
            if res.get("fechado"):
                pronto = dict(res)
                pronto["repetido"] = True
                return pronto
            if not res.get("processando_em"):
                retomou = True
                break
        if not retomou:
            raise FotoLoteErro("Requisição em processamento.", 409)
        with transaction.atomic():
            lote = FotoLoteAgro.objects.select_for_update().get(pk=lote_id)
            if (lote.resultado or {}).get("fechado"):
                pronto = dict(lote.resultado)
                pronto["repetido"] = True
                return pronto
            res = dict(lote.resultado or {})
            res["processando_em"] = timezone.now().isoformat()
            lote.resultado = res
            lote.save(update_fields=["resultado", "atualizado_em"])
    produtos = {
        p["id"]: p
        for p in _produtos_categoria(
            "",
            empresa_id=lote.empresa_id,
            produto_ids={
                str(e.get("produto_id") or "").strip()
                for e in escolhas_ok
                if str(e.get("produto_id") or "").strip()
            },
        )
    }
    gravados = []
    pulados = []
    vistos_pid: set[str] = set()
    pedidos = [str(e.get("produto_id") or "").strip() for e in escolhas_ok]
    repetidos_pid = {pid for pid in pedidos if pid and pedidos.count(pid) > 1}
    incompleto = False
    for escolha in escolhas_ok:
        try:
            item_id = int(escolha.get("id") or 0)
        except (TypeError, ValueError):
            continue
        pid_pedido = str(escolha.get("produto_id") or "").strip()
        try:
            with transaction.atomic():
                item = lote.itens.select_for_update().filter(pk=item_id).first()
                prod = produtos.get(pid_pedido)
                nome_prod = (prod.get("nome") if prod else "") or ""
                if item is not None and item.status == "gravado":
                    vistos_pid.add(pid_pedido)
                    gravados.append({
                        "id": item.id,
                        "produto_id": pid_pedido,
                        "produto": nome_prod,
                        "arquivo": item.nome_arquivo,
                    })
                    continue
                if item is None or not item.imagem or item.status in {"bloqueado", "duplicata"}:
                    pulados.append({
                        "id": item_id,
                        "arquivo": item.nome_arquivo if item is not None else "",
                        "produto": nome_prod,
                        "motivo": "Foto não encontrada" if item is None or item.status != "duplicata" else "Arquivo repetido",
                    })
                    continue
                congelado = str(item.produto_externo_id or "").strip()
                if pid_pedido in repetidos_pid:
                    pulados.append({
                        "id": item.id,
                        "arquivo": item.nome_arquivo,
                        "produto": nome_prod,
                        "motivo": "Duas fotos para o mesmo produto. Escolha uma.",
                    })
                    continue
                if (
                    lote.empresa_id not in (None, "")
                    and prod is not None
                    and prod.get("empresa_id") not in (None, "", lote.empresa_id)
                ):
                    pulados.append({
                        "id": item.id,
                        "arquivo": item.nome_arquivo,
                        "produto": nome_prod,
                        "motivo": "Este produto é de outra empresa",
                    })
                    continue
                if not pid_pedido or len(pid_pedido) > 64 or pid_pedido != congelado:
                    pulados.append({
                        "id": item.id,
                        "arquivo": item.nome_arquivo,
                        "produto": nome_prod,
                        "motivo": "O destino não é o da conferência",
                    })
                    continue
                if pid_pedido in vistos_pid:
                    pulados.append({
                        "id": item.id,
                        "arquivo": item.nome_arquivo,
                        "produto": nome_prod,
                        "motivo": "Foto repetida no mesmo produto",
                    })
                    continue
                if prod is None:
                    pulados.append({
                        "id": item.id,
                        "arquivo": item.nome_arquivo,
                        "produto": "",
                        "motivo": "Produto não está no catálogo ativo desta loja",
                    })
                    continue
                mime = "image/jpeg"
                conf = item.confirmacao if isinstance(item.confirmacao, dict) else {}
                if str(conf.get("mime") or "") == "image/webp":
                    mime = "image/webp"
                status, info, recibo = _gravar_um(pid_pedido, bytes(item.imagem), mime, usuario, conf)
                if status == "gravado":
                    vistos_pid.add(pid_pedido)
                    item.produto_externo_id = pid_pedido
                    item.status = "gravado"
                    item.gravado_sha = info
                    item.motivo = "Foto gravada"
                    item.imagem = None
                    item.recibo = recibo
                    item.save(update_fields=["produto_externo_id", "status", "gravado_sha", "motivo", "imagem", "recibo"])
                    FotoLoteEventoAgro.objects.create(
                        lote=lote,
                        tipo="gravou_item",
                        detalhe={"produto_id": pid_pedido, "item": item.id, "sha": info},
                        usuario=usuario if getattr(usuario, "is_authenticated", False) else None,
                    )
                    gravados.append({
                        "id": item.id,
                        "produto_id": pid_pedido,
                        "produto": nome_prod,
                        "arquivo": item.nome_arquivo,
                    })
                else:
                    item.status = "pulado"
                    item.motivo = info[:200]
                    item.save(update_fields=["status", "motivo"])
                    pulados.append({
                        "id": item.id,
                        "arquivo": item.nome_arquivo,
                        "produto": nome_prod,
                        "motivo": info,
                    })
        except FotoLoteErro:
            raise
        except Exception:
            pulados.append({
                "id": item_id,
                "arquivo": "",
                "produto": "",
                "motivo": "Não gravei este item.",
            })
            incompleto = True
            break
    resultado = {
        "ok": True,
        "lote_id": lote.id,
        "gravados": len(gravados),
        "pulados": len(pulados),
        "itens_gravados": gravados,
        "itens_pulados": pulados,
        "repetido": False,
        "fechado": not incompleto,
        "incompleto": incompleto,
    }
    with transaction.atomic():
        lote = FotoLoteAgro.objects.select_for_update().get(pk=lote.id)
        if incompleto:
            lote.status = FotoLoteAgro.Status.PARCIAL
        else:
            lote.status = FotoLoteAgro.Status.GRAVADO if gravados else FotoLoteAgro.Status.PARCIAL
        lote.resultado = resultado
        lote.save(update_fields=["status", "resultado", "atualizado_em"])
        if gravados and not incompleto:
            transaction.on_commit(invalidar_cache_fotos_lote)
    return resultado


def _recibo_completo(recibo: dict) -> bool:
    return bool(
        recibo.get("sha_inserido")
        and "chaves_antes" in recibo
        and recibo.get("produto_pk")
        and recibo.get("atualizado_em")
    )


def _galeria_posterior(delivery: dict, chaves_antes: dict) -> bool:
    """True se extra ou endereço mudou depois da inclusão."""
    for chave in ("imagem_url", "imagens_extras"):
        if chave in chaves_antes:
            if delivery.get(chave) != chaves_antes[chave]:
                return True
        elif chave in delivery and delivery.get(chave) not in (None, "", []):
            return True
    return False


def desfazer_lote(*, lote_id: int, usuario, operador_user_id: int | None = None, empresa_id: int | None = None) -> dict:
    """Restaura só as chaves da foto, se ninguém alterou a ficha depois."""
    _exigir_postgres()
    from produtos.models import FotoLoteAgro, FotoLoteEventoAgro, FotoLoteItemAgro, Produto, ProdutoGestaoOverlayAgro

    with transaction.atomic():
        lote = FotoLoteAgro.objects.select_for_update().filter(pk=lote_id).first()
        if lote is None:
            raise FotoLoteErro("Lote não encontrado.", 404)
        _lote_do_operador(lote, operador_user_id, empresa_id)
        guardado = (lote.resultado or {}).get("desfazer") if isinstance(lote.resultado, dict) else None
        if lote.status == FotoLoteAgro.Status.DESFEITO or isinstance(guardado, dict):
            base = dict(guardado or {"ok": True, "desfeitos": 0, "mantidos": 0})
            base["repetido"] = True
            return base
        desfeitos = []
        mantidos = []
        recusados = []
        for item in lote.itens.select_for_update().filter(status="gravado"):
            item = FotoLoteItemAgro.objects.select_for_update().get(pk=item.pk)
            recibo = item.recibo if isinstance(item.recibo, dict) else {}
            pid = str(item.produto_externo_id or "").strip()
            ov = ProdutoGestaoOverlayAgro.objects.select_for_update().filter(produto_externo_id=pid).first()
            if ov is None or not isinstance(ov.cadastro_extras, dict):
                recusados.append({"arquivo": item.nome_arquivo, "motivo": "A ficha mudou depois"})
                continue
            prod = Produto.objects.select_for_update().filter(pk=recibo.get("produto_pk") or 0).first()
            delivery = ov.cadastro_extras.get("delivery")
            if not isinstance(delivery, dict):
                recusados.append({"arquivo": item.nome_arquivo, "motivo": "A ficha mudou depois"})
                continue
            if not _recibo_completo(recibo):
                recusados.append({"arquivo": item.nome_arquivo, "motivo": "Este lote antigo não desfaz sozinho", "resultado": "recusado"})
                continue
            b64 = str(delivery.get("imagem_base64") or "")
            if not item.gravado_sha or _sha_b64(b64) != item.gravado_sha:
                mantidos.append({"arquivo": item.nome_arquivo, "motivo": "Alguém mudou a foto depois", "resultado": "recusado"})
                continue
            if recibo.get("nome_depois") and prod is not None and recibo["nome_depois"] != _nome_efetivo(prod, ov):
                mantidos.append({"arquivo": item.nome_arquivo, "motivo": "O nome mudou depois", "resultado": "recusado"})
                continue
            if recibo.get("atualizado_em") and ov.atualizado_em and ov.atualizado_em.isoformat() != recibo.get("atualizado_em"):
                mantidos.append({"arquivo": item.nome_arquivo, "motivo": "A ficha mudou depois", "resultado": "recusado"})
                continue
            if recibo.get("xmin") and _xmin_linha(ProdutoGestaoOverlayAgro, ov.pk) not in ("", recibo.get("xmin")):
                mantidos.append({"arquivo": item.nome_arquivo, "motivo": "A ficha mudou depois", "resultado": "recusado"})
                continue
            if _galeria_posterior(delivery, recibo.get("chaves_antes") or {}):
                mantidos.append({"arquivo": item.nome_arquivo, "motivo": "A foto extra mudou depois", "resultado": "recusado"})
                continue
            ex = dict(ov.cadastro_extras)
            novo = dict(delivery)
            for chave in ("imagem_base64", "imagem_mime"):
                if chave in (recibo.get("chaves_antes") or {}):
                    novo[chave] = recibo["chaves_antes"][chave]
                else:
                    novo.pop(chave, None)
            ex["delivery"] = novo
            ov.cadastro_extras = ex
            ov.save(update_fields=["cadastro_extras", "atualizado_em"])
            item.status = "desfeito"
            item.motivo = "Foto desfeita"
            item.save(update_fields=["status", "motivo"])
            desfeitos.append(pid)
        resposta = {
            "ok": True,
            "desfeitos": len(desfeitos),
            "mantidos": len(mantidos) + len(recusados),
            "itens_mantidos": mantidos + recusados,
            "completo": bool(desfeitos) and not mantidos and not recusados,
            "recusado": bool(mantidos or recusados) and not desfeitos,
        }
        if desfeitos and not mantidos and not recusados:
            lote.status = FotoLoteAgro.Status.DESFEITO
        elif desfeitos:
            lote.status = FotoLoteAgro.Status.PARCIAL
        resultado = dict(lote.resultado or {})
        resultado["desfazer"] = resposta
        lote.resultado = resultado
        lote.save(update_fields=["status", "resultado", "atualizado_em"])
        FotoLoteEventoAgro.objects.create(
            lote=lote,
            tipo="desfez",
            detalhe={"desfeitos": desfeitos, "mantidos": mantidos, "recusados": recusados},
            usuario=usuario if getattr(usuario, "is_authenticated", False) else None,
        )
        if desfeitos:
            transaction.on_commit(invalidar_cache_fotos_lote)
        return resposta


def historico(limite: int = 20, operador_user_id: int | None = None, empresa_id: int | None = None) -> dict:
    _exigir_postgres()
    from produtos.models import FotoLoteAgro

    qs = FotoLoteAgro.objects.all()
    if operador_user_id:
        qs = qs.filter(operador_user_id=operador_user_id)
    if empresa_id not in (None, ""):
        qs = qs.filter(empresa_id=empresa_id)
    lotes = []
    for lote in qs.order_by("-id")[: max(1, min(int(limite or 20), 50))]:
        res = lote.resultado if isinstance(lote.resultado, dict) else {}
        lotes.append(
            {
                "id": lote.id,
                "categoria": lote.categoria,
                "status": lote.status,
                "quando": lote.criado_em.isoformat() if lote.criado_em else "",
                "gravados": int(res.get("gravados") or 0),
            }
        )
    return {"ok": True, "lotes": lotes}


def invalidar_cache_fotos_lote() -> None:
    """Galeria, busca do PDV e listagens depois do commit. Sem cache.clear()."""
    from django.core.cache import cache

    from produtos.bca_busca_cache_util import bca_busca_cache_bump_invalidate
    from produtos.catalogo_agro import invalidar_cache_catalogo_slim_pdv, invalidar_cache_facetas_gestao
    from produtos.views import CATALOGO_PDV_CACHE_ENTRY_KEY, CATALOGO_PDV_CACHE_PREV_ENTRY_KEY

    bca_busca_cache_bump_invalidate()
    cache.delete(CATALOGO_PDV_CACHE_ENTRY_KEY)
    cache.delete(CATALOGO_PDV_CACHE_PREV_ENTRY_KEY)
    invalidar_cache_catalogo_slim_pdv()
    invalidar_cache_facetas_gestao()
    for chave in (
        "catalogo_vitrine_home",
        "catalogo_delivery_vitrine",
        "pdv_galeria_miniaturas",
    ):
        cache.delete(chave)


def decidir_delivery_modal(ov, d_del: dict, raw_del: dict) -> tuple[str, Any]:
    """Modal aberto antes da foto nova não apaga essa foto ao salvar a descrição.

    Retorno: ('normal', d_del) | ('protegido', dict) | ('intocado', valor cru).
    """
    if ov is None or not getattr(ov, "pk", None):
        return "normal", d_del
    from produtos.fotos_produto_util import versao_galeria
    from produtos.models import ProdutoGestaoOverlayAgro

    locked = ProdutoGestaoOverlayAgro.objects.select_for_update().filter(pk=ov.pk).first()
    if locked is None:
        return "normal", d_del
    extras = locked.cadastro_extras
    if not isinstance(extras, dict):
        return "intocado", extras
    if "delivery" in extras and not isinstance(extras.get("delivery"), dict):
        return "intocado", extras.get("delivery")
    prev = extras.get("delivery") if isinstance(extras.get("delivery"), dict) else {}
    cliente = str((raw_del or {}).get("galeria_versao") or "").strip()
    acao = str((raw_del or {}).get("foto_acao") or "").strip().upper()
    atual = versao_galeria(prev, getattr(locked, "atualizado_em", None))
    if acao not in {"MANTER", "SUBSTITUIR", "REMOVER"}:
        acao = "SUBSTITUIR" if cliente and cliente == atual else "MANTER"
    if acao == "SUBSTITUIR" and cliente and cliente != atual:
        acao = "MANTER"
    if "imagem_url" not in (raw_del or {}) and isinstance(prev, dict):
        d_del = dict(d_del or {})
        d_del["imagem_url"] = prev.get("imagem_url") or ""
    if acao == "MANTER":
        out = dict(prev) if isinstance(prev, dict) else {}
        for chave, valor in (d_del or {}).items():
            if chave not in _CHAVES_FOTO:
                out[chave] = valor
        return "protegido", out
    if acao == "REMOVER":
        out = dict(prev) if isinstance(prev, dict) else {}
        for chave in _CHAVES_FOTO:
            out.pop(chave, None)
        for chave, valor in (d_del or {}).items():
            if chave not in _CHAVES_FOTO:
                out[chave] = valor
        return "protegido", out
    return "normal", d_del


def aplicar_foto_delivery_no_commit(ov, ex: dict, payload: dict) -> dict:
    """Na hora de gravar: se o POST não pediu trocar a foto, vale a foto já no banco.

    Evita o Salvamento do Cadastro/NF (sem foto no JSON) apagar a foto que a outra
    tela ou o outro PC acabou de colar.
    """
    if ov is None or not getattr(ov, "pk", None) or not isinstance(ex, dict):
        return ex
    from produtos.fotos_produto_util import versao_galeria
    from produtos.models import ProdutoGestaoOverlayAgro

    locked = ProdutoGestaoOverlayAgro.objects.select_for_update().filter(pk=ov.pk).first()
    if locked is None:
        return ex
    extras = locked.cadastro_extras
    latest_d = extras.get("delivery") if isinstance(extras, dict) else {}
    if not isinstance(latest_d, dict):
        latest_d = {}
    raw_del = payload.get("delivery") if isinstance(payload.get("delivery"), dict) else {}
    acao = str(raw_del.get("foto_acao") or "").strip().upper()
    cliente = str(raw_del.get("galeria_versao") or "").strip()
    atual = versao_galeria(latest_d, getattr(locked, "atualizado_em", None))
    if "delivery" not in payload:
        acao = "MANTER"
    elif acao not in {"MANTER", "SUBSTITUIR", "REMOVER"}:
        acao = "SUBSTITUIR" if cliente and cliente == atual else "MANTER"
    if acao == "SUBSTITUIR" and cliente and cliente != atual:
        acao = "MANTER"
    if acao in {"SUBSTITUIR", "REMOVER"}:
        return ex
    d = dict(ex.get("delivery")) if isinstance(ex.get("delivery"), dict) else {}
    if not latest_d and not d:
        return ex
    for chave in _CHAVES_FOTO:
        if chave in latest_d:
            d[chave] = latest_d[chave]
        else:
            d.pop(chave, None)
    ex["delivery"] = d
    return ex


def _tem_foto_valor(chave: str, valor) -> bool:
    if chave == "imagens_extras":
        if not isinstance(valor, list):
            return False
        for item in valor:
            if isinstance(item, dict) and (
                str(item.get("imagem_base64") or "").strip()
                or str(item.get("imagem_url") or item.get("url") or "").strip()
            ):
                return True
        return False
    return isinstance(valor, str) and bool(valor.strip())


def preservar_foto_posterior(atual, restaurado):
    """Não apaga foto que entrou depois do backup da planilha."""
    if not isinstance(atual, dict):
        return restaurado
    base = dict(restaurado) if isinstance(restaurado, dict) else {}
    for chave in _CHAVES_FOTO:
        if _tem_foto_valor(chave, atual.get(chave)) and not _tem_foto_valor(chave, base.get(chave)):
            base[chave] = atual[chave]
    return base
