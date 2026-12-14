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
import re
import unicodedata
import zipfile
from typing import Any

from django.db import IntegrityError, transaction

MAX_FOTOS = 100
MAX_BYTES = 32 * 1024 * 1024
MAX_ARQUIVO = 8 * 1024 * 1024
EXT_OK = {".jpg", ".jpeg", ".png", ".webp"}
ASSINATURA = "AGRO-FOTOS-LOTE-1"
AVISO_PLANILHA = "NAO-E-ATUALIZACAO-COMERCIAL"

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


def avaliar_galeria(extras: Any) -> tuple[str, str]:
    """'vazia', 'tem' ou 'ilegivel'. Dúvida não é vazio."""
    if extras is None:
        return "vazia", ""
    if not isinstance(extras, dict):
        return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
    if "delivery" not in extras or extras.get("delivery") in (None, {}):
        if "delivery" in extras and extras.get("delivery") == {}:
            return "vazia", ""
        if "delivery" not in extras or extras.get("delivery") is None:
            return "vazia", ""
    delivery = extras.get("delivery")
    if not isinstance(delivery, dict):
        return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
    b64 = delivery.get("imagem_base64", None)
    if isinstance(b64, str) and b64.strip():
        return "tem", "Já tem foto"
    if b64 not in (None, "") and not isinstance(b64, str):
        return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
    url = delivery.get("imagem_url", None)
    if isinstance(url, str) and url.strip():
        return "tem", "Já tem endereço de foto"
    if url not in (None, "") and not isinstance(url, str):
        return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
    if "imagens_extras" in delivery:
        extras_foto = delivery.get("imagens_extras")
        if extras_foto in (None, []):
            pass
        elif not isinstance(extras_foto, list):
            return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
        else:
            for item in extras_foto:
                if item in (None, "", {}):
                    continue
                if not isinstance(item, dict):
                    return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
                eb = item.get("imagem_base64")
                eu = item.get("imagem_url") if "imagem_url" in item else item.get("url")
                if isinstance(eb, str) and eb.strip():
                    return "tem", "Já tem foto extra"
                if eb not in (None, "") and not isinstance(eb, str):
                    return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
                if isinstance(eu, str) and eu.strip():
                    return "tem", "Já tem foto extra"
                if eu not in (None, "") and not isinstance(eu, str):
                    return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
    mime = delivery.get("imagem_mime", None)
    if mime is not None and not isinstance(mime, str):
        return "ilegivel", "Cadastro da foto não deu para ler — ficou de fora"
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


def _nome_ok(arquivo: str, prod: dict) -> bool:
    if numeros(arquivo) != numeros(_texto_nome_peso(prod)):
        return False
    if fases(arquivo) != fases(_texto_nome_peso(prod)):
        return False
    marca = norm(str(prod.get("marca") or ""))
    sig_p = _significativos(_texto_nome_peso(prod), str(prod.get("marca") or ""))
    sig_f = _significativos(arquivo, marca)
    if sig_p and not sig_p <= sig_f and not (marca and _contem_frase(arquivo, marca)):
        return False
    if not sig_p and not norm(str(prod.get("marca") or "")):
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
    if fases(arquivo) and fases(arquivo) != fases(_texto_nome_peso(prod)):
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
    """Sugere um produto. Não grava. Peso, fase e marca parecida não grudam sozinhos."""
    arquivo = _stem(nome_arquivo)
    sem_foto = [p for p in produtos if p.get("situacao") == "vazia"]
    codigos = []
    nomes = []
    for prod in sem_foto:
        if _codigo_ok(arquivo, prod, sem_foto):
            codigos.append(prod)
        if _nome_ok(arquivo, prod) and _marca_ok_nome(arquivo, prod, sem_foto):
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
        return {
            "produto_id": escolhido["id"],
            "produto_nome": escolhido["nome"],
            "confianca": confianca,
            "status": "sugerido",
            "motivo": "Confira a miniatura e grave",
        }
    dicas = (codigos or nomes or sem_foto)[:5]
    return {
        "produto_id": "",
        "produto_nome": "",
        "confianca": "",
        "status": "revisar",
        "motivo": "Confira na mão — o nome não fecha sozinho",
        "dicas": [{"id": p["id"], "nome": p["nome"], "marca": p.get("marca") or ""} for p in dicas],
    }


def validar_imagem(raw: bytes) -> tuple[bytes, str]:
    """JPG, PNG ou WEBP parado. Sem SVG, sem animação, sem serviço externo."""
    if not raw:
        raise FotoLoteErro("Foto vazia.")
    if len(raw) > MAX_ARQUIVO:
        raise FotoLoteErro("Foto grande demais.")
    head = raw[:400].lstrip().lower()
    if head.startswith(b"<") or b"<svg" in head or b"<?xml" in head:
        raise FotoLoteErro("SVG não entra.")
    try:
        from PIL import Image
    except Exception as exc:
        raise FotoLoteErro("Não consegui ler a foto.") from exc
    Image.MAX_IMAGE_PIXELS = 24_000_000
    try:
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
    if not saida:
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


def ler_zip(blob: bytes) -> list[tuple[str, bytes]]:
    """Lê o ZIP na memória, sem gravar arquivo no disco."""
    if not blob:
        raise FotoLoteErro("ZIP vazio.")
    if len(blob) > MAX_BYTES:
        raise FotoLoteErro("O ZIP passou de 32 MB.")
    try:
        arquivo = zipfile.ZipFile(io.BytesIO(blob))
    except zipfile.BadZipFile as exc:
        raise FotoLoteErro("ZIP inválido.") from exc
    infos = [i for i in arquivo.infolist() if not i.is_dir()]
    if len(infos) > 200:
        raise FotoLoteErro("ZIP com arquivos demais.")
    if sum(i.file_size for i in infos) > MAX_BYTES:
        raise FotoLoteErro("O ZIP passou de 32 MB.")
    saida: _ListaComConta = _ListaComConta()
    ignorados = 0
    for info in infos:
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
    for nome, raw in fotos:
        origem = nome
        chave = nome.casefold()
        vistos[chave] = vistos.get(chave, 0) + 1
        if vistos[chave] > 1:
            nome = f"{vistos[chave]}-{nome}"[:180]
        total += len(raw or b"")
        if total > MAX_BYTES:
            raise FotoLoteErro("Passou de 32 MB.")
        try:
            jpeg, mime = validar_imagem(raw)
        except FotoLoteErro as exc:
            entradas.append(
                {
                    "nome": nome,
                    "origem": origem,
                    "erro": exc.mensagem,
                    "jpeg": b"",
                    "mime": "",
                    "miniatura": "",
                    "sha": "",
                }
            )
            continue
        entradas.append(
            {
                "nome": nome,
                "origem": origem,
                "erro": "",
                "jpeg": jpeg,
                "mime": mime,
                "miniatura": _miniatura(jpeg),
                "sha": hashlib.sha256(jpeg).hexdigest(),
            }
        )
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


def _produtos_categoria(categoria: str) -> list[dict]:
    from produtos.cadastro_overlay_orfao_util import eh_id_overlay_sintetico_validade
    from produtos.catalogo_agro import queryset_catalogo_ativos
    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    cat = str(categoria or "").strip()
    if not cat:
        return []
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
        cat_ef = (ov.categoria or "").strip() if ov and (ov.categoria or "").strip() else (prod.categoria or "").strip()
        if cat_ef.casefold() != cat.casefold():
            continue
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
        saida.append(
            {
                "id": pid,
                "nome": nome,
                "marca": marca,
                "codigo": codigo,
                "codigo_nfe": codigo,
                "codigo_barras": barras,
                "peso": peso,
                "situacao": situacao,
                "motivo_foto": motivo,
            }
        )
    saida.sort(key=lambda r: (r["nome"].casefold(), r["id"]))
    return saida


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


def painel(categoria: str = "") -> dict:
    _exigir_postgres()
    cat = str(categoria or "").strip()
    produtos = _produtos_categoria(cat) if cat else []
    return {
        "ok": True,
        "ligado": True,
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


def gerar_planilha(categoria: str) -> bytes:
    _exigir_postgres()
    cat = str(categoria or "").strip()
    if not cat:
        raise FotoLoteErro("Escolha a categoria.")
    from openpyxl import Workbook

    produtos = _produtos_categoria(cat)
    wb = Workbook()
    ws = wb.active
    ws.title = "Fotos em lote"
    ws["A1"] = ASSINATURA
    ws["B1"] = "1"
    ws["C1"] = AVISO_PLANILHA
    ws["D1"] = "Não apague a primeira linha. Só preencha Arquivo. Não altera preço nem estoque."
    cabecalhos = ["ID", "Codigo GM", "Nome", "Marca", "Tem foto", "Arquivo"]
    for col, titulo in enumerate(cabecalhos, 1):
        ws.cell(2, col, titulo)
    for i, prod in enumerate(produtos, 3):
        cel = ws.cell(i, 1, str(prod["id"]))
        cel.number_format = "@"
        ws.cell(i, 2, str(prod["codigo"] or ""))
        ws.cell(i, 3, prod["nome"])
        ws.cell(i, 4, prod["marca"])
        ws.cell(i, 5, "Sim" if prod["situacao"] != "vazia" else "Não")
        arq = ws.cell(i, 6, "")
        arq.number_format = "@"
    ws.column_dimensions["A"].width = 28
    ws.column_dimensions["F"].width = 36
    ws.auto_filter.ref = f"A2:F{max(2, 2 + len(produtos))}"
    ws.freeze_panes = "A3"
    for celula in ws["A"]:
        celula.number_format = "@"
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def ler_planilha(blob: bytes) -> dict[str, str]:
    """Só ID e Arquivo. Não é atualização comercial."""
    if not blob:
        raise FotoLoteErro("Planilha vazia.")
    from openpyxl import load_workbook

    try:
        wb = load_workbook(io.BytesIO(blob), read_only=True, data_only=False)
    except Exception as exc:
        raise FotoLoteErro("Não consegui abrir a planilha.") from exc
    ws = wb[wb.sheetnames[0]]
    linhas = list(ws.iter_rows(values_only=True))
    if not linhas:
        raise FotoLoteErro("Planilha vazia.")
    a1 = _celula_texto(linhas[0][0] if linhas[0] else "")
    c1 = _celula_texto(linhas[0][2] if linhas[0] and len(linhas[0]) > 2 else "")
    if a1 != ASSINATURA or AVISO_PLANILHA not in c1:
        raise FotoLoteErro(
            "Esta planilha não é a de fotos. Baixe a planilha desta tela. Ela não altera preço nem estoque."
        )
    cab = None
    for idx, linha in enumerate(linhas[:6]):
        textos = [_celula_texto(c).casefold() for c in linha]
        if "id" in textos and "arquivo" in textos:
            cab = (idx, textos.index("id"), textos.index("arquivo"))
            break
    if cab is None:
        raise FotoLoteErro("Não achei as colunas ID e Arquivo.")
    ini, col_id, col_arq = cab
    mapa: dict[str, str] = {}
    for linha in linhas[ini + 1 :]:
        pid = _celula_texto(linha[col_id] if len(linha) > col_id else "")
        arq = nome_estavel(_celula_texto(linha[col_arq] if len(linha) > col_arq else ""))
        if not pid or not arq:
            continue
        mapa[arq.casefold()] = pid
    return mapa


def _item_publico(item) -> dict:
    return {
        "id": item.id,
        "arquivo": item.nome_arquivo,
        "produto_id": item.produto_externo_id,
        "status": item.status,
        "motivo": item.motivo,
        "confianca": item.confianca,
        "miniatura": f"data:image/jpeg;base64,{item.miniatura_b64}" if item.miniatura_b64 else "",
    }


def _fase_diferente(arquivo: str, prod: dict) -> bool:
    do_arquivo = fases(arquivo)
    do_produto = fases(_texto_nome_peso(prod))
    return bool(do_arquivo and do_produto and do_arquivo != do_produto)


def _peso_diferente(arquivo: str, prod: dict) -> bool:
    do_arquivo = numeros(arquivo)
    do_produto = numeros(_texto_nome_peso(prod))
    return bool(do_arquivo and do_produto and do_arquivo != do_produto)


def _motivo_conflito(arquivo: str, prod: dict) -> str:
    if _fase_diferente(arquivo, prod):
        return "O arquivo e o produto não são a mesma fase. Confira antes de gravar."
    if _peso_diferente(arquivo, prod):
        return "O peso do arquivo não é o do produto. Confira antes de gravar."
    return ""


def criar_lote(*, categoria: str, pares: list[tuple[str, bytes]], mapa_planilha: dict[str, str] | None, usuario, ignorados_extra: int = 0) -> dict:
    _exigir_postgres()
    cat = str(categoria or "").strip()
    if not cat:
        raise FotoLoteErro("Escolha a categoria.")
    entradas = montar_entradas(pares)
    ignorados = int(getattr(entradas, "ignorados", 0) or 0) + int(ignorados_extra or 0)
    produtos = _produtos_categoria(cat)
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
        lote = FotoLoteAgro.objects.create(categoria=cat, usuario=usuario if getattr(usuario, "is_authenticated", False) else None)
        for idx, entrada in enumerate(entradas):
            if entrada["erro"]:
                FotoLoteItemAgro.objects.create(
                    lote=lote,
                    nome_arquivo=entrada["nome"],
                    status="bloqueado",
                    motivo=entrada["erro"][:200],
                )
                continue
            pid_plan = ligacao.get(idx) or ""
            if pid_plan:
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
            FotoLoteItemAgro.objects.create(
                lote=lote,
                nome_arquivo=entrada["nome"],
                produto_externo_id=sug.get("produto_id") or "",
                status=sug.get("status") or "revisar",
                motivo=(sug.get("motivo") or "")[:200],
                confianca=sug.get("confianca") or "",
                imagem=entrada["jpeg"] or None,
                imagem_sha=entrada["sha"],
                miniatura_b64=entrada["miniatura"],
            )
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
            detalhe={"n": lote.itens.count(), "categoria": cat},
            usuario=lote.usuario,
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


def _gravar_um(pid: str, jpeg: bytes, usuario) -> tuple[str, str]:
    from produtos.cadastro_overlay_orfao_util import eh_id_overlay_sintetico_validade
    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    pid = str(pid or "").strip()[:64]
    if not pid or eh_id_overlay_sintetico_validade(pid):
        return "bloqueado", "Esse código não é ficha de produto"
    prod = Produto.objects.filter(produto_externo_id=pid).first()
    if prod is None:
        return "bloqueado", "Produto não está no Agro"
    _ponto_concorrencia()
    ov = ProdutoGestaoOverlayAgro.objects.select_for_update().filter(produto_externo_id=pid).first()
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
        return "bloqueado", "Cadastro da foto não deu para ler — ficou de fora"
    situacao, motivo = avaliar_galeria(ov.cadastro_extras if isinstance(ov.cadastro_extras, dict) else {})
    if situacao != "vazia":
        return "pulado", motivo or "Já tem foto"
    ex = dict(ov.cadastro_extras) if isinstance(ov.cadastro_extras, dict) else {}
    delivery = ex.get("delivery")
    if delivery is None:
        delivery = {}
    elif isinstance(delivery, dict):
        delivery = dict(delivery)
    else:
        return "bloqueado", "Cadastro da foto não deu para ler — ficou de fora"
    b64 = base64.b64encode(jpeg).decode("ascii")
    delivery["imagem_base64"] = b64
    delivery["imagem_mime"] = "image/jpeg"
    ex["delivery"] = delivery
    ov.cadastro_extras = ex
    ov.save(update_fields=["cadastro_extras", "atualizado_em"])
    return "gravado", _sha_b64(b64)


def gravar_lote(*, lote_id: int, chave: str, escolhas: list[dict], usuario) -> dict:
    """Grava só o que o operador marcou, de novo com a ficha travada e sem foto."""
    _exigir_postgres()
    chave = str(chave or "").strip()[:64]
    if not chave:
        raise FotoLoteErro("Confirme de novo para gravar.")
    from produtos.models import FotoLoteAgro, FotoLoteEventoAgro

    with transaction.atomic():
        lote = FotoLoteAgro.objects.select_for_update().filter(pk=lote_id).first()
        if lote is None:
            raise FotoLoteErro("Lote não encontrado.", 404)
        if lote.status == FotoLoteAgro.Status.DESFEITO:
            raise FotoLoteErro("Este lote já foi desfeito.")
        if lote.chave_gravacao:
            pronto = dict(lote.resultado or {"ok": True})
            pronto["repetido"] = True
            return pronto
        escolhas_ok = [
            e for e in (escolhas or [])
            if isinstance(e, dict) and str(e.get("produto_id") or "").strip()
        ]
        if not escolhas_ok:
            raise FotoLoteErro("Marque quem vai receber a foto.")
        lote.chave_gravacao = chave
        try:
            with transaction.atomic():
                lote.save(update_fields=["chave_gravacao"])
        except IntegrityError:
            outro = FotoLoteAgro.objects.filter(chave_gravacao=chave).first()
            pronto = dict((outro.resultado if outro else None) or {"ok": True, "repetido": True})
            pronto["repetido"] = True
            return pronto
        produtos = {p["id"]: p for p in _produtos_categoria(lote.categoria)}
        por_item = {int(it.id): it for it in lote.itens.select_for_update()}
        gravados = []
        pulados = []
        vistos_pid: set[str] = set()
        for escolha in escolhas_ok:
            if not isinstance(escolha, dict):
                continue
            try:
                item_id = int(escolha.get("id") or 0)
            except (TypeError, ValueError):
                continue
            item = por_item.get(item_id)
            if item is None or not item.imagem:
                pulados.append({
                    "id": item_id,
                    "arquivo": item.nome_arquivo if item is not None else "",
                    "produto": "",
                    "motivo": "Foto não encontrada",
                })
                continue
            pid = str(escolha.get("produto_id") or "").strip()[:64]
            if not pid:
                continue
            prod = produtos.get(pid)
            nome_prod = (prod.get("nome") if prod else "") or ""
            if pid in vistos_pid:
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
                    "motivo": "Não está nesta categoria",
                })
                continue
            status, info = _gravar_um(pid, bytes(item.imagem), usuario)
            if status == "gravado":
                vistos_pid.add(pid)
                item.produto_externo_id = pid
                item.status = "gravado"
                item.gravado_sha = info
                item.motivo = "Foto gravada"
                item.imagem = None
                item.save(update_fields=["produto_externo_id", "status", "gravado_sha", "motivo", "imagem"])
                gravados.append({
                    "id": item.id,
                    "produto_id": pid,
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
        resultado = {
            "ok": True,
            "lote_id": lote.id,
            "gravados": len(gravados),
            "pulados": len(pulados),
            "itens_gravados": gravados,
            "itens_pulados": pulados,
            "repetido": False,
        }
        lote.chave_gravacao = chave
        lote.status = FotoLoteAgro.Status.GRAVADO if gravados else FotoLoteAgro.Status.PARCIAL
        lote.resultado = resultado
        lote.save(update_fields=["chave_gravacao", "status", "resultado", "atualizado_em"])
        FotoLoteEventoAgro.objects.create(
            lote=lote,
            tipo="gravou",
            detalhe={"gravados": len(gravados), "pulados": len(pulados), "ids": [g["produto_id"] for g in gravados]},
            usuario=usuario if getattr(usuario, "is_authenticated", False) else None,
        )
        if gravados:
            transaction.on_commit(invalidar_cache_fotos_lote)
        return resultado


def desfazer_lote(*, lote_id: int, usuario) -> dict:
    """Tira só a foto incluída, se ela ainda for a mesma."""
    _exigir_postgres()
    from produtos.models import FotoLoteAgro, FotoLoteEventoAgro, ProdutoGestaoOverlayAgro

    with transaction.atomic():
        lote = FotoLoteAgro.objects.select_for_update().filter(pk=lote_id).first()
        if lote is None:
            raise FotoLoteErro("Lote não encontrado.", 404)
        if lote.status == FotoLoteAgro.Status.DESFEITO:
            return {"ok": True, "repetido": True, "desfeitos": 0, "mantidos": 0}
        desfeitos = []
        mantidos = []
        for item in lote.itens.select_for_update().filter(status="gravado"):
            pid = str(item.produto_externo_id or "").strip()
            ov = ProdutoGestaoOverlayAgro.objects.select_for_update().filter(produto_externo_id=pid).first()
            delivery = {}
            if ov and isinstance(ov.cadastro_extras, dict):
                bruto = ov.cadastro_extras.get("delivery")
                if isinstance(bruto, dict):
                    delivery = bruto
            b64 = str(delivery.get("imagem_base64") or "")
            if not item.gravado_sha or _sha_b64(b64) != item.gravado_sha:
                mantidos.append({"arquivo": item.nome_arquivo, "motivo": "Alguém mudou a foto depois"})
                continue
            ex = dict(ov.cadastro_extras)
            novo = dict(delivery)
            novo["imagem_base64"] = ""
            novo["imagem_mime"] = "image/jpeg"
            ex["delivery"] = novo
            ov.cadastro_extras = ex
            ov.save(update_fields=["cadastro_extras", "atualizado_em"])
            item.status = "desfeito"
            item.motivo = "Foto desfeita"
            item.save(update_fields=["status", "motivo"])
            desfeitos.append(pid)
        lote.status = FotoLoteAgro.Status.DESFEITO
        lote.save(update_fields=["status", "atualizado_em"])
        FotoLoteEventoAgro.objects.create(
            lote=lote,
            tipo="desfez",
            detalhe={"desfeitos": desfeitos, "mantidos": mantidos},
            usuario=usuario if getattr(usuario, "is_authenticated", False) else None,
        )
        if desfeitos:
            transaction.on_commit(invalidar_cache_fotos_lote)
        return {"ok": True, "desfeitos": len(desfeitos), "mantidos": len(mantidos), "itens_mantidos": mantidos}


def historico(limite: int = 20) -> dict:
    _exigir_postgres()
    from produtos.models import FotoLoteAgro

    lotes = []
    for lote in FotoLoteAgro.objects.order_by("-id")[: max(1, min(int(limite or 20), 50))]:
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
    """Galeria e PDV depois do commit. Sem cache.clear()."""
    try:
        from django.core.cache import cache
        from django.utils import timezone

        from produtos.catalogo_agro import invalidar_cache_facetas_gestao
        from produtos.views import CATALOGO_PDV_CACHE_ENTRY_KEY, CATALOGO_PDV_CACHE_PREV_ENTRY_KEY

        cache.delete(CATALOGO_PDV_CACHE_ENTRY_KEY)
        cache.delete(CATALOGO_PDV_CACHE_PREV_ENTRY_KEY)
        hoje = timezone.localdate().isoformat()
        for n in range(2, 8):
            cache.delete(f"pdv_catalogo_slim_v{n}:{hoje}")
        invalidar_cache_facetas_gestao()
    except Exception:
        pass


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
    estado, _motivo = avaliar_galeria(extras)
    cliente = str((raw_del or {}).get("galeria_versao") or "").strip()
    atual = versao_galeria(prev, getattr(locked, "atualizado_em", None))
    if estado == "vazia" or (cliente and cliente == atual):
        return "normal", d_del
    out = dict(prev) if isinstance(prev, dict) else {}
    for chave, valor in (d_del or {}).items():
        if chave not in _CHAVES_FOTO:
            out[chave] = valor
    return "protegido", out
