"""Lat/lng → Plus Code + endereço (checkout catálogo delivery)."""
from __future__ import annotations

from django.core import signing
from django.utils.text import slugify
from openlocationcode import openlocationcode as olc

from produtos.models import compor_endereco_resumo_cliente
from produtos.rota_entregas_geo import reverse_geocode_endereco


def _validar_latlng(lat: float, lng: float) -> None:
    if not (-90 <= lat <= 90 and -180 <= lng <= 180):
        raise ValueError("Coordenadas inválidas.")


def localizacao_de_latlng(lat: float, lng: float, *, conferir_regiao: bool = False) -> dict:
    _validar_latlng(lat, lng)
    codigo_full = olc.encode(lat, lng)
    endereco = reverse_geocode_endereco(lat, lng, ajustar_bairro=not conferir_regiao)
    cidade = (endereco.get("cidade") or "").strip()
    uf = (endereco.get("uf") or "").strip().upper()
    plus_code = codigo_full
    if cidade:
        plus_code = f"{codigo_full} {cidade}" + (f", {uf}" if uf else "")
    endereco_linha = compor_endereco_resumo_cliente(
        cep=(endereco.get("cep") or "").strip(),
        uf=uf,
        cidade=cidade,
        bairro=(endereco.get("bairro") or "").strip(),
        logradouro=(endereco.get("logradouro") or "").strip(),
        numero=(endereco.get("numero") or "").strip(),
        complemento=(endereco.get("complemento") or "").strip(),
    )
    if not endereco_linha:
        endereco_linha = f"{lat:.6f}, {lng:.6f}"
    return {
        "plus_code": plus_code[:120],
        "plus_code_full": codigo_full,
        "lat": lat,
        "lng": lng,
        "endereco_linha": endereco_linha[:500],
        "logradouro": (endereco.get("logradouro") or "")[:300],
        "numero": (endereco.get("numero") or "")[:30],
        "bairro": (endereco.get("bairro") or "")[:120],
        "cidade": cidade[:120],
        "uf": uf[:2],
        "cep": (endereco.get("cep") or "")[:12],
        "maps_url": f"https://www.google.com/maps?q={lat},{lng}",
    }


UFS = frozenset("AC AL AP AM BA CE DF ES GO MA MT MS MG PA PB PR PE PI RJ RN RS RO RR SC SP SE TO".split())
GEO_SALT = "catalogo-localizacao"

def _regiao(uf, cidade, bairro):
    return uf.strip().upper(), slugify(cidade), slugify(bairro)


def interpretar_cobertura(texto):
    linhas = [linha for linha in texto.splitlines() if linha.strip()]
    if len(linhas) > 100:
        raise ValueError("Informe até 100 regiões de entrega.")
    regras = []
    for numero, linha in enumerate(linhas, 1):
        campos = [parte.strip() for parte in linha.split(";")]
        if (
            len(campos) not in (2, 3) or campos[0].upper() not in UFS
            or not slugify(campos[1]) or (len(campos) == 3 and not slugify(campos[2]))
            or any(len(campo) > 120 for campo in campos)
        ):
            raise ValueError(f"Região {numero}: use UF; Cidade ou UF; Cidade; Bairro/localidade.")
        regra = [campos[0].upper(), *campos[1:]]
        if regra not in regras:
            regras.append(regra)
    return regras


def conferir_cobertura(regras, *, uf, cidade, bairro):
    if not regras:
        return
    uf, cidade, bairro = _regiao(uf, cidade, bairro)
    if not cidade or not uf:
        raise ValueError("Não conseguimos confirmar a região. Preencha cidade e bairro/localidade no endereço.")
    for regra in regras:
        uf_regra, cidade_regra, bairro_regra = _regiao(*regra) if len(regra) == 3 else _regiao(*regra, "")
        if (uf, cidade) == (uf_regra, cidade_regra) and (not bairro_regra or bairro == bairro_regra):
            return
    raise ValueError("O endereço informado está fora da área de entrega do catálogo. Fale com a loja para consultar.")


def validar_localizacao_catalogo(token):
    try:
        return signing.loads(token, salt=GEO_SALT, max_age=6 * 3600)
    except signing.BadSignature:
        raise ValueError("Atualize a localização ou preencha o endereço manualmente.") from None


def mapa_de_plus_code(plus_code):
    codigo = plus_code.split()[0]
    if not olc.isFull(codigo):
        raise ValueError("Use a localização do celular ou preencha o endereço manualmente.")
    coord = olc.decode(codigo)
    return f"https://www.google.com/maps?q={coord.latitudeCenter:.7f},{coord.longitudeCenter:.7f}"
