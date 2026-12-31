#!/usr/bin/env python3
"""Gera a lista estática de ruas de Jacupiranga para o catálogo.

Fonte principal: IBGE CNEFE Censo 2022 (arquivo municipal).
Grafia com acento: OpenStreetMap, quando o nome bate.
Não grava número de casa, coordenada nem nome de morador.
"""
from __future__ import annotations

import csv
import io
import json
import unicodedata
import urllib.request
import zipfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SAIDA = ROOT / "produtos" / "data" / "jacupiranga_ruas.json"
CNEFE_URL = (
    "https://ftp.ibge.gov.br/Cadastro_Nacional_de_Enderecos_para_Fins_Estatisticos/"
    "Censo_Demografico_2022/Arquivos_CNEFE/CSV/Municipio/35_SP/3524600_JACUPIRANGA.zip"
)
OVERPASS_URL = "https://overpass-api.de/api/interpreter"
OVERPASS_QUERY = (
    '[out:json][timeout:60];rel(298383);map_to_area->.a;'
    'way["highway"]["name"](area.a);out tags;'
)
TIPOS_IGNORAR = {
    "BAIRRO", "VILA", "RIBEIRAO", "BARRO", "LUGAREJO", "POSTO",
    "DISTRITO", "SETOR", "LADO",
}
OSM_IGNORAR_PREFIXO = ("LD ", "LG ", "PÇ ", "PC ", "POSTO ", "RV ")
PARTICULAS = {"de", "da", "do", "das", "dos", "e"}
# Nomes que a loja já usava no Centro e não vieram no CNEFE/OSM desta geração.
EXTRAS_LOJA = (
    ("Rui Barbosa", "Centro"),
    ("Quatro de Junho", "Centro"),
    ("São Paulo", "Centro"),
    ("Nove de Julho", "Centro"),
    ("João Pessoa", "Centro"),
    ("Coronel José Gladiador", "Centro"),
    ("Prefeito Artur José", "Centro"),
)


def chave(texto: str) -> str:
    nfd = unicodedata.normalize("NFD", texto or "")
    sem = "".join(c for c in nfd if not unicodedata.combining(c))
    return " ".join(sem.casefold().replace("-", " ").split())


def titulo_pt(texto: str) -> str:
    partes = []
    for i, parte in enumerate((texto or "").strip().lower().split()):
        if i and parte in PARTICULAS:
            partes.append(parte)
        elif parte:
            partes.append(parte[0].upper() + parte[1:])
    return " ".join(partes)


def baixar(url: str, data: bytes | None = None) -> bytes:
    req = urllib.request.Request(
        url,
        data=data,
        headers={"User-Agent": "AgroConsultaRuas/1.0 (catalogo local)"},
    )
    with urllib.request.urlopen(req, timeout=90) as resp:
        return resp.read()


def ler_cnefe() -> list[dict]:
    bruto = baixar(CNEFE_URL)
    with zipfile.ZipFile(io.BytesIO(bruto)) as zf:
        nome = next(n for n in zf.namelist() if n.lower().endswith(".csv"))
        texto = zf.read(nome).decode("latin-1")
    return list(csv.DictReader(io.StringIO(texto), delimiter=";"))


def ler_osm() -> dict[str, str]:
    try:
        bruto = baixar(OVERPASS_URL, data=("data=" + OVERPASS_QUERY).encode())
        payload = json.loads(bruto.decode())
    except Exception:
        return {}
    nomes = {}
    for elem in payload.get("elements") or []:
        nome = ((elem.get("tags") or {}).get("name") or "").strip()
        if not nome or nome.upper().startswith(OSM_IGNORAR_PREFIXO):
            continue
        nomes[chave(nome)] = nome
        partes = nome.split(" ", 1)
        if len(partes) == 2:
            nomes.setdefault(chave(partes[1]), nome)
    return nomes


def composto(row: dict) -> str:
    partes = [
        (row.get("NOM_TIPO_SEGLOGR") or "").strip(),
        (row.get("NOM_TITULO_SEGLOGR") or "").strip(),
        (row.get("NOM_SEGLOGR") or "").strip(),
    ]
    return " ".join(p for p in partes if p)


def _slug(texto: str) -> str:
    return "-".join(chave(texto).split())


def _mapa_bairros() -> dict[str, str]:
    import sys

    sys.path.insert(0, str(ROOT))
    from produtos.entrega_bairros_data import BAIRROS_JACUPI_RURAIS, BAIRROS_JACUPI_URBANOS

    mapa = {}
    for bairro in BAIRROS_JACUPI_URBANOS + BAIRROS_JACUPI_RURAIS:
        mapa[_slug(bairro)] = bairro
        for parte in bairro.split(" / "):
            mapa[_slug(parte)] = bairro
    return mapa


def bairro_catalogo(localidade: str, mapa: dict[str, str]) -> str:
    return mapa.get(_slug(localidade), "")


def main() -> None:
    mapa = _mapa_bairros()
    osm = ler_osm()
    vistos = set()
    ruas = []
    for row in ler_cnefe():
        tipo = (row.get("NOM_TIPO_SEGLOGR") or "").strip().upper()
        if tipo in TIPOS_IGNORAR:
            continue
        bruto = composto(row)
        if not bruto:
            continue
        nome = osm.get(chave(bruto)) or osm.get(chave(row.get("NOM_SEGLOGR") or "")) or titulo_pt(bruto)
        localidade = (row.get("DSC_LOCALIDADE") or "").strip()
        bairro = bairro_catalogo(localidade, mapa)
        chave_par = (chave(nome), chave(bairro or localidade))
        if chave_par in vistos:
            continue
        vistos.add(chave_par)
        ruas.append({
            "n": nome,
            "b": bairro,
            "l": titulo_pt(localidade) if localidade and localidade != "70" else "",
        })

    for osm_nome in sorted(set(osm.values()), key=chave):
        if chave(osm_nome) in {chave(item["n"]) for item in ruas}:
            continue
        ruas.append({"n": osm_nome, "b": "", "l": ""})

    for nome, bairro in EXTRAS_LOJA:
        if any(chave(item["n"]).endswith(chave(nome)) or chave(nome) in chave(item["n"]) for item in ruas):
            continue
        ruas.append({"n": nome, "b": bairro, "l": bairro})

    ruas.sort(key=lambda item: (chave(item["n"]), chave(item["b"] or item["l"])))
    SAIDA.parent.mkdir(parents=True, exist_ok=True)
    SAIDA.write_text(
        json.dumps(
            {
                "fonte": "IBGE CNEFE Censo 2022 + grafia OSM + extras da lista antiga do Centro",
                "cnefe": CNEFE_URL,
                "osm_relacao": 298383,
                "gerado_em": date.today().isoformat(),
                "ruas": ruas,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    print(f"{len(ruas)} ruas -> {SAIDA}")


if __name__ == "__main__":
    main()
