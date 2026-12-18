"""
Geocodificação e ordenação de paradas de entrega (vizinho mais próximo).

Distância entre paradas: por estrada via Google Distance Matrix (se ``GOOGLE_MAPS_API_KEY``),
senão Haversine (linha reta).

Usa Nominatim (OpenStreetMap): política de uso — 1 requisição/s, User-Agent identificável.
Resultados em cache Django para reduzir chamadas.
"""

from __future__ import annotations

import hashlib
import math
import re
import time
from typing import Any

import requests
from django.conf import settings
from django.core.cache import cache
from openlocationcode import openlocationcode as olc

NOMINATIM_SEARCH = "https://nominatim.openstreetmap.org/search"
NOMINATIM_REVERSE = "https://nominatim.openstreetmap.org/reverse"
GOOGLE_DISTANCE_MATRIX_URL = "https://maps.googleapis.com/maps/api/distancematrix/json"
GOOGLE_GEOCODE_URL = "https://maps.googleapis.com/maps/api/geocode/json"
# Referência para Plus Code curto (centro Jacupiranga/SP).
_JACUPIRANGA_REF_LL = (-24.6923, -47.9948)
# Plus Codes (OLC) no texto — captura código completo (587HCX4J+8R) ou curto (CX4J+8R).
_PLUS_CODE_IN_TEXT_RE = re.compile(
    r"(?:\d{2,8})?[2-9CFGHJMPQRVWX]{2,8}\+[2-9CFGHJMPQRVWX]{2,3}",
    re.IGNORECASE,
)
USER_AGENT = "AgroConsulta/1.0 (rota-entregas; contato via administrador do sistema)"

_last_nom_mono: list[float] = [0.0]


def _throttle_nominatim() -> None:
    elapsed = time.monotonic() - _last_nom_mono[0]
    if elapsed < 1.08:
        time.sleep(1.08 - elapsed)
    _last_nom_mono[0] = time.monotonic()


def normalize_q(s: str) -> str:
    return re.sub(r"\s+", " ", str(s or "").strip())[:500]


def parse_lat_lng_text(s: str) -> tuple[float, float] | None:
    s = str(s or "").strip()
    m = re.match(r"^(-?\d{1,3}(?:\.\d+)?)\s*,\s*(-?\d{1,3}(?:\.\d+)?)$", s)
    if not m:
        return None
    try:
        lat, lon = float(m.group(1)), float(m.group(2))
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            return None
        return lat, lon
    except ValueError:
        return None


def find_valid_plus_codes_in_text(s: str) -> list[str]:
    """Retorna códigos OLC válidos encontrados no texto (maiúsculos)."""
    out: list[str] = []
    for m in _PLUS_CODE_IN_TEXT_RE.finditer(str(s or "")):
        c = m.group(0).upper()
        if olc.isValid(c):
            out.append(c)
    return out


def try_plus_code_latlng(
    texto: str,
    ref_ll: tuple[float, float] | None,
) -> tuple[tuple[float, float] | None, str | None]:
    """
    Converte Plus Code do Google (OLC) em lat/lng sem Nominatim.
    Códigos curtos precisam de um ponto de referência (ex.: coordenadas da loja).
    """
    found = find_valid_plus_codes_in_text(texto)
    if not found:
        return None, None
    found.sort(key=lambda x: (olc.isFull(x), len(x)), reverse=True)
    code = found[0]
    try:
        if olc.isFull(code):
            area = olc.decode(code)
            return (area.latitudeCenter, area.longitudeCenter), "plus_code_full"
        if olc.isShort(code):
            if ref_ll is None:
                return None, "plus_code_curto_sem_ref"
            full = olc.recoverNearest(code, ref_ll[0], ref_ll[1])
            area = olc.decode(full)
            return (area.latitudeCenter, area.longitudeCenter), "plus_code_short"
    except Exception as exc:
        return None, str(exc)[:120]
    return None, None


def extract_latlng_from_google_maps_url(url: str) -> tuple[float, float] | None:
    t = str(url or "")
    m = re.search(r"@(-?\d+\.?\d*),(-?\d+\.?\d*)", t)
    if m:
        try:
            return float(m.group(1)), float(m.group(2))
        except ValueError:
            pass
    m = re.search(r"[!&?]3d(-?\d+\.?\d*)[!&?]4d(-?\d+\.?\d*)", t, re.I)
    if m:
        try:
            return float(m.group(1)), float(m.group(2))
        except ValueError:
            pass
    return None


def _haversine_matrix_km(points: list[tuple[float, float]]) -> list[list[float]]:
    n = len(points)
    m: list[list[float]] = [[0.0] * n for _ in range(n)]
    for i in range(n):
        for j in range(n):
            if i != j:
                m[i][j] = haversine_km(points[i], points[j])
    return m


def haversine_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    lat1, lon1 = a
    lat2, lon2 = b
    r_km = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r_km * math.asin(min(1.0, math.sqrt(x)))


def nominatim_geocode(query: str) -> tuple[tuple[float, float] | None, str | None]:
    nq = normalize_q(query)
    if not nq:
        return None, "texto vazio"
    ck = "nom_ent_" + hashlib.sha256(nq.encode("utf-8")).hexdigest()[:40]
    cached = cache.get(ck)
    if isinstance(cached, dict) and "lat" in cached:
        return (float(cached["lat"]), float(cached["lng"])), None
    if cached == "miss":
        return None, "não encontrado (cache)"

    _throttle_nominatim()
    try:
        r = requests.get(
            NOMINATIM_SEARCH,
            params={"q": nq, "format": "json", "limit": 1},
            headers={"User-Agent": USER_AGENT, "Accept-Language": "pt-BR,pt,en"},
            timeout=18,
        )
        if r.status_code != 200:
            cache.set(ck, "miss", 300)
            return None, f"HTTP {r.status_code}"
        data = r.json()
        if not data:
            cache.set(ck, "miss", 900)
            return None, "endereço não encontrado"
        lat = float(data[0]["lat"])
        lon = float(data[0]["lon"])
        cache.set(ck, {"lat": lat, "lng": lon}, 86400)
        return (lat, lon), None
    except Exception as exc:
        cache.set(ck, "miss", 120)
        return None, str(exc)[:220]


def resolve_parada_latlng(
    texto_busca: str,
    maps_url_manual: str,
    ref_ll: tuple[float, float] | None = None,
) -> tuple[tuple[float, float] | None, str]:
    mu = str(maps_url_manual or "").strip()
    if mu.lower().startswith("http"):
        ll = extract_latlng_from_google_maps_url(mu)
        if ll:
            return ll, "coord_maps"
    if mu:
        # Quando o campo manual traz Plus com complemento (cidade/UF),
        # respeita o texto completo e tenta resolver por ele primeiro.
        ll_mu_pc, fonte_mu_pc = try_plus_code_latlng(mu, ref_ll)
        if ll_mu_pc:
            return ll_mu_pc, fonte_mu_pc or "plus_code"
    nq = normalize_q(texto_busca)
    if not nq:
        return None, "sem texto de busca"
    ll_pc, fonte_pc = try_plus_code_latlng(nq, ref_ll)
    if ll_pc:
        return ll_pc, fonte_pc or "plus_code"
    ll, err = nominatim_geocode(nq)
    if ll:
        return ll, "geocode"
    return None, err or "falha geocode"


def _pick_address_field(addr: dict[str, Any], *keys: str) -> str:
    for key in keys:
        val = addr.get(key)
        if val and str(val).strip():
            return str(val).strip()
    return ""


def _endereco_dict_vazio() -> dict[str, str]:
    return {
        "logradouro": "",
        "numero": "",
        "bairro": "",
        "cidade": "",
        "uf": "",
        "cep": "",
    }


def _norm_loc(s: str) -> str:
    t = normalize_q(s).lower()
    t = (
        t.replace("á", "a")
        .replace("à", "a")
        .replace("â", "a")
        .replace("ã", "a")
        .replace("é", "e")
        .replace("ê", "e")
        .replace("í", "i")
        .replace("ó", "o")
        .replace("ô", "o")
        .replace("õ", "o")
        .replace("ú", "u")
        .replace("ç", "c")
    )
    return t


def _bairro_igual_cidade(bairro: str, cidade: str) -> bool:
    b = _norm_loc(bairro)
    c = _norm_loc(cidade)
    if not b or not c:
        return False
    return b == c or b in c or c in b


def _parse_nominatim_reverse(data: dict[str, Any]) -> dict[str, str]:
    out = _endereco_dict_vazio()
    addr = data.get("address") or {}
    uf = _pick_address_field(addr, "ISO3166-2-lvl4")
    if uf and "-" in uf:
        uf = uf.split("-", 1)[-1]
    elif uf:
        uf = ""
    out["logradouro"] = _pick_address_field(
        addr, "road", "pedestrian", "footway", "residential", "path", "cycleway"
    )
    out["numero"] = _pick_address_field(addr, "house_number")
    out["cidade"] = _pick_address_field(
        addr, "city", "town", "municipality", "village", "county"
    )
    out["bairro"] = _pick_address_field(
        addr, "neighbourhood", "quarter", "hamlet", "city_district", "suburb"
    )
    if _bairro_igual_cidade(out["bairro"], out["cidade"]):
        out["bairro"] = _pick_address_field(addr, "neighbourhood", "quarter", "hamlet")
    out["uf"] = uf[:2].upper()
    out["cep"] = _pick_address_field(addr, "postcode")
    return out


def nominatim_reverse_geocode(lat: float, lon: float) -> dict[str, str]:
    ck = "nom_rev_" + hashlib.sha256(f"{lat:.6f},{lon:.6f}".encode()).hexdigest()[:40]
    cached = cache.get(ck)
    if isinstance(cached, dict) and "logradouro" in cached:
        return dict(cached)

    _throttle_nominatim()
    try:
        r = requests.get(
            NOMINATIM_REVERSE,
            params={"lat": lat, "lon": lon, "format": "json", "addressdetails": 1},
            headers={"User-Agent": USER_AGENT, "Accept-Language": "pt-BR,pt,en"},
            timeout=18,
        )
        if r.status_code != 200:
            return _endereco_dict_vazio()
        data = r.json()
        if not isinstance(data, dict):
            return _endereco_dict_vazio()
        parsed = _parse_nominatim_reverse(data)
        cache.set(ck, parsed, 86400)
        return parsed
    except Exception:
        return _endereco_dict_vazio()


def _google_component(components: list[dict[str, Any]], type_name: str, *, short: bool = False) -> str:
    for comp in components:
        if type_name in (comp.get("types") or []):
            key = "short_name" if short else "long_name"
            val = comp.get(key)
            if val and str(val).strip():
                return str(val).strip()
    return ""


def google_reverse_geocode(lat: float, lon: float) -> dict[str, str]:
    api_key = _google_maps_api_key()
    if not api_key:
        return _endereco_dict_vazio()
    ck = "g_rev2_" + hashlib.sha256(f"{lat:.6f},{lon:.6f}".encode()).hexdigest()[:40]
    cached = cache.get(ck)
    if isinstance(cached, dict) and "logradouro" in cached:
        return dict(cached)
    try:
        r = requests.get(
            GOOGLE_GEOCODE_URL,
            params={
                "latlng": f"{lat},{lon}",
                "key": api_key,
                "language": "pt-BR",
            },
            timeout=15,
        )
        if r.status_code != 200:
            return _endereco_dict_vazio()
        data = r.json()
        if data.get("status") != "OK" or not data.get("results"):
            cache.set(ck, _endereco_dict_vazio(), 300)
            return _endereco_dict_vazio()
        out = _endereco_dict_vazio()
        bairro_cands: list[str] = []
        for res in data.get("results") or []:
            comps = res.get("address_components") or []
            for type_name in (
                "neighborhood",
                "sublocality_level_2",
                "sublocality_level_1",
                "sublocality",
            ):
                val = _google_component(comps, type_name)
                if val and val not in bairro_cands:
                    bairro_cands.append(val)
            if not out["logradouro"]:
                out["logradouro"] = _google_component(comps, "route") or _google_component(
                    comps, "street_address"
                )
            if not out["numero"]:
                out["numero"] = _google_component(comps, "street_number")
            if not out["cidade"]:
                out["cidade"] = _google_component(
                    comps, "administrative_area_level_2"
                ) or _google_component(comps, "locality")
            if not out["uf"]:
                out["uf"] = _google_component(comps, "administrative_area_level_1", short=True)
            if not out["cep"]:
                out["cep"] = _google_component(comps, "postal_code")
        cidade_norm = _norm_loc(out["cidade"])
        for cand in bairro_cands:
            if _norm_loc(cand) != cidade_norm:
                out["bairro"] = cand
                break
        cache.set(ck, out, 86400)
        return out
    except Exception:
        return _endereco_dict_vazio()


def _inferir_bairro_jacupiranga(out: dict[str, str], lat: float, lon: float) -> str:
    from produtos.entrega_bairros_data import (
        BAIRROS_JACUPI_URBANOS,
        JACUPIRANGA_CENTRO_REF_LL,
        JACUPIRANGA_LOGRADOUROS_CENTRO,
    )

    log = _norm_loc(out.get("logradouro") or "")
    for trecho in JACUPIRANGA_LOGRADOUROS_CENTRO:
        if trecho in log:
            return "Centro"
    if log and haversine_km((lat, lon), JACUPIRANGA_CENTRO_REF_LL) <= 2.5:
        return "Centro"
    for nome in BAIRROS_JACUPI_URBANOS:
        if _norm_loc(nome) in log:
            return nome
    return ""


def _bairro_na_lista_jacupi(nome: str) -> str:
    from produtos.entrega_bairros_data import BAIRROS_JACUPI_RURAIS, BAIRROS_JACUPI_URBANOS

    alvo = _norm_loc(nome)
    if not alvo:
        return ""
    for item in BAIRROS_JACUPI_URBANOS + BAIRROS_JACUPI_RURAIS:
        if _norm_loc(item) == alvo:
            return item
    return ""


def _ajustar_endereco_pos_geocode(out: dict[str, str], lat: float, lon: float) -> dict[str, str]:
    from produtos.entrega_bairros_data import JACUPIRANGA_CEP_PADRAO

    merged = dict(out or _endereco_dict_vazio())
    if _bairro_igual_cidade(merged.get("bairro", ""), merged.get("cidade", "")):
        merged["bairro"] = ""
    if _norm_loc(merged.get("cidade")) == "jacupiranga":
        if not str(merged.get("cep") or "").strip():
            merged["cep"] = JACUPIRANGA_CEP_PADRAO
        if not str(merged.get("bairro") or "").strip():
            inferido = _inferir_bairro_jacupiranga(merged, lat, lon)
            if inferido:
                merged["bairro"] = inferido
    if merged.get("bairro"):
        merged["bairro"] = _bairro_na_lista_jacupi(merged["bairro"])
    return merged


def reverse_geocode_endereco(lat: float, lon: float, *, ajustar_bairro: bool = True) -> dict[str, str]:
    endereco = google_reverse_geocode(lat, lon)
    if not any(str(v or "").strip() for v in endereco.values()):
        endereco = nominatim_reverse_geocode(lat, lon)
    if ajustar_bairro:
        return _ajustar_endereco_pos_geocode(endereco, lat, lon)
    return endereco


def endereco_from_plus_ou_maps(texto: str) -> dict[str, Any]:
    """Resolve Plus Code / Maps / endereço e devolve campos estruturados."""
    nq = normalize_q(texto)
    if not nq:
        return {"ok": False, "erro": "Informe o Plus Code ou endereço."}
    ll, fonte = resolve_parada_latlng(nq, nq, _JACUPIRANGA_REF_LL)
    if not ll:
        return {"ok": False, "erro": fonte or "Não foi possível localizar o Plus Code."}
    endereco = reverse_geocode_endereco(ll[0], ll[1])
    return {
        "ok": True,
        "fonte": fonte,
        "lat": ll[0],
        "lng": ll[1],
        "endereco": endereco,
    }


def _google_maps_api_key() -> str:
    return getattr(settings, "GOOGLE_MAPS_API_KEY", "") or ""


def google_drive_distance_matrix_km(
    points: list[tuple[float, float]],
    api_key: str,
) -> tuple[list[list[float]] | None, list[str]]:
    """
    Matriz n×n em km (estrada, ``driving``). Pares sem rota no Google usam Haversine.

    Limite da API: até 25 origens e 25 destinos por requisição (= até 24 paradas + origem).
    """
    avisos_loc: list[str] = []
    n = len(points)
    if n < 2:
        return [[0.0] * n for _ in range(n)], avisos_loc
    if n > 25:
        return None, ["Máximo 25 pontos (origem + paradas) para matriz Google."]
    fallback = _haversine_matrix_km(points)
    if not (api_key or "").strip():
        return None, avisos_loc

    cache_key = (
        "gdm_km_"
        + hashlib.sha256(
            "|".join(f"{a:.6f},{b:.6f}" for a, b in points).encode(),
        ).hexdigest()[:48]
    )
    cached = cache.get(cache_key)
    if isinstance(cached, dict) and cached.get("ver") == 1 and isinstance(cached.get("m"), list):
        try:
            cm = cached["m"]
            if len(cm) == n and all(len(row) == n for row in cm):
                return cm, list(cached.get("avisos", []) or [])
        except Exception:
            pass

    pipe = "|".join(f"{lat},{lng}" for lat, lng in points)
    try:
        r = requests.get(
            GOOGLE_DISTANCE_MATRIX_URL,
            params={
                "origins": pipe,
                "destinations": pipe,
                "mode": "driving",
                "units": "metric",
                "key": api_key.strip(),
            },
            timeout=35,
        )
        data = r.json()
    except Exception as exc:
        return None, [f"Google Distance Matrix indisponível: {str(exc)[:120]}"]

    status = str(data.get("status") or "")
    if status != "OK":
        err = str(data.get("error_message") or data.get("status") or "?")
        return None, [f"Google Distance Matrix: {err[:200]}"]

    rows_raw = data.get("rows")
    if not isinstance(rows_raw, list) or len(rows_raw) != n:
        return None, ["Resposta Google Distance Matrix em formato inesperado."]

    mat: list[list[float]] = [[0.0] * n for _ in range(n)]
    any_fallback = False
    for i in range(n):
        row = rows_raw[i]
        els = row.get("elements") if isinstance(row, dict) else None
        if not isinstance(els, list) or len(els) != n:
            return None, ["Resposta Google Distance Matrix (linhas) incompleta."]
        for j in range(n):
            if i == j:
                mat[i][j] = 0.0
                continue
            el = els[j] if isinstance(els[j], dict) else {}
            if str(el.get("status") or "") == "OK" and isinstance(el.get("distance"), dict):
                val = el["distance"].get("value")
                if val is not None:
                    mat[i][j] = float(val) / 1000.0
                    continue
            mat[i][j] = fallback[i][j]
            any_fallback = True

    if any_fallback:
        avisos_loc.append(
            "Alguns trechos usaram distância em linha reta (Google não calculou rota de carro entre o par)."
        )

    cache.set(
        cache_key,
        {"ver": 1, "m": mat, "avisos": avisos_loc},
        3600,
    )
    return mat, avisos_loc


def ordenar_entregas_por_proximidade(
    origem_texto: str,
    paradas: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    origem_texto: lat,lng ou endereço (geocodifica se necessário).
    paradas: [{ "id", "texto", "label", "maps_url_manual"? }, ...]
    """
    avisos: list[str] = []
    ot = str(origem_texto or "").strip()
    if not ot:
        return {"ok": False, "erro": "Origem vazia. Configure LOJA_MAPS_ORIGEM_* ou escolha a loja no painel."}

    origin_ll = parse_lat_lng_text(ot)
    if origin_ll:
        origem_fonte = "coord"
    else:
        origin_ll, oerr = nominatim_geocode(ot)
        if not origin_ll:
            return {"ok": False, "erro": f"Não foi possível localizar a origem: {oerr or '?'}"}
        origem_fonte = "geocode"
        avisos.append("Origem geocodificada por texto — confira se o ponto está correto.")

    if not paradas or not isinstance(paradas, list):
        return {"ok": False, "erro": "Informe ao menos uma parada."}
    if len(paradas) > 23:
        return {"ok": False, "erro": "Máximo de 23 paradas por rota (limite do Maps)."}

    resolved: list[dict[str, Any]] = []
    for i, p in enumerate(paradas):
        pid = p.get("id")
        texto = str(p.get("texto") or "").strip()
        label = str(p.get("label") or texto or f"Parada {i + 1}")[:200]
        mum = str(p.get("maps_url_manual") or "").strip()
        ll, fonte = resolve_parada_latlng(texto, mum, ref_ll=origin_ll)
        item = {
            "id": pid,
            "label": label,
            "texto": texto or label,
            "maps_url_manual": mum,
            "lat": ll[0] if ll else None,
            "lng": ll[1] if ll else None,
            "fonte_coord": fonte if ll else None,
            "geocode_erro": None if ll else fonte,
        }
        resolved.append(item)

    ok_pts = [x for x in resolved if x["lat"] is not None]
    bad_pts = [x for x in resolved if x["lat"] is None]
    if not ok_pts:
        return {
            "ok": False,
            "erro": "Nenhuma parada pôde ser localizada. Inclua Plus Code, endereço ou link do Maps com local.",
            "paradas": resolved,
        }

    if bad_pts:
        avisos.append(
            f"{len(bad_pts)} parada(s) sem coordenadas — ficaram por último na lista (confira manualmente)."
        )

    all_points: list[tuple[float, float]] = [origin_ll] + [
        (float(p["lat"]), float(p["lng"])) for p in ok_pts
    ]
    modo_ordem = "haversine"
    dist_mat = _haversine_matrix_km(all_points)

    api_key = _google_maps_api_key()
    gmat, gavisos = google_drive_distance_matrix_km(all_points, api_key)
    if gmat is not None:
        dist_mat = gmat
        modo_ordem = "google_driving"
        avisos.extend(gavisos)
    else:
        avisos.extend(gavisos)
        if api_key and not gavisos:
            avisos.append(
                "Ordenação por linha reta (Distance Matrix não retornou matriz)."
            )

    ordered: list[dict[str, Any]] = []
    n_pts = len(all_points)
    unvisited_ix = set(range(1, n_pts))
    current_ix = 0
    ordem = 0
    total_km = 0.0
    while unvisited_ix:
        best_j = min(unvisited_ix, key=lambda j: dist_mat[current_ix][j])
        d = float(dist_mat[current_ix][best_j])
        total_km += d
        p = ok_pts[best_j - 1]
        ordem += 1
        ordered.append(
            {
                "id": p["id"],
                "ordem": ordem,
                "label": p["label"],
                "texto": p["texto"],
                "maps_url_manual": p.get("maps_url_manual") or "",
                "km_da_anterior": round(d, 2),
                "lat": p["lat"],
                "lng": p["lng"],
                "fonte_coord": p.get("fonte_coord"),
            }
        )
        current_ix = best_j
        unvisited_ix.discard(best_j)

    for p in bad_pts:
        ordem += 1
        ordered.append(
            {
                "id": p["id"],
                "ordem": ordem,
                "label": p["label"],
                "texto": p["texto"],
                "maps_url_manual": p.get("maps_url_manual") or "",
                "km_da_anterior": None,
                "lat": None,
                "lng": None,
                "fonte_coord": None,
                "geocode_erro": p.get("geocode_erro"),
            }
        )

    return {
        "ok": True,
        "origem": {
            "lat": origin_ll[0],
            "lng": origin_ll[1],
            "fonte": origem_fonte,
            "texto": ot,
        },
        "modo_ordem": modo_ordem,
        "paradas_ordenadas": ordered,
        "km_total_estimado": round(total_km, 2),
        "avisos": avisos,
    }
