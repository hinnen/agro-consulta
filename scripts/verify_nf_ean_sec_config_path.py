#!/usr/bin/env python
"""Prova NF-EAN-SEC-CFG — confiar EAN opcional/caixa (config + casar). VERIFY_OK / VERIFY_FAIL."""
from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

FAIL: list[str] = []
OK = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global OK
    if cond:
        OK += 1
        print(f"  OK  {name}" + (f" — {detail}" if detail else ""))
    else:
        FAIL.append(name + (f" — {detail}" if detail else ""))
        print(f"  FAIL {name}" + (f" — {detail}" if detail else ""))


def _read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8").replace("\r\n", "\n")


def main() -> None:
    import django

    django.setup()

    html = _read("produtos/templates/produtos/entrada_nota.html")
    util = _read("produtos/nfe_entrada_util.py")
    views = _read("produtos/views.py")
    urls = _read("produtos/urls.py")
    js = _read("produtos/static/produtos/js/agro_perf_config.js")
    models = _read("produtos/models.py")
    mig = _read("produtos/migrations/0161_entrada_nfe_config_agro.py")
    backup = _read("produtos/pg_backup_registry.py")

    print("== Markers ==")
    check("model", "class EntradaNfeConfigAgro" in models)
    check("mig_0161", "EntradaNfeConfigAgro" in mig)
    check("util_obter", "def obter_entrada_nfe_config" in util)
    check("util_salvar", "def salvar_entrada_nfe_confiar_ean_opcional_caixa" in util)
    check("util_match", "def match_tipo_confere_barras_etapa3" in util)
    check("util_emb_fn", "def _produto_pg_por_ean_embalagem" in util)
    check("util_mtipo", 'mtipo = "ean_embalagem"' in util)
    check("api_view", "def api_entrada_nota_config" in views)
    check("url", "api_entrada_nota_config" in urls and "api/entrada-nota/config/" in urls)
    check("html_var", "entradaNfeConfiarEanOpcionalCaixa" in html)
    check("html_gate_opc", "ean_overlay_opcional" in html)
    check("html_gate_emb", "ean_embalagem" in html)
    check("html_refresh", "function entradaNfeRefreshConfiarEanSecundario" in html)
    check("f11_toggle", "agro-perf-config-nf-sec" in js)
    check("f11_api", "/api/entrada-nota/config/" in js)
    check("backup", "EntradaNfeConfigAgro" in backup)

    from produtos.nfe_entrada_util import (
        match_tipo_confere_barras_etapa3,
        obter_entrada_nfe_config,
        salvar_entrada_nfe_confiar_ean_opcional_caixa,
        _produto_pg_por_ean_embalagem,
        casar_produtos_postgres,
    )
    from produtos.models import Produto, ProdutoGestaoOverlayAgro, EntradaNfeConfigAgro

    print("== Regra match tipo ==")
    for mt in ("ean", "ean_nfe", "ean_pg", "ean_overlay", "codigo_barras"):
        check(f"pri_{mt}", match_tipo_confere_barras_etapa3(mt, confiar_secundario=False))
    for mt in ("ean_overlay_opcional", "ean_embalagem", "ean_embalagem_nf", "ean_caixa"):
        check(f"sec_off_{mt}", not match_tipo_confere_barras_etapa3(mt, confiar_secundario=False))
        check(f"sec_on_{mt}", match_tipo_confere_barras_etapa3(mt, confiar_secundario=True))
    check("codigo_pg", not match_tipo_confere_barras_etapa3("codigo_pg", confiar_secundario=True))

    print("== Config Postgres ==")
    EntradaNfeConfigAgro.objects.all().delete()
    cfg0 = obter_entrada_nfe_config()
    check("cfg_default_off", cfg0.confiar_ean_opcional_caixa is False)
    cfg1 = salvar_entrada_nfe_confiar_ean_opcional_caixa(True, operador="verify")
    check("cfg_on", cfg1.confiar_ean_opcional_caixa is True, cfg1.atualizado_por)
    cfg2 = salvar_entrada_nfe_confiar_ean_opcional_caixa(False, operador="verify")
    check("cfg_off", cfg2.confiar_ean_opcional_caixa is False)

    print("== Casar por EAN embalagem ==")
    pid = "verify-ean-emb-cfg"
    ean_cx = "17896061731065"
    ean_un = "7896061731068"
    cprod = "FORN-EMB-CFG"
    ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=pid).delete()
    Produto.objects.filter(produto_externo_id=pid).delete()
    Produto.objects.filter(codigo_barras=ean_un).delete()
    p = Produto.objects.create(
        produto_externo_id=pid,
        nome="Pepino verify emb",
        codigo_barras=ean_un,
        codigo_nfe="GM-VERIFY-EMB",
        codigo_interno=cprod,
    )
    ProdutoGestaoOverlayAgro.objects.create(
        produto_externo_id=pid,
        codigo_barras=ean_un,
        cadastro_extras={"entrada_nfe_ean_embalagem": ean_cx},
    )
    hit = _produto_pg_por_ean_embalagem(ean_cx)
    check("emb_resolve", hit is not None and str(hit.produto_externo_id) == pid)
    itens = [{"ean": ean_cx, "c_prod": "OUTRO-COD", "x_prod": "x"}]
    out = casar_produtos_postgres(itens)
    check("casar_mtipo", out and out[0].get("match_tipo") == "ean_embalagem", str(out[0].get("match_tipo")))
    check("casar_pid", out and str(out[0].get("produto_id") or "") == pid)

    print("== API ==")
    from django.contrib.auth import get_user_model
    from django.test import RequestFactory
    from produtos.views import api_entrada_nota_config

    User = get_user_model()
    u, _ = User.objects.get_or_create(username="verify_nf_ean_sec", defaults={"is_staff": True})
    rf = RequestFactory()
    salvar_entrada_nfe_confiar_ean_opcional_caixa(False, operador="verify")
    req = rf.get("/api/entrada-nota/config/")
    req.user = u
    r = api_entrada_nota_config(req)
    import json as _json

    j = _json.loads(r.content.decode("utf-8"))
    check("api_get", r.status_code == 200 and j.get("ok") and j.get("confiar_ean_opcional_caixa") is False)
    req2 = rf.post(
        "/api/entrada-nota/config/",
        data='{"confiar_ean_opcional_caixa": true}',
        content_type="application/json",
    )
    req2.user = u
    r2 = api_entrada_nota_config(req2)
    j2 = _json.loads(r2.content.decode("utf-8"))
    check("api_post_on", r2.status_code == 200 and j2.get("ok") and j2.get("confiar_ean_opcional_caixa") is True)
    req3 = rf.get("/api/entrada-nota/config/")
    req3.user = u
    r3 = api_entrada_nota_config(req3)
    j3 = _json.loads(r3.content.decode("utf-8"))
    check("api_get_on", r3.status_code == 200 and j3.get("confiar_ean_opcional_caixa") is True)
    salvar_entrada_nfe_confiar_ean_opcional_caixa(False, operador="verify")

    # limpeza
    ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id=pid).delete()
    Produto.objects.filter(pk=p.pk).delete()

    print()
    if FAIL:
        print(f"VERIFY_FAIL {len(FAIL)}")
        for x in FAIL:
            print(f"  - {x}")
        sys.exit(1)
    print(f"VERIFY_OK {OK}")


if __name__ == "__main__":
    main()
