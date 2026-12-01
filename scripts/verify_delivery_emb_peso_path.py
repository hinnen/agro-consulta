#!/usr/bin/env python3
"""Path detalhado — DELIVERY-EMB-PESO (Outros tamanhos: peso do cadastro)."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch as mock_patch

ROOT = Path(__file__).resolve().parents[1]
fails: list[str] = []
oks = 0


def check(name: str, ok: bool, detail: str = "") -> None:
    global oks
    if ok:
        oks += 1
        print(f"  OK  {name}" + (f" -- {detail}" if detail else ""))
    else:
        fails.append(name)
        print(f"  FAIL {name}" + (f" -- {detail}" if detail else ""))


def main() -> int:
    print("== DELIVERY-EMB-PESO (path detalhado) ==")
    os.chdir(ROOT)

    cutover_p = ROOT / "scripts/cutover_loja_checklist_0112e_delivery_emb_peso.sh"
    cut = cutover_p.read_text(encoding="utf-8") if cutover_p.is_file() else ""
    ready_sha_p = ROOT / "scripts/prep_ready_0112e_delivery_emb_peso.sha"
    ready_sha = ready_sha_p.read_text(encoding="utf-8").strip() if ready_sha_p.is_file() else ""
    ver_pacote = ""
    if ready_sha:
        rver = subprocess.run(
            ["git", "show", f"{ready_sha}:VERSION"],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if rver.returncode == 0:
            ver_pacote = (rver.stdout or "").strip()
    check(
        "version_pacote_127",
        ver_pacote.startswith("27.26.127") or 'VER="27.26.127"' in cut,
        ver_pacote or "sem SHA",
    )
    tip = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    check("tip_teste_ok", tip >= "27.26.127", tip)

    util = ROOT / "produtos/catalogo_delivery_util.py"
    tpl = ROOT / "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html"
    tests = ROOT / "produtos/tests_delivery_embalagens_busca.py"
    u = util.read_text(encoding="utf-8") if util.is_file() else ""
    t = tpl.read_text(encoding="utf-8") if tpl.is_file() else ""

    check("util_existe", util.is_file())
    check("tpl_existe", tpl.is_file())
    check("tests_existe", tests.is_file())
    check("tem_inferir", "def inferir_peso_texto_vinculo" in u)
    check("tem_peso_gm", "def peso_texto_de_codigo_gm" in u)
    check("tem_peso_etiqueta", "def peso_texto_de_etiqueta" in u)
    check("usa_inferir_na_busca", "inferir_peso_texto_vinculo(" in u)
    check("usa_inferir_meta", u.count("inferir_peso_texto_vinculo(") >= 2)
    check("js_prioriza_cadastro", "peCad || peDel" in t)
    check("js_rotulo_peso", "it.peso_texto || it.rotulo" in t)

    r = subprocess.run(
        [
            str(ROOT / ".venv/bin/python"),
            "manage.py",
            "test",
            "produtos.tests_delivery_embalagens_busca",
            "-v0",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    check(
        "unit_tests",
        r.returncode == 0 and "FAILED" not in (r.stderr + r.stdout),
        (r.stderr or r.stdout)[-160:].replace("\n", " "),
    )

    sys.path.insert(0, str(ROOT))
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
    import django

    django.setup()
    from produtos.catalogo_delivery_util import (
        inferir_peso_texto_vinculo,
        listar_produtos_delivery_para_vinculo,
        peso_texto_de_codigo_gm,
    )
    from django.test import RequestFactory
    from django.contrib.auth import get_user_model
    from produtos import views_catalogo_delivery as vcd
    import json

    check(
        "caso_renan_gm0023_15",
        inferir_peso_texto_vinculo(
            peso_etiqueta="15",
            nome="Racao origens adulto 15kg",
            codigo_gm="GM0023-15",
            delivery_peso="1kg",
        )
        == "15 kg",
    )
    check(
        "gm_vence_titulo_1kg",
        inferir_peso_texto_vinculo(
            peso_etiqueta="",
            nome="Origens Adulto Carne E Frango 1Kg",
            codigo_gm="GM0023-15",
            delivery_peso="1kg",
        )
        == "15 kg",
    )
    check(
        "ave_sem_peso_vazio",
        inferir_peso_texto_vinculo(
            peso_etiqueta="",
            nome="Ave canário",
            codigo_gm="AVE99",
            delivery_peso="",
        )
        == "",
    )
    check("gm_15s", peso_texto_de_codigo_gm("GM0023-15S") == "15 kg")

    fake = [
        {
            "Id": "pid-a",
            "CodigoNFe": "GM0023-15",
            "Nome": "Racao origens adulto raças pequenas Carne Cereais 15kg",
            "ValorVenda": 169.9,
        }
    ]
    ov = MagicMock()
    ov.produto_externo_id = "pid-a"
    ov.nome = fake[0]["Nome"]
    ov.codigo_nfe = "GM0023-15"
    ov.peso_etiqueta = "15"
    ov.preco_venda = 169.9
    ov.unidade = "UN"
    ov.cadastro_extras = {
        "delivery": {
            "titulo": "Origens Adulto Raças Pequenas Carne E Frango 1Kg",
            "peso_texto": "1kg",
        }
    }
    with (
        mock_patch(
            "produtos.busca_produtos_mongo.buscar_produtos_motor_pdv",
            return_value=fake,
        ),
        mock_patch(
            "produtos.catalogo_delivery_util.ProdutoGestaoOverlayAgro.objects"
        ) as objects,
    ):
        objects.filter.return_value = [ov]
        out = listar_produtos_delivery_para_vinculo(q="gm0023", limite=10)
    check("busca_peso_15", out and out[0]["peso_texto"] == "15 kg", str(out[:1]))
    check("busca_nome_cadastro", out and "15kg" in out[0]["nome"], str(out[:1]))

    User = get_user_model()
    staff = User(username="verify-peso", is_staff=True, is_active=True)
    rf = RequestFactory()
    req = rf.get("/catalogo/api/embalagens/busca/", {"q": "gm0023"})
    req.user = staff
    with (
        mock_patch(
            "produtos.busca_produtos_mongo.buscar_produtos_motor_pdv",
            return_value=fake,
        ),
        mock_patch(
            "produtos.catalogo_delivery_util.ProdutoGestaoOverlayAgro.objects"
        ) as objects2,
    ):
        objects2.filter.return_value = [ov]
        resp = vcd.api_catalogo_embalagens_busca(req)
    body = json.loads(resp.content.decode("utf-8"))
    check("api_ok", bool(body.get("ok")))
    itens = body.get("itens") or []
    check(
        "api_peso_15",
        itens and itens[0].get("peso_texto") == "15 kg",
        str(itens[:1]),
    )

    patch_p = ROOT / "scripts/prep_patch_checklist_0112e_delivery_emb_peso.patch"
    preflight_p = ROOT / "scripts/preflight_loja_checklist_0112e_delivery_emb_peso.sh"
    rollback_doc = ROOT / "docs/ROLLBACK-CHECKLIST-0112e-delivery-emb-peso.md"
    deploy_doc = ROOT / "docs/DEPLOY-PREP-CHECKLIST-0112e-delivery-emb-peso.md"

    check("prep_patch_existe", patch_p.is_file())
    if patch_p.is_file():
        patch = patch_p.read_text(encoding="utf-8", errors="replace")
        files = [
            line.split(" b/", 1)[1]
            for line in patch.splitlines()
            if line.startswith("diff --git ")
        ]
        ban = "banana.md"
        check("prep_patch_sem_banana", f"diff --git a/{ban}" not in patch)
        check("prep_patch_inferir", "inferir_peso_texto_vinculo" in patch)
        check("prep_patch_gm0023", "GM0023-15" in patch or "15 kg" in patch)
        expected = {
            "VERSION",
            "produtos/catalogo_delivery_util.py",
            "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html",
            "produtos/tests_delivery_embalagens_busca.py",
        }
        check("prep_patch_arquivos", set(files) == expected, str(files))

    check("cutover_existe", cutover_p.is_file())
    if cutover_p.is_file():
        check("cutover_senha", "99738595" in cut and "--exec" in cut)
        check("cutover_base_loja", "c5939617" in cut)
        check("cutover_nao_merge", "Não é merge do teste" in cut or "Nao e merge do teste" in cut)
        check("cutover_so_push_sha", 'push origin "$NOVO:producao"' in cut)
        check("cutover_ver_127", "27.26.127" in cut)

    check("preflight_existe", preflight_p.is_file())
    check("rollback_doc", rollback_doc.is_file())
    check("deploy_doc", deploy_doc.is_file())
    check("ready_sha", bool(ready_sha))

    print("")
    if fails:
        print(f"VERIFY_FAIL {len(fails)} — " + ", ".join(fails))
        return 1
    print(f"VERIFY_OK {oks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
