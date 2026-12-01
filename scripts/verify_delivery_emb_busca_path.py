#!/usr/bin/env python3
"""Path detalhado — DELIVERY-EMB-BUSCA (Outros tamanhos = motor PDV)."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch as mock_patch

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
    print("== DELIVERY-EMB-BUSCA (path detalhado) ==")
    os.chdir(ROOT)
    # Tip do teste pode estar à frente (ex. Pedido UX 123). O pacote pronto é v122.
    cutover_p0 = ROOT / "scripts/cutover_loja_checklist_0112c_delivery_emb_busca.sh"
    cut0 = cutover_p0.read_text(encoding="utf-8") if cutover_p0.is_file() else ""
    ready_sha_p = ROOT / "scripts/prep_ready_0112c_delivery_emb_busca.sha"
    ready_sha = (
        ready_sha_p.read_text(encoding="utf-8").strip() if ready_sha_p.is_file() else ""
    )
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
        "version_pacote_122",
        ver_pacote.startswith("27.26.122") or 'VER="27.26.122"' in cut0,
        ver_pacote or "sem SHA",
    )
    tip_ver = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    check(
        "tip_teste_nao_atrasa_pacote",
        tip_ver >= "27.26.122",
        tip_ver,
    )

    util = ROOT / "produtos/catalogo_delivery_util.py"
    tpl = ROOT / "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html"
    tests = ROOT / "produtos/tests_delivery_embalagens_busca.py"
    view = ROOT / "produtos/views_catalogo_delivery.py"
    urls = ROOT / "produtos/urls.py"

    check("util_existe", util.is_file())
    check("tpl_existe", tpl.is_file())
    check("tests_existe", tests.is_file())

    u = util.read_text(encoding="utf-8") if util.is_file() else ""
    t = tpl.read_text(encoding="utf-8") if tpl.is_file() else ""
    v = view.read_text(encoding="utf-8") if view.is_file() else ""
    urls_txt = urls.read_text(encoding="utf-8") if urls.is_file() else ""

    check("usa_motor_pdv", "buscar_produtos_motor_pdv" in u)
    check("nao_icontains_frase", "nome__icontains=termo" not in u)
    check("retorna_codigo", '"codigo": codigo' in u or "'codigo': codigo" in u)
    check(
        "funcao_vinculo",
        "def listar_produtos_delivery_para_vinculo" in u,
    )
    check(
        "api_view",
        "def api_catalogo_embalagens_busca" in v
        and "listar_produtos_delivery_para_vinculo" in v,
    )
    check(
        "url_embalagens",
        "catalogo/api/embalagens/busca/" in urls_txt
        and "api_catalogo_embalagens_busca" in urls_txt,
    )
    check(
        "placeholder_gm",
        "Buscar pelo nome ou código GM" in t,
    )
    check(
        "lista_mostra_codigo",
        "it.codigo" in t and "cod + ' · '" in t,
    )
    check(
        "fetch_api",
        "/catalogo/api/embalagens/busca/?q=" in t,
    )

    # Unitários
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

    # Função + API com motor mockado (nome multi-palavra + GM)
    sys.path.insert(0, str(ROOT))
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
    import django

    django.setup()
    from produtos.catalogo_delivery_util import listar_produtos_delivery_para_vinculo
    from django.test import RequestFactory
    from django.contrib.auth import get_user_model
    from produtos import views_catalogo_delivery as vcd

    fake_docs = [
        {
            "Id": "pid-10",
            "CodigoNFe": "GM100-10",
            "Nome": "Racao Estimacao Ouro 10kg",
            "ValorVenda": 89.9,
            "Unidade": "UN",
        },
        {
            "Id": "pid-15",
            "CodigoNFe": "GM100-15",
            "Nome": "Racao Estimacao Ouro 15kg",
            "ValorVenda": 120,
            "Unidade": "UN",
        },
    ]

    with (
        mock_patch(
            "produtos.busca_produtos_mongo.buscar_produtos_motor_pdv",
            return_value=fake_docs,
        ) as motor,
        mock_patch(
            "produtos.catalogo_delivery_util.ProdutoGestaoOverlayAgro.objects"
        ) as objects,
    ):
        objects.filter.return_value = []
        out_nome = listar_produtos_delivery_para_vinculo(
            q="Racao estimacao ouro cachorro", limite=40
        )
        out_gm = listar_produtos_delivery_para_vinculo(q="GM100-15", limite=40)

    check("motor_chamado_nome", motor.call_count >= 1)
    check("achou_por_nome", len(out_nome) == 2, str(len(out_nome)))
    check(
        "codigo_no_resultado",
        out_nome and out_nome[0].get("codigo") == "GM100-10",
        str(out_nome[0] if out_nome else None),
    )
    check("achou_por_gm_mock", len(out_gm) == 2)  # mock devolve a lista; motor recebe o termo
    check(
        "motor_recebeu_gm",
        any(c.args and c.args[0] == "GM100-15" for c in motor.call_args_list),
        str(motor.call_args_list),
    )

    # q curto
    check("q_curto_vazio", listar_produtos_delivery_para_vinculo(q="a") == [])

    # API JSON
    User = get_user_model()
    staff = User(username="verify-emb", is_staff=True, is_active=True)
    rf = RequestFactory()
    req = rf.get("/catalogo/api/embalagens/busca/", {"q": "GM100-10"})
    req.user = staff
    with (
        mock_patch(
            "produtos.busca_produtos_mongo.buscar_produtos_motor_pdv",
            return_value=fake_docs,
        ),
        mock_patch(
            "produtos.catalogo_delivery_util.ProdutoGestaoOverlayAgro.objects"
        ) as objects2,
    ):
        objects2.filter.return_value = []
        resp = vcd.api_catalogo_embalagens_busca(req)
    import json

    body = json.loads(resp.content.decode("utf-8"))
    check("api_ok", bool(body.get("ok")), str(body)[:120])
    check(
        "api_itens",
        isinstance(body.get("itens"), list) and len(body["itens"]) == 2,
        str(body.get("itens"))[:160],
    )
    check(
        "api_tem_codigo",
        body.get("itens") and "codigo" in body["itens"][0],
        str(body.get("itens", [{}])[0])[:120],
    )

    # Prep / cutover
    patch_p = ROOT / "scripts/prep_patch_checklist_0112c_delivery_emb_busca.patch"
    cutover_p = ROOT / "scripts/cutover_loja_checklist_0112c_delivery_emb_busca.sh"
    preflight_p = ROOT / "scripts/preflight_loja_checklist_0112c_delivery_emb_busca.sh"
    rollback_doc = ROOT / "docs/ROLLBACK-CHECKLIST-0112c-delivery-emb-busca.md"
    deploy_doc = ROOT / "docs/DEPLOY-PREP-CHECKLIST-0112c-delivery-emb-busca.md"
    ready_sha = ROOT / "scripts/prep_ready_0112c_delivery_emb_busca.sha"

    check("prep_patch_existe", patch_p.is_file())
    if patch_p.is_file():
        patch = patch_p.read_text(encoding="utf-8", errors="replace")
        files = [
            line.split(" b/", 1)[1]
            for line in patch.splitlines()
            if line.startswith("diff --git ")
        ]
        ban = "banana.md"
        check(
            "prep_patch_sem_banana",
            f"diff --git a/{ban}" not in patch and f"+++ b/{ban}" not in patch,
        )
        check(
            "prep_patch_motor",
            "buscar_produtos_motor_pdv" in patch,
        )
        check(
            "prep_patch_gm_ui",
            "Buscar pelo nome ou código GM" in patch and "it.codigo" in patch,
        )
        expected = {
            "VERSION",
            "produtos/catalogo_delivery_util.py",
            "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html",
            "produtos/tests_delivery_embalagens_busca.py",
        }
        check(
            "prep_patch_arquivos",
            set(files) == expected,
            str(files),
        )

    check("cutover_existe", cutover_p.is_file())
    if cutover_p.is_file():
        cut = cutover_p.read_text(encoding="utf-8")
        check("cutover_senha", "99738595" in cut and "--exec" in cut)
        check("cutover_base_loja", "7f24d5b3" in cut)
        check("cutover_nao_merge_teste", "Não é merge do teste" in cut or "Nao e merge do teste" in cut)
        check("cutover_so_push_sha", 'push origin "$NOVO:producao"' in cut)
        check("cutover_ver_122", "27.26.122" in cut)

    check("preflight_existe", preflight_p.is_file())
    check("rollback_doc", rollback_doc.is_file())
    check("deploy_doc", deploy_doc.is_file())
    check("ready_sha", ready_sha.is_file())

    print("")
    if fails:
        print(f"VERIFY_FAIL {len(fails)} — " + ", ".join(fails))
        return 1
    print(f"VERIFY_OK {oks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
