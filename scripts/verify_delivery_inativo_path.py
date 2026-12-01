#!/usr/bin/env python3
"""Path detalhado — DELIVERY-INATIVO (cadastro inativo some da vitrine)."""
from __future__ import annotations

import os
import subprocess
import sys
from decimal import Decimal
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
    print("== DELIVERY-INATIVO (path detalhado) ==")
    os.chdir(ROOT)

    cutover_p = ROOT / "scripts/cutover_loja_checklist_0112f_delivery_inativo.sh"
    cut = cutover_p.read_text(encoding="utf-8") if cutover_p.is_file() else ""
    ready_sha_p = ROOT / "scripts/prep_ready_0112f_delivery_inativo.sha"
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
        "version_pacote_128",
        ver_pacote.startswith("27.26.128") or 'VER="27.26.128"' in cut,
        ver_pacote or "sem SHA",
    )
    tip = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    check("tip_teste_ok", tip >= "27.26.128", tip)

    util = ROOT / "produtos/catalogo_delivery_util.py"
    views = ROOT / "produtos/views.py"
    tests = ROOT / "produtos/tests_delivery_cadastro_inativo.py"
    u = util.read_text(encoding="utf-8") if util.is_file() else ""
    v = views.read_text(encoding="utf-8") if views.is_file() else ""

    check("util_existe", util.is_file())
    check("views_existe", views.is_file())
    check("tests_existe", tests.is_file())
    check("tem_helper", "def cadastro_permite_vitrine_delivery" in u)
    check("filtra_candidatos", "cadastro_permite_vitrine_delivery(ov=ov, pg=produtos_pg.get(pid))" in u)
    check("filtra_embalagem", "Tamanho vinculado inativo" in u)
    check("save_desliga_delivery", "Cadastro inativo: desliga Delivery" in v)
    check("save_ativo_false", "ov.ativo_exibicao is False" in v and 'd_off["ativo"] = False' in v)

    r = subprocess.run(
        [
            str(ROOT / ".venv/bin/python"),
            "manage.py",
            "test",
            "produtos.tests_delivery_cadastro_inativo",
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
        (r.stderr or r.stdout)[-180:].replace("\n", " "),
    )

    sys.path.insert(0, str(ROOT))
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
    import django

    django.setup()
    from produtos.catalogo_delivery_util import (
        cadastro_permite_vitrine_delivery,
        listar_itens_catalogo,
    )
    from produtos.models import Produto, ProdutoGestaoOverlayAgro

    # Caso Renan: GM0023-10 Frango inativo com Delivery ainda ligado
    ov_in = ProdutoGestaoOverlayAgro(
        produto_externo_id="AGROEE18B28BDDCE2A60E35ACEB0",
        nome="Raçao origens adulto raças pequenas  Frango Cereais 10kg",
        codigo_nfe="GM0023-10",
        preco_venda=Decimal("129.90"),
        ativo_exibicao=False,
        cadastro_extras={
            "delivery": {
                "ativo": True,
                "titulo": "Origens Adulto Raças Pequenas Carne E Frango 1Kg",
                "peso_texto": "1kg",
                "categoria_id": 0,
                "embalagens": [],
            }
        },
    )
    pg_in = Produto(
        produto_externo_id="AGROEE18B28BDDCE2A60E35ACEB0",
        nome=ov_in.nome,
        ativo=False,
        cadastro_inativo=True,
        preco_venda=Decimal("129.90"),
    )
    check(
        "caso_renan_helper",
        cadastro_permite_vitrine_delivery(ov=ov_in, pg=pg_in) is False,
    )

    ov_ok = ProdutoGestaoOverlayAgro(
        produto_externo_id="AGROC0543059876A2CC31BF0B538",
        nome="Raçao origens adulto raças pequenas Carne Cereais 1kg",
        codigo_nfe="GM0023-1",
        preco_venda=Decimal("12.60"),
        ativo_exibicao=True,
        cadastro_extras={
            "delivery": {
                "ativo": True,
                "titulo": "Origens | Premium Especial | 22% | Carne E Cereais",
                "peso_texto": "1 kg",
                "categoria_id": 0,
                "embalagens": [
                    {"produto_id": "699382cb4f504f3b9b79489b", "rotulo": "15 kg"},
                    {"produto_id": "AGROEE18B28BDDCE2A60E35ACEB0", "rotulo": "10 kg"},
                ],
            }
        },
    )
    pg_ok = Produto(
        produto_externo_id="AGROC0543059876A2CC31BF0B538",
        nome=ov_ok.nome,
        ativo=True,
        cadastro_inativo=False,
        preco_venda=Decimal("12.60"),
    )
    ov_15 = ProdutoGestaoOverlayAgro(
        produto_externo_id="699382cb4f504f3b9b79489b",
        nome="Raçao 15kg",
        codigo_nfe="GM0023-15",
        preco_venda=Decimal("169.90"),
        ativo_exibicao=True,
        cadastro_extras={"delivery": {"ativo": False}},
    )
    pg_15 = Produto(
        produto_externo_id="699382cb4f504f3b9b79489b",
        nome="Raçao 15kg",
        ativo=True,
        cadastro_inativo=False,
        preco_venda=Decimal("169.90"),
    )

    class _OVQS:
        def __init__(self, rows):
            self._rows = rows

        def exclude(self, *a, **k):
            return self

        def filter(self, *a, **k):
            # missing siblings query
            ids = None
            if "produto_externo_id__in" in k:
                ids = set(k["produto_externo_id__in"])
                return [r for r in self._rows if r.produto_externo_id in ids]
            return list(self._rows)

    class _CatQS:
        def filter(self, *a, **k):
            return self

        def select_related(self, *a, **k):
            return []

    class _ProdQS:
        def __init__(self, rows):
            self._rows = rows

        def filter(self, *a, **k):
            return list(self._rows)

    with (
        mock_patch(
            "produtos.catalogo_delivery_util.ProdutoGestaoOverlayAgro.objects",
            _OVQS([ov_in, ov_ok, ov_15]),
        ),
        mock_patch(
            "produtos.catalogo_delivery_util.CatalogoDeliveryCategoria.objects",
            _CatQS(),
        ),
        mock_patch(
            "produtos.catalogo_delivery_util.Produto.objects",
            _ProdQS([pg_in, pg_ok, pg_15]),
        ),
        mock_patch(
            "produtos.catalogo_delivery_util.mapa_saldos_operacionais_agro",
            return_value={},
        ),
    ):
        out = listar_itens_catalogo()

    ids = [i.get("id") for i in out]
    check("vitrine_sem_inativo", "AGROEE18B28BDDCE2A60E35ACEB0" not in ids, str(ids))
    check("vitrine_com_ativo", "AGROC0543059876A2CC31BF0B538" in ids, str(ids))
    card = next((i for i in out if i.get("id") == "AGROC0543059876A2CC31BF0B538"), None)
    emb_ids = [e.get("produto_id") for e in (card or {}).get("embalagens") or []]
    check(
        "emb_sem_inativo",
        "AGROEE18B28BDDCE2A60E35ACEB0" not in emb_ids,
        str(emb_ids),
    )
    check("emb_com_15", "699382cb4f504f3b9b79489b" in emb_ids, str(emb_ids))

    # Snapshot loja (informativo): órfão pode já ter sumido se Delivery foi desligado na mão.
    import json
    import urllib.request

    try:
        with urllib.request.urlopen(
            "https://www.sistvale.com.br/catalogo/api/vitrine/?q=origens%20adulto%20ra%C3%A7as%20p",
            timeout=20,
        ) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        live_ids = [i.get("id") for i in (body.get("itens") or [])]
        check("loja_api_vitrine_ok", bool(body.get("ok")), str(live_ids))
        check(
            "loja_card_bom_presente",
            "AGROC0543059876A2CC31BF0B538" in live_ids,
            str(live_ids),
        )
        # Não exige órfão: Renan pode ter desligado Delivery manualmente.
        print(
            "  INFO orfao_na_loja="
            + str("AGROEE18B28BDDCE2A60E35ACEB0" in live_ids)
        )
    except Exception as exc:
        check("loja_api_vitrine_ok", False, str(exc))
        check("loja_card_bom_presente", False, str(exc))

    patch_p = ROOT / "scripts/prep_patch_checklist_0112f_delivery_inativo.patch"
    preflight_p = ROOT / "scripts/preflight_loja_checklist_0112f_delivery_inativo.sh"
    rollback_doc = ROOT / "docs/ROLLBACK-CHECKLIST-0112f-delivery-inativo.md"
    deploy_doc = ROOT / "docs/DEPLOY-PREP-CHECKLIST-0112f-delivery-inativo.md"

    check("prep_patch_existe", patch_p.is_file())
    if patch_p.is_file():
        patch = patch_p.read_text(encoding="utf-8", errors="replace")
        files = [
            line.split(" b/", 1)[1]
            for line in patch.splitlines()
            if line.startswith("diff --git ")
        ]
        check("prep_patch_sem_banana", "diff --git a/banana.md" not in patch)
        check("prep_patch_helper", "cadastro_permite_vitrine_delivery" in patch)
        check("prep_patch_save", "Cadastro inativo: desliga Delivery" in patch)
        expected = {
            "VERSION",
            "produtos/catalogo_delivery_util.py",
            "produtos/tests_delivery_cadastro_inativo.py",
            "produtos/views.py",
        }
        check("prep_patch_arquivos", set(files) == expected, str(files))

    check("cutover_existe", cutover_p.is_file())
    if cutover_p.is_file():
        check("cutover_senha", "99738595" in cut and "--exec" in cut)
        check("cutover_base_loja", "e7aa4e5e" in cut)
        check("cutover_nao_merge", "Não é merge do teste" in cut or "Nao e merge do teste" in cut)
        check("cutover_so_push_sha", 'push origin "$NOVO:producao"' in cut)
        check("cutover_ver_128", "27.26.128" in cut)

    check("preflight_existe", preflight_p.is_file())
    check("rollback_doc", rollback_doc.is_file())
    check("deploy_doc", deploy_doc.is_file())
    check("ready_sha", bool(ready_sha))
    if ready_sha:
        parent = subprocess.run(
            ["git", "rev-parse", f"{ready_sha}^"],
            cwd=ROOT,
            capture_output=True,
            text=True,
        ).stdout.strip()
        check("ready_parent_loja", parent.startswith("e7aa4e5e"), parent[:12])

    print("")
    if fails:
        print(f"VERIFY_FAIL {len(fails)} — " + ", ".join(fails))
        return 1
    print(f"VERIFY_OK {oks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
