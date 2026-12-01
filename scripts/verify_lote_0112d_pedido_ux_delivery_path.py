#!/usr/bin/env python3
"""Path do lote 01/12d — Pedido UX + Delivery busca (um push)."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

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
    print("== LOTE 01/12d Pedido UX + Delivery (path) ==")
    version = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    check("version_126", version.startswith("27.26.126"), version)

    patch_p = ROOT / "scripts/prep_patch_checklist_0112d_lote_pedido_ux_delivery.patch"
    cutover_p = ROOT / "scripts/cutover_loja_checklist_0112d_lote_pedido_ux_delivery.sh"
    preflight_p = ROOT / "scripts/preflight_loja_checklist_0112d_lote_pedido_ux_delivery.sh"
    ready_sha = ROOT / "scripts/prep_ready_0112d_lote_pedido_ux_delivery.sha"
    ready_base = ROOT / "scripts/prep_ready_0112d_lote_pedido_ux_delivery.base"
    deploy_doc = ROOT / "docs/DEPLOY-PREP-CHECKLIST-0112d-lote-pedido-ux-delivery.md"
    rollback_doc = ROOT / "docs/ROLLBACK-CHECKLIST-0112d-lote-pedido-ux-delivery.md"

    check("patch_existe", patch_p.is_file())
    if patch_p.is_file():
        patch = patch_p.read_text(encoding="utf-8", errors="replace")
        files = [
            line.split(" b/", 1)[1]
            for line in patch.splitlines()
            if line.startswith("diff --git ")
        ]
        want = [
            "VERSION",
            "produtos/catalogo_delivery_util.py",
            "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html",
            "produtos/templates/produtos/vendas_lojas_pedido.html",
            "produtos/tests_delivery_embalagens_busca.py",
        ]
        check("patch_arquivos", files == want, str(files))
        check("patch_pedido", "fmtQtdZap" in patch and "btn-bip" in patch)
        check("patch_delivery", "buscar_produtos_motor_pdv" in patch)
        ban = "banana" + ".md"
        check("patch_sem_banana", f"diff --git a/{ban}" not in patch)
        check("patch_sem_views", "diff --git a/produtos/views.py" not in patch)

    check("cutover_existe", cutover_p.is_file())
    if cutover_p.is_file():
        cut = cutover_p.read_text(encoding="utf-8")
        check("cutover_senha", "99738595" in cut and "--exec" in cut)
        check("cutover_base", "7f24d5b3" in cut)
        check("cutover_ver", 'VER="27.26.126"' in cut)
        check("cutover_nao_merge", "não é merge" in cut.lower() or "Nao e merge" in cut)

    check("preflight_existe", preflight_p.is_file())
    check("deploy_doc", deploy_doc.is_file())
    check("rollback_doc", rollback_doc.is_file())
    check("ready_sha", ready_sha.is_file() and bool(ready_sha.read_text().strip()))
    if ready_sha.is_file() and ready_base.is_file():
        sha = ready_sha.read_text().strip()
        base = ready_base.read_text().strip()
        check("ready_base", base.startswith("7f24d5b3"), base[:12])
        r = subprocess.run(
            ["git", "rev-parse", f"{sha}^"],
            cwd=str(ROOT),
            text=True,
            capture_output=True,
        )
        parent = (r.stdout or "").strip()
        check("ready_parent", parent.startswith("7f24d5b3") or parent == base, parent[:12])
        r2 = subprocess.run(
            ["git", "diff", "--name-only", f"{sha}^", sha],
            cwd=str(ROOT),
            text=True,
            capture_output=True,
        )
        names = [x for x in (r2.stdout or "").splitlines() if x]
        check(
            "ready_files",
            set(names)
            == {
                "VERSION",
                "produtos/catalogo_delivery_util.py",
                "produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html",
                "produtos/templates/produtos/vendas_lojas_pedido.html",
                "produtos/tests_delivery_embalagens_busca.py",
            },
            str(names),
        )

    print()
    if fails:
        print(f"VERIFY_FAIL {len(fails)}/{oks + len(fails)}: " + ", ".join(fails))
        return 1
    print(f"VERIFY_OK {oks}/{oks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
