#!/usr/bin/env python3
"""Path detalhado — SISTAPP-PEDIDO-UX (layout celular da tela Pedido)."""
from __future__ import annotations

import re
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
    print("== SISTAPP-PEDIDO-UX (path detalhado) ==")
    version = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    check("version_125", version.startswith("27.26.125"), version)

    tpl = ROOT / "produtos/templates/produtos/vendas_lojas_pedido.html"
    check("tpl_existe", tpl.is_file())
    t = tpl.read_text(encoding="utf-8") if tpl.is_file() else ""

    check("shell_100dvh", "100dvh" in t and "100svh" in t)
    check("shell_overflow_hidden", "overflow: hidden" in t)
    check("fs_clamp", "--fs:" in t and "clamp(" in t)
    check("touch_var", "--touch:" in t)
    check("full_width_mobile", "max-width: 100%" in t)
    check("lista_preenche", "#lista, #carrinho-lista" in t and "flex: 1 1 auto" in t)
    check("hint_centro", "margin-top: auto" in t and ":only-child" in t)
    check("cart_nav", "cart-nav" in t)
    check("foot_sticky", ".foot" in t and "border-top" in t and "btn-enviar-zap" in t)
    check("line_acts_grid", "grid-template-columns: repeat(4" in t)
    check("sspin_fixed", "#sspin-root" in t and "position: fixed" in t)
    check("busca_grande", "min-height: calc(var(--touch)" in t or "#busca" in t)
    check("func_busca", "compras=1" in t)
    check("func_wa", "wa.me" in t)
    check("zap_qtd_primeiro", "fmtQtdZap" in t and '"· " + fmtQtdZap' in t)
    check("zap_padrao_loja", "Quantidade (sempre)" in t and "sempre na frente" in t)
    check("func_carrinho", "badge-qtd" in t and "LS_CART" in t)
    check("bip_btn", 'id="btn-bip"' in t and "btn-scan" in t)
    check("bip_scripts", "html5-qrcode.min.js" in t and "sistapp_camera_escolha.js" in t)
    check("bip_reader", 'id="reader"' in t and 'id="reader-box"' in t)
    check("bip_fn", "iniciarScan" in t and "Html5Qrcode" in t and "SistAppCamera" in t)
    check("bip_abre_qtd", "abrirSeUm" in t and "openAdd" in t)
    check("viewport_overlay_kb", "interactive-widget=overlays-content" in t)
    check("qtd_sem_autofoco", "esconderTeclado" in t and 'add-qtd").focus()' not in t)
    check("overlay_svh", "max-height: 100svh" in t and "88svh" in t)

    # JS syntax of inline script
    m = re.search(r"<script>\s*([\s\S]*?)\s*</script>\s*(?:{%|\Z)", t)
    if m:
        js = m.group(1)
        r = subprocess.run(
            ["node", "--check"],
            input=js,
            text=True,
            capture_output=True,
        )
        check("js_syntax", r.returncode == 0, (r.stderr or "")[:120])
    else:
        check("js_syntax", False, "script nao encontrado")

    patch_p = ROOT / "scripts/prep_patch_checklist_0112b_sistapp_pedido_ux.patch"
    cutover_p = ROOT / "scripts/cutover_loja_checklist_0112b_sistapp_pedido_ux.sh"
    preflight_p = ROOT / "scripts/preflight_loja_checklist_0112b_sistapp_pedido_ux.sh"
    deploy_doc = ROOT / "docs/DEPLOY-PREP-CHECKLIST-0112b-sistapp-pedido-ux.md"
    rollback_doc = ROOT / "docs/ROLLBACK-CHECKLIST-0112b-sistapp-pedido-ux.md"
    ready_sha = ROOT / "scripts/prep_ready_0112b_sistapp_pedido_ux.sha"

    check("prep_patch_existe", patch_p.is_file())
    if patch_p.is_file():
        patch = patch_p.read_text(encoding="utf-8", errors="replace")
        check("prep_patch_tpl", "vendas_lojas_pedido.html" in patch)
        check("prep_patch_version", "27.26.125" in patch)
        check("prep_patch_so_ux", "diff --git a/produtos/views.py" not in patch)
        ban = "banana" + ".md"
        check(
            "prep_patch_sem_banana",
            f"diff --git a/{ban}" not in patch and f"+++ b/{ban}" not in patch,
        )
        # só VERSION + template
        files = [
            line.split(" b/", 1)[1]
            for line in patch.splitlines()
            if line.startswith("diff --git ")
        ]
        check(
            "prep_patch_arquivos",
            files == ["VERSION", "produtos/templates/produtos/vendas_lojas_pedido.html"],
            str(files),
        )

    check("cutover_existe", cutover_p.is_file())
    if cutover_p.is_file():
        cut = cutover_p.read_text(encoding="utf-8")
        check("cutover_senha", "99738595" in cut and "--exec" in cut)
        check("cutover_base_loja", "7f24d5b3" in cut)
        check(
            "cutover_nao_merge",
            "Não é merge" in cut or "Nao e merge" in cut or "não é merge" in cut.lower(),
        )

    check("preflight_existe", preflight_p.is_file())
    check("deploy_doc", deploy_doc.is_file())
    check("rollback_doc", rollback_doc.is_file())
    if ready_sha.is_file() or preflight_p.is_file():
        check("ready_sha_existe", ready_sha.is_file() and bool(ready_sha.read_text(encoding="utf-8").strip()))

    print()
    if fails:
        print(f"VERIFY_FAIL {len(fails)}/{oks + len(fails)}: " + ", ".join(fails))
        return 1
    print(f"VERIFY_OK {oks}/{oks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
