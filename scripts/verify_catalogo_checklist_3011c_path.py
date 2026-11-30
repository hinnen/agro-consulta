"""Prova do corte 30/11c — HOME-ORDEM + AUDITORIA + FOTO-A11Y + dry-run cutover.

  .venv/bin/python scripts/verify_catalogo_checklist_3011c_path.py
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
fails: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    if cond:
        print(f"  OK  {name}" + (f" -- {detail}" if detail else ""))
    else:
        fails.append(name)
        print(f"  FAIL {name}" + (f" -- {detail}" if detail else ""))


def read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def run_py(script: str) -> tuple[bool, str]:
    py = ROOT / ".venv/bin/python"
    if not py.is_file():
        py = Path(sys.executable)
    r = subprocess.run([str(py), str(ROOT / script)], cwd=str(ROOT), capture_output=True, text=True)
    out = ((r.stdout or "") + (r.stderr or ""))[-500:]
    return r.returncode == 0 and "VERIFY_OK" in (r.stdout or ""), out.replace("\n", " | ")


def main() -> int:
    print("== CHECKLIST 30/11c catálogo (path + dry-run) ==")
    patch = ROOT / "scripts/prep_patch_checklist_3011c_catalogo.patch"
    cutover = read("scripts/cutover_loja_checklist_3011c_catalogo.sh")
    post = read("scripts/post_deploy_checklist_3011c_catalogo.sh")

    check("patch_existe", patch.is_file() and patch.stat().st_size > 1000, str(patch.stat().st_size if patch.is_file() else 0))
    check("cutover_existe", "prep_patch_checklist_3011c_catalogo.patch" in cutover)
    check("cutover_base_loja", "00d27d31" in cutover)
    check("cutover_versao", "27.26.119" in cutover)
    check("cutover_migrate_msg", "0160" in cutover)
    check("cutover_sem_merge_teste", "Não é merge do teste" in cutover or "Nao e merge" in cutover.replace("ã", "a").replace("é", "e"))
    check("post_deploy", "0160" in post and "catalogo" in post.lower())
    check("patch_tem_home", "home_primeiro" in patch.read_text(encoding="utf-8", errors="ignore"))
    check("patch_tem_css", "catalogo_tailwind.css" in patch.read_text(encoding="utf-8", errors="ignore"))
    check("patch_tem_escape", "Escape" in patch.read_text(encoding="utf-8", errors="ignore"))
    check(
        "patch_nao_remove_models_loja",
        "-class WhatsAppPublicOriginAgro" not in patch.read_text(encoding="utf-8", errors="ignore"),
    )

    ok_h, out_h = run_py("scripts/verify_catalogo_home_ordem_path.py")
    check("prova_home_ordem", ok_h, out_h[-200:])
    ok_a, out_a = run_py("scripts/verify_catalogo_auditoria_path.py")
    check("prova_auditoria", ok_a, out_a[-200:])

    # sintaxe JS + testes foto
    r = subprocess.run(
        ["node", "--check", str(ROOT / "produtos/static/produtos/js/catalogo_delivery.js")],
        capture_output=True,
        text=True,
    )
    check("js_syntax", r.returncode == 0, (r.stderr or "").strip()[:120])
    js = read("produtos/static/produtos/js/catalogo_delivery.js")
    check("js_escape", 'ev.key !== "Escape"' in js)
    check("js_carrinho", "catalogo_carrinho_v1" in js)
    util = read("produtos/fotos_produto_util.py")
    check("foto_w_param", "w: int | None = None" in util or "w=" in util)
    views_f = read("produtos/views_fotos_produto.py")
    check("foto_miniatura", "def _jpeg_redimensionado" in views_f)

    # dry-run cutover (sem --exec)
    d = subprocess.run(
        ["bash", str(ROOT / "scripts/cutover_loja_checklist_3011c_catalogo.sh")],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
    )
    dout = ((d.stdout or "") + (d.stderr or ""))[-800:]
    check("dry_run_cutover", d.returncode == 0 and "OK: corte v27.26.119" in (d.stdout or ""), dout.replace("\n", " | "))

    if fails:
        print(f"\nFAIL ({len(fails)}): " + ", ".join(fails))
        return 1
    print("\nVERIFY_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
