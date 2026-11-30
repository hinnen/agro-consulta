"""Prova detalhada — CATALOGO-VITRINE (código + corte loja).

  python3 scripts/verify_catalogo_vitrine_path.py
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


def main() -> int:
    print("== CATALOGO-VITRINE (path detalhado) ==")
    urls = read("produtos/urls.py")
    views = read("produtos/views_catalogo_delivery.py")
    util = read("produtos/catalogo_delivery_util.py")
    js = read("produtos/static/produtos/js/catalogo_delivery.js")
    html = read("produtos/templates/produtos/catalogo/catalogo_delivery.html")
    modal = read("produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html")
    patch = read("scripts/prep_patch_checklist_3011b_catalogo_vitrine.patch")
    cutover = read("scripts/cutover_loja_checklist_3011b_catalogo_vitrine.sh")
    version = read("VERSION").strip()

    check("versao_teste_116", version == "27.26.116", version)
    check("url_vitrine", "catalogo/api/vitrine/" in urls and "api_catalogo_vitrine" in urls)
    check("url_logo", "catalogo/logo/" in urls and "catalogo_logo_view" in urls)
    check("url_embalagens", "catalogo/api/embalagens/busca/" in urls)
    check("view_vitrine", "def api_catalogo_vitrine" in views)
    check("view_logo", "def catalogo_logo_view" in views)
    check("util_item_teste", "def item_teste_vitrine" in util)
    check("js_vitrine_api", "api/vitrine" in js)
    check("js_paginacao", "has_more" in js or "offset" in js)
    check("html_catalogo", "catalogo" in html.lower())
    check("modal_tamanhos", "Outros tamanhos neste card" in modal)
    check("teste_unitario_existe", (ROOT / "produtos/tests_catalogo_vitrine_teste.py").is_file())

    check("patch_existe", (ROOT / "scripts/prep_patch_checklist_3011b_catalogo_vitrine.patch").is_file())
    check("patch_vitrine", "api_catalogo_vitrine" in patch)
    check("patch_modal", "Outros tamanhos neste card" in patch)
    check("patch_sem_pdv_checkout", "pdv/checkout" not in patch)
    check("patch_sem_caixa", "caixa_abrir" not in patch and "fechar_caixa" not in patch)
    check("cutover_base_loja", 'PROD_ESPERADO="8ec8f28f"' in cutover)
    check("cutover_versao", 'VER="27.26.116"' in cutover)
    check("cutover_precisa_senha", "99738595" in cutover and "--exec" in cutover)
    check(
        "cutover_nao_merge_teste",
        "Não é merge do teste" in cutover or "Nao e merge" in cutover,
    )

    # Unit smoke (item_teste_vitrine)
    try:
        py = ROOT / ".venv/bin/python"
        if not py.is_file():
            py = Path(sys.executable)
        code = (
            "import os, django\n"
            "os.environ.setdefault('DJANGO_SETTINGS_MODULE','config.settings')\n"
            "django.setup()\n"
            "from produtos.catalogo_delivery_util import item_teste_vitrine\n"
            "assert item_teste_vitrine('teste Título na vitrine (opcional)', 'TESTE')\n"
            "assert not item_teste_vitrine('Special Dog Adulto 15Kg', 'Special Dog')\n"
            "print('UNIT_OK')\n"
        )
        r = subprocess.run(
            [str(py), "-c", code],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=90,
        )
        out = (r.stdout or "") + (r.stderr or "")
        check("unit_item_teste", r.returncode == 0 and "UNIT_OK" in out, out[-300:])
    except Exception as exc:  # noqa: BLE001
        check("unit_item_teste", False, str(exc))

    # Dry-run cutover
    try:
        r = subprocess.run(
            ["bash", str(ROOT / "scripts/cutover_loja_checklist_3011b_catalogo_vitrine.sh")],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=180,
        )
        out = (r.stdout or "") + (r.stderr or "")
        check("cutover_dry_run_exit0", r.returncode == 0, f"code={r.returncode} {(out[-400:] if r.returncode else '')}")
        check("cutover_dry_run_ok_msg", "OK: corte v27.26.116" in out)
        check("cutover_dry_run_js", "vitrine JS/HTML OK" in out)
    except Exception as exc:  # noqa: BLE001
        check("cutover_dry_run", False, str(exc))

    print(f"\nVERIFY: {len(fails)} falha(s)")
    if fails:
        print("FALHAS:", ", ".join(fails))
        return 1
    print("VERIFY_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
