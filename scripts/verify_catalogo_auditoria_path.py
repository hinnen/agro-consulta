"""Prova path — CATALOGO-AUDITORIA (compra + privacidade + leveza).

  .venv/bin/python scripts/verify_catalogo_auditoria_path.py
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
    print("== CATALOGO-AUDITORIA (path) ==")
    js = read("produtos/static/produtos/js/catalogo_delivery.js")
    html = read("produtos/templates/produtos/catalogo/catalogo_delivery.html")
    ok_html = read("produtos/templates/produtos/catalogo/catalogo_pedido_ok.html")
    ind = read("produtos/templates/produtos/catalogo/catalogo_indisponivel.html")
    views = read("produtos/views_catalogo_delivery.py")
    util = read("produtos/catalogo_delivery_util.py")
    css = ROOT / "produtos/static/produtos/css/catalogo_tailwind.css"

    check("btnOpen_declarado", 'var btnOpen = document.getElementById("btn-abrir-checkout")' in js)
    check("sku_painel_busca", "escolherSkuPainel" in js and "chavesPesoDaBusca" in js)
    check("debounce_busca", "setTimeout(rodarBuscaAgora, 300)" in js)
    check("abort_vitrine", "AbortController" in js)
    check("carrinho_persistente", "catalogo_carrinho_v1" in js)
    check("idempotency_header", "Idempotency-Key" in js)
    check("html_sem_cdn", "cdn.tailwindcss.com" not in html)
    check("ok_sem_cdn", "cdn.tailwindcss.com" not in ok_html)
    check("ind_sem_cdn", "cdn.tailwindcss.com" not in ind)
    check("html_json_script", "json_script" in html and "catalogo-data-catalogo" in html)
    check("html_css_estatico", "catalogo_tailwind.css" in html)
    check("css_arquivo", css.is_file() and css.stat().st_size > 5000, str(css.stat().st_size if css.is_file() else 0))
    check("saldo_helper", "def _saldo_centros_do_mapa" in util)
    check("saldo_keys_certas", 'info.get("saldo_centro"' in util)
    check("sem_teto_5000", "[:5000]" not in util.split("def listar_itens_catalogo")[1].split("def ")[0])
    check("cliente_manual", 'preenchimento": "manual"' in views)
    check("pedido_token", "def _catalogo_pedido_token" in views)
    check("vitrine_publicado", "cfg.publicado" in views.split("def api_catalogo_vitrine")[1].split("def ")[0])
    saldo_chunk = views.split("def api_catalogo_saldo_produto")[0][-500:]
    check("saldo_staff", "@user_passes_test(_staff)" in saldo_chunk and "login_required" in saldo_chunk)
    check("upsert_nao_sobrescreve", "def _vincular_cliente_catalogo" in util)

    # node syntax
    r = subprocess.run(
        ["node", "--check", str(ROOT / "produtos/static/produtos/js/catalogo_delivery.js")],
        capture_output=True,
        text=True,
    )
    check("js_syntax", r.returncode == 0, (r.stderr or "").strip()[:120])

    # Django unit tests do pacote
    py = ROOT / ".venv/bin/python"
    if not py.is_file():
        py = Path(sys.executable)
    env = dict(**{k: v for k, v in __import__("os").environ.items()})
    env["DJANGO_SETTINGS_MODULE"] = "config.settings"
    t = subprocess.run(
        [
            str(py),
            "manage.py",
            "test",
            "produtos.tests_catalogo_auditoria",
            "produtos.tests_catalogo_vitrine_teste",
            "-v",
            "1",
        ],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        env=env,
    )
    out = (t.stdout or "") + (t.stderr or "")
    check("django_tests", t.returncode == 0, out[-400:].replace("\n", " | "))

    if fails:
        print(f"\nFAIL ({len(fails)}): " + ", ".join(fails))
        return 1
    print("\nVERIFY_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
