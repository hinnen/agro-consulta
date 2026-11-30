"""Prova — SISTAPP-HUB-CATALOGO (ordem do menu + aviso + embed).

  python3 scripts/verify_sistapp_hub_catalogo_path.py
"""
from __future__ import annotations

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
    print("== SISTAPP-HUB-CATALOGO ==")
    hub = read("produtos/templates/produtos/vendas_lojas_hub.html")
    cat = read("produtos/templates/produtos/vendas_lojas_catalogo.html")
    urls = read("produtos/urls.py")
    views = read("produtos/views.py")

    # Ordem no HTML do hub (botões): Zap → Catálogo → Fotos … → Tarefas por último
    i_zap = hub.find('class="vl-hub-whatsapp"')
    i_cat = hub.find('class="vl-hub-catalogo"')
    i_fotos = hub.find('class="vl-hub-fotos"')
    i_tarefas = hub.rfind('class="vl-hub-tarefas"')
    i_ajuste = hub.find('class="vl-hub-ajuste"')
    check("hub_ordem_catalogo_3a", 0 <= i_zap < i_cat < i_fotos)
    check("hub_tarefas_ultimo", i_tarefas > i_ajuste and i_tarefas > i_cat)
    check("hub_href_catalogo", "vendas_lojas_catalogo" in hub)
    check("hub_sem_tarefas_no_meio", hub.find('class="vl-hub-tarefas"') == i_tarefas)

    check("url_rota", "vendas/lojas/catalogo/" in urls and "vendas_lojas_catalogo" in urls)
    check("view_fn", "def vendas_lojas_catalogo(request):" in views)
    check("view_embed_path", '"/catalogo/"' in views.split("def vendas_lojas_catalogo")[1].split("def ")[0])
    check("view_template", "vendas_lojas_catalogo.html" in views)

    check("aviso_texto", "Aplicativo teste ainda" in cat)
    check("aviso_continuar", 'id="vl-cat-continuar"' in cat and "Continuar" in cat)
    check("embed_iframe", "<iframe" in cat and "data-src=" in cat)
    check("embed_apos_continuar", "frame.src = url" in cat and "aviso.hidden = true" in cat)
    check("voltar_inicio", "vendas_lojas_hub" in cat)
    check("pwa_head", "vendas_lojas_pwa_head.html" in cat)

    print(f"\n{len(fails)} falha(s)")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
