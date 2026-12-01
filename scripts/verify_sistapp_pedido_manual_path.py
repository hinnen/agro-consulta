"""Prova detalhada — SISTAPP-PEDIDO-MANUAL (hub + tela + busca + Zap).

  python3 scripts/verify_sistapp_pedido_manual_path.py
"""
from __future__ import annotations

import re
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
    print("== SISTAPP-PEDIDO-MANUAL (path detalhado) ==")
    hub = read("produtos/templates/produtos/vendas_lojas_hub.html")
    tpl = read("produtos/templates/produtos/vendas_lojas_pedido.html")
    urls = read("produtos/urls.py")
    views = read("produtos/views.py")

    check("hub_botao_pedido", "{% url 'vendas_lojas_pedido' %}" in hub)
    check("hub_css_pedido", ".vl-hub-pedido" in hub and "#059669" in hub)
    check("hub_texto_pedido", ">Pedido<" in hub and "Montar lista" in hub)

    i_cat = hub.find('class="vl-hub-catalogo"')
    i_ped = hub.find('class="vl-hub-pedido"')
    i_fotos = hub.find('class="vl-hub-fotos"')
    check("hub_ordem_catalogo_pedido_fotos", 0 <= i_cat < i_ped < i_fotos)

    check("url_rota", "vendas/lojas/pedido/" in urls and "name='vendas_lojas_pedido'" in urls)
    check("view_fn", "def vendas_lojas_pedido(request):" in views)
    view_body = views.split("def vendas_lojas_pedido")[1].split("\ndef ")[0]
    check("view_template", "vendas_lojas_pedido.html" in view_body)
    check("view_exige_pin", "@exigir_hub_operador_html" in views.split("def vendas_lojas_pedido")[0][-400:])

    check("tpl_busca", 'id="busca"' in tpl and "URL_BUSCAR" in tpl)
    check("tpl_compras_api", "compras=1" in tpl)
    check("tpl_add_qtd_custo", 'id="add-qtd"' in tpl and 'id="add-custo"' in tpl)
    check("tpl_carrinho", 'id="panel-carrinho"' in tpl and 'id="tot-geral"' in tpl)
    check("tpl_zap_opcoes", 'id="zap-qtd"' in tpl and 'id="zap-cod-man"' in tpl)
    check("tpl_zap_auto", 'id="zap-cod-auto"' in tpl and 'id="zap-nome"' in tpl)
    check("tpl_zap_linha", 'linhas.join("\\n")' in tpl or "linhas.join('\\n')" in tpl)
    check("tpl_wa_me", "wa.me/?text=" in tpl)
    check("tpl_autocomplete_campos", "codigo_fornecedor_manual" in tpl and "preco_venda" in tpl)

    # Enrichment na API de busca (compras)
    busca = views.split("def api_buscar_produtos")[1].split("\ndef api_buscar_produtos_v2")[0]
    check("api_cod_manual", "codigo_fornecedor_manual" in busca and "texto_codigos_fornecedor_manual" in busca)
    check("api_cod_auto", "codigo_fornecedor_auto" in busca and "_c_prods_nf_de_cadastro_extras" in busca)

    print()
    if fails:
        print(f"VERIFY_FAIL {len(fails)}: " + ", ".join(fails))
        return 1
    print("VERIFY_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
