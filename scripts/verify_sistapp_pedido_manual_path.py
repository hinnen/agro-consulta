"""Prova detalhada — SISTAPP-PEDIDO-MANUAL (hub + tela + busca + Zap + PREP).

  python3 scripts/verify_sistapp_pedido_manual_path.py
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
fails: list[str] = []
oks = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global oks
    if cond:
        oks += 1
        print(f"  OK  {name}" + (f" -- {detail}" if detail else ""))
    else:
        fails.append(name)
        print(f"  FAIL {name}" + (f" -- {detail}" if detail else ""))


def read(rel: str) -> str:
    return (ROOT / rel).read_text(encoding="utf-8")


def fmt_qtd_zap(q) -> str:
    try:
        v = float(q)
    except (TypeError, ValueError):
        return str(q or "")
    if abs(v - round(v)) < 1e-9:
        i = int(round(abs(v)))
        s = str(i)
        if 0 <= i < 10:
            s = "0" + s
        return ("-" if v < 0 else "") + s
    return str(v).replace(".", ",")


def montar_zap(cart: list[dict], opts: dict) -> str:
    """Espelha o padrão da loja: · NN - resto (qtd sempre na frente)."""
    linhas: list[str] = []
    for it in cart:
        rest: list[str] = []
        if opts.get("codMan") and it.get("codigo_fornecedor_manual"):
            rest.append(str(it["codigo_fornecedor_manual"]))
        if opts.get("codAuto") and it.get("codigo_fornecedor_auto"):
            rest.append(str(it["codigo_fornecedor_auto"]))
        if opts.get("nome") and it.get("nome"):
            rest.append(str(it["nome"]))
        if not rest:
            continue
        linhas.append(f"· {fmt_qtd_zap(it['qtd'])} - " + " ".join(rest))
    return "\n".join(linhas)


def main() -> int:
    print("== SISTAPP-PEDIDO-MANUAL (path detalhado) ==")
    hub = read("produtos/templates/produtos/vendas_lojas_hub.html")
    tpl = read("produtos/templates/produtos/vendas_lojas_pedido.html")
    urls = read("produtos/urls.py")
    views = read("produtos/views.py")
    version = read("VERSION").strip()
    patch_p = ROOT / "scripts/prep_patch_checklist_0112_sistapp_pedido_manual.patch"
    cutover_p = ROOT / "scripts/cutover_loja_checklist_0112_sistapp_pedido_manual.sh"
    deploy_doc = ROOT / "docs/DEPLOY-PREP-CHECKLIST-0112-sistapp-pedido.md"
    rollback_doc = ROOT / "docs/ROLLBACK-CHECKLIST-0112-sistapp-pedido.md"

    check("version_app", version.startswith("27.26."), version)

    check("hub_botao_pedido", "{% url 'vendas_lojas_pedido' %}" in hub)
    check("hub_css_pedido", ".vl-hub-pedido" in hub and "#059669" in hub)
    check("hub_texto_pedido", ">Pedido<" in hub and "Montar lista" in hub)

    i_cat = hub.find('class="vl-hub-catalogo"')
    i_ped = hub.find('class="vl-hub-pedido"')
    i_fotos = hub.find('class="vl-hub-fotos"')
    i_tarefas = hub.rfind('class="vl-hub-tarefas"')
    check("hub_ordem_catalogo_pedido_fotos", 0 <= i_cat < i_ped < i_fotos)
    check("hub_tarefas_depois_pedido", i_tarefas > i_ped)

    check("url_rota", "vendas/lojas/pedido/" in urls and "name='vendas_lojas_pedido'" in urls)
    check("view_fn", "def vendas_lojas_pedido(request):" in views)
    view_body = views.split("def vendas_lojas_pedido")[1].split("\ndef ")[0]
    check("view_template", "vendas_lojas_pedido.html" in view_body)
    check("view_exige_pin", "@exigir_hub_operador_html" in views.split("def vendas_lojas_pedido")[0][-500:])
    check("view_url_buscar", "api_buscar_mobile" in view_body)

    check("tpl_busca", 'id="busca"' in tpl and "URL_BUSCAR" in tpl)
    check("tpl_compras_api", "compras=1" in tpl)
    check("tpl_add_qtd_custo", 'id="add-qtd"' in tpl and 'id="add-custo"' in tpl)
    check("tpl_carrinho", 'id="panel-carrinho"' in tpl and 'id="tot-geral"' in tpl)
    check("tpl_zap_opcoes", 'id="zap-qtd"' in tpl and 'id="zap-cod-man"' in tpl)
    check("tpl_zap_auto", 'id="zap-cod-auto"' in tpl and 'id="zap-nome"' in tpl)
    check("tpl_zap_linha", 'linhas.join("\\n")' in tpl or "linhas.join('\\n')" in tpl)
    check("tpl_wa_me", "wa.me/?text=" in tpl)
    check("tpl_autocomplete_campos", "codigo_fornecedor_manual" in tpl and "preco_venda" in tpl)
    check("tpl_badge_espaco", "Carrinho&nbsp;" in tpl or "Carrinho <span" in tpl)

    busca = views.split("def api_buscar_produtos")[1].split("\ndef api_buscar_produtos_v2")[0]
    check("api_cod_manual", "codigo_fornecedor_manual" in busca and "texto_codigos_fornecedor_manual" in busca)
    check("api_cod_auto", "codigo_fornecedor_auto" in busca and "_c_prods_nf_de_cadastro_extras" in busca)
    check("api_enrich_so_compras", "if compras:" in busca and "codigo_fornecedor_manual" in busca)

    cart = [
        {
            "qtd": 2,
            "codigo_fornecedor_manual": "r0151",
            "codigo_fornecedor_auto": "nf99",
            "nome": "RACAO A",
        },
        {
            "qtd": 1,
            "codigo_fornecedor_manual": "",
            "codigo_fornecedor_auto": "auto2",
            "nome": "OSSO B",
        },
    ]
    txt = montar_zap(cart, {"qtd": True, "codMan": True, "codAuto": False, "nome": True})
    check("zap_fmt_padrao", txt == "· 02 - r0151 RACAO A\n· 01 - OSSO B", repr(txt))
    txt2 = montar_zap(cart, {"qtd": True, "codMan": False, "codAuto": True, "nome": False})
    check("zap_fmt_auto", txt2 == "· 02 - nf99\n· 01 - auto2", repr(txt2))
    check("zap_uma_linha_por_produto", txt.count("\n") == 1)
    check("tpl_zap_qtd_primeiro", "fmtQtdZap" in tpl and '"· " + fmtQtdZap' in tpl)

    # JS syntax
    m = re.search(r"<script>\s*(.*?)\s*</script>", tpl, re.S)
    check("tpl_tem_script", bool(m))
    if m:
        js_path = Path("/tmp/sistapp_pedido_check.js")
        js_path.write_text(m.group(1), encoding="utf-8")
        try:
            r = subprocess.run(
                ["node", "--check", str(js_path)],
                capture_output=True,
                text=True,
                timeout=20,
            )
            check("js_syntax", r.returncode == 0, (r.stderr or "")[:120])
        except Exception as e:
            check("js_syntax", False, str(e))

    check("prep_patch_existe", patch_p.is_file())
    if patch_p.is_file():
        patch = patch_p.read_text(encoding="utf-8", errors="replace")
        check("prep_patch_hub", "vl-hub-pedido" in patch)
        check("prep_patch_tpl", "vendas_lojas_pedido.html" in patch)
        check("prep_patch_api", "codigo_fornecedor_auto" in patch)
        check("prep_patch_version", "27.26.12" in patch or "27.26.120" in patch or "27.26.121" in patch)
        # Monta marcadores sem literal "…/banana.md" no fonte (senão o próprio
        # script no PREP patch dispara falso positivo).
        ban = "banana" + ".md"
        check(
            "prep_patch_sem_banana",
            f"diff --git a/{ban}" not in patch and f"+++ b/{ban}" not in patch,
        )

    check("cutover_existe", cutover_p.is_file())
    if cutover_p.is_file():
        cut = cutover_p.read_text(encoding="utf-8")
        check("cutover_senha", "99738595" in cut and "--exec" in cut)
        check("cutover_base_loja", "4fc4e8c6" in cut or 'PROD_ESPERADO="4fc4e8c6"' in cut)
        check("cutover_nao_merge_teste", "Não é merge" in cut or "Nao e merge" in cut or "não é merge" in cut.lower())
        check("cutover_reusa_pronto", "commit pronto reutilizado" in cut or "READY_SHA" in cut)

    preflight_p = ROOT / "scripts/preflight_loja_checklist_0112_sistapp_pedido_manual.sh"
    ready_sha_p = ROOT / "scripts/prep_ready_0112_sistapp_pedido.sha"
    # Arquivos de PREP ficam só no teste (não vão no patch da loja).
    if preflight_p.is_file() or ready_sha_p.is_file():
        check("preflight_existe", preflight_p.is_file())
        check("ready_sha_existe", ready_sha_p.is_file() and ready_sha_p.read_text(encoding="utf-8").strip())

    check("deploy_doc", deploy_doc.is_file())
    check("rollback_doc", rollback_doc.is_file())

    print()
    if fails:
        print(f"VERIFY_FAIL {len(fails)}/{oks + len(fails)}: " + ", ".join(fails))
        return 1
    print(f"VERIFY_OK {oks}/{oks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
