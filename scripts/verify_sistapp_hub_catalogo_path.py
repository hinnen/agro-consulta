"""Prova detalhada — SISTAPP-HUB-CATALOGO (hub + aviso + embed + corte loja).

  python3 scripts/verify_sistapp_hub_catalogo_path.py
"""
from __future__ import annotations

import re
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
    print("== SISTAPP-HUB-CATALOGO (path detalhado) ==")
    hub = read("produtos/templates/produtos/vendas_lojas_hub.html")
    cat = read("produtos/templates/produtos/vendas_lojas_catalogo.html")
    urls = read("produtos/urls.py")
    views = read("produtos/views.py")
    settings = read("config/settings.py")
    patch = read("scripts/prep_patch_checklist_3011_sistapp_catalogo.patch")
    cutover = read("scripts/cutover_loja_checklist_3011_sistapp_catalogo.sh")
    catalogo_tpl = read("produtos/templates/produtos/catalogo/catalogo_delivery.html")

    # 1) Ordem no hub (teste)
    i_vendas = hub.find('class="vl-hub-vendas"')
    i_zap = hub.find('class="vl-hub-whatsapp"')
    i_cat = hub.find('class="vl-hub-catalogo"')
    i_fotos = hub.find('class="vl-hub-fotos"')
    i_tarefas = hub.rfind('class="vl-hub-tarefas"')
    i_ajuste = hub.find('class="vl-hub-ajuste"')
    check("hub_ordem_vendas_zap_catalogo", 0 <= i_vendas < i_zap < i_cat)
    check("hub_ordem_catalogo_antes_fotos", i_cat < i_fotos)
    check("hub_tarefas_ultimo", i_tarefas > i_ajuste and i_tarefas > i_cat)
    check("hub_uma_so_tarefas", hub.count('class="vl-hub-tarefas"') == 1)
    check("hub_href_catalogo", "{% url 'vendas_lojas_catalogo' %}" in hub)
    check("hub_css_catalogo", ".vl-hub-catalogo" in hub and "#d97706" in hub)

    # 2) Rota + view
    check("url_rota", "vendas/lojas/catalogo/" in urls and "name='vendas_lojas_catalogo'" in urls)
    check("view_fn", "def vendas_lojas_catalogo(request):" in views)
    view_body = views.split("def vendas_lojas_catalogo")[1].split("\ndef ")[0]
    check("view_embed_mesmo_origem", '"/catalogo/"' in view_body)
    check("view_template", "vendas_lojas_catalogo.html" in view_body)
    # Comentário pode citar a URL da loja; o embed real tem que ser path relativo.
    check(
        "view_embed_nao_absoluto",
        'catalogo_embed_url": "https://' not in view_body
        and "catalogo_embed_url': 'https://" not in view_body,
    )
    check("settings_xframe_sameorigin", "X_FRAME_OPTIONS" in settings and "SAMEORIGIN" in settings)

    # 3) Shell aviso + Continuar + iframe
    check("aviso_texto", "Aplicativo teste ainda" in cat)
    check("aviso_continuar_btn", 'id="vl-cat-continuar"' in cat and ">Continuar<" in cat)
    check("aviso_dialog", 'role="dialog"' in cat and 'id="vl-cat-aviso"' in cat)
    check("embed_iframe", "<iframe" in cat and 'id="vl-cat-frame"' in cat)
    check("embed_data_src", 'data-src="{{ catalogo_embed_url }}"' in cat)
    check("embed_src_blank_inicial", 'src="about:blank"' in cat)
    check("embed_apos_continuar", "frame.src = url" in cat and "aviso.hidden = true" in cat)
    check("voltar_inicio", "{% url 'vendas_lojas_hub' %}" in cat)
    check("pwa_head", "vendas_lojas_pwa_head.html" in cat)
    check("sem_target_blank", 'target="_blank"' not in cat)
    check("sem_window_open", "window.open" not in cat)

    # 4) Catálogo delivery existe e não quebra iframe
    check("catalogo_delivery_existe", "catalogo" in catalogo_tpl.lower() or "produto" in catalogo_tpl.lower())
    check(
        "catalogo_sem_frame_bust",
        "window.top" not in catalogo_tpl and "parent.location" not in catalogo_tpl,
    )

    # 5) Corte loja (patch em cima da produção)
    check("patch_existe", (ROOT / "scripts/prep_patch_checklist_3011_sistapp_catalogo.patch").is_file())
    check("patch_hub_catalogo", "vl-hub-catalogo" in patch)
    check("patch_tarefas_ultimo", patch.count('class="vl-hub-tarefas"') >= 1)
    check("patch_aviso", "Aplicativo teste ainda" in patch)
    check("patch_view", "def vendas_lojas_catalogo" in patch)
    check("patch_url", "vendas/lojas/catalogo/" in patch)
    check("patch_sem_dashboard", "vl-hub-dashboard" not in patch)  # loja atual não tem Dashboard
    check("cutover_base_loja", 'PROD_ESPERADO="139d74b9"' in cutover)
    check("cutover_versao", 'VER="27.26.108"' in cutover)
    check("cutover_precisa_senha", "99738595" in cutover and "--exec" in cutover)
    check("cutover_nao_merge_teste", "Não é merge do teste" in cutover or "Nao e merge" in cutover or "Não é merge" in cutover)

    # Ordem no patch: Catálogo entra no lugar do Tarefas antigo; Tarefas sobe no fim.
    check(
        "patch_catalogo_no_lugar_do_tarefas",
        '-      <a class="vl-hub-tarefas"' in patch
        and '+      <a class="vl-hub-catalogo"' in patch,
    )
    check(
        "patch_tarefas_reinserido_no_fim",
        '+      <a class="vl-hub-tarefas"' in patch
        and patch.rfind('+      <a class="vl-hub-tarefas"')
        > patch.find('+      <a class="vl-hub-catalogo"'),
    )
    # No hub da loja, Tarefas entra depois do {% endif %} das Contagens
    hub_patch = patch.split("diff --git a/produtos/urls.py")[0]
    check(
        "patch_tarefas_depois_endif_contagens",
        "{% endif %}" in hub_patch
        and hub_patch.rfind("{% endif %}") < hub_patch.rfind('+      <a class="vl-hub-tarefas"'),
    )

    # 6) Dry-run do cutover (sem --exec)
    try:
        r = subprocess.run(
            ["bash", str(ROOT / "scripts/cutover_loja_checklist_3011_sistapp_catalogo.sh")],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=120,
        )
        out = (r.stdout or "") + (r.stderr or "")
        check("cutover_dry_run_exit0", r.returncode == 0, f"code={r.returncode}")
        check("cutover_dry_run_ok_msg", "OK: corte v27.26.108" in out)
        check("cutover_dry_run_ordem", "ordem hub OK" in out)
    except Exception as exc:  # noqa: BLE001
        check("cutover_dry_run", False, str(exc))

    # 7) PWA install ainda passa com o hub novo
    try:
        r2 = subprocess.run(
            [sys.executable, str(ROOT / "scripts/verify_vendas_lojas_pwa_install.py")],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=60,
        )
        check("pwa_install_verify", r2.returncode == 0, f"code={r2.returncode}")
    except Exception as exc:  # noqa: BLE001
        check("pwa_install_verify", False, str(exc))

    print(f"\nVERIFY: {len(fails)} falha(s)")
    if fails:
        print("FALHAS:", ", ".join(fails))
        return 1
    print("VERIFY_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
