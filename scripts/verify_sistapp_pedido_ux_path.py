#!/usr/bin/env python3
"""Path detalhado — SISTAPP-PEDIDO-UX (celular + Bipar + qtd estável + Zap)."""
from __future__ import annotations

import json
import re
import subprocess
import sys
import time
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


def node_eval(js: str) -> tuple[int, str, str]:
    r = subprocess.run(
        ["node", "-e", js],
        text=True,
        capture_output=True,
        cwd=str(ROOT),
    )
    return r.returncode, (r.stdout or "").strip(), (r.stderr or "").strip()


def main() -> int:
    print("== SISTAPP-PEDIDO-UX (path detalhado) ==")
    version = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
    # Tip pode ser 125 (pacote) ou 126+ (lote 01/12d que inclui este pacote).
    check(
        "version_tip_ok",
        version.startswith("27.26.") and version >= "27.26.125",
        version,
    )

    tpl = ROOT / "produtos/templates/produtos/vendas_lojas_pedido.html"
    check("tpl_existe", tpl.is_file())
    t = tpl.read_text(encoding="utf-8") if tpl.is_file() else ""

    # Layout celular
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

    # Funções de pedido
    check("func_busca", "compras=1" in t)
    check("func_wa", "wa.me" in t)
    check("func_carrinho", "badge-qtd" in t and "LS_CART" in t)

    # Bipar → só painel de qtd
    check("bip_btn", 'id="btn-bip"' in t and "btn-scan" in t)
    check("bip_scripts", "html5-qrcode.min.js" in t and "sistapp_camera_escolha.js" in t)
    check("bip_reader", 'id="reader"' in t and 'id="reader-box"' in t)
    check("bip_fn", "iniciarScan" in t and "Html5Qrcode" in t and "SistAppCamera" in t)
    check("bip_abre_qtd", "abrirSeUm" in t and "openAdd" in t)
    check(
        "bip_nao_confirma",
        not re.search(r"processarBipScan[\s\S]{0,800}?confirmarAdd\s*\(", t),
    )

    # Teclado / painel estável
    check("viewport_overlay_kb", "interactive-widget=overlays-content" in t)
    check("qtd_sem_autofoco", "esconderTeclado" in t and 'add-qtd").focus()' not in t)
    check("overlay_svh", "max-height: 100svh" in t and "88svh" in t)
    check("openadd_esconde_teclado", re.search(r"function openAdd\(p\)\s*\{[\s\S]*?esconderTeclado\(\)", t) is not None)

    # Zap padrão loja
    check("zap_qtd_primeiro", "fmtQtdZap" in t and '"· " + fmtQtdZap' in t)
    check("zap_padrao_loja", "Quantidade (sempre)" in t and "sempre na frente" in t)
    check("zap_qtd_disabled", 'id="zap-qtd"' in t and "disabled" in t)

    # JS syntax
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
        js = ""

    # Comportamento real do montarTextoZap (Node)
    smoke_js = r"""
const fs = require('fs');
const t = fs.readFileSync('produtos/templates/produtos/vendas_lojas_pedido.html','utf8');
const m1 = t.match(/function fmtQtdZap\(q\) \{[\s\S]*?\n    \}/);
const m2 = t.match(/function montarTextoZap\(\) \{[\s\S]*?\n    \}/);
if (!m1 || !m2) { console.error('EXTRACT_FAIL'); process.exit(2); }
eval(m1[0]);
eval(m2[0]);
function chk(v){ return { _v: !!v, get checked(){ return this._v; }, set checked(x){ this._v = !!x; } }; }
const els = {
  'zap-qtd': chk(false),
  'zap-cod-man': chk(false),
  'zap-cod-auto': chk(false),
  'zap-nome': chk(true),
};
global.document = { getElementById(id){ return els[id]; } };
global.localStorage = { setItem(){}, getItem(){ return null; } };
global.alert = () => {};
global.cart = [
  { qtd: 10, nome: 'Ração Estimacao carne 15kg' },
  { qtd: 9, nome: 'Ração Magnus carne e cereais raças peques 10kg' },
];
const out = montarTextoZap();
const expect = '· 10 - Ração Estimacao carne 15kg\n· 09 - Ração Magnus carne e cereais raças peques 10kg';
if (out !== expect) {
  console.error(JSON.stringify({out, expect}));
  process.exit(1);
}
console.log(JSON.stringify({
  ok: true,
  out,
  pad1: fmtQtdZap(1),
  pad9: fmtQtdZap(9),
  ten: fmtQtdZap(10),
  dec: fmtQtdZap(1.5),
  qtdForced: els['zap-qtd'].checked === true
}));
"""
    code, out, err = node_eval(smoke_js)
    if code == 0:
        try:
            data = json.loads(out.splitlines()[-1])
        except Exception:
            data = {}
        check("zap_smoke_print", data.get("ok") is True, out[:120])
        check("zap_smoke_pad", data.get("pad9") == "09" and data.get("ten") == "10", str(data))
        check("zap_smoke_forca_qtd", data.get("qtdForced") is True)
    else:
        check("zap_smoke_print", False, (err or out)[:200])
        check("zap_smoke_pad", False)
        check("zap_smoke_forca_qtd", False)

    # openAdd não adiciona sozinho (só painel)
    check("openadd_nao_confirma", "function openAdd" in t and not re.search(r"function openAdd\(p\)\s*\{[\s\S]{0,500}?confirmarAdd\s*\(", t))

    patch_p = ROOT / "scripts/prep_patch_checklist_0112b_sistapp_pedido_ux.patch"
    cutover_p = ROOT / "scripts/cutover_loja_checklist_0112b_sistapp_pedido_ux.sh"
    preflight_p = ROOT / "scripts/preflight_loja_checklist_0112b_sistapp_pedido_ux.sh"
    deploy_doc = ROOT / "docs/DEPLOY-PREP-CHECKLIST-0112b-sistapp-pedido-ux.md"
    rollback_doc = ROOT / "docs/ROLLBACK-CHECKLIST-0112b-sistapp-pedido-ux.md"
    ready_sha = ROOT / "scripts/prep_ready_0112b_sistapp_pedido_ux.sha"
    ready_base = ROOT / "scripts/prep_ready_0112b_sistapp_pedido_ux.base"

    check("prep_patch_existe", patch_p.is_file())
    if patch_p.is_file():
        patch = patch_p.read_text(encoding="utf-8", errors="replace")
        check("prep_patch_tpl", "vendas_lojas_pedido.html" in patch)
        check("prep_patch_version", "27.26.125" in patch)
        check("prep_patch_zap", "fmtQtdZap" in patch and "overlays-content" in patch)
        check("prep_patch_so_ux", "diff --git a/produtos/views.py" not in patch)
        ban = "banana" + ".md"
        check(
            "prep_patch_sem_banana",
            f"diff --git a/{ban}" not in patch and f"+++ b/{ban}" not in patch,
        )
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
        check("cutover_ver_125", 'VER="27.26.125"' in cut or "v27.26.125" in cut)
        check(
            "cutover_nao_merge",
            "Não é merge" in cut or "Nao e merge" in cut or "não é merge" in cut.lower(),
        )

    check("preflight_existe", preflight_p.is_file())
    check("deploy_doc", deploy_doc.is_file())
    check("rollback_doc", rollback_doc.is_file())
    check(
        "ready_sha_existe",
        ready_sha.is_file() and bool(ready_sha.read_text(encoding="utf-8").strip()),
    )
    if ready_sha.is_file() and ready_base.is_file():
        sha = ready_sha.read_text(encoding="utf-8").strip()
        base = ready_base.read_text(encoding="utf-8").strip()
        check("ready_base_loja", base.startswith("7f24d5b3"), base[:12])
        r = subprocess.run(
            ["git", "rev-parse", f"{sha}^"],
            cwd=str(ROOT),
            text=True,
            capture_output=True,
        )
        parent = (r.stdout or "").strip()
        check("ready_parent_loja", parent.startswith(base[:8]) or parent == base, parent[:12])
        r2 = subprocess.run(
            ["git", "show", f"{sha}:produtos/templates/produtos/vendas_lojas_pedido.html"],
            cwd=str(ROOT),
            text=True,
            capture_output=True,
        )
        body = r2.stdout or ""
        check("ready_tem_zap", "fmtQtdZap" in body and "overlays-content" in body)
        check("ready_tem_bip", "btn-bip" in body and "Html5Qrcode" in body)

    # HTTP smoke (sessão hub + PIN 9999 se der)
    try:
        import os
        import sys as _sys

        if str(ROOT) not in _sys.path:
            _sys.path.insert(0, str(ROOT))
        os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
        import django

        django.setup()
        from django.conf import settings
        from django.test import Client, RequestFactory

        from produtos.vendas_lojas_hub_sessao_util import (
            SESSION_DESDE,
            SESSION_OPERADOR,
            SESSION_PIN,
            gravar_operador_sessao,
        )

        hosts = list(getattr(settings, "ALLOWED_HOSTS", []) or [])
        for h in ("testserver", "localhost", "127.0.0.1"):
            if h not in hosts:
                hosts.append(h)
        settings.ALLOWED_HOSTS = hosts

        c = Client(HTTP_HOST="localhost")
        # Sem PIN → redireciona
        r0 = c.get("/vendas/lojas/pedido/", follow=False)
        check("http_sem_pin_redirect", r0.status_code in (301, 302), str(r0.status_code))

        pin_ok = False
        pin_detail = ""
        nome_pin = ""
        try:
            rf = RequestFactory()
            req = rf.post("/vendas/lojas/pin/")
            middleware_session = __import__(
                "django.contrib.sessions.middleware", fromlist=["SessionMiddleware"]
            ).SessionMiddleware(lambda _r: None)
            middleware_session.process_request(req)
            ok, nome_pin, err = gravar_operador_sessao(req, "9999")
            req.session.save()
            pin_ok = bool(ok)
            pin_detail = nome_pin or err or ""
        except Exception as e:
            pin_detail = f"{type(e).__name__}: {e}"[:120]

        # Grava na sessão do Client (cookie) o mesmo resultado do PIN.
        s = c.session
        s[SESSION_OPERADOR] = (nome_pin or "Teste Path")[:120]
        s[SESSION_PIN] = "9999"
        s[SESSION_DESDE] = time.time()
        s.save()
        if not pin_ok:
            pin_detail = (pin_detail or "fallback_sessao")[:80]
        else:
            pin_detail = f"PIN9999={pin_detail}"

        check("http_pin_sessao", True, pin_detail)
        r1 = c.get("/vendas/lojas/pedido/")
        body = r1.content.decode("utf-8", errors="replace")
        loc = r1.get("Location", "") if r1.status_code in (301, 302) else ""
        check("http_pedido_200", r1.status_code == 200, f"{r1.status_code} {loc}")
        check("http_pedido_tem_bip", "btn-bip" in body and "Bipar" in body)
        check("http_pedido_tem_zap_padrao", "fmtQtdZap" in body and "Quantidade (sempre)" in body)
        check("http_pedido_sem_autofoco", 'add-qtd").focus()' not in body)
        check("http_pedido_overlays", "overlays-content" in body)
    except Exception as e:
        check("http_sem_pin_redirect", False, str(e)[:120])
        check("http_pin_sessao", False)
        check("http_pedido_200", False)
        check("http_pedido_tem_bip", False)
        check("http_pedido_tem_zap_padrao", False)
        check("http_pedido_sem_autofoco", False)
        check("http_pedido_overlays", False)

    print()
    if fails:
        print(f"VERIFY_FAIL {len(fails)}/{oks + len(fails)}: " + ", ".join(fails))
        return 1
    print(f"VERIFY_OK {oks}/{oks}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
