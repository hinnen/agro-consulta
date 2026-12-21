# -*- coding: utf-8 -*-
"""Clique Imprimir da janela 4 A6 — chama window.print. SQLite local, sem Postgres da loja."""
from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB = Path("/tmp/dsp-print-a4v-teste.sqlite3")
PORT = "8013"
BASE = f"http://127.0.0.1:{PORT}"
PIXEL = (
    "data:image/png;base64,"
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


def main() -> int:
    os.environ["DATABASE_URL"] = f"sqlite:///{DB}"
    os.environ["DJANGO_SETTINGS_MODULE"] = "config.settings"
    os.environ.pop("RENDER", None)
    if DB.exists():
        DB.unlink()

    env = os.environ.copy()
    sys.path.insert(0, str(ROOT))
    import django

    django.setup()
    from django.apps import apps
    from django.db import connection

    pending = list(apps.get_models())
    tables = set(connection.introspection.table_names())
    last = -1
    while pending and len(pending) != last:
        last = len(pending)
        rest = []
        for model in pending:
            if model._meta.db_table in tables:
                continue
            try:
                with connection.schema_editor() as se:
                    se.create_model(model)
                tables.add(model._meta.db_table)
            except Exception:
                rest.append(model)
        pending = rest
    from django.contrib.auth import get_user_model

    User = get_user_model()
    if not User.objects.filter(username="teste").exists():
        User.objects.create_superuser("teste", "a@b.c", "teste")

    proc = subprocess.Popen(
        [sys.executable, "manage.py", "runserver", f"127.0.0.1:{PORT}", "--noreload"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(40):
            try:
                import urllib.request

                urllib.request.urlopen(f"{BASE}/entrar/", timeout=1)
                break
            except Exception:
                time.sleep(0.25)
        from playwright.sync_api import sync_playwright

        with sync_playwright() as p:
            browser = p.chromium.launch(
                headless=True,
                executable_path="/opt/google/chrome/chrome",
            )
            page = browser.new_page(viewport={"width": 1280, "height": 800})
            page.on("dialog", lambda d: d.dismiss())
            page.goto(f"{BASE}/entrar/?next=/interno/dispenser-a6/", wait_until="domcontentloaded")
            page.fill("input[name=username]", "teste")
            page.fill("input[name=password]", "teste")
            page.click("button[type=submit], input[type=submit]")
            page.wait_for_url("**/interno/dispenser-a6/**", timeout=20000)
            page.wait_for_timeout(800)
            pin = page.locator("#sspin-root:not(.pointer-events-none)")
            if pin.count() and pin.first.is_visible():
                page.locator("#sspin-input").fill("9999")
                page.keyboard.press("Enter")
                page.wait_for_timeout(300)
            skip = page.locator("#dspCloudMigrarSkip")
            if skip.count() and skip.first.is_visible():
                skip.click()

            page.evaluate(
                """(pixel) => {
                  const names = ["gm03", "gm02", "GM07", "gm05"];
                  const folhas = {};
                  names.forEach((n) => {
                    folhas[n] = {
                      v: 3,
                      kind: "folha",
                      savedAt: Date.now(),
                      sheet: { cat: "cao-adulto-pequeno", brand: n, protein: "32" },
                      thumb: pixel
                    };
                  });
                  if (window.DspCloud && window.DspCloud.setFolhas) {
                    window.DspCloud.setFolhas(folhas);
                  } else {
                    localStorage.setItem("dsp_folhas_v1", JSON.stringify(folhas));
                  }
                  window.__printHits = 0;
                  window.print = function () { window.__printHits += 1; };
                }""",
                PIXEL,
            )

            def clicar_imprimir(botao: str, titulo: str, n: int, classe: str) -> bool:
                page.evaluate("() => { window.__printHits = 0; }")
                page.click(botao)
                page.wait_for_selector("#dspPrintModal:not([hidden])", timeout=8000)
                title = page.locator("#dspPrintModalTitle").inner_text()
                if titulo not in title:
                    print("FALHA titulo", title)
                    return False
                selects = page.locator("#dspPrintSlots select")
                if selects.count() != n:
                    print("FALHA selects", selects.count())
                    return False
                if page.locator("#dspPrintGo").is_disabled():
                    print("FALHA botao desabilitado", botao)
                    return False
                page.click("#dspPrintGo")
                page.wait_for_function("() => window.__printHits >= 1", timeout=25000)
                hits = page.evaluate("() => window.__printHits")
                modo = page.evaluate(
                    "(c) => document.documentElement.classList.contains(c)",
                    classe,
                )
                print(botao, "printHits", hits, "modo", modo)
                if int(hits or 0) < 1:
                    print("FALHA Imprimir nao chamou window.print", botao)
                    return False
                return True

            ok_v = clicar_imprimir("#dspPrintA4v", "4 cartões A6", 4, "dsp-modo-a4v")
            ok_h = clicar_imprimir("#dspPrintA4h", "2 cartões A5", 2, "dsp-modo-a4h")
            if not (ok_v and ok_h):
                return 1
            print("OK clique Imprimir 4 A6 e 2 A5")
            return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
