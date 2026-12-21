# -*- coding: utf-8 -*-
"""Prova visual local — duas folhas, cores diferentes, clique e reabrir."""
from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB = Path("/tmp/dsp-fundo-moldura-teste.sqlite3")
PORT = "8012"
BASE = f"http://127.0.0.1:{PORT}"
SHOT = Path("/tmp/dsp-fundo-moldura")
PIXEL = (
    "data:image/png;base64,"
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg=="
)


def rgb_of(page, sel: str) -> str:
    return page.evaluate(
        """(sel) => {
          const el = document.querySelector(sel);
          if (!el) return "";
          return getComputedStyle(el).backgroundColor;
        }""",
        sel,
    )


def border_of(page) -> str:
    return page.evaluate(
        """() => {
          const el = document.querySelector("#dspBrandBox");
          if (!el) return "";
          return getComputedStyle(el).getPropertyValue("--dsp-brand-border").trim()
            || getComputedStyle(el).borderColor;
        }"""
    )


def click_folha(page, nome: str) -> None:
    page.click('button.dsp-tab[data-tab="prontas"]')
    page.wait_for_selector(f'[data-folha="{nome}"]', timeout=15000)
    page.click(f'[data-folha="{nome}"]')
    page.wait_for_timeout(600)


def main() -> int:
    os.environ["DATABASE_URL"] = f"sqlite:///{DB}"
    os.environ["DJANGO_SETTINGS_MODULE"] = "config.settings"
    os.environ.pop("RENDER", None)
    if DB.exists():
        DB.unlink()
    SHOT.mkdir(parents=True, exist_ok=True)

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
    from produtos.dispenser_a6_util import upsert_documento

    User = get_user_model()
    if not User.objects.filter(username="teste").exists():
        User.objects.create_superuser("teste", "a@b.c", "teste")
    upsert_documento(
        tipo="folha",
        nome="TESTE-PRETA",
        payload={
            "v": 3,
            "kind": "folha",
            "sheet": {
                "cat": "cao-adulto-pequeno",
                "brand": "PRETA",
                "brandBg": "#000000",
                "brandBorder": "#fbff00",
                "protein": "32",
            },
        },
        thumb=PIXEL,
    )
    upsert_documento(
        tipo="folha",
        nome="TESTE-LIMPA",
        payload={
            "v": 3,
            "kind": "folha",
            "sheet": {
                "cat": "gato-adulto",
                "brand": "LIMPA",
                "brandBg": "",
                "brandBorder": "",
                "protein": "28",
            },
        },
        thumb=PIXEL,
    )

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
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(viewport={"width": 1280, "height": 800})
            page = context.new_page()
            page.on("dialog", lambda d: d.accept())
            page.goto(f"{BASE}/entrar/?next=/interno/dispenser-a6/", wait_until="domcontentloaded")
            page.fill("input[name=username]", "teste")
            page.fill("input[name=password]", "teste")
            page.click("button[type=submit], input[type=submit]")
            page.wait_for_url("**/interno/dispenser-a6/**", timeout=20000)
            page.wait_for_timeout(1500)
            pin = page.locator("#sspin-root:not(.pointer-events-none)")
            if pin.count() and pin.first.is_visible():
                page.locator("#sspin-input").fill("9999")
                page.keyboard.press("Enter")
                page.wait_for_timeout(400)
            skip = page.locator("#dspCloudMigrarSkip")
            if skip.count() and skip.first.is_visible():
                skip.click()

            click_folha(page, "TESTE-PRETA")
            bg_preta = rgb_of(page, "#dspBrandBox")
            bd_preta = border_of(page)
            click_folha(page, "TESTE-LIMPA")
            bg_limpa = rgb_of(page, "#dspBrandBox")

            click_folha(page, "TESTE-PRETA")
            page.click('button.dsp-tab[data-tab="layout"]')
            page.wait_for_timeout(200)
            page.evaluate(
                """() => {
                  const el = document.getElementById("dspBrandBgColor");
                  if (!el) return;
                  el.value = "#ff0000";
                  el.dispatchEvent(new Event("input", { bubbles: true }));
                }"""
            )
            page.wait_for_timeout(250)
            click_folha(page, "TESTE-LIMPA")
            bg_limpa_depois = rgb_of(page, "#dspBrandBox")

            click_folha(page, "TESTE-PRETA")
            page.click("#dspFolhaSave")
            page.wait_for_timeout(800)

            page.reload(wait_until="domcontentloaded")
            page.wait_for_timeout(1500)
            pin2 = page.locator("#sspin-root:not(.pointer-events-none)")
            if pin2.count() and pin2.first.is_visible():
                page.locator("#sspin-input").fill("9999")
                page.keyboard.press("Enter")
                page.wait_for_timeout(400)
            click_folha(page, "TESTE-PRETA")
            bg_preta2 = rgb_of(page, "#dspBrandBox")
            click_folha(page, "TESTE-LIMPA")
            bg_limpa2 = rgb_of(page, "#dspBrandBox")
            browser.close()

        from django.db import connections
        from produtos.models import DispenserDocumentoAgro

        connections["default"].close()
        row = DispenserDocumentoAgro.objects.filter(
            tipo="folha", nome="TESTE-PRETA"
        ).first()
        sheet = (row.payload or {}).get("sheet") or {} if row else {}
        db_bg = str(sheet.get("brandBg") or "")

        print("bg_preta", bg_preta, "border", bd_preta)
        print("bg_limpa", bg_limpa, "depois_vermelho", bg_limpa_depois)
        print("reabrir", bg_preta2, bg_limpa2, "db", db_bg)

        def is_black(s: str) -> bool:
            t = (s or "").replace(" ", "")
            return t in ("rgb(0,0,0)", "rgba(0,0,0,1)", "#000000")

        def is_red(s: str) -> bool:
            t = (s or "").replace(" ", "")
            return "255,0,0" in t or t in ("rgb(255,0,0)", "#ff0000")

        def is_empty(s: str) -> bool:
            t = (s or "").replace(" ", "").lower()
            return t in ("rgba(0,0,0,0)", "transparent", "")

        ok = (
            is_black(bg_preta)
            and is_empty(bg_limpa)
            and is_empty(bg_limpa_depois)
            and is_red(bg_preta2)
            and is_empty(bg_limpa2)
            and db_bg.lower() == "#ff0000"
        )
        print("PROVA_OK" if ok else "PROVA_FAIL")
        return 0 if ok else 1
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()


if __name__ == "__main__":
    sys.exit(main())
