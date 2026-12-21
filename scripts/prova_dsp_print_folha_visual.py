# -*- coding: utf-8 -*-
"""Captura visual da folha de impressão (print media), não só naturalWidth."""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "var" / "dsp-print-prova"
PORT = os.environ.get("DSP_PROVA_PORT", "8011")
BASE = f"http://127.0.0.1:{PORT}"
CHROME = os.environ.get(
    "DSP_CHROME",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
)
# Artes que falharam no notebook (gato / Luck Cat / frango)
QUATRO = ["GM01", "gm02", "gm05", "GM10 MIXCATS"]
DOIS = ["GM01", "gm05"]


def login(page) -> None:
    page.on("dialog", lambda d: d.dismiss())
    page.goto(f"{BASE}/entrar/?next=/interno/dispenser-a6/", wait_until="domcontentloaded")
    page.fill("input[name=username]", "teste")
    page.fill("input[name=password]", "teste")
    page.click("button[type=submit], input[type=submit]")
    page.wait_for_url("**/interno/dispenser-a6/**", timeout=25000)
    page.wait_for_timeout(800)
    pin = page.locator("#sspin-root:not(.pointer-events-none)")
    if pin.count() and pin.first.is_visible():
        page.locator("#sspin-input").fill("9999")
        page.keyboard.press("Enter")
        page.wait_for_timeout(400)
    skip = page.locator("#dspCloudMigrarSkip")
    if skip.count() and skip.first.is_visible():
        skip.click()
    page.wait_for_timeout(1200)


def mock_print(page) -> None:
    page.evaluate(
        """() => {
          window.__printHits = 0;
          window.print = function () { window.__printHits += 1; };
        }"""
    )


def capture_print_el(page, selector: str, path: Path, landscape: bool = False) -> None:
    page.emulate_media(media="print")
    page.wait_for_timeout(250)
    el = page.locator(selector).first
    el.wait_for(state="visible", timeout=10000)
    el.screenshot(path=str(path))
    pdf = path.with_suffix(".pdf")
    page.pdf(
        path=str(pdf),
        print_background=True,
        landscape=landscape,
        format="A4",
        margin={"top": "0", "right": "0", "bottom": "0", "left": "0"},
    )
    page.emulate_media(media="screen")


def afterprint(page) -> None:
    page.evaluate("() => window.dispatchEvent(new Event('afterprint'))")
    page.wait_for_timeout(200)


def pick_keys(page, keys: list[str]) -> None:
    page.evaluate(
        """(keys) => {
          const sels = Array.from(document.querySelectorAll("#dspPrintSlots select"));
          sels.forEach((sel) => { sel.value = ""; });
          keys.forEach((k, i) => {
            if (!sels[i]) return;
            const has = Array.from(sels[i].options).some((o) => o.value === k);
            if (!has) throw new Error("opcao ausente " + k);
            sels[i].value = k;
          });
          sels.forEach((sel) => sel.dispatchEvent(new Event("change", { bubbles: true })));
        }""",
        keys,
    )


def main() -> int:
    from playwright.sync_api import sync_playwright

    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=True,
            executable_path=CHROME if Path(CHROME).exists() else None,
        )
        ctx = browser.new_context(viewport={"width": 1400, "height": 900})
        page = ctx.new_page()
        login(page)
        if "waitSheetReady" not in page.content():
            print("FALHA HTML antigo")
            return 1
        nomes = page.evaluate(
            """() => Object.keys((window.DspCloud && window.DspCloud.getFolhas)
              ? window.DspCloud.getFolhas() : JSON.parse(localStorage.getItem('dsp_folhas_v1')||'{}'))"""
        )
        print("folhas_ui", len(nomes or []))
        for k in QUATRO + DOIS:
            if k not in (nomes or []):
                print("FALHA pronta ausente", k)
                return 1

        # 1 A6 da Pronta GM01 (tem logo, animal e sabor)
        page.locator(".dsp-tab[data-tab=prontas]").click()
        page.wait_for_timeout(300)
        page.locator('.dsp-gal-item[data-folha="GM01"]').first.click()
        page.wait_for_function(
            """() => {
              const logo = document.getElementById("dspBrandLogo");
              const pet = document.getElementById("dspPetImg");
              const box = document.getElementById("dspBrandBox");
              return !!(box && box.classList.contains("is-logo") && logo && logo.naturalWidth > 8 && pet && pet.naturalWidth > 8);
            }""",
            timeout=15000,
        )
        mock_print(page)
        page.locator("#dspPrint").evaluate("el => el.click()")
        page.wait_for_function("() => window.__printHits >= 1", timeout=20000)
        capture_print_el(page, "#dspCard", OUT / "01-a6-gm01-print.png")
        afterprint(page)
        print("OK 1 A6 GM01", OUT / "01-a6-gm01-print.png")

        # 4 A6 × 3
        for n in range(1, 4):
            mock_print(page)
            page.emulate_media(media="screen")
            page.wait_for_timeout(200)
            page.locator("#dspPrintA4v").evaluate("el => el.click()")
            page.wait_for_selector("#dspPrintModal:not([hidden])", timeout=8000)
            pick_keys(page, QUATRO)
            page.wait_for_timeout(400)
            page.click("#dspPrintGo")
            page.wait_for_function("() => window.__printHits >= 1", timeout=40000)
            dest = OUT / f"02-a4v-{n}.png"
            capture_print_el(page, "#dspPrintSheet", dest)
            afterprint(page)
            print("OK 4 A6", n, dest)

        # 2 A5
        mock_print(page)
        page.emulate_media(media="screen")
        page.wait_for_timeout(200)
        page.locator("#dspPrintA4h").evaluate("el => el.click()")
        page.wait_for_selector("#dspPrintModal:not([hidden])", timeout=8000)
        pick_keys(page, DOIS)
        page.wait_for_timeout(400)
        page.click("#dspPrintGo")
        page.wait_for_function("() => window.__printHits >= 1", timeout=40000)
        capture_print_el(page, "#dspPrintSheet", OUT / "03-a4h.png", landscape=True)
        afterprint(page)
        print("OK 2 A5", OUT / "03-a4h.png")
        print("OUT", OUT)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
