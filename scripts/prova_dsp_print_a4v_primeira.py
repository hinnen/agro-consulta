# -*- coding: utf-8 -*-
"""Três impressões 4 A6: a primeira já com as 4 artes completas. Ensaio local."""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PORT = os.environ.get("DSP_PROVA_PORT", "8011")
BASE = f"http://127.0.0.1:{PORT}"
CHROME = os.environ.get(
    "DSP_CHROME",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
)
AUDIT = """() => {
  const slots = Array.from(document.querySelectorAll("#dspPrintSheet .dsp-slot"));
  return slots.map((slot, i) => {
    const pet = slot.querySelector(".dsp-pet-img");
    const logo = slot.querySelector(".dsp-brand-logo");
    const ing = slot.querySelector(".dsp-ing-img");
    const logoOn = !!(slot.querySelector(".dsp-brand.is-logo") || (logo && logo.getAttribute("src")));
    return {
      i,
      pet: !!(pet && pet.complete && pet.naturalWidth > 8),
      logo: !logoOn || !!(logo && logo.complete && logo.naturalWidth > 8),
      ing: !!(ing && ing.complete && ing.naturalWidth > 8),
      petW: pet ? pet.naturalWidth : 0,
      logoW: logo ? logo.naturalWidth : 0,
      ingW: ing ? ing.naturalWidth : 0,
    };
  });
}"""


def main() -> int:
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch(
            headless=True,
            executable_path=CHROME if Path(CHROME).exists() else None,
        )
        ctx = browser.new_context(viewport={"width": 1400, "height": 900})
        page = ctx.new_page()
        page.on("dialog", lambda d: d.dismiss())
        page.goto(f"{BASE}/entrar/?next=/interno/dispenser-a6/", wait_until="domcontentloaded")
        page.fill("input[name=username]", "teste")
        page.fill("input[name=password]", "teste")
        page.click("button[type=submit], input[type=submit]")
        page.wait_for_url("**/interno/dispenser-a6/**", timeout=25000)
        page.wait_for_timeout(1200)
        pin = page.locator("#sspin-root:not(.pointer-events-none)")
        if pin.count() and pin.first.is_visible():
            page.locator("#sspin-input").fill("9999")
            page.keyboard.press("Enter")
            page.wait_for_timeout(400)
        skip = page.locator("#dspCloudMigrarSkip")
        if skip.count() and skip.first.is_visible():
            skip.click()
        page.wait_for_timeout(1500)

        html = page.content()
        print("has_waitSheetReady", "waitSheetReady" in html, "has_fillSheetMedia", "fillSheetMedia" in html)
        if "waitSheetReady" not in html:
            print("FALHA HTML antigo no ensaio")
            return 1
        n_folhas = page.evaluate(
            """() => {
              const f = (window.DspCloud && window.DspCloud.getFolhas)
                ? window.DspCloud.getFolhas()
                : JSON.parse(localStorage.getItem("dsp_folhas_v1") || "{}");
              return Object.keys(f || {}).length;
            }"""
        )
        print("folhas", n_folhas)
        if int(n_folhas or 0) < 4:
            print("FALHA menos de 4 prontas")
            return 1

        def uma() -> bool:
            page.evaluate("() => { window.__printHits = 0; window.__printAudit = null; window.print = function () { window.__printAudit = null; window.__printHits += 1; }; }")
            page.click("#dspPrintA4v")
            page.wait_for_selector("#dspPrintModal:not([hidden])", timeout=8000)
            if page.locator("#dspPrintGo").is_disabled():
                print("FALHA botao desabilitado")
                return False
            page.evaluate(
                """() => {
                  window.print = function () {
                    const slots = Array.from(document.querySelectorAll("#dspPrintSheet .dsp-slot"));
                    window.__printAudit = slots.map((slot, i) => {
                      const pet = slot.querySelector(".dsp-pet-img");
                      const logo = slot.querySelector(".dsp-brand-logo");
                      const ing = slot.querySelector(".dsp-ing-img");
                      const logoOn = !!(slot.querySelector(".dsp-brand.is-logo") || (logo && logo.getAttribute("src")));
                      return {
                        i,
                        pet: !!(pet && pet.complete && pet.naturalWidth > 8),
                        logo: !logoOn || !!(logo && logo.complete && logo.naturalWidth > 8),
                        ing: !!(ing && ing.complete && ing.naturalWidth > 8),
                        petW: pet ? pet.naturalWidth : 0,
                        logoW: logo ? logo.naturalWidth : 0,
                        ingW: ing ? ing.naturalWidth : 0,
                      };
                    });
                    window.__printHits += 1;
                  };
                }"""
            )
            page.click("#dspPrintGo")
            page.wait_for_function("() => window.__printHits >= 1", timeout=30000)
            audit = page.evaluate("() => window.__printAudit")
            page.evaluate("() => window.dispatchEvent(new Event('afterprint'))")
            print("audit", audit)
            if not audit or len(audit) != 4:
                print("FALHA slots", audit)
                return False
            for row in audit:
                if not (row.get("pet") and row.get("logo") and row.get("ing")):
                    print("FALHA slot incompleto", row)
                    return False
            return True

        for n in range(1, 4):
            print("impressao", n)
            if not uma():
                return 1
        print("OK tres impressoes 4 A6 completas")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
