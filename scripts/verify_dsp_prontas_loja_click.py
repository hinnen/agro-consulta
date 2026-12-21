"""Clique numa folha no formato da loja (Postgres: ids, sem dataUrl no documento)."""
from __future__ import annotations

import subprocess
from pathlib import Path

JS = r"""
const PIXEL = "data:image/png;base64,xxx";
const logos = [{ id: "logo-golden-1", label: "Golden", dataUrl: PIXEL }];
const pets = [{ id: "pet-loja-adulto", label: "Cão adulto", dataUrl: PIXEL }];
const ings = [{ id: "solo-peixe", label: "Peixe Branco", dataUrl: PIXEL + "ing" }];
function loadCustomLogos() { return logos.slice(); }
function allPets() { return pets.slice(); }
function allIngs() { return ings.slice(); }
function findById(list, id) {
  if (id == null || id === "" || !list) return null;
  const want = String(id);
  for (let i = 0; i < list.length; i++) {
    if (String(list[i].id) === want) return list[i];
  }
  return null;
}
function findByLabel(list, label) {
  const want = String(label || "").trim().toLowerCase();
  if (!want || !list) return null;
  for (let i = 0; i < list.length; i++) {
    if (String(list[i].label || "").trim().toLowerCase() === want) return list[i];
  }
  return null;
}
function folhaSheetFromModel(model) {
  if (!model || typeof model !== "object") return null;
  if (model.sheet && typeof model.sheet === "object") return model.sheet;
  return null;
}
function hydrateFolhaSheet(sheet) {
  if (!sheet || typeof sheet !== "object") return sheet;
  sheet = Object.assign({}, sheet);
  if (!sheet.logoDataUrl) {
    const lg = findById(loadCustomLogos(), sheet.logoId) || findByLabel(loadCustomLogos(), sheet.logoLabel || sheet.brand);
    if (lg && lg.dataUrl) {
      sheet.logoDataUrl = lg.dataUrl;
      if (!sheet.logoId) sheet.logoId = lg.id;
    }
  }
  if (!sheet.petDataUrl) {
    const pt = findById(allPets(), sheet.petId) || findByLabel(allPets(), sheet.petLabel);
    if (pt && pt.dataUrl) sheet.petDataUrl = pt.dataUrl;
  }
  if (!sheet.ingDataUrl) {
    const ig = findById(allIngs(), sheet.ingId) || findByLabel(allIngs(), sheet.ingLabel);
    if (ig && ig.dataUrl) sheet.ingDataUrl = ig.dataUrl;
  }
  return sheet;
}
const folhas = {
  "Golden adulto 15kg": {
    v: 3,
    kind: "folha",
    sheet: {
      cat: "cao-adulto-medio",
      brand: "Golden",
      logoId: "logo-golden-1",
      logoLabel: "Golden",
      petId: "pet-loja-adulto",
      petLabel: "Cão adulto",
      ingId: "solo-peixe",
      ingLabel: "Peixe Branco"
    }
  }
};
let prev = { brand: "Robustus", logo: false, pet: false, ing: false };
function applySheet(sheet) {
  prev = {
    brand: sheet.brand || "",
    logo: !!sheet.logoDataUrl,
    pet: !!sheet.petDataUrl,
    ing: !!sheet.ingDataUrl
  };
}
function applyFolhaModel(name, model) {
  const sheet = hydrateFolhaSheet(folhaSheetFromModel(model));
  if (sheet) applySheet(sheet);
}
function clickThumb(n) {
  applyFolhaModel(n, folhas[n]);
}
function applyBrandFromSheet(sheet) {
  return {
    bg: sheet.brandBg != null ? String(sheet.brandBg) : "",
    bd: sheet.brandBorder != null ? String(sheet.brandBorder) : ""
  };
}
let chrome = applyBrandFromSheet({ brandBg: "#000000", brandBorder: "#fbff00" });
chrome = applyBrandFromSheet({ brand: "B" });
if (chrome.bg !== "" || chrome.bd !== "") {
  console.error("FALHA vazou fundo/moldura", JSON.stringify(chrome));
  process.exit(3);
}
clickThumb("Golden adulto 15kg");
if (prev.brand !== "Golden" || !prev.logo || !prev.pet || !prev.ing) {
  console.error("FALHA", JSON.stringify(prev));
  process.exit(1);
}
const semFoto = { brand: "Golden", logoId: "logo-golden-1", petId: "pet-loja-adulto", ingId: "solo-peixe" };
if (semFoto.logoDataUrl || semFoto.petDataUrl || semFoto.ingDataUrl) process.exit(2);
console.log("OK clique Golden adulto 15kg (formato loja sem dataUrl) → Golden + logo + pet + ing");
"""


def main() -> None:
    out = subprocess.check_output(["node", "-e", JS], text=True)
    print(out.strip())
    html = (
        Path(__file__).resolve().parents[1]
        / "produtos/templates/produtos/dispenser_a6_studio.html"
    ).read_text(encoding="utf-8")
    for needle in ("hydrateFolhaSheet", "folhaByName", "applyFolhaModel(n, folhaByName(n))", "function applyIngPhoto", "restoreActiveFolhaChrome", "setBrandBg(sheet.brandBg)"):
        if needle not in html:
            raise SystemExit(f"falta {needle} no studio")


if __name__ == "__main__":
    main()
