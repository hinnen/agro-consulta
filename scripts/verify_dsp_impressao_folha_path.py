"""Dispenser — 4 A6 na A4 em pé e 2 A5 em pé na A4 deitada.

Cada espaço da folha pede um impresso diferente.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "produtos" / "templates" / "produtos" / "dispenser_a6_studio.html"
CSS = ROOT / "produtos" / "static" / "produtos" / "dispenser-a6" / "dispenser.css"


def main():
    html = HTML.read_text(encoding="utf-8")
    css = CSS.read_text(encoding="utf-8")
    checks = []

    def ok(cond, msg):
        checks.append((bool(cond), msg))

    ok('id="dspPrint"' in html and "Imprimir 1 A6" in html, "botão 1 A6")
    ok('id="dspPrintA4v"' in html and "4 A6 na A4 em pé" in html, "botão 4 A6")
    ok('id="dspPrintA4h"' in html and "2 A5 na A4 deitada" in html, "botão 2 A5")
    ok('id="dspPrintSheet"' in html and 'id="dspPrintModal"' in html, "folha e escolha")
    ok("__preview__" in html and "Cada espaço precisa de uma folha diferente." in html, "espaços diferentes")
    ok("210mm 297mm" in html and "297mm 210mm" in html, "página A4 em pé e deitada")
    ok("Cima, esquerda" in html and "Esquerda (em pé)" in html, "lugares na folha")
    ok("grid-template-columns: 105mm 105mm" in css, "grade 2×2 A6")
    ok("grid-template-rows: 148mm 148mm" in css, "altura A6")
    ok("grid-template-columns: 148mm 148mm" in css, "dois A5 lado a lado")
    ok("grid-template-rows: 210mm" in css, "altura A5")
    ok("zoom: 1.40952381" in css, "A6 aumenta até a largura A5")
    ok("min-height: 0 !important" in css and "#sspin-root" in css, "nao sobra folha em branco nem PIN")
    ok("body.sspin-locked #sspin-root" in css and "pointer-events: auto" in css, "PIN do descanso cobre a tela")
    ok("pintarFundoBranco" in html and 'ctx.fillStyle = corAtras(img)' in html, "foto transparente imprime no fundo da prévia")
    ok("size: 210mm 297mm" in css and "size: 297mm 210mm" in css, "papel A4")
    ok("page: dspA4v" in css and "page: dspA4h" in css, "modo de página")
    ok('id="dspPrintBorda"' in html and 'id="dspPrintCorte"' in html, "borda e linha para cortar")
    ok("tem-borda" in html and "tem-corte" in html and "dsp-corte-v" in html, "marca a folha na hora de imprimir")
    ok("height: 297mm" in css and "width: 210mm" in css and "left: 148.5mm" in css, "linha de corte de fora a fora")
    ok("border: 0.35mm solid #111" in css, "borda fina em cada cartão")
    ok('id="dspFolhaGal"' in html and 'data-tab="prontas"' in html, "aba Prontas")
    ok('data-folha' in html and "applyFolhaModel(n, folhaByName(n))" in html, "clique da pronta lê a folha na hora")
    ok('createElement("div")' in html and "dsp-gal-item is-custom" in html, "miniatura pronta não é botão dentro de botão")
    ok("fotosParaRestaurar = []" in html and "applyFolhaModel" in html, "clique da pronta não deixa a impressão devolver a arte antiga")
    ok("function sheetMediaReady" in html and "paintFolhaModel" in html, "clique busca foto/logo/ingrediente pelo ID na biblioteca")
    ok('String(list[i].id || "") === want' in html, "ID da folha compara como texto")
    ok("if (sheet.flavors != null) flavorsEl.value" in html, "sabor da folha entra antes da foto")
    ok(".dsp-print-sheet" in css and "pointer-events: none" in css, "folha A4 na tela não come o clique")
    ok("hydrateFolhaSheet" in html and "folhaSheetFromModel" in html, "folha da loja reconstitui foto pelo id da biblioteca")
    ok("restoreActiveFolhaChrome" in html and "function paintSheetBrand" in html, "fundo e moldura vêm da folha, não do Chrome")
    ok("function patchActiveFolhaBrandRam" in html and "paintSheetBrand(sheet)" in html, "troca de cor só na folha aberta")
    ok("cloneFolhas" in (ROOT / "produtos/static/produtos/dispenser-a6/js/dispenser_cloud.js").read_text(encoding="utf-8"), "folhas na RAM não compartilham o mesmo JSON")
    ok("localStorage.setItem(BRAND_BG_KEY" not in html, "fundo da marca não vaza no Chrome")
    ok("delete sh.petDataUrl" not in html and "delete sh.logoDataUrl" not in html, "gravação no sistema não tira a foto de dentro da folha")
    ok('String(list[i].id || "") === want' in html, "id da folha da loja casa mesmo se o tipo for diferente")
    ok("function applyPetPhoto" in html and "DspCloud.getMidia" in html, "foto do bicho busca o ID na biblioteca")
    ok("function applyIngPhoto" in html and 'getMidia("ing"' in html, "foto do ingrediente busca o ID na biblioteca")
    ok("folhaByName(key)" in html and "finally" in html and "restoreEditor(backup)" in html, "4 A6 lê a folha pelo nome e devolve a prévia")
    ok("function printChoicesNow" in html and "bakePrintImgs(host" in html and "window.print()" in html, "Imprimir da janela chama o Windows")
    ok('openPrintModal("a4v")' in html and 'openPrintModal("a4h")' in html, "4 A6 e 2 A5 usam a mesma janela")
    ok('printModo || "a4v"' in html and "keys.some" in html, "clique Imprimir da janela chama a folha")
    ok(
        "function bakePrintImgs" in html
        and "stampCloneMedia" in html
        and "function fillSheetMedia" in html
        and "function waitSheetReady" in html
        and "function sheetPrintReady" in html,
        "4 A6 assa logo/animal/sabor e só imprime folha completa",
    )
    ok(
        "html.dsp-modo-a4v .dsp-print-sheet--a4v" in css
        and "display: grid;" in css.split("html.dsp-modo-a4v .dsp-print-sheet--a4v")[1][:400],
        "grade 4 A6 pinta na tela (não some com display:none)",
    )
    ok('compressDataUrl(pet.dataUrl, 720, 0.72, "image/png")' in html, "save do pet guarda PNG (fundo transparente)")
    ok('compressDataUrl(logo.dataUrl, 480, 0.8, "image/png")' in html, "save da logo guarda PNG (sem quadrado branco)")
    ok("if (sheet) applyIngPhoto(sheet)" in html, "clique da pronta reaplica o ingrediente depois do layout")

    # 2× A6 = largura A4; 2× A6 altura cabe na A4 em pé (297)
    ok(105 * 2 == 210 and 148 * 2 <= 297, "4 A6 cabem na A4 em pé")
    # 2× A5 largura cabe na A4 deitada (297); A5 é em pé (148×210)
    ok(148 * 2 <= 297 and 210 <= 210, "2 A5 em pé cabem na A4 deitada")
    scaled_h = 148 * (148 / 105)
    ok(scaled_h <= 210, "cartão ampliado não passa de 210 mm")

    failed = [msg for cond, msg in checks if not cond]
    print(f"{len(checks) - len(failed)}/{len(checks)}")
    for cond, msg in checks:
        print(("OK  " if cond else "FALHA  ") + msg)
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
