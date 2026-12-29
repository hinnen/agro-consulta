"""A busca do caixa e da Gestão não pisca nem muda linha de lugar quando o servidor responde.

Roda o JavaScript real das duas telas no navegador, com o servidor simulado. Não usa banco.
    python scripts/verify_busca_sem_piscar.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

JS = Path(__file__).resolve().parent.parent / "produtos/static/produtos/js"
QUEBRADA = '"PRODUTO ALTERADO COM SUCESSO. Produto GM%s - Luck Cat'
ORIGEM = "http://teste.local/"
falhas: list[str] = []


def confere(ok: bool, msg: str) -> None:
    print(("OK   " if ok else "FALHA ") + msg)
    if not ok:
        falhas.append(msg)


def item(pid: str, gm: str, nome: str, preco: float, **extra) -> dict:
    return {"id": pid, "codigo_nfe": gm, "nome": nome, "marca": "LUCK CAT", "preco_venda": preco, **extra}


def abrir(browser, html: str, scripts: list[str], resposta: dict):
    page = browser.new_page()
    erros: list[str] = []
    page.on("pageerror", lambda e: erros.append(str(e)))

    def rota(route):
        if "/api/buscar/" in route.request.url:
            route.fulfill(content_type="application/json", body=json.dumps(resposta["json"]))
        elif route.request.url == ORIGEM:
            route.fulfill(content_type="text/html; charset=utf-8", body=html)
        else:
            route.fulfill(content_type="application/json", body="{}")

    page.route("**/*", rota)
    page.goto(ORIGEM)
    for nome in scripts:
        page.add_script_tag(path=str(JS / nome))
    return page, erros


def testar_pdv(browser) -> None:
    dez, um = QUEBRADA % "6069", QUEBRADA % "6070"
    local = [
        item("A25", "GM0110", "Luck Cat 25kg", 300),
        item("AP", "GM0110-P", "Luck Cat Pacote", 20),
        item(dez, "GM0110-10", "Luck Cat 10,1kg", 130),
        item(um, "GM0110-1", "Luck Cat 1kg", 15),
        item("VELHO", "GM0110-X", "Luck Cat antigo", 9),
    ]
    remoto = [
        item("A25", "GM0110", "Luck Cat 25kg", 310),
        item("AP", "GM0110-P", "Luck Cat Pacote", 20),
        item("6070", "GM0110-1", "Luck Cat 1kg", 15, id_gravado=um),
        item("6069", "GM0110-10", "Luck Cat 10,1kg", 130, id_gravado=dez),
        item("NOVO", "GM0110-5", "Luck Cat 5kg", 70),
    ]
    html = """<div id="pdv-product-search-wrap"><input id="pdv-product-search" value="gm0110">
      <span id="pdv-product-search-meta"></span><span id="pdv-product-search-feedback"></span>
      <div id="pdv-product-autocomplete" class="hidden"></div></div>
      <script>window.__AGRO_PDV_CATALOG_TEST__ = true;</script>"""
    page, erros = abrir(browser, html, ["pdv_state.js", "pdv_wizard.js"], {"json": {"produtos": remoto}})
    antes = page.evaluate(
        """(rows) => {
          AgroPdvCatalogTest.buscar('gm0110', rows);
          window.L = () => [...document.querySelectorAll('.pdv-ac-row')];
          AgroPdvCatalogTest.selecionar(2);
          window.nos = L();
          return nos.map(r => r.dataset.addProduct);
        }""",
        local,
    )
    page.wait_for_function("AgroPdvCatalogTest.lista().some(p => p.id === 'NOVO')")
    depois = page.evaluate(
        """() => ({ ids: AgroPdvCatalogTest.lista().map(p => p.id), tela: L().map(r => r.dataset.addProduct),
          mesmos: nos.every((n, i) => n === L()[i]),
          sel: L().filter(r => r.classList.contains('pdv-ac-row-selected')).map(r => r.dataset.addProduct),
          enter: AgroPdvCatalogTest.escolhido('gm0110').id,
          textos: L().map(r => r.innerText) })"""
    )
    confere(len(antes) == 5, "caixa: lista local aparece antes do servidor")
    confere(depois["ids"][:5] == antes and depois["tela"][:5] == antes, "caixa: nenhuma linha muda de lugar na troca")
    confere(depois["ids"][5:] == ["NOVO"], "caixa: produto que só o servidor tem entra no fim, sem repetir")
    confere(depois["mesmos"], "caixa: as linhas da tela são as mesmas, sem redesenhar")
    confere(depois["sel"] == [antes[2]] and depois["enter"] == antes[2], "caixa: Enter leva o produto que estava marcado")
    confere("310,00" in depois["textos"][antes.index("A25")], "caixa: preço novo do servidor aparece na mesma linha")
    confere("Fora de venda" in depois["textos"][antes.index("VELHO")], "caixa: produto fora de venda fica travado no lugar")

    ordem = page.evaluate(
        """async ([rows]) => {
          AgroPdvCatalogTest.buscar('zzzz', []);
          await new Promise(r => setTimeout(r, 50));
          AgroPdvCatalogTest.buscar('gm0110', []);
          await new Promise(r => setTimeout(r, 200));
          const servidor = L().map(r => r.dataset.addProduct);
          AgroPdvCatalogTest.buscar('gm0110', rows.map(p => ({ ...p, id: p.id_gravado || p.id })));
          return [servidor, L().map(r => r.dataset.addProduct)];
        }""",
        [remoto],
    )
    confere(len(ordem[0]) == 5 and ordem[0] == ordem[1], "caixa: lista local e servidor na mesma ordem")
    confere(not erros, f"caixa: sem erro de JavaScript {erros[:1]}")
    page.close()


def testar_gestao(browser) -> None:
    base = [
        item(str(i), f"GM0110-{i}", f"Luck Cat {i}", 10 + i, preco_custo=5, unidade="UN",
             saldo_centro=1, saldo_vila=2)
        for i in range(40)
    ]
    resposta = {"json": {"produtos": base}}
    html = """<input id="cadastro-busca"><div id="cadastro-erro"></div><span id="cadastro-lista-meta"></span>
      <table id="cadastro-tabela-produtos"><tbody id="cadastro-lista"></tbody></table>
      <script>
        window.AgroCadastroErpUtil = {
          escapeHtml: s => String(s == null ? '' : s).replace(/[&<>"]/g, c => '&#' + c.charCodeAt(0) + ';'),
          fmtMoney: v => Number(v || 0).toFixed(2).replace('.', ','), setLoading() {}, resetLoading() {} };
      </script>"""
    page, erros = abrir(browser, html, ["cadastro_erp_panel.js"], resposta)
    page.evaluate("window.L = () => [...document.querySelectorAll('#cadastro-lista tr[data-main]')]")
    page.fill("#cadastro-busca", "GM0110")
    page.press("#cadastro-busca", "Enter")
    page.wait_for_function("L().length === 40")
    page.evaluate(
        """() => {
          window.nos = L(); window.menor = 40;
          scrollTo(0, 600); window.rolagem = scrollY;
          nos[12].querySelector('[data-act="mm"]').focus({ preventScroll: true });
          new MutationObserver(() => { menor = Math.min(menor, L().length); })
            .observe(document.getElementById('cadastro-lista'), { childList: true });
        }"""
    )
    resposta["json"] = {"produtos": [dict(p, preco_custo=82) if p["id"] == "12" else p for p in base]}
    page.evaluate("""document.getElementById('cadastro-busca').dispatchEvent(
        new KeyboardEvent('keydown', { key: 'Enter', cancelable: true }))""")
    page.wait_for_function("L()[12] && L()[12].innerText.includes('82,00')")
    r = page.evaluate(
        """() => ({ menor, trocadas: nos.filter((n, i) => n !== L()[i]).length, rolou: scrollY - rolagem,
          foco: document.activeElement === L()[12].querySelector('[data-act="mm"]') })"""
    )
    confere(r["menor"] == 40, "gestão: a lista não some enquanto busca")
    confere(r["trocadas"] == 1, "gestão: só a linha que mudou é trocada")
    confere(r["rolou"] == 0, "gestão: rolagem fica no lugar")
    confere(r["foco"], "gestão: foco continua no mesmo botão")
    confere(not erros, f"gestão: sem erro de JavaScript {erros[:1]}")
    page.close()


def main() -> int:
    with sync_playwright() as p:
        try:
            browser = p.chromium.launch()
        except Exception:
            browser = p.chromium.launch(channel="chrome")
        testar_pdv(browser)
        testar_gestao(browser)
        browser.close()
    print("TUDO CERTO" if not falhas else f"{len(falhas)} falha(s)")
    return 1 if falhas else 0


if __name__ == "__main__":
    sys.exit(main())
