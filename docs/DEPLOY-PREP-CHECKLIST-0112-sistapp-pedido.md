# Corte 01/12 — Pedido manual no SistApp

**Status:** ✅ **Live v27.26.120** @ `7f24d5b3` · Render `dep-dc7cv1avcj2c73d50nq0`.  
**Base anterior:** **v27.26.119** @ `4fc4e8c6`.

| # | Pacote | O que mudou | Tabela nova |
| - | ------ | ----------- | ----------- |
| 1 | **SISTAPP-PEDIDO-MANUAL** | Botão **Pedido** no SistApp · busca · carrinho · Zap · 1 produto por linha | Não |

Não mexeu em PDV, caixa, venda nem Compras do PC.

**Smoke pós-Live:** healthz ok · PIN 9999 · hub com Pedido · tela Pedido 200.

**Volta (só frase + senha):**

```bash
git push origin 4fc4e8c6:producao
```

Ver `docs/ROLLBACK-CHECKLIST-0112-sistapp-pedido.md`.
