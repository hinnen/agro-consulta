# Corte 01/12 — Pedido manual no SistApp

**Status:** 🟢 pronto para envio à produção · alvo **v27.26.120**.  
**Base loja:** **v27.26.119** @ `4fc4e8c6`.

| # | Pacote | O que muda | Tabela nova |
| - | ------ | ---------- | ----------- |
| 1 | **SISTAPP-PEDIDO-MANUAL** | Botão **Pedido** no SistApp · busca caprichada · carrinho com qtd/custo · Zap com campos escolhíveis · 1 produto por linha | Não |

Não mexe em PDV, caixa, venda nem Compras do PC. **Não** é merge do `teste`.

**Prova:** `scripts/verify_sistapp_pedido_manual_path.py` · PIN 9999 (hub + tela) · busca `agro_pg` (nome / cód. manual / cód. auto / GM) · UI smoke.

**Na senha (vendas pausadas):**

```bash
AGRO_LOJA_FRASE='…' AGRO_LOJA_SENHA='…' ./scripts/cutover_loja_checklist_0112_sistapp_pedido_manual.sh --exec
```

**Depois do build:** Ctrl+F5 no SistApp · badge **v27.26.120** · Pedido → buscar → adicionar → Zap.

**Volta:** `git push origin 4fc4e8c6:producao` · ver `docs/ROLLBACK-CHECKLIST-0112-sistapp-pedido.md`
