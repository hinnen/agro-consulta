# Corte 01/12d — LOTE Pedido UX + Delivery busca

**Status:** 🟢 pronto para envio à produção · alvo **v27.26.126**.  
**Base loja:** **v27.26.120** @ `7f24d5b3`.  
**Commit pronto (ainda NÃO na loja):** `c5939617` · tag `prep-0112d-lote-pedido-ux-delivery-v2726126`.

| # | Pacote | O que muda | Tabela nova |
| - | ------ | ---------- | ----------- |
| 1 | **SISTAPP-PEDIDO-UX** | Altura + Bipar + painel qtd + Zap `· 09 - nome` | Não |
| 2 | **DELIVERY-EMB-BUSCA** | Outros tamanhos (aba Delivery) = motor PDV | Não |

**Um único push.** Não é merge do `teste`. Não mexe em PDV, caixa nem venda.

**Pré-voo:**

```bash
./scripts/preflight_loja_checklist_0112d_lote_pedido_ux_delivery.sh
```

**Na senha (vendas pausadas):**

```bash
AGRO_LOJA_FRASE='pode subir para producao' AGRO_LOJA_SENHA='…' \
  ./scripts/cutover_loja_checklist_0112d_lote_pedido_ux_delivery.sh --exec
```

**Depois do Live:** Ctrl+F5 · SistApp Pedido · cadastro → Delivery → Outros tamanhos.

**Volta:** `git push origin 7f24d5b3:producao` · `docs/ROLLBACK-CHECKLIST-0112d-lote-pedido-ux-delivery.md`
