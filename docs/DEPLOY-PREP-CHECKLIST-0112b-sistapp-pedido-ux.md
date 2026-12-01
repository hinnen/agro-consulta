# Corte 01/12b — Pedido UX + Bipar + qtd estável

**Status:** 🟢 pronto para envio à produção · alvo **v27.26.124**.  
**Base loja:** **v27.26.120** @ `7f24d5b3`.  
**Commit pronto (ainda NÃO na loja):** tag `prep-0112b-sistapp-pedido-ux-v2726124` · `scripts/prep_ready_0112b_sistapp_pedido_ux.sha`.

| # | Pacote | O que muda | Tabela nova |
| - | ------ | ---------- | ----------- |
| 1 | **SISTAPP-PEDIDO-UX** | Altura do celular + **Bipar** + bip/toque abre **painel de quantidade** (sem add automático) + painel não pula com teclado | Não |

Só HTML/CSS/JS da tela Pedido + `VERSION`. **Não** mexe em PDV, caixa, venda nem API. **Não** é merge do `teste`.

**Pré-voo:**

```bash
./scripts/preflight_loja_checklist_0112b_sistapp_pedido_ux.sh
```

**Na senha (vendas pausadas):**

```bash
AGRO_LOJA_FRASE='pode subir para producao' AGRO_LOJA_SENHA='…' ./scripts/cutover_loja_checklist_0112b_sistapp_pedido_ux.sh --exec
```

**Depois do Live:** Ctrl+F5 no SistApp → Pedido → Bipar → conferir quantidade → ± sem o painel pular.

**Volta:** `git push origin 7f24d5b3:producao` · `docs/ROLLBACK-CHECKLIST-0112b-sistapp-pedido-ux.md`
