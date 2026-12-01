# Corte 01/12 — Pedido manual no SistApp

**Status:** 🟢 PREP máximo · aguarda frase + senha · alvo **v27.26.120**.  
**Base loja:** **v27.26.119** @ `4fc4e8c6`.  
**Commit pronto (ainda NÃO na loja):** tag `prep-0112-sistapp-pedido-v2726120` · ver `scripts/prep_ready_0112_sistapp_pedido.sha`.

| # | Pacote | O que muda | Tabela nova |
| - | ------ | ---------- | ----------- |
| 1 | **SISTAPP-PEDIDO-MANUAL** | Botão **Pedido** no SistApp · busca caprichada · carrinho com qtd/custo · Zap com campos · 1 produto por linha | Não |

Não mexe em PDV, caixa, venda nem Compras do PC. **Não** é merge do `teste`. Enrich da API só com `?compras=1`.

**Prova:** `scripts/verify_sistapp_pedido_manual_path.py` VERIFY_OK · PIN 9999 · preflight · cutover dry-run (reusa commit pronto).

**Pré-voo (qualquer hora, loja aberta):**

```bash
./scripts/preflight_loja_checklist_0112_sistapp_pedido_manual.sh
```

**Próximo chat — depois de pausar vendas + frase + senha na mesma mensagem:**

```bash
AGRO_LOJA_FRASE='pode subir para producao' AGRO_LOJA_SENHA='…' ./scripts/cutover_loja_checklist_0112_sistapp_pedido_manual.sh --exec
```

O `--exec` só confere a base e faz `git push` do commit já montado (pausa curta = build Render).

**Depois do Live:** Ctrl+F5 no SistApp · badge **v27.26.120** · Pedido → buscar → carrinho → Zap.

**Volta:** `git push origin 4fc4e8c6:producao` · `docs/ROLLBACK-CHECKLIST-0112-sistapp-pedido.md`
