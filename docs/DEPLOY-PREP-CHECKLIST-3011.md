# Corte 30/11 — Catálogo no SistApp

**Status:** ✅ enviado / Live **v27.26.108** @ `8ec8f28f` · Render `dep-dc6n7cutlv9c73alqd8g`.  
**Base antes:** **v27.26.107** @ `139d74b9`.

| # | Pacote | O que muda | Tabela nova |
| - | ------ | ---------- | ----------- |
| 1 | **SISTAPP-HUB-CATALOGO** | Menu: **Catálogo** na 3ª posição; **Tarefas** por último. Aviso «Aplicativo teste ainda» + **Continuar** abre `/catalogo/` dentro do app | Não |

Não mexe em PDV, caixa nem venda. Não é merge do `teste`.

**Prova:** VERIFY_OK **43/43** · corte dry-run OK.

**Na senha (vendas pausadas):**

```bash
AGRO_LOJA_FRASE='…' AGRO_LOJA_SENHA='…' ./scripts/cutover_loja_checklist_3011_sistapp_catalogo.sh --exec
```

**Depois do build:** `./scripts/post_deploy_checklist_3011_sistapp_catalogo.sh` · Ctrl+F5 no SistApp · badge **v27.26.108** · Catálogo → Continuar.

**Volta:** `git push origin 139d74b9:producao` · ver `docs/ROLLBACK-CHECKLIST-3011.md`
