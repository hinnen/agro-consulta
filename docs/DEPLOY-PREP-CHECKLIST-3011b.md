# Corte 30/11b — CATALOGO-VITRINE

**Status:** ✅ enviado / Live **v27.26.116** @ `00d27d31` · Render `dep-dc6pm00jo6nc73chh0q0`.  
**Base antes:** **v27.26.108** @ `8ec8f28f`.  
**Migrate:** **NÃO**. **Não** é merge do `teste`.

| # | Pacote | O que muda | Tabela nova |
| - | ------ | ---------- | ----------- |
| 1 | **CATALOGO-VITRINE** | Vitrine do celular: tela da ração sem peso no caminho; esgotado; lista 24 em 24; mais pedidos; tamanhos no card (aba Delivery); item de teste fora | Não |

Não mexe em PDV, caixa nem venda. Sobe junto `AGENTS.md` + `banana-roteiro.md` (só texto).

**Prova (o que deu):** PC — home ~44 KB · 146 itens · lista 24 · esgotado bloqueia · busca Quartz · vínculo de tamanhos. Loja aberta: **não** retestado neste prep. Dry-run do corte: ver `verify_catalogo_vitrine_path.py`.

**Na senha (vendas pausadas):**

```bash
AGRO_LOJA_FRASE='…' AGRO_LOJA_SENHA='…' ./scripts/cutover_loja_checklist_3011b_catalogo_vitrine.sh --exec
```

**Depois do build:** `./scripts/post_deploy_checklist_3011b_catalogo_vitrine.sh` · Ctrl+F5 no `/catalogo/` · badge **v27.26.116**.

**Volta:** `git push origin 8ec8f28f:producao` · ver `docs/ROLLBACK-CHECKLIST-3011b.md`
