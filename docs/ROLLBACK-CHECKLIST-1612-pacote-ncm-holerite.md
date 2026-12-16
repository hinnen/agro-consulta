# Rollback — pacote NCM + holerite 13º 16/12

**Pacote:** v27.26.234 · corte isolado em cima da loja **v27.26.230**.

| | SHA / versão |
| --- | --- |
| **Antes (volta)** | `cb96a2cd877a63cc17fa723564c92ecd6f723fd9` · VERSION **27.26.230** |
| **Corte preparado** | ver `scripts/prep_ready_1612_pacote_ncm_holerite.sha` |

**Migrate:** nenhuma nova.

**O que volta:** NCM comprovado ao salvar/duplicar · impressão holerite 13º na ficha.

**Reversão (somente frase + senha na mesma mensagem):**

```bash
git push origin cb96a2cd877a63cc17fa723564c92ecd6f723fd9:producao
```

Depois: Ctrl+F5 · `/healthz` · badge **v27.26.230**.