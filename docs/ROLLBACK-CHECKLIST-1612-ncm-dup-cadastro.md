# Rollback — hotfix NCM cadastro duplicado 16/12

**Pacote:** v27.26.231 · corte isolado em cima da loja **v27.26.230**.

| | SHA / versão |
| --- | --- |
| **Antes (volta)** | `cb96a2cd877a63cc17fa723564c92ecd6f723fd9` · VERSION **27.26.230** |
| **Corte preparado** | `c66006cbfb3cb36820897b7fd2f6f948a1f61aa7` |

**Migrate:** nenhuma nova.

**O que volta:** sincronização de NCM comprovado ao salvar cadastro; carry de comprovação ao duplicar.

**Reversão (somente frase + senha na mesma mensagem):**

```bash
git push origin cb96a2cd877a63cc17fa723564c92ecd6f723fd9:producao
```

Depois: Ctrl+F5 · `/healthz` · badge **v27.26.230**.