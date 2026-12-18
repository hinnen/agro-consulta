# Rollback — 18/12 Lista do Delivery

**Só** com frase + senha na mesma mensagem. Sem `--force`. Sem merge `teste`.

| | |
|--|--|
| Antes | **v27.26.243** @ `ec7e237fcdae9106aa12b724dae0d9c1b112bad7` |
| Depois (se enviado) | **v27.26.244** (corte Lista Delivery) |
| Migrate | nenhuma neste corte |

## Voltar

Com vendas pausadas:

```bash
git fetch origin producao
git rev-parse origin/producao   # conferir se ainda é o corte 244
git push origin ec7e237fcdae9106aa12b724dae0d9c1b112bad7:refs/heads/producao
```

Aguardar Live. `/healthz` ok. PDV **v27.26.243**. Ctrl+F5. O botão **Lista do Delivery** some. Overlay de produto já gravado na lista **não** volta sozinho (dado, não código).
