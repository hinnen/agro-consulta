# Rollback — 18/12 Lista Delivery + catálogo

**Só** com frase + senha na mesma mensagem. Sem `--force`. Sem merge `teste`.

| | |
|--|--|
| Antes | **v27.26.243** @ `ec7e237fcdae9106aa12b724dae0d9c1b112bad7` |
| Depois (se enviado) | **v27.26.244** (corte Lista + catálogo) |
| Migrate | **0164** + **0165** no build |

## Voltar o código

Com vendas pausadas:

```bash
git fetch origin producao
git rev-parse origin/producao
git push origin ec7e237fcdae9106aa12b724dae0d9c1b112bad7:refs/heads/producao
```

Aguardar Live. `/healthz` ok. PDV **v27.26.243**. Ctrl+F5.

## Tabelas

Se **0164/0165 já rodaram**, o push de volta **não apaga** as tabelas/colunas. Elas ficam sem uso. Não rode migrate para trás na loja.

Overlay Delivery já gravado na Lista **não** some (dado, não código).
