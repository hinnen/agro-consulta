# Rollback — checklist 07/12c PLANOGRAMA-EXPOSITOR

## Pacote

- **Versão:** `27.26.161`
- **Base loja:** `4c081ae5` (`v27.26.159`)
- **Migrate:** `0163` (tabela `PlanogramaExpositor` / `produtos_planogramaexpositor`)

## Voltar

```bash
git push origin 4c081ae564499a3c2910f77d776e378b1ae1dbee:producao
```

Volta a loja para `v27.26.159`. **Só** com frase + senha.

## Dados

**Não** rode `migrate` para trás nem `DROP TABLE`. A tabela dos expositores fica no Postgres — inofensiva sem o código novo. Assim o rollback **preserva** as listas já gravadas. Se o pacote subir de novo depois, as listas reaparecem.
