# Rollback — lote 09/12 planograma + QR

Volta a loja para **v27.26.159** @ `4c081ae5`.

```bash
git push origin 4c081ae5:producao
```

Só com frase + senha.

**Dados:** não rode migrate para trás. A tabela `produtos_planogramaexpositor` (0163) permanece — inofensiva sem o código. Listas dos expositores ficam preservadas.
