# Rollback — 18/12 foto cadastro + grade NF + ESC

Só com frase + senha. Sem migrate neste corte (nada para desfazer no banco).

```bash
git push origin 0c3ad9a567dd8f79ebbee0d2137470103dbc5ad3:producao
```

Volta para **v27.26.244** (catálogo + Lista Delivery). Ctrl+F5 nos PCs.

A lista do cadastro e a grade da nota voltam sem a coluna de foto nova; ESC no cadastro deixa de fechar o overlay.
