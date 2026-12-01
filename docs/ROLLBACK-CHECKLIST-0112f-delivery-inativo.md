# Rollback — checklist 01/12f (Delivery inativo)

## Pacote

- **Versão:** `27.26.128`
- **Base loja:** `e7aa4e5e` (`v27.26.127`)
- **Commit pronto:** ver `scripts/prep_ready_0112f_delivery_inativo.sha`
- **Sem migrate**

## O que sobe

- Vitrine Delivery esconde produto inativo no cadastro.
- Ao salvar inativo, desliga `delivery.ativo`.

## Voltar

```bash
git push origin e7aa4e5e2181f6873cb063f21a3ecabc0d40350a:producao
```

Volta a loja para `v27.26.127`. Sem migrate para desfazer.
