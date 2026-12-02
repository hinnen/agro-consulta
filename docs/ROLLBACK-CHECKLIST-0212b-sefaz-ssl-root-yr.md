# Rollback — checklist 02/12b (SEFAZ Root YR)

## Pacote

- **Versão:** `27.26.131`
- **Base loja:** `e7aa4e5e` (`v27.26.127`)
- **Commit pronto:** ver `scripts/prep_ready_0212b_sefaz_ssl_root_yr.sha`
- **Sem migrate**

## O que sobe

- CA **ISRG Root YR** no bundle SEFAZ — destrava **Dar ciência e buscar XML** no Ambiente Nacional (Let's Encrypt YR2).

## Voltar

```bash
git push origin e7aa4e5e2181f6873cb063f21a3ecabc0d40350a:producao
```

Volta a loja para `v27.26.127`. Sem migrate para desfazer.
**Só** com frase + senha.
