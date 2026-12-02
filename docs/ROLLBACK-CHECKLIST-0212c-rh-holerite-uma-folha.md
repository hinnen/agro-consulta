# Rollback — checklist 02/12c (RH holerite uma folha)

## Pacote

- **Versão:** `27.26.132`
- **Base loja:** `e7aa4e5e` (`v27.26.127`)
- **Commit pronto:** ver `scripts/prep_ready_0212c_rh_holerite_uma_folha.sha`
- **Migrate:** **NÃO**

## O que sobe

1. **RH-HOLERITE-UMA-FOLHA** — imprimir holerite: via funcionário + via empresa na **mesma** folha A4.

## Não mexe

PDV · caixa · venda · números da folha · Excel.

## Voltar (código)

```bash
git push origin e7aa4e5e2181f6873cb063f21a3ecabc0d40350a:producao
```

Volta a loja para `v27.26.127`.

## Na senha

1. `./scripts/cutover_loja_checklist_0212c_rh_holerite_uma_folha.sh --exec` + frase + senha.
2. Render Shell (opcional): `./scripts/post_deploy_checklist_0212c_rh_holerite_uma_folha.sh`
3. Ctrl+F5 · RH → fechamento → Imprimir folha · margens **Nenhuma** · **1 folha**.
