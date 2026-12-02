# Rollback — checklist 02/12 (Delivery inativo + NF EAN opcional/caixa)

## Pacote

- **Versão:** `27.26.130`
- **Base loja:** `e7aa4e5e` (`v27.26.127`)
- **Commit pronto:** ver `scripts/prep_ready_0212_lote_nf_ean_delivery.sha`
- **Migrate:** **SIM** `produtos.0161` (`EntradaNfeConfigAgro`)

## O que sobe

1. **DELIVERY-INATIVO** — vitrine Delivery esconde cadastro inativo; salvar inativo desliga Delivery.
2. **NF-EAN-SEC-CFG** — Configuração (F11): chave para confiar barras opcional + EAN da caixa na etapa 3 (padrão Off).

## Não mexe

PDV · caixa · venda (caminhos de loja aberta).

## Voltar (código)

```bash
git push origin e7aa4e5e2181f6873cb063f21a3ecabc0d40350a:producao
```

Volta a loja para `v27.26.127`. A tabela `produtos_entradanfeconfigagro` **fica** no Postgres (inofensiva). Não precisa dropar.

## Na senha (pausa mínima)

1. Lojas pausam vendas.
2. `./scripts/cutover_loja_checklist_0212_lote_nf_ean_delivery.sh --exec` + frase + senha.
3. Render Shell: `./scripts/post_deploy_checklist_0212_lote_nf_ean_delivery.sh`
4. Ctrl+F5 · Delivery (inativo some) · F11 (chave NF) · Entrada NF etapa 3.
