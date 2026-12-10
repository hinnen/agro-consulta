# Deploy PREP — 10/12 relatórios por fornecedor

Ainda **não** é a loja. Falta a frase e a senha na mesma mensagem.

| Item | Valor |
|------|--------|
| Base loja | `27d31010` (`v27.26.162`) |
| Corte | `29bbe891` · **v27.26.167** |
| Cutover | `scripts/cutover_loja_checklist_1012_rel_fornecedor.sh` |
| Pós-deploy | `scripts/post_deploy_checklist_1012_rel_fornecedor.sh` |
| Remontar | `scripts/_build_lote_1012_rel_fornecedor.sh` |
| Volta | `docs/ROLLBACK-CHECKLIST-1012-rel-fornecedor.md` |
| Fora | RT-SN (amarelo) · Zap · frete/catálogo · merge do `teste` |

## Entra

1. Ranking **Produtos mais vendidos**: filtro de fornecedor, um ou vários. Vazio = todos.
2. Tela nova **Vendas por fornecedor**, no estilo da de grupo. Período, Centro/Vila, comparativo e Excel.

Sem tabela nova.

## Não mexe

PDV · caixa · venda · Zap.

## Na senha

```bash
bash scripts/cutover_loja_checklist_1012_rel_fornecedor.sh --exec "manda pra loja" 99738595
```

Shell do Render depois do Live:

```bash
bash scripts/post_deploy_checklist_1012_rel_fornecedor.sh
```

Smoke: Ctrl+F5 na Central · badge **v27.26.167**.
