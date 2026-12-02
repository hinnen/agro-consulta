# Deploy PREP — 02/12d lote único (pausa mínima)

## Pacote

| Item | Valor |
|------|--------|
| Versão | `27.26.134` |
| Base loja | `e7aa4e5e` (`v27.26.127`) |
| Commit pronto | `6fc403f5` · tag `prep-0212d-lote-sefaz-rh-delivery-v2726134` |
| Cutover | `scripts/cutover_loja_checklist_0212d_lote_sefaz_rh_delivery.sh` |
| Preflight | `scripts/preflight_loja_checklist_0212d_lote_sefaz_rh_delivery.sh` |
| Pós-deploy | `scripts/post_deploy_checklist_0212d_lote_sefaz_rh_delivery.sh` |
| Migrate | **SIM** `0161` (no Shell após o push) |

## Entra (4 em 1 push)

1. SEFAZ Ciência/XML (Root YR)  
2. RH holerite 1 folha  
3. Delivery: inativo some da vitrine  
4. NF: F11 EAN opcional/caixa (Off)

## Não mexe

PDV · caixa · venda · estoque do balcão.

## Conferir (já feito / repetir)

```bash
bash scripts/preflight_loja_checklist_0212d_lote_sefaz_rh_delivery.sh
```

## No próximo chat (com frase + senha)

1. Lojas **pausam vendas**  
2. Uma chamada só:

```bash
bash scripts/cutover_loja_checklist_0212d_lote_sefaz_rh_delivery.sh --exec "manda pra loja" 99738595
```

3. Shell Render: `bash scripts/post_deploy_checklist_0212d_lote_sefaz_rh_delivery.sh`  
4. Ctrl+F5 · smoke curto · liberar vendas

## Volta

`docs/ROLLBACK-CHECKLIST-0212d-lote-sefaz-rh-delivery.md` → `e7aa4e5e`
