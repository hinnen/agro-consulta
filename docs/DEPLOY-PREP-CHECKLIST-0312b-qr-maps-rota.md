# Deploy PREP — 03/12b QR-MAPS-ROTA

## Pacote

| Item | Valor |
|------|--------|
| Versão loja | `27.26.142` |
| Base loja | `64535d10` (`v27.26.139`) |
| Commit pronto | `6c447d71` · tag `prep-0312b-qr-maps-rota-v2726142` |
| Cutover | `scripts/cutover_loja_checklist_0312b_qr_maps_rota.sh` |
| Preflight | `scripts/preflight_loja_checklist_0312b_qr_maps_rota.sh` |
| Checkpoint | `scripts/prep_checkpoint_checklist_0312b_qr_maps_rota.sh` |
| Pós-deploy | `scripts/post_deploy_checklist_0312b_qr_maps_rota.sh` |
| Migrate | **NÃO** |

## Entra

Botão **Como chegar** no `/qr/`: rota GPS da pessoa até a ficha **Gm Agro Mais | Vila Elias**.

## Não mexe

PDV · caixa · venda · flyer · Zap · cartão.

## Conferir

```bash
bash scripts/prep_checkpoint_checklist_0312b_qr_maps_rota.sh
```

## Próximo chat (pausa mínima)

1. Lojas **pausam vendas**
2. Uma chamada:

```bash
bash scripts/cutover_loja_checklist_0312b_qr_maps_rota.sh --exec "manda pra loja" 99738595
```

3. Shell (opcional, sem migrate): `bash scripts/post_deploy_checklist_0312b_qr_maps_rota.sh`
4. Smoke: `https://www.sistvale.com.br/qr/` · Como chegar · liberar vendas

## Volta

`docs/ROLLBACK-CHECKLIST-0312b-qr-maps-rota.md` → `64535d10`
