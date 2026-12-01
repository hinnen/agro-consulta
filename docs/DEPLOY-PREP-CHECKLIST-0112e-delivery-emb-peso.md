# Deploy PREP — 01/12e Delivery peso tamanhos

## Pacote

| Item | Valor |
|------|--------|
| Versão | `27.26.127` |
| Base loja | `c5939617` (`v27.26.126`) |
| Patch | `scripts/prep_patch_checklist_0112e_delivery_emb_peso.patch` |
| Cutover | `scripts/cutover_loja_checklist_0112e_delivery_emb_peso.sh` |
| Preflight | `scripts/preflight_loja_checklist_0112e_delivery_emb_peso.sh` |
| Migrate | **não** |

## Conferir

```bash
bash scripts/preflight_loja_checklist_0112e_delivery_emb_peso.sh
```

## Loja (só com frase + senha na mesma mensagem)

```bash
bash scripts/cutover_loja_checklist_0112e_delivery_emb_peso.sh --exec "manda pra loja" 99738595
```
