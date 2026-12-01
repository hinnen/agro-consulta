# Deploy PREP — 01/12f Delivery inativo

## Pacote

| Item | Valor |
|------|--------|
| Versão | `27.26.128` |
| Base loja | `e7aa4e5e` (`v27.26.127`) |
| Patch | `scripts/prep_patch_checklist_0112f_delivery_inativo.patch` |
| Cutover | `scripts/cutover_loja_checklist_0112f_delivery_inativo.sh` |
| Preflight | `scripts/preflight_loja_checklist_0112f_delivery_inativo.sh` |
| Migrate | **não** |

## Conferir

```bash
bash scripts/preflight_loja_checklist_0112f_delivery_inativo.sh
```

## Loja (só com frase + senha na mesma mensagem)

```bash
bash scripts/cutover_loja_checklist_0112f_delivery_inativo.sh --exec "manda pra loja" 99738595
```
