# Deploy PREP — 02/12b SEFAZ Root YR

## Pacote

| Item | Valor |
|------|--------|
| Versão | `27.26.131` |
| Base loja | `e7aa4e5e` (`v27.26.127`) |
| Patch | `scripts/prep_patch_checklist_0212b_sefaz_ssl_root_yr.patch` |
| Cutover | `scripts/cutover_loja_checklist_0212b_sefaz_ssl_root_yr.sh` |
| Preflight | `scripts/preflight_loja_checklist_0212b_sefaz_ssl_root_yr.sh` |
| Pós-deploy | `scripts/post_deploy_checklist_0212b_sefaz_ssl_root_yr.sh` |
| Prova | `scripts/verify_sefaz_ssl_root_yr_path.py` |
| Migrate | **não** |

## Conferir

```bash
bash scripts/preflight_loja_checklist_0212b_sefaz_ssl_root_yr.sh
```

## Loja (só com frase + senha na mesma mensagem)

```bash
bash scripts/cutover_loja_checklist_0212b_sefaz_ssl_root_yr.sh --exec "manda pra loja" 99738595
```

Depois no Shell Render: `bash scripts/post_deploy_checklist_0212b_sefaz_ssl_root_yr.sh` · Ctrl+F5 · **Dar ciência e buscar XML**.

## Nota

Se este corte subir **antes** do lote 02/12 Delivery+NF-EAN (`v27.26.130`), o cutover daquele lote precisa nova base (tip após este push).
