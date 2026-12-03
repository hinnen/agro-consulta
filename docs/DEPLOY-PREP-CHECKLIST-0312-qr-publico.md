# Deploy PREP — 03/12 QR-PUBLICO-BANNER

## Pacote

| Item | Valor |
|------|--------|
| Versão | `27.26.139` |
| Base loja | `6fc403f5` (`v27.26.134`) |
| Commit pronto | ver `scripts/prep_ready_0312_qr_publico.sha` |
| Cutover | `scripts/cutover_loja_checklist_0312_qr_publico.sh` |
| Preflight | `scripts/preflight_loja_checklist_0312_qr_publico.sh` |
| Pós-deploy | `scripts/post_deploy_checklist_0312_qr_publico.sh` |
| Migrate | **SIM** `0162` |

## Entra

URL permanente `/qr/`: flyer do aniversário, toque/Zap, botão **Como chegar** (Maps), admin `/qr/admin/`, imagem no Postgres.

## Não mexe

PDV · caixa · venda · cartão `/cartao/…`.

## Conferir

```bash
bash scripts/preflight_loja_checklist_0312_qr_publico.sh
```

## Na senha (frase + senha na mesma mensagem)

```bash
bash scripts/cutover_loja_checklist_0312_qr_publico.sh --exec "manda pra loja" 99738595
```

Shell Render: `bash scripts/post_deploy_checklist_0312_qr_publico.sh`  
Smoke: `https://www.sistvale.com.br/qr/` sem login.

## Volta

`docs/ROLLBACK-CHECKLIST-0312-qr-publico.md` → `6fc403f5`
