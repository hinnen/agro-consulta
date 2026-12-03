# Deploy PREP — 03/12 QR-PUBLICO-BANNER

## Pacote

| Item | Valor |
|------|--------|
| Versão loja | `27.26.139` |
| Base loja | `6fc403f5` (`v27.26.134`) |
| Commit pronto | `64535d10` · tag `prep-0312-qr-publico-v2726139` |
| Cutover | `scripts/cutover_loja_checklist_0312_qr_publico.sh` |
| Preflight | `scripts/preflight_loja_checklist_0312_qr_publico.sh` |
| Checkpoint | `scripts/prep_checkpoint_checklist_0312_qr_publico.sh` |
| Pós-deploy | `scripts/post_deploy_checklist_0312_qr_publico.sh` |
| Migrate | **SIM** `0162` (Shell após o push) |

## Entra

URL permanente `/qr/`: flyer do aniversário, toque/Zap, botão **Como chegar** (Maps), admin `/qr/admin/`, imagem no Postgres.

## Não mexe

PDV · caixa · venda · cartão `/cartao/…` · estoque do balcão.

**Diff do corte:** 12 arquivos só de `/qr/` (+ `VERSION` + migrate). **Não** é merge do `teste`. **AGENTS-AT-CLOUD** fica fora.

## Conferir (já feito / repetir)

```bash
bash scripts/prep_checkpoint_checklist_0312_qr_publico.sh
```

## Próximo chat (pausa mínima)

1. Lojas **pausam vendas** (Centro + Vila).
2. Uma chamada só (frase + senha na mesma mensagem do Renan):

```bash
bash scripts/cutover_loja_checklist_0312_qr_publico.sh --exec "manda pra loja" 99738595
```

3. Shell Render (logo após o build):

```bash
bash scripts/post_deploy_checklist_0312_qr_publico.sh
```

4. Smoke humano: `https://www.sistvale.com.br/qr/` sem login · Zap · Como chegar · badge **v27.26.139**.
5. Liberar vendas.

**Por que pausa curta:** o commit pronto (`64535d10`) já está na tag — o `--exec` só faz `push` do SHA. Tempo de loja = deploy Render + migrate `0162` no Shell.

## Volta

`docs/ROLLBACK-CHECKLIST-0312-qr-publico.md` → `6fc403f5`
