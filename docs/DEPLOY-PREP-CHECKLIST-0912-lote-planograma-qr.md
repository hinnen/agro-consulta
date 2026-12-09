# Deploy PREP — 09/12 lote PLANOGRAMA-EXPOSITOR + QR-ANIV-HTML

## Preferência (pausa mínima)

**Um push** com os dois pacotes. Alvo **v27.26.162** @ `27d31010`.

| Item | Valor |
|------|--------|
| Base loja | `4c081ae5` (`v27.26.159`) |
| Commit intermediário | `866a22ef` planograma **v27.26.161** + migrate **0163** |
| Tip lote | `27d31010` · QR em cima · **v27.26.162** |
| Cutover | `scripts/cutover_loja_checklist_0912_lote_planograma_qr.sh` |
| Pós-deploy | `scripts/post_deploy_checklist_0912_lote_planograma_qr.sh` |
| Rebuild | `scripts/_build_lote_0912_planograma_qr.sh` |
| Fora | RT-SN · Zap · merge `teste` |

## Entra

1. **PLANOGRAMA-EXPOSITOR** — lista por expositor + usuário no Postgres (0163).
2. **QR-ANIV-HTML** — flyer aniversário Vila em `/qr/` (SHA kit `61cda259…7087`).

## Não mexe

PDV · caixa · venda · `/centro` · `/vila` · Zap.

## Provas (dry-run 09/12)

- Planograma path **VERIFY_OK 24**
- QR path **VERIFY_OK**
- Bases isoladas OK: planograma `866a22ef` e QR `29d7acb5` ambos filhos de `4c081ae5`
- Lote empilhado: pai do tip = planograma; avô = loja

## Na senha (recomendado)

```bash
bash scripts/cutover_loja_checklist_0912_lote_planograma_qr.sh --exec "manda pra loja" 99738595
```

Shell Render após Live:

```bash
bash scripts/post_deploy_checklist_0912_lote_planograma_qr.sh
```

Smoke: Ctrl+F5 `/planograma/` · `/qr/` · badge **v27.26.162** · `/centro`+`/vila` 200.

## Se subir um de cada vez

| Ordem | 1º | 2º | Script do 2º |
| ----- | -- | -- | ------------ |
| **A (sugerida)** | Planograma → `866a22ef` v161 | QR → `27d31010` v162 | `cutover_loja_checklist_0912_qr_aniv_html_after_planograma.sh` |
| **B** | QR → `29d7acb5` v160 | Planograma → `1810a34e` v162 | ready `prep_ready_0712c_planograma_expositor_after_qr.*` (rebuild: `_build_planograma_after_qr.sh`) |

Isolados na base atual da loja:

- Planograma: `cutover_loja_checklist_0712c_planograma_expositor.sh` → `866a22ef`
- QR: `cutover_loja_checklist_0912_qr_aniv_html.sh` → `29d7acb5`

Se a loja sair de `4c081ae5` sem ser por um destes cortes, **recalcular** com o script `_build_*` correspondente.

## Volta

| Situação | Comando |
| -------- | ------- |
| Depois do lote v162 | `git push origin 4c081ae5:producao` |
| Só planograma v161 | `git push origin 4c081ae5:producao` (tabela 0163 permanece) |
| Só QR v160 | `git push origin 4c081ae5:producao` |
| Lote depois de só planograma | `git push origin 866a22ef:producao` |

Docs: `docs/ROLLBACK-CHECKLIST-0912-lote-planograma-qr.md` · `docs/ROLLBACK-CHECKLIST-0712c-planograma-expositor.md` · `docs/ROLLBACK-CHECKLIST-0912-qr-aniv-html.md`.

**Loja ainda não muda** — falta frase + senha.
