# Deploy PREP — 07/12c PLANOGRAMA-EXPOSITOR

## Pacote isolado

| Item | Valor |
|------|--------|
| Versão loja (alvo) | `27.26.161` |
| Base loja | `4c081ae5` (`v27.26.159` LINK-CURTO-CENTRO-VILA) |
| Commit pronto | `866a22ef` (em cima da base) |
| Patch | `scripts/prep_patch_checklist_0712c_planograma_expositor.patch` |
| Corte | `scripts/cutover_loja_checklist_0712c_planograma_expositor.sh` |
| Pós-deploy | `scripts/post_deploy_checklist_0712c_planograma_expositor.sh` |
| Migrate | **SIM** `0163_planograma_expositor` |

Não é a branch `teste` inteira. **Fora deste corte:** RT-SN-CAD-FISCAL · RT-SN-IBSCBS · ZAP-HORARIO-LOJA · AGENTS-AT-CLOUD · merge completo de `teste`.

## Entra

`/planograma/` guarda a lista **por expositor e usuário** no Postgres. Salvar produto grava o expositor **e** a aba **8** na mesma transação. Outra sessão / outro PC reabre sem armazenamento local. Importação de backup antigo **não** sobrescreve item já salvo e **não** altera a aba 8.

## Não mexe

PDV · caixa · venda · nota · Zap · QR · links `/centro` `/vila`.

## Preferência se os dois sobem

Usar o **lote** `docs/DEPLOY-PREP-CHECKLIST-0912-lote-planograma-qr.md` (planograma + QR · v27.26.162 · uma pausa).

## Pausa

Build Render + Shell `migrate 0163`. Pausa curta nas vendas até `/healthz` e `/planograma/` ok.

## Na senha (só planograma, base ainda 4c081ae5)

```bash
bash scripts/cutover_loja_checklist_0712c_planograma_expositor.sh --exec "manda pra loja" SENHA
```

Depois do build Live, no Shell:

```bash
bash scripts/post_deploy_checklist_0712c_planograma_expositor.sh
```

Smoke: Ctrl+F5 `/planograma/` · criar expositor · salvar · abrir no outro PC · badge **v27.26.161**. Liberar vendas.

## Se o QR já subiu

Base muda para `29d7acb5` (v160). Ready recalculado: `prep_ready_0712c_planograma_expositor_after_qr.*` @ `1810a34e` (v162). Rebuild: `scripts/_build_planograma_after_qr.sh`.

## Volta

`docs/ROLLBACK-CHECKLIST-0712c-planograma-expositor.md` → `4c081ae5`  
A tabela `produtos_planogramaexpositor` **permanece** (dados preservados).
