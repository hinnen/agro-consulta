# Deploy loja — pacote NCM + holerite 13º · v27.26.234

Preparação (passo 2). **Ainda não é loja** até frase + senha (passo 3).

## O que sobe

1. **NCM comprovado no cadastro** — ao **Salvar** no modal ERP com NCM de 8 dígitos, grava comprovação e espelha `Produto.ncm` (cupom NFC-e).
2. **Duplicar produto** — NCM igual ao pai herda comprovação (**GM4420** / venda **#15190** → abrir cadastro → **Salvar** → reemitir).
3. **Holerite do 13º** — na ficha do funcionário, aba **13º**: **IMPRIMIR HOLERITE** por parcela (**1ª / 2ª / única**) ou **ano inteiro** (duas vias, mesmo estilo da folha mensal). Não altera líquido da folha do mês nem lançamentos automáticos.

**Cupom Dinheiro automático:** já **Live** no **v27.26.230** (`NFC_E_AUTO_DINHEIRO=true`). Este corte **não** mexe na flag.

**Não sobe:** merge do `teste` · fotos lote extra · catálogo/frete · Zap · FISCAL-PDF massa · vale RH caixa Vila (fora do patch).

**Não mexe em:** fluxo PDV/checkout/caixa/venda (só overlay cadastro + telas RH).

## Antes do push (Renan)

1. **Pausar PDVs** breve (~1 min build Render + Ctrl+F5).
2. Avisar caixa: cadastro/cupom + impressão RH — venda normal continua.

## Cutover (assistente, passo 3)

```bash
git fetch origin producao
./scripts/prep_checkpoint_checklist_1612_pacote_ncm_holerite.sh
./scripts/cutover_loja_checklist_1612_pacote_ncm_holerite.sh --exec "pode subir o pacote NCM + holerite 13º" 99738595
```

(Não fazer merge de `teste` → `producao`.)

## Render

1. Aguardar deploy **Live** (~1 min downtime típico).
2. **Migrate:** nenhuma nova.
3. **Env:** sem mudança.

## Prova (PC local recomendado)

```bash
python manage.py test rh.tests.test_decimo_holerite
python manage.py test produtos.tests_ncm_cadastro_sync.SincronizarNcmComprovacaoCadastroTests
```

**Nuvem:** DB de teste trava em `produtos.0039` (`NfceNumeracaoAgro`) — cutover aceita `TEST_RH_HOLERITE_CLOUD_SKIP`; holerite **obrigatório** no PC antes da senha se quiser prova completa.

## Smoke (Renan)

1. `/healthz` ok · badge **v27.26.234** (Ctrl+F5).
2. **NCM:** cadastro novo/duplicado → **Salvar** → cupom teste · **GM4420** → **Salvar** → reemitir **#15190** se aplicável.
3. **RH:** ficha funcionário → **13º** → imprimir **1ª parcela** e **ano** → conferir líquido (INSS na 2ª).
4. PDV venda rápida (Dinheiro + F9) — sem regressão.
5. Retomar PDVs.

**Rollback:** `docs/ROLLBACK-CHECKLIST-1612-pacote-ncm-holerite.md` · um comando: `git push origin cb96a2cd877a63cc17fa723564c92ecd6f723fd9:producao` (com senha).