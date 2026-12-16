#!/usr/bin/env bash
# PREP passo 2 — lote 16/12 FOTOS-AUTH2 + PDV-HIST + NFC-e vale · v27.26.208
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="9cd033bf68de467040e68854a35bf34439af6475"

git fetch origin producao teste
PROD_SHA="$(git rev-parse origin/producao)"
[[ "$PROD_SHA" == "$PROD_BASE" ]] || { echo "AVISO: producao=${PROD_SHA:0:8} — esperado ${PROD_BASE:0:8}; atualize o kit"; exit 2; }

./scripts/cutover_loja_checklist_1612_lote_fotos_pdv_nfce.sh
echo "PREP_CHECKPOINT_OK · aguarda frase + senha"
echo "Comando: ./scripts/cutover_loja_checklist_1612_lote_fotos_pdv_nfce.sh --exec «frase» 99738595"