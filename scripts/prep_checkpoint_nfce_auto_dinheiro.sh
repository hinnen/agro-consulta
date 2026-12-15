#!/usr/bin/env bash
# PREP passo 2 — NFC-E-AUTO-DINHEIRO v27.26.191 (interruptor OFF na loja)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_REF="origin/producao"
PROD_BASE="6c9bc7c3a5ab78ca205dc36f0b7736c64652acf0"
LOTE_SHA_FILE="$ROOT/scripts/prep_ready_nfce_auto_dinheiro.sha"

git fetch origin producao teste
PROD_SHA="$(git rev-parse "$PROD_REF")"
LOTE_SHA="$(tr -d '[:space:]' < "$LOTE_SHA_FILE")"
VER="$(git show "${LOTE_SHA}:VERSION" | tr -d '[:space:]')"

echo "produção=$(git rev-parse --short "$PROD_REF") alvo_corte=${LOTE_SHA:0:8} VERSION=$VER"
[[ "$PROD_SHA" == "$PROD_BASE" ]] || { echo "AVISO: producao mudou desde o PREP ($PROD_SHA)"; }

./scripts/cutover_loja_nfce_auto_dinheiro.sh
echo "PREP_CHECKPOINT_OK · cutover --exec na senha · interruptor NFC_E_AUTO_DINHEIRO permanece desligado"
echo "Volta: git push origin ${PROD_BASE}:producao · docs/ROLLBACK-NFCE-AUTO-DINHEIRO.md"