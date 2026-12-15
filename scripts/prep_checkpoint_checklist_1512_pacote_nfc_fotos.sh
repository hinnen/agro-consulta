#!/usr/bin/env bash
# PREP passo 2 — PACOTE loja 15/12 (NFC + fotos Gestão) v27.26.196
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_REF="origin/producao"
PROD_BASE="6c9bc7c3a5ab78ca205dc36f0b7736c64652acf0"
LOTE_SHA_FILE="$ROOT/scripts/prep_ready_1512_pacote_nfc_fotos.sha"

git fetch origin producao teste
PROD_SHA="$(git rev-parse "$PROD_REF")"
LOTE_SHA="$(tr -d '[:space:]' < "$LOTE_SHA_FILE")"
VER="$(git show "${LOTE_SHA}:VERSION" | tr -d '[:space:]')"

echo "produção=$(git rev-parse --short "$PROD_REF") alvo_corte=${LOTE_SHA:0:8} VERSION=$VER"
[[ "$PROD_SHA" == "$PROD_BASE" ]] || { echo "AVISO: producao mudou desde o PREP ($PROD_SHA)"; exit 2; }

./scripts/cutover_loja_checklist_1512_pacote_nfc_fotos.sh
echo "PREP_CHECKPOINT_OK · próximo chat: pausar vendas + cutover --exec + frase + senha"
echo "Doc: docs/DEPLOY-PREP-CHECKLIST-1512-pacote-nfc-fotos.md"