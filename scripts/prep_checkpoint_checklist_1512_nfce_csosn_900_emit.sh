#!/usr/bin/env bash
# PREP passo 2 — NFC-e CSOSN 500/900 emit + NFCE-REEMIT-UX · v27.26.202
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="096c003e215fbf88b46f132ce142e5b9d79f4033"
LOTE_SHA_FILE="$ROOT/scripts/prep_ready_1512_nfce_csosn_900_emit.sha"

git fetch origin producao teste
PROD_SHA="$(git rev-parse origin/producao)"
LOTE_SHA="$(tr -d '[:space:]' < "$LOTE_SHA_FILE")"
VER="$(git show "${LOTE_SHA}:VERSION" | tr -d '[:space:]')"

echo "produção=$(git rev-parse --short origin/producao) alvo_corte=${LOTE_SHA:0:8} VERSION=$VER"
[[ "$PROD_SHA" == "$PROD_BASE" ]] || { echo "AVISO: producao mudou desde o PREP ($PROD_SHA)"; exit 2; }

./scripts/cutover_loja_checklist_1512_nfce_csosn_900_emit.sh
echo "PREP_CHECKPOINT_OK · próximo: pausar vendas + cutover --exec + frase + senha"
echo "Comando: ./scripts/cutover_loja_checklist_1512_nfce_csosn_900_emit.sh --exec «frase» 99738595"