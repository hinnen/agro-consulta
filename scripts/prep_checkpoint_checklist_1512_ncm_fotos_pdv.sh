#!/usr/bin/env bash
# PREP passo 2 — lote 15/12 NCM + fotos + PDV inativo · v27.26.184
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_REF="origin/producao"
ROLLBACK_SHA="f81e0328096d55683135ff68bf0833f2d29d2491"
LOTE_SHA_FILE="$ROOT/scripts/prep_ready_1512_ncm_fotos_pdv.sha"

git fetch origin producao teste
PROD_SHA="$(git rev-parse "$PROD_REF")"
LOTE_SHA="$(tr -d '[:space:]' < "$LOTE_SHA_FILE")"
VER="$(git show "${LOTE_SHA}:VERSION" | tr -d '[:space:]')"

echo "produção=$(git rev-parse --short "$PROD_REF") alvo_corte=${LOTE_SHA:0:8} VERSION=$VER"
[[ "$PROD_SHA" == "$ROLLBACK_SHA" ]] || { echo "AVISO: producao mudou desde o PREP ($PROD_SHA)"; }

./scripts/cutover_loja_checklist_1512_ncm_fotos_pdv.sh
echo "PREP_CHECKPOINT_OK · cutover --exec na senha · pós: scripts/post_deploy_checklist_1512_ncm_fotos_pdv.sh"
echo "Volta: git push origin ${ROLLBACK_SHA}:producao · docs/ROLLBACK-CHECKLIST-1512-ncm-fotos-pdv.md"