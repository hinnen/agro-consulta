#!/usr/bin/env bash
# PREP passo 2 — busca em Fotos em lote · base loja v27.26.208
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="cc38a1c18bc226c097c2d40edf09adde2099d55b"

git fetch origin producao teste
PROD_SHA="$(git rev-parse origin/producao)"
[[ "$PROD_SHA" == "$PROD_BASE" ]] || {
  echo "AVISO: producao=${PROD_SHA:0:8} — esperado ${PROD_BASE:0:8}; atualize o kit"
  exit 2
}

bash ./scripts/cutover_loja_checklist_1612_fotos_lote_busca.sh
echo "PREP_CHECKPOINT_OK · pronto para produção, sem enviar à loja"
echo "Comando, somente com autorização: ./scripts/cutover_loja_checklist_1612_fotos_lote_busca.sh --exec 'pode subir para produção' 99738595"
