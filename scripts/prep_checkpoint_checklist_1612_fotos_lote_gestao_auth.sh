#!/usr/bin/env bash
# PREP passo 2 — FOTOS-LOTE-GESTAO-AUTH · v27.26.205
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="2a5f3b65fc19f6f1ea5229f7662d3fbb5b1d3bd1"

git fetch origin producao teste
PROD_SHA="$(git rev-parse origin/producao)"
[[ "$PROD_SHA" == "$PROD_BASE" ]] || { echo "AVISO: producao mudou ($PROD_SHA) — atualize PROD_BASE no kit"; exit 2; }

./scripts/cutover_loja_checklist_1612_fotos_lote_gestao_auth.sh
echo "PREP_CHECKPOINT_OK · aguarda frase + senha"
echo "Comando: ./scripts/cutover_loja_checklist_1612_fotos_lote_gestao_auth.sh --exec «frase» 99738595"