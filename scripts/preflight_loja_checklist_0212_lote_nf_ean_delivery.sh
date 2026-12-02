#!/usr/bin/env bash
# Preflight 02/12 — lote Delivery inativo + NF EAN opcional/caixa (v27.26.130).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="e7aa4e5e"
VER="27.26.130"
PATCH="$ROOT/scripts/prep_patch_checklist_0212_lote_nf_ean_delivery.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0212_lote_nf_ean_delivery.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0212_lote_nf_ean_delivery.base"
CUTOVER="$ROOT/scripts/cutover_loja_checklist_0212_lote_nf_ean_delivery.sh"
VERIFY_DEL="$ROOT/scripts/verify_delivery_inativo_path.py"
VERIFY_NF="$ROOT/scripts/verify_nf_ean_sec_config_path.py"
VERIFY_ET2="$ROOT/scripts/verify_nf_bip_et2_path.py"
PY="${ROOT}/.venv/bin/python"
[[ -x "$PY" ]] || PY="python3"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
echo "producao=${PROD:0:8}"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: tip loja mudou"; exit 2; }
[[ -f "$PATCH" ]] || { echo "FAIL: patch"; exit 2; }
[[ -f "$CUTOVER" ]] || { echo "FAIL: cutover"; exit 2; }
[[ -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]] || { echo "FAIL: ready sha/base"; exit 2; }
BASE="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
SHA="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
[[ "$BASE" == "$PROD" ]] || { echo "FAIL: base ready ($BASE) != producao ($PROD)"; exit 2; }
git cat-file -e "${SHA}^{commit}"
[[ "$(git rev-parse "${SHA}^")" == "$PROD" ]]
[[ "$(git show "${SHA}:VERSION")" == "$VER" ]]
git grep -q "cadastro_permite_vitrine_delivery" "$SHA" -- produtos/catalogo_delivery_util.py
git grep -q "Cadastro inativo: desliga Delivery" "$SHA" -- produtos/views.py
git grep -q "class EntradaNfeConfigAgro" "$SHA" -- produtos/models.py
git grep -q "def api_entrada_nota_config" "$SHA" -- produtos/views.py
git grep -q "agro-perf-config-nf-sec" "$SHA" -- produtos/static/produtos/js/agro_perf_config.js
git cat-file -e "${SHA}:produtos/migrations/0161_entrada_nfe_config_agro.py"
"$PY" "$VERIFY_DEL"
"$PY" "$VERIFY_NF"
"$PY" "$VERIFY_ET2"
bash "$CUTOVER"
echo "PREFLIGHT_OK ${SHA:0:8} v$VER"
