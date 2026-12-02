#!/usr/bin/env bash
# Preflight 02/12d — lote único SEFAZ + RH + Delivery/NF-EAN (v27.26.134).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="e7aa4e5e"
VER="27.26.134"
PATCH="$ROOT/scripts/prep_patch_checklist_0212d_lote_sefaz_rh_delivery.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0212d_lote_sefaz_rh_delivery.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0212d_lote_sefaz_rh_delivery.base"
CUTOVER="$ROOT/scripts/cutover_loja_checklist_0212d_lote_sefaz_rh_delivery.sh"
PY="${ROOT}/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3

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
git grep -q "ISRG-Root-YR.pem" "$SHA" -- produtos/sefaz_ssl_util.py
git cat-file -e "${SHA}:produtos/certs/icpbrasil/ISRG-Root-YR.pem"
git grep -q "cadastro_permite_vitrine_delivery" "$SHA" -- produtos/catalogo_delivery_util.py
git grep -q "EntradaNfeConfigAgro" "$SHA" -- produtos/models.py
git cat-file -e "${SHA}:produtos/migrations/0161_entrada_nfe_config_agro.py"
git grep -q "page-break-after: avoid" "$SHA" -- rh/templates/rh/fechamento_imprimir.html

echo "== verifies =="
"$PY" "$ROOT/scripts/verify_sefaz_ssl_root_yr_path.py"
"$PY" "$ROOT/scripts/verify_delivery_inativo_path.py"
"$PY" "$ROOT/scripts/verify_rh_holerite_uma_folha_path.py"
# NF EAN path: pode falhar sem PG/migrate local; confere arquivos no SHA
git grep -q "ean_embalagem" "$SHA" -- produtos/nfe_entrada_util.py
git grep -q "agro-perf-config-nf-sec" "$SHA" -- produtos/static/produtos/js/agro_perf_config.js

bash "$CUTOVER"
echo "PREFLIGHT_OK ${SHA:0:8} v$VER"
