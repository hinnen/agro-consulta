#!/usr/bin/env bash
# Prepara SÓ a lista de clientes em lote sobre origin/producao.
# Não faz merge da branch teste. Não faz push. Não migra. Não sobe loja.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BASE="$(git -C "$ROOT" rev-parse origin/producao)"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
git -C "$ROOT" show "${BASE}:produtos/views.py" > "$TMP/views.py"
patch --dry-run "$TMP/views.py" < "$ROOT/scripts/prep_pdv_clientes_lote_2012.patch"
patch "$TMP/views.py" < "$ROOT/scripts/prep_pdv_clientes_lote_2012.patch"
grep -q "_mapa_cartao_ativo_por_cliente" "$TMP/views.py"
echo "PREP_PDV_CLIENTES_LOTE_OK base=${BASE}"
echo "Arquivo preparado só em ${TMP}/views.py (apagado ao sair). Sem push producao."
