#!/usr/bin/env bash
# Corte 18/12 — foto lista cadastro + grade Entrada NF + ESC overlay.
# Isolado vs loja, não é merge da teste. Sem --exec: só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="0c3ad9a567dd8f79ebbee0d2137470103dbc5ad3"
VER="27.26.274"

git fetch origin producao teste
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_BASE" ]] || {
  echo "FAIL: producao=${PROD:0:8} — esperado ${PROD_BASE:0:8}; refaça o corte."
  exit 2
}

CAND="$(bash "$ROOT/scripts/prep_cad_nf_foto_esc_1812.sh")"
[[ "$(git rev-parse "${CAND}^")" == "$PROD_BASE" ]] || { echo "FAIL: pai do candidato não é a loja"; exit 2; }
[[ "$(git show "${CAND}:VERSION" | tr -d '[:space:]')" == "$VER" ]] || { echo "FAIL: VERSION do corte"; exit 2; }
git cat-file -e "${CAND}:produtos/static/produtos/js/agro_esc_fecha_overlay.js"
git grep -q 'htmlFotoLista' "$CAND" -- produtos/static/produtos/js/cadastro_erp_panel.js
git grep -q 'w=64' "$CAND" -- produtos/static/produtos/js/cadastro_erp_panel.js
git grep -q 'loading="lazy"' "$CAND" -- produtos/static/produtos/js/cadastro_erp_panel.js
git grep -q 'PLACEHOLDER_PRODUTO' "$CAND" -- produtos/templates/produtos/produtos_cadastro_erp.html
git grep -q 'data-col="foto"' "$CAND" -- produtos/templates/produtos/produtos_cadastro_erp.html
git grep -q 'entradaNfeLinhaApplyFoto' "$CAND" -- produtos/templates/produtos/entrada_nota.html
git grep -q 'w=64' "$CAND" -- produtos/templates/produtos/entrada_nota.html
git grep -q 'nfe-cod-catalogo' "$CAND" -- produtos/templates/produtos/entrada_nota.html
git grep -q 'white-space: nowrap' "$CAND" -- produtos/templates/produtos/entrada_nota.html
git grep -q 'agro_esc_fecha_overlay.js' "$CAND" -- produtos/templates/produtos/_agro_consulta_ui.html
git grep -q 'noPdv' "$CAND" -- produtos/static/produtos/js/agro_esc_fecha_overlay.js
git grep -q 'imagem_thumb' "$CAND" -- produtos/catalogo_delivery_util.py

MIG="$(git diff --name-only "$PROD_BASE" "$CAND" | grep migrations || true)"
[[ -z "$MIG" ]] || { echo "FAIL: migrate inesperada: $MIG"; exit 2; }

FORBIDDEN=$(
  git diff --name-only "$PROD_BASE" "$CAND" | grep -E '0164|0165|0168|fotos_lote|bridge/arquivo|repasse' || true
)
[[ -z "$FORBIDDEN" ]] || { echo "FAIL: arquivos proibidos no corte:"; echo "$FORBIDDEN"; exit 2; }

echo "OK: corte $CAND em cima de ${PROD_BASE:0:8} VERSION=$VER · sem migrate · producao_remoto=${PROD:0:8}"
echo "Arquivos: $(git diff --name-only "$PROD_BASE" "$CAND" | tr '\n' ' ')"
echo "Envio (só com senha): git push origin ${CAND}:refs/heads/producao"
echo "Volta (só com senha): git push origin ${PROD_BASE}:refs/heads/producao"

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FRASE=0
  SENHA_OK="99738595"
  for a in "$@"; do
    [[ "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* || "$a" == *foto* || "$a" == *cadastro* || "$a" == *nota* ]] && FRASE=1
  done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FRASE" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$CAND:refs/heads/producao"
  echo "PUSH_OK $CAND -> origin/producao"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
