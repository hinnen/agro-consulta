#!/usr/bin/env bash
# Corte 18/12 — Lista do Delivery (Gestão). Isolado vs loja, não é merge da teste.
# Sem --exec: só confere. Com --exec + frase + senha: push producao (não usar neste chat).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="ec7e237fcdae9106aa12b724dae0d9c1b112bad7"
VER="27.26.244"

git fetch origin producao teste
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_BASE" ]] || {
  echo "FAIL: producao=${PROD:0:8} — esperado ${PROD_BASE:0:8}; refaça o corte."
  exit 2
}

CAND="$(bash "$ROOT/scripts/prep_lista_delivery_gestao_1812.sh")"
[[ "$(git rev-parse "${CAND}^")" == "$PROD_BASE" ]] || { echo "FAIL: pai do candidato não é a loja"; exit 2; }
[[ "$(git show "${CAND}:VERSION" | tr -d '[:space:]')" == "$VER" ]] || { echo "FAIL: VERSION do corte"; exit 2; }
git cat-file -e "${CAND}:produtos/lista_delivery_util.py"
git cat-file -e "${CAND}:produtos/views_lista_delivery.py"
git cat-file -e "${CAND}:produtos/templates/produtos/produtos_lista_delivery.html"
git grep -q produtos_lista_delivery "$CAND" -- produtos/urls.py
git grep -q Lista\ do\ Delivery "$CAND" -- produtos/templates/produtos/produtos_cadastro_erp.html
git grep -q anexar_nomes_embalagens_delivery "$CAND" -- produtos/catalogo_delivery_util.py
if git grep -q api_catalogo_evento "$CAND" -- produtos/urls.py && ! git grep -q api_catalogo_evento "$PROD_BASE" -- produtos/urls.py; then
  echo "FAIL: urls levou catálogo"; exit 2
fi
if git grep -q bridge/arquivo "$CAND" -- produtos/urls.py && ! git grep -q bridge/arquivo "$PROD_BASE" -- produtos/urls.py; then
  echo "FAIL: urls levou WhatsApp"; exit 2
fi
MIG="$(git diff --name-only "$PROD_BASE" "$CAND" | grep migrations || true)"
[[ -z "$MIG" ]] || { echo "FAIL: migrate $MIG"; exit 2; }
if git diff --name-only "$PROD_BASE" "$CAND" | grep -q catalogo_delivery.js; then
  echo "FAIL: levou JS do catálogo público"; exit 2
fi

echo "OK: corte $CAND em cima de ${PROD_BASE:0:8} VERSION=$VER · sem migrate · producao_remoto=${PROD:0:8}"
echo "Envio (só com senha): git push origin ${CAND}:refs/heads/producao"
echo "Volta (só com senha): git push origin ${PROD_BASE}:refs/heads/producao"

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FRASE=0
  SENHA_OK="99738595"
  for a in "$@"; do
    [[ "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* || "$a" == *delivery* ]] && FRASE=1
  done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FRASE" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$CAND:refs/heads/producao"
  echo "PUSH_OK $CAND -> origin/producao"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
