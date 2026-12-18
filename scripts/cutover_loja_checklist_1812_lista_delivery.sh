#!/usr/bin/env bash
# Corte 18/12 — Lista Delivery + 4 itens catálogo (frete 0165, GPS, Zap comprovante, operação 0164).
# Isolado vs loja, não é merge da teste. Sem --exec: só confere. Com --exec + frase + senha: push producao.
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

CAND="$(bash "$ROOT/scripts/prep_catalogo_lista_delivery_1812.sh")"
[[ "$(git rev-parse "${CAND}^")" == "$PROD_BASE" ]] || { echo "FAIL: pai do candidato não é a loja"; exit 2; }
[[ "$(git show "${CAND}:VERSION" | tr -d '[:space:]')" == "$VER" ]] || { echo "FAIL: VERSION do corte"; exit 2; }
git cat-file -e "${CAND}:produtos/lista_delivery_util.py"
git cat-file -e "${CAND}:produtos/catalogo_operacao.py"
git cat-file -e "${CAND}:produtos/catalogo_frete.py"
git cat-file -e "${CAND}:produtos/migrations/0164_catalogo_operacao.py"
git cat-file -e "${CAND}:produtos/migrations/0165_catalogo_frete_bairro.py"
git grep -q produtos_lista_delivery "$CAND" -- produtos/urls.py
git grep -q api_catalogo_evento "$CAND" -- produtos/urls.py
git grep -q Lista\ do\ Delivery "$CAND" -- produtos/templates/produtos/produtos_cadastro_erp.html
git grep -q Falar\ com\ a\ loja\ no\ WhatsApp "$CAND" -- produtos/templates/produtos/catalogo/catalogo_pedido_ok.html
git grep -q checkout-geo-spinner "$CAND" -- produtos/static/produtos/js/catalogo_delivery.js
if git grep -q '0170_cofrinhos_calc_job' "$CAND" -- produtos/migrations/0164_catalogo_operacao.py; then :; else
  echo "FAIL: 0164 não depende de 0170"; exit 2
fi
if git grep -q bridge/arquivo "$CAND" -- produtos/urls.py && ! git grep -q bridge/arquivo "$PROD_BASE" -- produtos/urls.py; then
  echo "FAIL: urls levou WhatsApp arquivo"; exit 2
fi
MIG="$(git diff --name-only "$PROD_BASE" "$CAND" | grep migrations | LC_ALL=C sort | tr '\n' ' ')"
[[ "$MIG" == "produtos/migrations/0164_catalogo_operacao.py produtos/migrations/0165_catalogo_frete_bairro.py " ]] || {
  echo "FAIL: migrate $MIG"; exit 2
}

echo "OK: corte $CAND em cima de ${PROD_BASE:0:8} VERSION=$VER · migrate 0164+0165 (0164←0170) · producao_remoto=${PROD:0:8}"
echo "Envio (só com senha): git push origin ${CAND}:refs/heads/producao"
echo "Volta (só com senha, se migrate ainda não rodou): git push origin ${PROD_BASE}:refs/heads/producao"

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FRASE=0
  SENHA_OK="99738595"
  for a in "$@"; do
    [[ "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* || "$a" == *delivery* || "$a" == *catálogo* || "$a" == *catalogo* ]] && FRASE=1
  done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FRASE" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$CAND:refs/heads/producao"
  echo "PUSH_OK $CAND -> origin/producao"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
