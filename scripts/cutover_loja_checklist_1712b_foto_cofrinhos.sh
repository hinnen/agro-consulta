#!/usr/bin/env bash
# Corte 17/12b — colar foto + cofrinhos. Isolado vs loja, não é merge da teste.
# Sem --exec: só confere. Com --exec + frase + senha: push producao (não usar neste chat).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="6504e6d1a77e872a53e64df75fbc701a9add12d1"
VER="27.26.243"

git fetch origin producao teste
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_BASE" ]] || {
  echo "FAIL: producao=${PROD:0:8} — esperado ${PROD_BASE:0:8}; refaça o corte."
  exit 2
}

CAND="$(bash "$ROOT/scripts/prep_lote_foto_cofrinhos_1712.sh")"
[[ "$(git rev-parse "${CAND}^")" == "$PROD_BASE" ]] || { echo "FAIL: pai do candidato não é a loja"; exit 2; }
[[ "$(git show "${CAND}:VERSION" | tr -d '[:space:]')" == "$VER" ]] || { echo "FAIL: VERSION do corte"; exit 2; }
git cat-file -e "${CAND}:produtos/migrations/0170_cofrinhos_calc_job.py"
git grep -q onPasteFoto "$CAND" -- produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
git grep -q api_repasse_vila_cofrinhos_atualizar "$CAND" -- produtos/urls.py
git grep -q cofrinhos_status "$CAND" -- produtos/models.py
if git grep -q api_catalogo_evento "$CAND" -- produtos/urls.py && ! git grep -q api_catalogo_evento "$PROD_BASE" -- produtos/urls.py; then
  echo "FAIL: urls levou catálogo"; exit 2
fi
MIG="$(git diff --name-only "$PROD_BASE" "$CAND" | grep migrations || true)"
[[ "$MIG" == "produtos/migrations/0170_cofrinhos_calc_job.py" ]] || { echo "FAIL: migrate $MIG"; exit 2; }

echo "OK: corte $CAND em cima de ${PROD_BASE:0:8} VERSION=$VER · migrate 0170 · producao_remoto=${PROD:0:8}"
echo "Envio (só com senha): git push origin ${CAND}:refs/heads/producao"
echo "Volta (só com senha, se 0170 ainda não rodou): git push origin ${PROD_BASE}:refs/heads/producao"
echo "Smoke leitura: bash scripts/smoke_loja_1712b_leitura.sh  (não abre Repasse, não calcula cofre)"

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FRASE=0
  SENHA_OK="99738595"
  for a in "$@"; do
    [[ "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* || "$a" == *foto* || "$a" == *cofrinho* ]] && FRASE=1
  done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FRASE" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$CAND:refs/heads/producao"
  echo "PUSH_OK $CAND -> origin/producao"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
