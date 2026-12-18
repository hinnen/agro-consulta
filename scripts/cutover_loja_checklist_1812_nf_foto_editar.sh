#!/usr/bin/env bash
# Corte 18/12 — overlay de foto na Entrada NF + Editar produto (embed).
# Isolado vs loja, não é merge da teste. Sem --exec: só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="c0554758b2033eea3f3084c7da3e3d92a52722c2"
VER="27.26.276"

git fetch origin producao teste
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_BASE" ]] || {
  echo "FAIL: producao=${PROD:0:8} — esperado ${PROD_BASE:0:8}; refaça o corte."
  exit 2
}

CAND="$(bash "$ROOT/scripts/prep_nf_foto_editar_overlay_1812.sh")"
[[ "$(git rev-parse "${CAND}^")" == "$PROD_BASE" ]] || { echo "FAIL: pai do candidato não é a loja"; exit 2; }
[[ "$(git show "${CAND}:VERSION" | tr -d '[:space:]')" == "$VER" ]] || { echo "FAIL: VERSION do corte"; exit 2; }
git grep -q 'foto_somente' "$CAND" -- produtos/views.py
git grep -q 'nfe-foto-overlay' "$CAND" -- produtos/templates/produtos/entrada_nota.html
git grep -q 'URL_CADASTRO_ERP_LISTA' "$CAND" -- produtos/templates/produtos/entrada_nota.html
git grep -q 'Voltar para a nota' "$CAND" -- produtos/templates/produtos/entrada_nota.html
git grep -q "q.set('abrir'" "$CAND" -- produtos/templates/produtos/entrada_nota.html
if git grep -q produtos_cadastro_erp_produto "$CAND" -- produtos/templates/produtos/entrada_nota.html; then
  echo "FAIL: grade ainda aponta para detalhe velho"; exit 2
fi
git grep -q 'agro-cadastro-embed-nota .cadastro-erp-page > header' "$CAND" -- produtos/templates/produtos/produtos_cadastro_erp.html
git grep -q 'tests_nf_entrada_foto_overlay' "$CAND" -- produtos/tests_nf_entrada_foto_overlay.py || true
git cat-file -e "${CAND}:produtos/tests_nf_entrada_foto_overlay.py"

MIG="$(git diff --name-only "$PROD_BASE" "$CAND" | grep migrations || true)"
[[ -z "$MIG" ]] || { echo "FAIL: migrate inesperada: $MIG"; exit 2; }

FORBIDDEN=$(
  git diff --name-only "$PROD_BASE" "$CAND" | grep -E '0164|0165|0168|fotos_lote|bridge/arquivo|repasse|catalogo_delivery.js' || true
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
    [[ "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* || "$a" == *foto* || "$a" == *nota* || "$a" == *produto* ]] && FRASE=1
  done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FRASE" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$CAND:refs/heads/producao"
  echo "PUSH_OK $CAND -> origin/producao"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
