#!/usr/bin/env bash
# Corte 19/12b — pacote foto (não some + quadrado + PDV slim + lista + antigas na leitura).
# Isolado vs loja, não é merge da teste. Sem --exec: só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="24b3d17069efb839a37aae79734c0ffe2b30da65"
VER="27.26.281"

git fetch origin producao teste
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_BASE" ]] || {
  echo "FAIL: producao=${PROD:0:8} — esperado ${PROD_BASE:0:8}; refaça o corte."
  exit 2
}

CAND="$(bash "$ROOT/scripts/prep_foto_pacote_1912b.sh")"
[[ "$(git rev-parse "${CAND}^")" == "$PROD_BASE" ]] || { echo "FAIL: pai do candidato não é a loja"; exit 2; }
[[ "$(git show "${CAND}:VERSION" | tr -d '[:space:]')" == "$VER" ]] || { echo "FAIL: VERSION do corte"; exit 2; }
git grep -q 'aplicar_foto_delivery_no_commit' "$CAND" -- produtos/views.py
git grep -q 'aplicar_foto_delivery_no_commit' "$CAND" -- produtos/fotos_lote_util.py
git grep -q "foto_acao: modalEdit._fotoAcao || 'MANTER'" "$CAND" -- produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
git grep -q 'urlFotoPreviewLeitura' "$CAND" -- produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
git grep -q '_url_foto_slim_do_overlay' "$CAND" -- produtos/catalogo_agro.py
git grep -q 'def foto_produto_quadrada' "$CAND" -- produtos/catalogo_delivery_util.py
git grep -q '_cortar_faixa_clara' "$CAND" -- produtos/catalogo_delivery_util.py
git grep -q 'Só lê o overlay' "$CAND" -- produtos/views_fotos_produto.py
git grep -q "w=128" "$CAND" -- produtos/static/produtos/js/cadastro_erp_panel.js
git grep -q 'object-fit: contain' "$CAND" -- produtos/templates/produtos/produtos_cadastro_erp.html
git grep -q 'test_foto_alta_inteira_nao_e_cover' "$CAND" -- produtos/tests_foto_produto_quadrada.py
git grep -q 'urlFotoPreviewLeitura' "$CAND" -- produtos/tests_foto_produto_quadrada.py

MIG="$(git diff --name-only "$PROD_BASE" "$CAND" | grep migrations || true)"
[[ -z "$MIG" ]] || { echo "FAIL: migrate inesperada: $MIG"; exit 2; }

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
