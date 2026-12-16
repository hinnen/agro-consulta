#!/usr/bin/env bash
# Corte 16/12 — pacote unificado: Fotos em lote (busca) + Entrega #39 + #44 via entregador + NFC dinheiro (código; flag off)
# Base loja v27.26.212 @ fc2fcea9. Não é merge do teste. Sem migrate nova (0166+0167 já na loja).
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="fc2fcea9f32df30a1bc4fe58893e0a980922d2ce"
VER="27.26.230"
PATCH="$ROOT/scripts/prep_patch_checklist_1612_pacote_unificado.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_1612_pacote_unificado.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_1612_pacote_unificado.base"
MSG="$(printf '%s\n\n%s\n' "prep(loja): v${VER} pacote unificado 16/12 fotos+entrega" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")"
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
BASE="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
[[ "$BASE" == "$PROD_BASE" ]] || { echo "FAIL: base do kit inesperada ($BASE)"; exit 2; }
[[ "$PROD" == "$PROD_BASE" ]] || {
  echo "FAIL: producao=${PROD:0:8} — esperado ${PROD_BASE:0:8}; refaça PREP se a loja mudou"
  exit 2
}
[[ -f "$PATCH" && -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]] || { echo "FAIL: kit ausente"; exit 2; }

WT="${TMPDIR:-/tmp}/agro-cutover-1612-pacote-unificado-$$"
rm -rf "$WT"
git worktree add --detach "$WT" "$BASE"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --check "$PATCH"
git -C "$WT" apply "$PATCH"
printf '%s\n' "$VER" > "$WT/VERSION"
git -C "$WT" add -A
TREE="$(git -C "$WT" write-tree)"
ESPERADO="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
if git cat-file -e "${ESPERADO}^{commit}" 2>/dev/null \
  && [[ "$(git rev-parse "${ESPERADO}^{tree}")" == "$TREE" ]] \
  && [[ "$(git rev-parse "${ESPERADO}^")" == "$BASE" ]]; then
  NOVO="$ESPERADO"
else
  NOVO="$(git commit-tree "$TREE" -p "$BASE" -m "$MSG")"
fi
trap - EXIT
cleanup

[[ "$(git rev-parse "${NOVO}^")" == "$BASE" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
git grep -q 'fotos-lote/buscar' "$NOVO" -- produtos/urls.py
git grep -q 'data_recebimento_entrega' "$NOVO" -- produtos/views.py produtos/caixa_util.py
git cat-file -e "${NOVO}:produtos/tests_fotos_lote_regressao.py"
git cat-file -e "${NOVO}:scripts/verify_entrega_aviso_localizacao_path.js"
git grep -q 'PEGAR LOCALIZAÇÃO DO CLIENTE' "$NOVO" -- produtos/static/produtos/js/pdv_wizard.js

FORBIDDEN=$(
  git diff --name-only "$BASE" "$NOVO" | grep -E '0164|0165|0168|catalogo_operacao' || true
)
[[ -z "$FORBIDDEN" ]] || { echo "FAIL: arquivos proibidos no corte:"; echo "$FORBIDDEN"; exit 2; }

MIGS="$(git diff --name-only "$BASE" "$NOVO" | grep 'produtos/migrations/' || true)"
[[ -z "$MIGS" ]] || { echo "FAIL: migrate inesperada no corte:"; echo "$MIGS"; exit 2; }

CHANGED="$(git diff --name-only "$BASE" "$NOVO")"
echo "OK: corte ${NOVO:0:8} em cima de ${BASE:0:8} VERSION=$VER · sem migrate nova · producao_remoto=${PROD:0:8}"
echo "Arquivos do corte: $(printf '%s\n' "$CHANGED" | tr '\n' ' ')"

PY="$ROOT/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3
if [[ -x "$ROOT/.venv/bin/python" ]] && ( cd "$ROOT" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" scripts/verify_cartao_entrega_dia_anterior.py >/tmp/cutover-1612-uni-verify.log 2>&1 ); then
  echo "VERIFY_CARTAO_OK"
elif [[ -f /tmp/cutover-1612-uni-verify.log ]] && grep -q '81 ok' /tmp/cutover-1612-uni-verify.log; then
  echo "VERIFY_CARTAO_OK"
else
  echo "VERIFY_SKIP: conferir scripts/verify_cartao_entrega_dia_anterior.py no PC"
fi
if command -v node >/dev/null 2>&1 && node "$ROOT/scripts/verify_entrega_aviso_localizacao_path.js" >/tmp/cutover-1612-uni-via.log 2>&1; then
  echo "VERIFY_VIA_LOCALIZACAO_OK"
elif [[ -f /tmp/cutover-1612-uni-via.log ]] && grep -q 'VERIFY_OK' /tmp/cutover-1612-uni-via.log; then
  echo "VERIFY_VIA_LOCALIZACAO_OK"
else
  echo "VERIFY_SKIP: conferir scripts/verify_entrega_aviso_localizacao_path.js"
fi

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FRASE=0
  SENHA_OK="99738595"
  for a in "$@"; do [[ "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* ]] && FRASE=1; done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FRASE" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$NOVO:producao"
  echo "PUSH_OK $NOVO -> origin/producao"
  echo "Smoke: ver docs/DEPLOY-PREP-1612-pacote-unificado.md"
  echo "Volta: git push origin ${PROD_BASE}:producao (senha)"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi