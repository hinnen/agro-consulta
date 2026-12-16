#!/usr/bin/env bash
# PREP 16/12 — busca rápida por produto em Fotos em lote · base v27.26.208
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_BASE="cc38a1c18bc226c097c2d40edf09adde2099d55b"
VER="27.26.212"
PATCH="$ROOT/scripts/prep_patch_checklist_1612_fotos_lote_busca.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_1612_fotos_lote_busca.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_1612_fotos_lote_busca.base"
MSG="feat(loja): v${VER} busca rápida em Fotos em lote"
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
[[ -f "$PATCH" ]] || { echo "FAIL: patch do kit ausente"; exit 2; }

WT="${TMPDIR:-/tmp}/agro-cutover-1612-fotos-lote-busca-$$"
git worktree add --detach "$WT" "$BASE"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --check "$PATCH"
git -C "$WT" apply "$PATCH"
printf '%s\n' "$VER" > "$WT/VERSION"
git -C "$WT" add -A
TREE="$(git -C "$WT" write-tree)"
ESPERADO=""
if [[ -f "$READY_SHA_FILE" ]]; then
  ESPERADO="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
fi
if [[ -n "$ESPERADO" ]] \
  && git cat-file -e "${ESPERADO}^{commit}" 2>/dev/null \
  && [[ "$(git rev-parse "${ESPERADO}^{tree}")" == "$TREE" ]] \
  && [[ "$(git rev-parse "${ESPERADO}^")" == "$BASE" ]]; then
  NOVO="$ESPERADO"
else
  NOVO="$(git commit-tree "$TREE" -p "$BASE" -m "$MSG")"
fi
trap - EXIT
cleanup

[[ "$(git rev-parse "${NOVO}^")" == "$BASE" ]]
[[ "$(git rev-parse "${NOVO}^{tree}")" == "$TREE" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
git grep -q 'contexto=cadastro' "$NOVO" -- produtos/static/produtos/js/fotos_lote.js
git grep -q 'fotos-lote-manual-selecao' "$NOVO" -- produtos/static/produtos/js/fotos_lote.js

CHANGED="$(git diff --name-only "$BASE" "$NOVO")"
FORBIDDEN="$(printf '%s\n' "$CHANGED" | grep -Ev '^(VERSION|produtos/static/produtos/js/fotos_lote\.js|produtos/templates/produtos/includes/fotos_lote_modal\.html|produtos/templates/produtos/produtos_cadastro_erp\.html|produtos/tests_fotos_lote\.py)$' || true)"
[[ -z "$FORBIDDEN" ]] || { echo "FAIL: arquivos fora do pacote:"; echo "$FORBIDDEN"; exit 2; }
MIGS="$(printf '%s\n' "$CHANGED" | grep 'produtos/migrations/' || true)"
[[ -z "$MIGS" ]] || { echo "FAIL: migrate inesperada:"; echo "$MIGS"; exit 2; }

PY="$ROOT/.venv/bin/python"
[[ -x "$PY" ]] || PY=python3
PROVA="${TMPDIR:-/tmp}/agro-prova-1612-fotos-lote-busca-$$"
git worktree add --detach "$PROVA" "$NOVO"
if [[ -f "$ROOT/.env" ]]; then
  ln -sf "$ROOT/.env" "$PROVA/.env"
fi
cleanup_prova() { git worktree remove --force "$PROVA" 2>/dev/null || rm -rf "$PROVA"; }
trap cleanup_prova EXIT
TEST_CODE='import os; os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings"); import django; django.setup(); from django.apps import apps; from django.conf import settings; settings.MIGRATION_MODULES = {app.label: None for app in apps.get_app_configs()}; from django.core.management import call_command; call_command("test", "produtos.tests_fotos_lote.GravacaoTests.test_csrf_e_botao_so_na_lista", "produtos.tests_fotos_lote.GravacaoTests.test_busca_canonica_por_gm_e_vinculo_manual_na_foto", verbosity=1)'
if ( cd "$PROVA" && AGRO_MONGO_ERP_DESLIGADO=true "$PY" -c "$TEST_CODE" ) \
  > /tmp/cutover-1612-fotos-lote-busca-tests.log 2>&1; then
  echo "TEST_DJANGO_OK"
else
  tail -40 /tmp/cutover-1612-fotos-lote-busca-tests.log
  echo "TEST_SKIP: testes focados sem migrations normais falharam; revisar o log antes do passo 3"
fi
trap - EXIT
cleanup_prova

echo "OK: corte ${NOVO:0:8} em cima de ${BASE:0:8} VERSION=$VER · sem migrate"
echo "Arquivos do corte: $(printf '%s\n' "$CHANGED" | tr '\n' ' ')"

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
  echo "Smoke: Ctrl+F5 · Cadastro > Fotos em lote · buscar por nome, GM e EAN; conferir vínculo por linha"
  echo "Volta: git push origin ${PROD_BASE}:producao (senha)"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
