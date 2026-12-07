#!/usr/bin/env bash
# Corte 07/12b · LINK-CURTO-CENTRO-VILA · v27.26.159 · sem migrate
# Em cima da loja v27.26.154 @ 888b5318. Não é merge do teste.
# Só /centro + /vila. Fora: RT-SN, ZAP-HORARIO, AGENTS-AT-CLOUD, PDV, caixa, Zap, /qr/.
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="888b5318"
VER="27.26.159"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0712b_link_curto_centro_vila.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0712b_link_curto_centro_vila.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0712b_link_curto_centro_vila.base"
WT="${TMPDIR:-/tmp}/agro-cutover-0712b-link-curto-$$"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
[[ -f "$PATCH" ]] || { echo "FAIL: patch ausente"; exit 2; }

READY_SHA=""
if [[ -f "$READY_SHA_FILE" && -f "$READY_BASE_FILE" ]]; then
  BASE_GRAVADA="$(tr -d '[:space:]' < "$READY_BASE_FILE")"
  SHA_GRAVADA="$(tr -d '[:space:]' < "$READY_SHA_FILE")"
  if [[ "$BASE_GRAVADA" == "$PROD" ]] && git cat-file -e "${SHA_GRAVADA}^{commit}" 2>/dev/null; then
    READY_SHA="$SHA_GRAVADA"
  fi
fi

if [[ -n "$READY_SHA" ]]; then
  NOVO="$READY_SHA"
  echo "OK: commit pronto reutilizado ${NOVO:0:8} (base ${PROD:0:8})"
else
  rm -rf "$WT"
  git worktree add --detach "$WT" "$PROD"
  cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
  trap cleanup EXIT
  git -C "$WT" apply --binary "$PATCH"
  printf '%s\n' "$VER" > "$WT/VERSION"
  grep -q "views_link_curto_centro" "$WT/produtos/urls.py"
  grep -q "views_link_curto_vila" "$WT/produtos/urls.py"
  grep -q "link_curto_centro_slash" "$WT/produtos/urls.py"
  grep -q "link_curto_vila_slash" "$WT/produtos/urls.py"
  test -f "$WT/produtos/link_curto_centro_util.py"
  test -f "$WT/produtos/link_curto_vila_util.py"
  # Isolamento: /qr/ util intacto
  diff -q <(git show "$PROD:produtos/qr_publico_util.py") "$WT/produtos/qr_publico_util.py" >/dev/null
  git -C "$WT" add -A
  git -C "$WT" -c user.email="cursoragent@cursor.com" -c user.name="Cursor Agent" \
    commit -m "prep(loja): v${VER} LINK-CURTO-CENTRO-VILA /centro + /vila"
  NOVO="$(git -C "$WT" rev-parse HEAD)"
  trap - EXIT
  cleanup
fi

git merge-base --is-ancestor "$PROD" "$NOVO"
[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION")" == "$VER" ]]
git grep -q "views_link_curto_centro" "$NOVO" -- produtos/urls.py
git grep -q "views_link_curto_vila" "$NOVO" -- produtos/urls.py
git grep -q "link_curto_centro_slash" "$NOVO" -- produtos/urls.py
git grep -q "link_curto_vila_slash" "$NOVO" -- produtos/urls.py
echo "OK: commit pronto ${NOVO:0:8} em cima de ${PROD:0:8} VERSION=$VER · sem migrate · /qr/ intacto"

PY=python3
[[ -x .venv/bin/python ]] && PY=.venv/bin/python
"$PY" scripts/verify_link_curto_centro_vila_path.py | tee /tmp/cutover-0712b-link-curto.log
grep -q VERIFY_OK_PACOTE /tmp/cutover-0712b-link-curto.log

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FOTO=0
  for a in "$@"; do [[ "$a" == *manda* || "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* ]] && FOTO=1; done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FOTO" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase+senha na mesma chamada"; exit 3; }
  git push origin "$NOVO:producao"
  echo "PUSH_OK $NOVO -> origin/producao"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
