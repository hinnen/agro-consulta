#!/usr/bin/env bash
# Corte 07/12c · PLANOGRAMA-EXPOSITOR · v27.26.161 · migrate 0163
# Em cima da loja v27.26.159 @ 4c081ae5. Não é merge do teste.
# Só salvamento por expositor do /planograma/. Fora: RT-SN, ZAP-HORARIO, AGENTS-AT-CLOUD, PDV, caixa, Zap.
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="4c081ae5"
VER="27.26.161"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0712c_planograma_expositor.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0712c_planograma_expositor.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0712c_planograma_expositor.base"
WT="${TMPDIR:-/tmp}/agro-cutover-0712c-planograma-expositor-$$"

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
  printf '%s' "$VER" > "$WT/VERSION"
  test -f "$WT/produtos/migrations/0163_planograma_expositor.py"
  grep -q "class PlanogramaExpositor" "$WT/produtos/models.py"
  grep -q "api_planograma_expositores" "$WT/produtos/urls.py"
  grep -q "api_planograma_expositor" "$WT/produtos/urls.py"
  grep -q "/api/planograma/expositores" "$WT/produtos/static/produtos/planograma/index.html"
  grep -q "select_for_update" "$WT/produtos/planograma_medidas.py"
  git -C "$WT" add -A
  git -C "$WT" -c user.email="cursoragent@cursor.com" -c user.name="Cursor Agent" \
    commit -m "prep(loja): v${VER} PLANOGRAMA-EXPOSITOR save por expositor"
  NOVO="$(git -C "$WT" rev-parse HEAD)"
  trap - EXIT
  cleanup
fi

git merge-base --is-ancestor "$PROD" "$NOVO"
[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
git cat-file -e "${NOVO}:produtos/migrations/0163_planograma_expositor.py"
git grep -q "PlanogramaExpositor" "$NOVO" -- produtos/models.py
git grep -q "api_planograma_expositores" "$NOVO" -- produtos/urls.py
# Sem barra inicial: no Git Bash/MSYS um "/api/..." vira path Windows e o grep falha.
git grep -q "api/planograma/expositores" "$NOVO" -- produtos/static/produtos/planograma/index.html
echo "OK: commit pronto ${NOVO:0:8} em cima de ${PROD:0:8} VERSION=$VER · migrate 0163 · Zap fora"

PY=python3
[[ -x .venv/bin/python ]] && PY=.venv/bin/python
command -v python >/dev/null 2>&1 && PY=python
"$PY" scripts/verify_planograma_expositor_path.py | tee /tmp/cutover-0712c-planograma-expositor.log
grep -q VERIFY_OK /tmp/cutover-0712c-planograma-expositor.log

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
  echo "Shell Render: bash scripts/post_deploy_checklist_0712c_planograma_expositor.sh"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
