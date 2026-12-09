#!/usr/bin/env bash
# Corte único 09/12 — PLANOGRAMA-EXPOSITOR (0163) + QR-ANIV-HTML · v27.26.162
# Em cima da loja v27.26.159 @ 4c081ae5. Não é merge do teste.
# Ordem no commit: planograma → QR. Um push = uma pausa.
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="4c081ae5"
VER="27.26.162"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0912_lote_planograma_qr.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0912_lote_planograma_qr.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0912_lote_planograma_qr.base"
SHA_KIT="61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087"
WT="${TMPDIR:-/tmp}/agro-cutover-0912-lote-planograma-qr-$$"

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
  echo "FAIL: rode scripts/_build_lote_0912_planograma_qr.sh para remontar o lote"
  exit 2
fi

git merge-base --is-ancestor "$PROD" "$NOVO"
[[ "$(git rev-parse "${NOVO}^")" != "$PROD" ]]  # lote tem 2 commits: pai = planograma
PLANO_SHA="$(git rev-parse "${NOVO}^")"
[[ "$(git rev-parse "${PLANO_SHA}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
git cat-file -e "${NOVO}:produtos/migrations/0163_planograma_expositor.py"
git grep -q "PlanogramaExpositor" "$NOVO" -- produtos/models.py
git grep -q "api/planograma/expositores" "$NOVO" -- produtos/static/produtos/planograma/index.html
git grep -q "ler_html_aniversario" "$NOVO" -- produtos/views_qr_publico.py
PY=python3
command -v python >/dev/null 2>&1 && PY=python
HTML_SHA="$("$PY" -c "import hashlib,subprocess; b=subprocess.check_output(['git','show','${NOVO}:produtos/static/produtos/qr/aniversario-agro-mais.html']); print(hashlib.sha256(b).hexdigest())")"
[[ "$HTML_SHA" == "$SHA_KIT" ]] || { echo "FAIL: SHA HTML=$HTML_SHA"; exit 2; }
echo "OK: lote ${NOVO:0:8} (planograma ${PLANO_SHA:0:8} + QR) em cima de ${PROD:0:8} VERSION=$VER · migrate 0163"

"$PY" scripts/verify_planograma_expositor_path.py | tee /tmp/cutover-0912-lote-planograma.log
grep -q VERIFY_OK /tmp/cutover-0912-lote-planograma.log
"$PY" scripts/verify_qr_publico_path.py | tee /tmp/cutover-0912-lote-qr.log
grep -q VERIFY_OK /tmp/cutover-0912-lote-qr.log

EXEC=0
for a in "$@"; do [[ "$a" == "--exec" ]] && EXEC=1; done
if [[ "$EXEC" -eq 1 ]]; then
  FOTO=0
  for a in "$@"; do [[ "$a" == *manda* || "$a" == *loja* || "$a" == *produção* || "$a" == *producao* || "$a" == *subir* ]] && FOTO=1; done
  SENHA=""
  for a in "$@"; do [[ "$a" == "$SENHA_OK" ]] && SENHA="$a"; done
  [[ "$FOTO" -eq 1 && -n "$SENHA" ]] || { echo "FAIL: falta frase + senha na mesma chamada"; exit 3; }
  git push origin "$NOVO:producao"
  echo "PUSH_OK $NOVO -> origin/producao"
  echo "Shell Render: bash scripts/post_deploy_checklist_0912_lote_planograma_qr.sh"
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
