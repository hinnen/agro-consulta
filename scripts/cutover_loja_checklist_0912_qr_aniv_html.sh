#!/usr/bin/env bash
# Corte 09/12 · QR-ANIV-HTML · v27.26.160 · sem migrate
# Em cima da loja v27.26.159 @ 4c081ae5. Não é merge do teste.
# Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="4c081ae5"
VER="27.26.160"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0912_qr_aniv_html.patch"
READY_SHA_FILE="$ROOT/scripts/prep_ready_0912_qr_aniv_html.sha"
READY_BASE_FILE="$ROOT/scripts/prep_ready_0912_qr_aniv_html.base"
PREP_TAG="prep-0912-qr-aniv-html-v2726160"
WT="${TMPDIR:-/tmp}/agro-cutover-0912-qr-aniv-$$"
SHA_KIT="61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087"

git fetch origin producao
git fetch origin "refs/tags/${PREP_TAG}:refs/tags/${PREP_TAG}" 2>/dev/null || true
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
if [[ -z "$READY_SHA" ]] && git rev-parse -q --verify "refs/tags/${PREP_TAG}^{commit}" >/dev/null 2>&1; then
  TAG_SHA="$(git rev-parse "refs/tags/${PREP_TAG}^{commit}")"
  TAG_PARENT="$(git rev-parse "${TAG_SHA}^")"
  if [[ "$TAG_PARENT" == "$PROD" ]]; then
    READY_SHA="$TAG_SHA"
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
  test -f "$WT/produtos/static/produtos/qr/aniversario-agro-mais.html"
  grep -q "ler_html_aniversario" "$WT/produtos/views_qr_publico.py"
  grep -q "HTML_ANIVERSARIO_SHA256" "$WT/produtos/qr_publico_util.py"
  git -C "$WT" add -A
  git -C "$WT" -c user.email="$(git config user.email)" -c user.name="$(git config user.name)" \
    commit -m "prep(loja): v${VER} QR-ANIV-HTML flyer aniversário Vila Elias"
  NOVO="$(git -C "$WT" rev-parse HEAD)"
  trap - EXIT
  cleanup
fi

git merge-base --is-ancestor "$PROD" "$NOVO"
[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
PY=python3
[[ -x .venv/bin/python ]] && PY=.venv/bin/python
command -v python >/dev/null 2>&1 && PY=python
# Git Bash/Windows: python3 pode não existir; python do PATH vale.
HTML_SHA="$("$PY" -c "import hashlib,subprocess; b=subprocess.check_output(['git','show','${NOVO}:produtos/static/produtos/qr/aniversario-agro-mais.html']); print(hashlib.sha256(b).hexdigest())")"
[[ "$HTML_SHA" == "$SHA_KIT" ]] || { echo "FAIL: SHA HTML=$HTML_SHA"; exit 2; }
echo "OK: commit pronto ${NOVO:0:8} em cima de ${PROD:0:8} VERSION=$VER · sem migrate · SHA kit ok"

"$PY" scripts/verify_qr_publico_path.py | tee /tmp/cutover-0912-qr-aniv.log
grep -q VERIFY_OK /tmp/cutover-0912-qr-aniv.log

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
else
  echo "DRY_OK (sem --exec). A loja não mudou."
fi
