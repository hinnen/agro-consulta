#!/usr/bin/env bash
# Recalcula PLANOGRAMA-EXPOSITOR em cima do QR isolado (se QR subir antes).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
QR_TIP=29d7acb5658d4fb96d0a0bbc51ebdf4a44446946
PLANO_SRC="$(tr -d '[:space:]' < scripts/prep_ready_0712c_planograma_expositor.sha)"
VER="27.26.162"
WT="${TMPDIR:-/tmp}/agro-build-planograma-after-qr-$$"

git fetch origin producao
git cat-file -e "${QR_TIP}^{commit}"
git cat-file -e "${PLANO_SRC}^{commit}"

rm -rf "$WT"
git worktree add --detach "$WT" "$QR_TIP"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT

# Paths do planograma (não mexe no HTML do QR)
git -C "$WT" checkout "$PLANO_SRC" -- \
  produtos/migrations/0163_planograma_expositor.py \
  produtos/models.py \
  produtos/planograma_medidas.py \
  produtos/planograma_views.py \
  produtos/urls.py \
  produtos/static/produtos/planograma/index.html \
  scripts/verify_planograma_expositor_path.py 2>/dev/null || true
# listar arquivos do commit planograma exceto VERSION
while IFS= read -r f; do
  [[ "$f" == "VERSION" ]] && continue
  git -C "$WT" checkout "$PLANO_SRC" -- "$f"
done < <(git diff-tree --no-commit-id --name-only -r "$PLANO_SRC")

printf '%s' "$VER" > "$WT/VERSION"
test -f "$WT/produtos/migrations/0163_planograma_expositor.py"
grep -q "class PlanogramaExpositor" "$WT/produtos/models.py"
test -f "$WT/produtos/static/produtos/qr/aniversario-agro-mais.html"
git -C "$WT" add -A
git -C "$WT" -c user.email="$(git config user.email)" -c user.name="$(git config user.name)" \
  commit -m "prep(loja): v${VER} PLANOGRAMA-EXPOSITOR após QR-ANIV-HTML"
NOVO="$(git -C "$WT" rev-parse HEAD)"
trap - EXIT
cleanup

[[ "$(git rev-parse "${NOVO}^")" == "$(git rev-parse "$QR_TIP")" ]]
printf '%s' "$NOVO" > scripts/prep_ready_0712c_planograma_expositor_after_qr.sha
printf '%s' "$(git rev-parse "$QR_TIP")" > scripts/prep_ready_0712c_planograma_expositor_after_qr.base
echo "PLANO_AFTER_QR=${NOVO}"
echo "BUILD_OK"
