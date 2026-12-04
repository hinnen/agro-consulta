#!/usr/bin/env bash
# Corte 04/12b · PLANOGRAMA-SAVE-CADASTRO · v27.26.154 · sem migrate
# Em cima da loja v27.26.143 @ fbbaa4ee. Não é merge do teste.
# Zap fora. Sem --exec só confere. Com --exec + frase + senha: push producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="fbbaa4ee"
VER="27.26.154"
SENHA_OK="99738595"
PATCH="$ROOT/scripts/prep_patch_checklist_0412b_planograma_save.patch"
WT="${TMPDIR:-/tmp}/agro-cutover-0412b-planograma-save-$$"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO"* ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
[[ -f "$PATCH" ]] || { echo "FAIL: patch ausente"; exit 2; }

rm -rf "$WT"
git worktree add --detach "$WT" "$PROD"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT
git -C "$WT" apply --binary "$PATCH"
printf '%s\n' "$VER" > "$WT/VERSION"
grep -q "Salvo no cadastro (aba 8)" "$WT/produtos/static/produtos/planograma/index.html"
grep -q "Medidas do cadastro (aba 8) carregadas" "$WT/produtos/static/produtos/planograma/index.html"
grep -q "planograma/" "$WT/produtos/urls.py"
grep -q "api_nfe_saida_cancelar" "$WT/produtos/urls.py"
git -C "$WT" add -A
git -C "$WT" -c user.email="cursoragent@cursor.com" -c user.name="Cursor Agent" \
  commit -m "prep(loja): v${VER} PLANOGRAMA-SAVE-CADASTRO medidas na aba 8"
NOVO="$(git -C "$WT" rev-parse HEAD)"
trap - EXIT
cleanup

git merge-base --is-ancestor "$PROD" "$NOVO"
[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION")" == "$VER" ]]
git grep -q "Salvo no cadastro (aba 8)" "$NOVO" -- produtos/static/produtos/planograma/index.html
echo "OK: commit pronto ${NOVO:0:8} em cima de ${PROD:0:8} VERSION=$VER · sem migrate · Zap fora"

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
