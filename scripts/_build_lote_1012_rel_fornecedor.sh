#!/usr/bin/env bash
# Monta um commit só com os relatórios por fornecedor, em cima da loja atual.
# Não é merge do teste. Não mexe em producao.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
PROD_ESPERADO="27d31010df7a1e0e41384c84c932c7b9afe24aee"
VER="27.26.167"
FEATURE="6f8d675ef9404830da75d0a263348a88d1356a6a"
PROVA="c92619de3e65a13d302970bd4451ff22abd63a12"
WT="${TMPDIR:-/tmp}/agro-build-1012-rel-fornecedor-$$"

git fetch origin producao
PROD="$(git rev-parse origin/producao)"
[[ "$PROD" == "$PROD_ESPERADO" ]] || { echo "FAIL: producao mudou ($PROD)"; exit 2; }
git cat-file -e "${FEATURE}^{commit}"
git cat-file -e "${PROVA}^{commit}"

rm -rf "$WT"
git worktree add --detach "$WT" "$PROD"
cleanup() { git worktree remove --force "$WT" 2>/dev/null || rm -rf "$WT"; }
trap cleanup EXIT

# Arquivos do relatório iguais entre a loja e o pai do commit. urls.py da loja
# divergiu em outras rotas: entra só a linha nova, não o arquivo inteiro do teste.
git -C "$WT" checkout "$FEATURE" -- \
  produtos/relatorios_central_views.py \
  produtos/relatorios_vendas_util.py \
  produtos/templates/produtos/includes/relatorios_help_agents.html \
  produtos/templates/produtos/relatorios_generico.html \
  produtos/templates/produtos/relatorios_hub.html \
  produtos/tests_relatorios_central_filtros.py
git -C "$WT" checkout "$PROVA" -- \
  produtos/tests_rel_fornecedor_path.py \
  scripts/verify_rel_fornecedor_path.py
python3 - "$WT/produtos/urls.py" <<'PY'
import pathlib, sys
p = pathlib.Path(sys.argv[1])
text = p.read_text(encoding="utf-8")
linha = "    path('relatorios/vendas-fornecedor/', relatorios_views.relatorios_vendas_fornecedor, name='relatorios_vendas_fornecedor'),\n"
if linha not in text:
    ancora = "    path('relatorios/vendas-grupo/', relatorios_views.relatorios_vendas_grupo, name='relatorios_vendas_grupo'),\n"
    if ancora not in text:
        raise SystemExit("FAIL: ancora vendas-grupo ausente")
    text = text.replace(ancora, ancora + linha, 1)
    p.write_text(text, encoding="utf-8")
PY
printf '%s\n' "$VER" > "$WT/VERSION"
git -C "$WT" add -A
git -C "$WT" checkout HEAD -- banana.md banana-roteiro.md
git -C "$WT" add -A

FORA="$(git -C "$WT" diff --cached --name-only | grep -E 'banana|whatsapp|consulta_produtos|caixa|views_pdv|rt_sn|reforma' || true)"
if [[ -n "$FORA" ]]; then
  echo "FAIL: arquivo fora do pacote"
  echo "$FORA"
  exit 2
fi

git -C "$WT" -c user.email="$(git config user.email)" -c user.name="$(git config user.name)" \
  commit -m "prep(loja): v${VER} relatórios por fornecedor"
NOVO="$(git -C "$WT" rev-parse HEAD)"

[[ "$(git rev-parse "${NOVO}^")" == "$PROD" ]]
[[ "$(git show "${NOVO}:VERSION" | tr -d '[:space:]')" == "$VER" ]]
git grep -q "relatorios_vendas_fornecedor" "$NOVO" -- produtos/urls.py
git grep -q "filtros_fornecedor_request" "$NOVO" -- produtos/relatorios_vendas_util.py
git grep -q "por_fornecedor=True" "$NOVO" -- produtos/relatorios_central_views.py

git diff --binary "$PROD" "$NOVO" > scripts/prep_patch_checklist_1012_rel_fornecedor.patch
printf '%s\n' "$NOVO" > scripts/prep_ready_1012_rel_fornecedor.sha
printf '%s\n' "$PROD" > scripts/prep_ready_1012_rel_fornecedor.base

trap - EXIT
cleanup

echo "NOVO=$NOVO"
echo "BUILD_OK v${VER} em cima de ${PROD:0:8}"
