#!/usr/bin/env bash
# Gera commit local isolado: pacote foto 19/12b (v27.26.281) sobre a loja.
# Sem push, deploy, checkout ou branch deploy/.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base=24b3d17069efb839a37aae79734c0ffe2b30da65
version=27.26.281
ref=refs/heads/producao
copy_paths=(
  produtos/views.py
  produtos/fotos_lote_util.py
  produtos/fotos_produto_util.py
  produtos/views_fotos_produto.py
  produtos/catalogo_agro.py
  produtos/catalogo_delivery_util.py
  produtos/static/produtos/js/catalogo_delivery.js
  produtos/static/produtos/js/pdv_wizard.js
  produtos/static/produtos/js/cadastro_erp_panel.js
  produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
  produtos/templates/produtos/catalogo/_card_produto.html
  produtos/templates/produtos/catalogo/catalogo_delivery.html
  produtos/templates/produtos/entrada_nota.html
  produtos/templates/produtos/fotos_produto/app.html
  produtos/templates/produtos/includes/fotos_lote_modal.html
  produtos/templates/produtos/pdv_wizard.html
  produtos/templates/produtos/produtos_cadastro_erp.html
  produtos/templates/produtos/produtos_lista_delivery.html
  produtos/templates/produtos/partials/pdv/step_produtos.html
  produtos/tests_fotos_lote.py
  produtos/tests_nf_entrada_foto_overlay.py
  produtos/tests_cadastro_lista_foto.py
  produtos/tests_foto_produto_quadrada.py
  produtos/tests_pdv_catalogo_inativo.py
  produtos/tests_catalogo_auditoria.py
)
fail() { printf '%s\n' "$*" >&2; exit 1; }
remote_base() { git ls-remote --exit-code origin "$ref" | cut -f1; }

[[ $# == 0 ]] || fail 'Somente preparo local: nenhum argumento é aceito.'
[[ "$(remote_base)" == "$base" ]] || fail 'A base de produção mudou: refaça o preparo.'
git cat-file -e "$base^{commit}"
src=$(git rev-parse HEAD)
git cat-file -e "$src^{commit}"
for p in "${copy_paths[@]}"; do
  [[ -f "$p" ]] || fail "Falta $p no HEAD."
done

tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export GIT_INDEX_FILE="$tmp/index"
git read-tree "$base"

for p in "${copy_paths[@]}"; do
  blob=$(git hash-object -w -- "$p")
  git update-index --add --cacheinfo "100644,$blob,$p"
done

verblob=$(printf '%s\n' "$version" | git hash-object -w --stdin)
git update-index --add --cacheinfo "100644,$verblob,VERSION"

if git diff --cached --name-only "$base" | grep migrations; then fail 'corte tem migrate.'; fi

tree=$(git write-tree)
expected=$(printf '%s\n' VERSION "${copy_paths[@]}" | LC_ALL=C sort)
[[ "$(git diff --name-only "$base" "$tree" | LC_ALL=C sort)" == "$expected" ]] || {
  git diff --name-only "$base" "$tree" >&2
  fail 'O corte contém arquivos fora do escopo.'
}

msg=$(printf '%s\n\n%s\n' "prep(loja): v${version} pacote foto (salvar + quadrado + PDV + antigas)" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"
stamp=2026-12-19T16:30:00+00:00
cand=$(
  GIT_AUTHOR_DATE="$stamp" GIT_COMMITTER_DATE="$stamp" \
    git commit-tree "$tree" -p "$base" -m "$msg"
)
[[ "$(remote_base)" == "$base" ]] || fail 'A base mudou durante o preparo.'
printf '%s\n' "$cand"
