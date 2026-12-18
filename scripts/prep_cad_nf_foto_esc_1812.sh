#!/usr/bin/env bash
# Gera commit local isolado: foto na lista do cadastro + grade da nota + ESC overlay.
# Sem push, deploy, checkout ou branch deploy/.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base=0c3ad9a567dd8f79ebbee0d2137470103dbc5ad3
src=$(git rev-parse HEAD)
version=27.26.274
ref=refs/heads/producao
copy_paths=(
  produtos/catalogo_delivery_util.py
  produtos/static/produtos/js/agro_esc_fecha_overlay.js
  produtos/static/produtos/js/cadastro_erp_panel.js
  produtos/templates/produtos/_agro_consulta_ui.html
  produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
  produtos/templates/produtos/entrada_nota.html
  produtos/templates/produtos/produtos_cadastro_erp.html
  produtos/tests/test_cadastro_esc_fecha.py
  produtos/tests_cadastro_lista_foto.py
)
fail() { printf '%s\n' "$*" >&2; exit 1; }
remote_base() { git ls-remote --exit-code origin "$ref" | cut -f1; }

[[ $# == 0 ]] || fail 'Somente preparo local: nenhum argumento é aceito.'
[[ "$(remote_base)" == "$base" ]] || fail 'A base de produção mudou: refaça o preparo.'
git cat-file -e "$base^{commit}"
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
  mode=100644
  git update-index --add --cacheinfo "$mode,$blob,$p"
done

verblob=$(printf '%s\n' "$version" | git hash-object -w --stdin)
git update-index --add --cacheinfo "100644,$verblob,VERSION"

tree=$(git write-tree)
msg=$(printf '%s\n\n%s\n' "prep(loja): v${version} foto cadastro + grade NF + ESC overlay" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"
cand=$(git commit-tree "$tree" -p "$base" -m "$msg")
printf '%s\n' "$cand"
