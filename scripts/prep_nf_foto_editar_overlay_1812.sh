#!/usr/bin/env bash
# Gera commit local isolado: overlay de foto na Entrada NF + Editar produto embed.
# Sem push, deploy, checkout ou branch deploy/.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base=c0554758b2033eea3f3084c7da3e3d92a52722c2
src=$(git rev-parse HEAD)
version=27.26.276
ref=refs/heads/producao
copy_paths=(
  produtos/views.py
  produtos/templates/produtos/entrada_nota.html
  produtos/templates/produtos/produtos_cadastro_erp.html
  produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
  produtos/tests_nf_entrada_foto_overlay.py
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

msg=$(printf '%s\n\n%s\n' "prep(loja): v${version} Entrada NF foto overlay + Editar produto" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"
stamp=2026-12-18T21:20:00+00:00
cand=$(
  GIT_AUTHOR_DATE="$stamp" GIT_COMMITTER_DATE="$stamp" \
    git commit-tree "$tree" -p "$base" -m "$msg"
)
[[ "$(remote_base)" == "$base" ]] || fail 'A base mudou durante o preparo.'
printf '%s\n' "$cand"
