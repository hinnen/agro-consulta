#!/usr/bin/env bash
# Gera commit local isolado: foto do cadastro/NF não some ao salvar (v27.26.277).
# Sem push, deploy, checkout ou branch deploy/.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base=24b3d17069efb839a37aae79734c0ffe2b30da65
version=27.26.277
ref=refs/heads/producao
copy_paths=(
  produtos/views.py
  produtos/fotos_lote_util.py
  produtos/fotos_produto_util.py
  produtos/templates/produtos/_modal_editar_produto_cadastro_erp.inc.html
  produtos/tests_fotos_lote.py
  produtos/tests_nf_entrada_foto_overlay.py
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

msg=$(printf '%s\n\n%s\n' "prep(loja): v${version} foto não some ao salvar cadastro/NF" "Co-authored-by: hinnen <hinnen@users.noreply.github.com>")
export GIT_AUTHOR_NAME="Cursor Agent"
export GIT_AUTHOR_EMAIL="cursoragent@cursor.com"
export GIT_COMMITTER_NAME="Cursor Agent"
export GIT_COMMITTER_EMAIL="cursoragent@cursor.com"
stamp=2026-12-19T16:00:00+00:00
cand=$(
  GIT_AUTHOR_DATE="$stamp" GIT_COMMITTER_DATE="$stamp" \
    git commit-tree "$tree" -p "$base" -m "$msg"
)
[[ "$(remote_base)" == "$base" ]] || fail 'A base mudou durante o preparo.'
printf '%s\n' "$cand"
