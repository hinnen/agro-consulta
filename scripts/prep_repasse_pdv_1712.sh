#!/usr/bin/env bash
# Gera um commit local e isolado. Não faz push, deploy nem checkout.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

base=f5b65cebfd7355ac269c60cb6de45eacfda2c372
fix=401e75c863e3ea1db81c34b034610a682bb22453
version=27.26.238
ref=refs/heads/producao
paths=(
  produtos/repasse_vila_util.py
  produtos/static/produtos/js/pdv_repasse_vila.js
  produtos/views_repasse_vila.py
  scripts/verify_repasse_resposta.js
  scripts/verify_transferencia_caixa_lojas.py
)
fail() { printf '%s\n' "$*" >&2; exit 1; }
remote_base() { git ls-remote --exit-code origin "$ref" | cut -f1; }

[[ $# == 0 ]] || fail 'Somente preparo local: nenhum argumento é aceito.'
[[ "$(remote_base)" == "$base" ]] || fail 'A base de produção mudou: refaça o preparo.'
git cat-file -e "$base^{commit}"
git cat-file -e "$fix^{commit}"
# O patch não pode ser reaplicado sobre versões diferentes dos arquivos revistos.
git diff --exit-code "$base" "$fix^" -- "${paths[@]}" >&2

tmp=$(mktemp -d)
trap 'rm -f -- "$tmp/index"; rmdir -- "$tmp"' EXIT
export GIT_INDEX_FILE="$tmp/index"
git read-tree "$base"
git diff --binary "$fix^" "$fix" -- "${paths[@]}" | git apply --cached
blob=$(printf '%s\n' "$version" | git hash-object -w --stdin)
git update-index --cacheinfo "100644,$blob,VERSION"
git diff --cached --check "$base"
git diff --cached --exit-code "$fix" -- "${paths[@]}" >&2
tree=$(git write-tree)
expected=$(printf '%s\n' VERSION "${paths[@]}" | LC_ALL=C sort)
[[ "$(git diff --name-only "$base" "$tree" | LC_ALL=C sort)" == "$expected" ]] ||
  fail 'O corte contém arquivos fora do escopo.'

# A mesma base, patch e versão produzem o mesmo candidato em outro chat.
stamp=$(git show -s --format=%cI "$fix")
candidate=$(
  GIT_AUTHOR_DATE="$stamp" GIT_COMMITTER_DATE="$stamp" \
    git -c user.name='Agro Consulta' -c user.email='prep@agro-consulta.invalid' \
    -c commit.gpgsign=false commit-tree "$tree" -p "$base" \
    -m "Repasse no PDV: abertura e aviso de falha v$version"
)
[[ "$(remote_base)" == "$base" ]] || fail 'A base mudou durante o preparo.'
printf '%s\n' "$candidate"
