#!/usr/bin/env bash
# Corte novo 29/12: 35ea2a4c + inativo + palavra-chave/gm37 + Lista sem abrir a foto.
# Só confere. Não envia a loja.
#
#   bash scripts/cutover_loja_2912_inativo_palavra_lista.sh Conferir
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

ACAO="${1:-Conferir}"
BASE="35ea2a4c2e70ac3976a1db6442e43f10ba15a54d"
PATCH="$ROOT/scripts/corte_loja_2912_inativo_palavra_lista.patch"
ARVORE_CORTE="df991df474d122e244bfa13ee7b2d52597955919"
ARVORE_BASE="c3ffbf89601cfb26fc26a52e9a2f7a7fd130e514"
CORTE_ESPERADO="1773f4bec56bc824e3199b999eec48303dcf1326"
VOLTA_ESPERADA="9eb8732f60671a08b6b2894448819cc4544fbedb"
VER="27.26.337"
DATA="2026-12-29T12:00:00-03:00"

falha() { echo "FALHOU: $*"; exit 2; }

[[ "$ACAO" == "Conferir" ]] || falha "este script só confere; não envia a loja"

git cat-file -e "${BASE}^{commit}" || falha "base $BASE ausente"
wt="$(mktemp -d /tmp/agro-corte-2912b-XXXX)"
git worktree add --detach "$wt" "$BASE" >/dev/null
git -C "$wt" apply --whitespace=nowarn "$PATCH"
git -C "$wt" add -A
GIT_AUTHOR_NAME="Cursor Agent" GIT_AUTHOR_EMAIL="cursoragent@cursor.com" \
GIT_COMMITTER_NAME="Cursor Agent" GIT_COMMITTER_EMAIL="cursoragent@cursor.com" \
GIT_AUTHOR_DATE="$DATA" GIT_COMMITTER_DATE="$DATA" \
  git -C "$wt" -c core.hooksPath=/dev/null commit -q -m "Pacote loja: inativo fora das telas, palavra-chave no PDV e Lista sem abrir a foto."
CORTE="$(git -C "$wt" rev-parse HEAD)"
arv="$(git -C "$wt" rev-parse 'HEAD^{tree}')"
[[ "$arv" == "$ARVORE_CORTE" ]] || falha "árvore do corte $arv != $ARVORE_CORTE"
[[ "$(git -C "$wt" show HEAD:VERSION | tr -d '[:space:]')" == "$VER" ]] || falha "VERSION do corte"
git -C "$wt" diff --name-only "$BASE" HEAD | grep -E 'migrations/' && falha "corte traz migração" || true
git -C "$wt" read-tree -u --reset "$BASE"
GIT_AUTHOR_NAME="Cursor Agent" GIT_AUTHOR_EMAIL="cursoragent@cursor.com" \
GIT_COMMITTER_NAME="Cursor Agent" GIT_COMMITTER_EMAIL="cursoragent@cursor.com" \
GIT_AUTHOR_DATE="$DATA" GIT_COMMITTER_DATE="$DATA" \
  git -C "$wt" -c core.hooksPath=/dev/null commit -q -m "Volta o corte novo para a arvore de 35ea2a4c."
VOLTA="$(git -C "$wt" rev-parse HEAD)"
arv="$(git -C "$wt" rev-parse 'HEAD^{tree}')"
[[ "$arv" == "$ARVORE_BASE" ]] || falha "árvore da volta $arv != $ARVORE_BASE"
git -C "$ROOT" worktree remove --force "$wt" >/dev/null 2>&1 || rm -rf "$wt"
echo "corte $CORTE árvore $ARVORE_CORTE"
echo "volta $VOLTA árvore $ARVORE_BASE"
if [[ "$CORTE" != "$CORTE_ESPERADO" || "$VOLTA" != "$VOLTA_ESPERADA" ]]; then
  echo "aviso: SHA recriado diferente do preparado. A árvore bate."
fi
echo "CONFERIR_OK (nada foi enviado)"
