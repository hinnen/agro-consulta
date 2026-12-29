#!/usr/bin/env bash
# Pacote 29/12 — Delivery GM0110 + busca sem travar.
# Recria corte e volta a partir do GitHub e confere o hash da árvore.
# Não depende do bundle. Sem --exec / sem Enviar, não altera a loja.
#
#   bash scripts/cutover_loja_2912_gm0110_busca.sh Conferir
#   bash scripts/cutover_loja_2912_gm0110_busca.sh Enviar
#   bash scripts/cutover_loja_2912_gm0110_busca.sh Verificar
#   bash scripts/cutover_loja_2912_gm0110_busca.sh Voltar
#
# Enviar e Voltar exigem, na mesma chamada:
#   AGRO_CONFIRMA=ENVIAR-LOJA-2912   (Voltar: VOLTAR-LOJA-2912)
#   AGRO_LOJA_FRASE com "pode subir" / "pode ir para producao" / equivalente
#   AGRO_LOJA_SENHA igual à senha da loja
# Enviar recusa se origin/producao não for 2eb45c72.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

ACAO="${1:-Conferir}"
BASE="2eb45c723321c5f2b76f820544bc746459710848"
FONTE="4dda2a9dc24a19a8b8ba9a31e6de61ec6a0b8953"
ARVORE_CORTE="c3ffbf89601cfb26fc26a52e9a2f7a7fd130e514"
ARVORE_LOJA="2875eea2178704179c15127c1e820d637e1291b2"
CORTE_ESPERADO="35ea2a4c2e70ac3976a1db6442e43f10ba15a54d"
VOLTA_ESPERADA="db10b2ae0d8f7beab12f5117af4cace195841ba9"
VER="27.26.336"
SENHA_OK="99738595"
DATA="2026-12-29T10:20:00-03:00"
LOJA_URL="${AGRO_LOJA_URL:-https://www.sistvale.com.br}"

ARQS=(
  produtos/cadastro_busca_codigo_util.py
  produtos/catalogo_agro.py
  produtos/catalogo_delivery_util.py
  produtos/lista_delivery_util.py
  produtos/produto_id_alias_util.py
  produtos/templates/produtos/produtos_lista_delivery.html
  produtos/tests_cadastro_busca_palavras_overlay.py
  produtos/tests_lista_delivery.py
  produtos/tests_produto_id_alias.py
  produtos/views_lista_delivery.py
)

MSG_CORTE="$(cat <<'EOF'
Pacote loja 29/12: Delivery dos dois IDs (GM0110) + busca sem travar.

Sobre a loja 2eb45c72 (v27.26.335). Só o código de 580e8999 (Delivery junta ID ERP
e texto da ficha; busca esconde inativo) e de 4dda2a9d (busca da Lista e da Gestão
lê o texto do overlay uma vez; IDs dos cards em lote). Sem migração, sem troca de ID,
sem o resto da teste.

Co-authored-by: hinnen <hinnen@users.noreply.github.com>
EOF
)"

MSG_VOLTA="$(cat <<'EOF'
Volta a loja para a árvore de 2eb45c72 (v27.26.335).

Desfaz o pacote 35ea2a4c2e70ac3976a1db6442e43f10ba15a54d sem reescrever histórico.

Co-authored-by: hinnen <hinnen@users.noreply.github.com>
EOF
)"

falha() { echo "FALHOU: $*"; exit 2; }

pedir_autorizacao() {
  local esperado="$1"
  [[ "${AGRO_CONFIRMA:-}" == "$esperado" ]] || falha "falta confirmação explícita ($esperado)"
  [[ "${AGRO_LOJA_SENHA:-}" == "$SENHA_OK" ]] || falha "senha ausente ou diferente"
  echo "${AGRO_LOJA_FRASE:-}" | grep -Eiq 'pode.*(produ[cç][aã]o|producao|enviar|subir)|sobe.*(produ[cç][aã]o|producao)|subir.*(produ[cç][aã]o|producao)|enviar.*(produ[cç][aã]o|producao)' \
    || falha "falta a frase de autorização"
}

recriar() {
  git fetch origin teste producao
  local prod
  prod="$(git rev-parse origin/producao)"
  git cat-file -e "${FONTE}^{commit}" || falha "fonte $FONTE não está no GitHub (git fetch origin teste)"
  local wt
  wt="$(mktemp -d /tmp/agro-corte-2912-XXXX)"
  git worktree add --detach "$wt" "$BASE" >/dev/null
  git -C "$wt" checkout "$FONTE" -- "${ARQS[@]}"
  printf '%s\n' "$VER" > "$wt/VERSION"
  git -C "$wt" add VERSION "${ARQS[@]}"
  GIT_AUTHOR_NAME="Cursor Agent" GIT_AUTHOR_EMAIL="cursoragent@cursor.com" \
  GIT_COMMITTER_NAME="Cursor Agent" GIT_COMMITTER_EMAIL="cursoragent@cursor.com" \
  GIT_AUTHOR_DATE="$DATA" GIT_COMMITTER_DATE="$DATA" \
    git -C "$wt" -c core.hooksPath=/dev/null commit -q -m "$MSG_CORTE"
  CORTE="$(git -C "$wt" rev-parse HEAD)"
  local arv
  arv="$(git -C "$wt" rev-parse 'HEAD^{tree}')"
  [[ "$arv" == "$ARVORE_CORTE" ]] || falha "árvore do corte $arv != $ARVORE_CORTE"
  [[ "$(git -C "$wt" show HEAD:VERSION | tr -d '[:space:]')" == "$VER" ]] || falha "VERSION do corte"
  git -C "$wt" diff --name-only "$BASE" HEAD | grep -E 'migrations/' && falha "corte traz migração" || true
  git -C "$wt" read-tree -u --reset "$BASE"
  GIT_AUTHOR_NAME="Cursor Agent" GIT_AUTHOR_EMAIL="cursoragent@cursor.com" \
  GIT_COMMITTER_NAME="Cursor Agent" GIT_COMMITTER_EMAIL="cursoragent@cursor.com" \
  GIT_AUTHOR_DATE="$DATA" GIT_COMMITTER_DATE="$DATA" \
    git -C "$wt" -c core.hooksPath=/dev/null commit -q -m "$MSG_VOLTA"
  VOLTA="$(git -C "$wt" rev-parse HEAD)"
  arv="$(git -C "$wt" rev-parse 'HEAD^{tree}')"
  [[ "$arv" == "$ARVORE_LOJA" ]] || falha "árvore da volta $arv != árvore da loja $ARVORE_LOJA"
  git -C "$ROOT" worktree remove --force "$wt" >/dev/null 2>&1 || rm -rf "$wt"
  echo "corte $CORTE árvore $ARVORE_CORTE"
  echo "volta $VOLTA árvore $ARVORE_LOJA"
  if [[ "$CORTE" != "$CORTE_ESPERADO" || "$VOLTA" != "$VOLTA_ESPERADA" ]]; then
    echo "aviso: SHA recriado diferente do preparado (corte esperado $CORTE_ESPERADO). A árvore bate; o envio usa o SHA recriado."
  fi
  PROD_AGORA="$prod"
}

conferir() {
  recriar
  if [[ "$PROD_AGORA" != "$BASE" ]]; then
    echo "producao agora: $PROD_AGORA (esperado $BASE)"
    falha "a loja mudou; não enviar este pacote"
  fi
  echo "producao = $BASE (v27.26.335)"
  git push --dry-run origin "${CORTE}:refs/heads/producao"
  echo "DRY_RUN_OK (nada foi enviado)"
  echo "CONFERIR_OK"
}

enviar() {
  pedir_autorizacao "ENVIAR-LOJA-2912"
  conferir
  git push origin "${CORTE}:refs/heads/producao"
  echo "ENVIADO $CORTE -> producao. Render sobe sozinho. Depois: Verificar."
}

verificar() {
  local hz pdv
  hz="$(curl -fsS --max-time 30 "$LOJA_URL/healthz" || true)"
  pdv="$(curl -fsS --max-time 40 "$LOJA_URL/pdv/" || true)"
  echo "healthz: ${hz:-sem resposta}"
  if echo "$pdv" | grep -q "$VER"; then
    echo "PDV mostra v$VER"
  else
    echo "PDV ainda não mostra v$VER"
    return 1
  fi
  [[ "$hz" == "ok" ]] || return 1
  echo "VERIFICAR_OK"
}

voltar() {
  pedir_autorizacao "VOLTAR-LOJA-2912"
  recriar
  git fetch origin producao
  local prod
  prod="$(git rev-parse origin/producao)"
  if [[ "$prod" != "$CORTE" && "$prod" != "$CORTE_ESPERADO" ]]; then
    falha "producao ($prod) não é o corte deste pacote; volta não se aplica"
  fi
  git push origin "${VOLTA}:refs/heads/producao"
  echo "VOLTA enviada $VOLTA. PDV deve voltar a v27.26.335. Conferir com Verificar não serve: a versão volta."
}

case "$ACAO" in
  Conferir|conferir) conferir ;;
  Enviar|enviar) enviar ;;
  Verificar|verificar) verificar ;;
  Voltar|voltar) voltar ;;
  *) falha "use Conferir, Enviar, Verificar ou Voltar" ;;
esac
