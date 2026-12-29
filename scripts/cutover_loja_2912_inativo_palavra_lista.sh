#!/usr/bin/env bash
# Corte 29/12: 35ea2a4c + inativo + palavra-chave/gm37 + Lista sem abrir a foto.
# A loja está em 2eb45c72. A volta devolve a árvore exata da loja.
# O commit do caixa muda, então o navegador baixa o JS de novo. VERSION da volta fica 27.26.335.
# Os commits do corte e da volta vêm do bundle. Sem o bundle, outra máquina não acha o SHA.
#
#   bash scripts/cutover_loja_2912_inativo_palavra_lista.sh Conferir
#   bash scripts/cutover_loja_2912_inativo_palavra_lista.sh Enviar
#   bash scripts/cutover_loja_2912_inativo_palavra_lista.sh Voltar
#
# Bundle: AGRO_CORTE_BUNDLE, ou corte-loja-2912.bundle na raiz, ou scripts/corte-loja-2912.bundle.
# Enviar e Voltar exigem, na mesma chamada:
#   AGRO_CONFIRMA=ENVIAR-LOJA-2912B   (Voltar: VOLTAR-LOJA-2912B)
#   AGRO_LOJA_FRASE com "pode subir" / "pode ir para producao" / equivalente
#   AGRO_LOJA_SENHA igual à senha da loja
# Enviar recusa se producao não for 2eb45c72.
# O push usa só o SHA conferido. SHA diferente não sobe.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

ACAO="${1:-Conferir}"
REMOTE="${AGRO_GIT_REMOTE:-origin}"
LOJA="2eb45c723321c5f2b76f820544bc746459710848"
BASE_CORTE="35ea2a4c2e70ac3976a1db6442e43f10ba15a54d"
PATCH="$ROOT/scripts/corte_loja_2912_inativo_palavra_lista.patch"
ARVORE_CORTE="5be921093f52ac3afc249b34cdd71b135dc24727"
ARVORE_LOJA="2875eea2178704179c15127c1e820d637e1291b2"
CORTE_ESPERADO="1a81ccdc3526cca44a654760ed7e281ccb30a39b"
VOLTA_ESPERADA="c93c8cb124602425d1713e62d697a4e103ff6fa5"
VER="27.26.338"
REF_CORTE="refs/cortes/loja-2912-corte"
REF_VOLTA="refs/cortes/loja-2912-volta"
SENHA_OK="99738595"
DATA_CORTE="2026-12-29T12:00:00-03:00"
DATA_VOLTA="2026-12-29T12:05:00-03:00"

falha() { echo "FALHOU: $*"; exit 2; }

pedir_autorizacao() {
  local esperado="$1"
  [[ "${AGRO_CONFIRMA:-}" == "$esperado" ]] || falha "falta confirmação explícita ($esperado)"
  [[ "${AGRO_LOJA_SENHA:-}" == "$SENHA_OK" ]] || falha "senha ausente ou diferente"
  echo "${AGRO_LOJA_FRASE:-}" | grep -Eiq 'pode.*(produ[cç][aã]o|producao|enviar|subir)|sobe.*(produ[cç][aã]o|producao)|subir.*(produ[cç][aã]o|producao)|enviar.*(produ[cç][aã]o|producao)' \
    || falha "falta a frase de autorização"
}

achar_bundle() {
  local c
  for c in "${AGRO_CORTE_BUNDLE:-}" "$ROOT/corte-loja-2912.bundle" "$ROOT/scripts/corte-loja-2912.bundle"; do
    if [[ -n "$c" && -f "$c" ]]; then
      echo "$c"
      return 0
    fi
  done
  return 1
}

importar_bundle() {
  if git cat-file -e "${CORTE_ESPERADO}^{commit}" 2>/dev/null && git cat-file -e "${VOLTA_ESPERADA}^{commit}" 2>/dev/null; then
    return 0
  fi
  local bundle
  bundle="$(achar_bundle)" || falha "corte conferido ausente e bundle não encontrado"
  git bundle verify "$bundle" >/dev/null || falha "bundle inválido"
  git fetch "$bundle" "${REF_CORTE}:${REF_CORTE}" "${REF_VOLTA}:${REF_VOLTA}" || falha "não importou o bundle"
  git cat-file -e "${CORTE_ESPERADO}^{commit}" || falha "corte conferido $CORTE_ESPERADO ausente depois do bundle"
  git cat-file -e "${VOLTA_ESPERADA}^{commit}" || falha "volta conferida $VOLTA_ESPERADA ausente depois do bundle"
  [[ "$(git rev-parse "$REF_CORTE")" == "$CORTE_ESPERADO" ]] || falha "bundle não traz o corte conferido"
  [[ "$(git rev-parse "$REF_VOLTA")" == "$VOLTA_ESPERADA" ]] || falha "bundle não traz a volta conferida"
  echo "bundle importado"
}

recriar() {
  # Não recria commit: assinatura mudaria o SHA. Só aceita o SHA já conferido.
  importar_bundle
  git cat-file -e "${CORTE_ESPERADO}^{commit}" || falha "corte conferido $CORTE_ESPERADO ausente"
  git cat-file -e "${VOLTA_ESPERADA}^{commit}" || falha "volta conferida $VOLTA_ESPERADA ausente"
  CORTE="$CORTE_ESPERADO"
  VOLTA="$VOLTA_ESPERADA"
  local arv pai
  arv="$(git rev-parse "${CORTE}^{tree}")"
  pai="$(git rev-parse "${CORTE}^")"
  [[ "$arv" == "$ARVORE_CORTE" ]] || falha "árvore do corte $arv != $ARVORE_CORTE"
  [[ "$pai" == "$BASE_CORTE" ]] || falha "pai do corte $pai != $BASE_CORTE"
  [[ "$(git show "${CORTE}:VERSION" | tr -d '[:space:]')" == "$VER" ]] || falha "VERSION do corte"
  git diff --name-only "$BASE_CORTE" "$CORTE" | grep -E 'migrations/' && falha "corte traz migração" || true
  arv="$(git rev-parse "${VOLTA}^{tree}")"
  pai="$(git rev-parse "${VOLTA}^")"
  [[ "$arv" == "$ARVORE_LOJA" ]] || falha "árvore da volta $arv != árvore da loja $ARVORE_LOJA"
  [[ "$pai" == "$CORTE" ]] || falha "pai da volta $pai != corte"
  [[ "$(git show "${VOLTA}:VERSION" | tr -d '[:space:]')" == "27.26.335" ]] || falha "VERSION da volta"
  echo "corte $CORTE árvore $ARVORE_CORTE"
  echo "volta $VOLTA árvore $ARVORE_LOJA"
}

producao_atual() {
  git fetch "$REMOTE" producao
  git rev-parse "$REMOTE/producao"
}

conferir() {
  recriar
  local prod
  prod="$(producao_atual)"
  if [[ "$prod" != "$LOJA" ]]; then
    echo "producao agora: $prod (esperado $LOJA)"
    falha "a loja mudou; não enviar este pacote"
  fi
  echo "producao = $LOJA (v27.26.335)"
  [[ "$CORTE" == "$CORTE_ESPERADO" ]] || falha "SHA conferido diferente do esperado"
  git push --dry-run "$REMOTE" "${CORTE_ESPERADO}:refs/heads/producao"
  echo "DRY_RUN_OK (nada foi enviado)"
  echo "CONFERIR_OK"
}

enviar() {
  pedir_autorizacao "ENVIAR-LOJA-2912B"
  conferir
  [[ "$CORTE" == "$CORTE_ESPERADO" ]] || falha "não envia SHA diferente do conferido"
  git push "$REMOTE" "${CORTE_ESPERADO}:refs/heads/producao"
  echo "ENVIADO $CORTE_ESPERADO"
}

voltar() {
  pedir_autorizacao "VOLTAR-LOJA-2912B"
  recriar
  local prod
  prod="$(producao_atual)"
  if [[ "$prod" != "$CORTE_ESPERADO" ]]; then
    falha "producao ($prod) não é o corte conferido; volta não se aplica"
  fi
  [[ "$VOLTA" == "$VOLTA_ESPERADA" ]] || falha "não envia volta com SHA diferente do conferido"
  git push "$REMOTE" "${VOLTA_ESPERADA}:refs/heads/producao"
  local arv
  arv="$(git rev-parse "${VOLTA_ESPERADA}^{tree}")"
  [[ "$arv" == "$ARVORE_LOJA" ]] || falha "volta não ficou com a árvore da loja"
  echo "VOLTA $VOLTA_ESPERADA árvore $ARVORE_LOJA"
}

case "$ACAO" in
  Conferir|conferir) conferir ;;
  Enviar|enviar) enviar ;;
  Voltar|voltar) voltar ;;
  *) falha "use Conferir, Enviar ou Voltar" ;;
esac
