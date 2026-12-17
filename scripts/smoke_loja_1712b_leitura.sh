#!/usr/bin/env bash
# Smoke só leitura DEPOIS do Live. Não abre overlay/Repasse. Não chama calc de cofre.
set -euo pipefail
HOST="${1:-https://agro-consulta.onrender.com}"
VER="${2:-27.26.243}"
code=$(curl -sS -o /tmp/agro-1712b-healthz.txt -w '%{http_code}' "$HOST/healthz")
grep -q ok /tmp/agro-1712b-healthz.txt
[[ "$code" == 200 ]]
echo "HEALTHZ_OK"
code=$(curl -sS -o /tmp/agro-1712b-pdv.html -w '%{http_code}' "$HOST/pdv/")
[[ "$code" == 200 || "$code" == 302 ]]
if grep -q "$VER" /tmp/agro-1712b-pdv.html; then
  echo "PDV_VERSAO_OK $VER"
else
  echo "PDV_VERSAO_PENDENTE (login/redirect? conferir badge no Chrome + Ctrl+F5)"
fi
echo "NÃO chamar /api/repasse-vila/calc/ nem /cofrinhos/atualizar/ neste smoke."
