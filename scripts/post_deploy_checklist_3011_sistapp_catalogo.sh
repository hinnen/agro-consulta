#!/usr/bin/env bash
# Pós-deploy 30/11 — SISTAPP-HUB-CATALOGO v27.26.108 (só leitura).
set -euo pipefail
echo "== pós-deploy SISTAPP-HUB-CATALOGO =="
curl -fsS -o /dev/null -w "healthz %{http_code}\n" "https://www.sistvale.com.br/healthz" || true
curl -fsS -o /tmp/sistapp-hub-post.html -w "hub %{http_code}\n" "https://www.sistvale.com.br/vendas/lojas/" || true
curl -fsS -o /tmp/sistapp-cat-post.html -w "catalogo-shell %{http_code}\n" "https://www.sistvale.com.br/vendas/lojas/catalogo/" || true
grep -q "vl-hub-catalogo" /tmp/sistapp-hub-post.html && echo "OK hub tem Catálogo" || echo "FAIL hub sem Catálogo (login/PIN?)"
grep -q "Aplicativo teste ainda" /tmp/sistapp-cat-post.html && echo "OK shell aviso" || echo "FAIL shell (login/PIN?)"
echo "Smoke no celular: Ctrl+F5 → Catálogo → Continuar → vitrine dentro do app."
