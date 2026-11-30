#!/usr/bin/env bash
# Pós-deploy 30/11c — catálogo v27.26.119 (HOME-ORDEM + AUDITORIA + FOTO-A11Y).
# Rodar no Shell do Render depois do build. Só leitura + migrate se necessário.
set -euo pipefail
echo "== pós-deploy catálogo 30/11c v27.26.119 =="
echo "-- migrate 0160 (home_primeiro) --"
python manage.py migrate produtos 0160 --noinput || python manage.py migrate --noinput
curl -fsS -o /dev/null -w "healthz %{http_code}\n" "https://www.sistvale.com.br/healthz" || true
curl -fsS -o /tmp/catalogo-3011c-home.html -w "catalogo %{http_code}\n" "https://www.sistvale.com.br/catalogo/" || true
curl -fsS -o /tmp/catalogo-3011c-api.json -w "vitrine-api %{http_code}\n" "https://www.sistvale.com.br/catalogo/api/vitrine/?limite=24" || true
grep -qi "catalogo\|vitrine\|ração\|racao\|produto\|categoria" /tmp/catalogo-3011c-home.html 2>/dev/null && echo "OK página catálogo respondeu" || echo "FAIL página (login/PIN/HTML?)"
grep -qi "catalogo_tailwind\|data-home-primeiro\|cdn.tailwindcss.com" /tmp/catalogo-3011c-home.html 2>/dev/null || true
if grep -q "cdn.tailwindcss.com" /tmp/catalogo-3011c-home.html 2>/dev/null; then
  echo "FAIL ainda tem CDN Tailwind"
else
  echo "OK sem CDN Tailwind (ou página atrás de PIN)"
fi
python3 - <<'PY' || true
import json
from pathlib import Path
p = Path("/tmp/catalogo-3011c-api.json")
if not p.is_file() or p.stat().st_size < 2:
    print("FAIL api vazia")
else:
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        print("OK api json", "ok=", data.get("ok"), "itens=", len(data.get("itens") or data.get("items") or []))
    except Exception as e:
        print("FAIL api json", e)
PY
echo "Smoke: Ctrl+F5 /catalogo/ · categorias em cima · card com foto leve · Escape fecha painel · Gestão: ordem da home."
echo "Badge esperado: v27.26.119"
