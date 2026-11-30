#!/usr/bin/env bash
# Pós-deploy 30/11b — CATALOGO-VITRINE v27.26.116 (só leitura).
set -euo pipefail
echo "== pós-deploy CATALOGO-VITRINE =="
curl -fsS -o /dev/null -w "healthz %{http_code}\n" "https://www.sistvale.com.br/healthz" || true
curl -fsS -o /tmp/catalogo-vitrine-home.html -w "catalogo %{http_code}\n" "https://www.sistvale.com.br/catalogo/" || true
curl -fsS -o /tmp/catalogo-vitrine-api.json -w "vitrine-api %{http_code}\n" "https://www.sistvale.com.br/catalogo/api/vitrine/?limite=24" || true
grep -qi "catalogo\|vitrine\|ração\|racao\|produto" /tmp/catalogo-vitrine-home.html 2>/dev/null && echo "OK página catálogo respondeu" || echo "FAIL página (login/PIN/HTML?)"
python3 - <<'PY' || true
import json
from pathlib import Path
p = Path("/tmp/catalogo-vitrine-api.json")
if not p.is_file() or p.stat().st_size < 2:
    print("FAIL api vazia")
else:
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        print("OK api json", "ok=", data.get("ok"), "itens=", len(data.get("itens") or data.get("items") or []))
    except Exception as e:
        print("FAIL api json", e)
PY
echo "Smoke no celular: Ctrl+F5 → /catalogo/ → home leve → Mais → Esgotado não entra → busca."
echo "Cadastro: aba Delivery → Outros tamanhos neste card."
