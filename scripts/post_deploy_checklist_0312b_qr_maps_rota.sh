#!/usr/bin/env bash
# Pós-deploy loja · QR-MAPS-ROTA · sem migrate · smoke /qr/ Como chegar
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(cd "$(dirname "$0")/.." && pwd)"
VER="27.26.142"
echo "== VERSION =="
tr -d '[:space:]' < VERSION || true
python - <<'PY'
import os
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
import django
django.setup()
from produtos.qr_publico_util import maps_como_chegar_url, whatsapp_loja_url
u = maps_como_chegar_url()
assert "maps/dir/" in u and "Gm%20Agro%20Mais" in u and "dir_action=navigate" in u, u
assert "wa.me/5513997673389" in whatsapp_loja_url()
print("MAPS_OK", u[:96])
print("POST_DEPLOY_OK")
PY
curl -fsS -o /dev/null -w "healthz=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/healthz" || true
echo "POST_DEPLOY_OK QR-MAPS-ROTA v$VER"
echo "Smoke: https://www.sistvale.com.br/qr/ · Como chegar = rota Gm Agro Mais · Ctrl+F5"
