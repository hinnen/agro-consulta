#!/usr/bin/env bash
# Pós-deploy loja · QR-PUBLICO-BANNER · migrate 0162 + seed /qr/
# Rodar no Shell do Render logo após o build Live.
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(cd "$(dirname "$0")/.." && pwd)"
VER="27.26.139"
echo "== VERSION =="
tr -d '[:space:]' < VERSION || true
echo "== migrate 0162 QrPublicoConteudoAgro =="
python manage.py migrate produtos 0162_qr_publico_conteudo_agro --noinput
python manage.py migrate --noinput
python - <<'PY'
import os
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
import django
django.setup()
from produtos.models import QrPublicoConteudoAgro
from produtos.qr_publico_util import garantir_conteudo_padrao, whatsapp_loja_url, maps_como_chegar_url
row = garantir_conteudo_padrao()
assert row.imagem and bytes(row.imagem), "seed imagem vazia"
assert QrPublicoConteudoAgro.objects.filter(chave="default").exists()
print("SEED_OK", len(bytes(row.imagem)), row.imagem_hash)
print("WA", whatsapp_loja_url()[:64])
print("MAPS", maps_como_chegar_url())
print("POST_DEPLOY_OK")
PY
curl -fsS -o /dev/null -w "healthz=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/healthz" || true
echo "POST_DEPLOY_OK QR-PUBLICO-BANNER v$VER"
echo "Smoke: https://www.sistvale.com.br/qr/ sem login · Zap · Como chegar · Ctrl+F5"
