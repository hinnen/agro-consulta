#!/usr/bin/env bash
# Pós-deploy loja · QR-PUBLICO-BANNER · migrate 0162 + smoke /qr/
set -euo pipefail
cd "$(cd "$(dirname "$0")/.." && pwd)"
python manage.py migrate produtos 0162_qr_publico_conteudo_agro --noinput
python manage.py migrate --noinput
python - <<'PY'
import os
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
import django
django.setup()
from produtos.qr_publico_util import garantir_conteudo_padrao, whatsapp_loja_url, maps_como_chegar_url
row = garantir_conteudo_padrao()
assert row.imagem and bytes(row.imagem), "seed imagem vazia"
print("SEED_OK", len(bytes(row.imagem)), row.imagem_hash)
print("WA", whatsapp_loja_url()[:48])
print("MAPS", maps_como_chegar_url())
PY
curl -fsS -o /dev/null -w "healthz=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/healthz" || true
echo "POST_DEPLOY_OK · smoke humano: https://www.sistvale.com.br/qr/ sem login · Zap · Como chegar"
