#!/usr/bin/env bash
# Pós-deploy 02/12 — migrate 0161 + smoke leve (Render Shell).
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(dirname "$0")/.."
echo "== migrate 0161 EntradaNfeConfigAgro =="
python manage.py migrate produtos 0161 --noinput
python - <<'PY'
import os, django
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
django.setup()
from produtos.models import EntradaNfeConfigAgro
from produtos.nfe_entrada_util import obter_entrada_nfe_config, entrada_nfe_confiar_ean_opcional_caixa
cfg = obter_entrada_nfe_config()
print("config_pk", cfg.pk, "confiar", entrada_nfe_confiar_ean_opcional_caixa(cfg))
assert EntradaNfeConfigAgro.objects.count() >= 1
print("POST_DEPLOY_OK")
PY
