#!/usr/bin/env bash
# Pós-deploy loja · lote 09/12 planograma + QR · migrate 0163
# Rodar no Shell do Render logo após o build Live.
set -euo pipefail
cd /opt/render/project/src 2>/dev/null || cd "$(cd "$(dirname "$0")/.." && pwd)"
VER="27.26.162"
SHA_KIT="61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087"
echo "== VERSION =="
tr -d '[:space:]' < VERSION || true
echo "== migrate 0163 PlanogramaExpositor =="
python manage.py migrate produtos 0163_planograma_expositor --noinput
python manage.py migrate --noinput
python - <<'PY'
import hashlib
import os
from pathlib import Path

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
import django

django.setup()
from django.db import connection
from produtos.models import PlanogramaExpositor
from produtos.qr_publico_util import HTML_ANIVERSARIO_SHA256, caminho_html_aniversario

assert PlanogramaExpositor._meta.db_table in connection.introspection.table_names()
names = {c.name for c in PlanogramaExpositor._meta.constraints}
assert "planograma_expositor_usuario_nome_uniq" in names
html = Path(caminho_html_aniversario())
raw = html.read_bytes()
sha = hashlib.sha256(raw).hexdigest()
assert sha == HTML_ANIVERSARIO_SHA256 == "61cda259b3fd04f64f01644c5b1b25e935efe090e92676d0f92ee60c28fa7087"
print("TABLE_OK", PlanogramaExpositor._meta.db_table)
print("HTML_SHA_OK", sha[:12])
print("POST_DEPLOY_OK")
PY
curl -fsS -o /dev/null -w "healthz=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/healthz" || true
curl -fsS -o /dev/null -w "planograma=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/planograma/" || true
curl -fsS -o /dev/null -w "qr=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/qr/" || true
curl -fsS -o /dev/null -w "centro=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/centro" || true
curl -fsS -o /dev/null -w "vila=%{http_code}\n" "http://127.0.0.1:${PORT:-8000}/vila" || true
echo "POST_DEPLOY_OK lote planograma+QR v$VER"
echo "Smoke: Ctrl+F5 /planograma/ · /qr/ · badge v$VER · /centro /vila intactos"
