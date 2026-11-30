#!/usr/bin/env bash
# Gera o CSS estático do catálogo público (sem Play CDN).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
npx --yes tailwindcss@3.4.17 \
  -c tailwind.catalogo.config.js \
  -i ./produtos/static/produtos/css/catalogo_tailwind.src.css \
  -o ./produtos/static/produtos/css/catalogo_tailwind.css \
  --minify
wc -c ./produtos/static/produtos/css/catalogo_tailwind.css
