#!/usr/bin/env python3
"""Smoke runtime do /qr/ sem depender do migrate completo quebrado no SQLite local."""
from __future__ import annotations

import hashlib
import io
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

from django.contrib.auth import get_user_model
from django.contrib.auth.models import AnonymousUser
from django.core.files.uploadedfile import SimpleUploadedFile
from django.db import connection
from django.test import RequestFactory
from PIL import Image

from produtos.models import QrPublicoConteudoAgro
from produtos.qr_publico_util import (
    HTML_ANIVERSARIO_SHA256,
    garantir_conteudo_padrao,
    gravar_imagem,
    ler_html_aniversario,
    obter_conteudo,
)
from produtos.views_qr_publico import qr_publico_admin, qr_publico_imagem, qr_publico_pagina


def _ensure_model_table(model) -> None:
    tables = set(connection.introspection.table_names())
    if model._meta.db_table in tables:
        return
    with connection.schema_editor() as se:
        se.create_model(model)


def _jpeg(cor=(20, 120, 40)) -> bytes:
    im = Image.new("RGB", (80, 120), cor)
    buf = io.BytesIO()
    im.save(buf, format="JPEG", quality=85)
    return buf.getvalue()


def main() -> int:
    fails = 0

    def check(nome: str, ok: bool, detalhe: str = "") -> None:
        nonlocal fails
        if ok:
            print(f"OK  {nome}" + (f" · {detalhe}" if detalhe else ""))
        else:
            fails += 1
            print(f"FAIL {nome}" + (f" · {detalhe}" if detalhe else ""))

    _ensure_model_table(QrPublicoConteudoAgro)
    User = get_user_model()
    _ensure_model_table(User)

    row = garantir_conteudo_padrao()
    check("seed_imagem", bool(row.imagem), f"bytes={len(bytes(row.imagem or b''))}")
    kit = ler_html_aniversario()
    check("kit_html", bool(kit), f"bytes={len(kit or b'')}")
    check(
        "kit_sha",
        bool(kit) and hashlib.sha256(kit).hexdigest() == HTML_ANIVERSARIO_SHA256,
        HTML_ANIVERSARIO_SHA256[:16],
    )

    rf = RequestFactory(HTTP_HOST="localhost")
    req = rf.get("/qr/")
    req.user = AnonymousUser()
    r = qr_publico_pagina(req)
    body = r.content.decode("utf-8", errors="ignore")
    check("pagina_200", r.status_code == 200, str(r.status_code))
    check("pagina_content_type", "text/html" in (r.get("Content-Type") or ""))
    check("pagina_sha", hashlib.sha256(r.content).hexdigest() == HTML_ANIVERSARIO_SHA256)
    check("pagina_bytes_iguais", r.content == kit)
    # Sem chrome do sistema (PDV F1 / menu). "F1" pode aparecer em data: do kit.
    check(
        "pagina_sem_chrome",
        'id="menu"' not in body.lower()
        and "voltar ao pdv" not in body.lower()
        and "consulta/" not in body.lower(),
    )
    check("pagina_datas", "12/12" in body and "19/12" in body and "Caixa Misteriosa" in body)
    check("pagina_whatsapp", "wa.me/5513997673389" in body)
    check(
        "pagina_maps_rota",
        "maps/dir/" in body
        and "Gm%20Agro%20Mais" in body
        and "dir_action=navigate" in body
        and "Como chegar" in body,
    )
    check("pagina_no_store", r.get("Cache-Control") == "no-store")

    req_img = rf.get("/qr/imagem/")
    req_img.user = AnonymousUser()
    img = qr_publico_imagem(req_img)
    check("imagem_200", img.status_code == 200 and img.content[:2] == b"\xff\xd8")
    etag = img.get("ETag") or ""
    check("imagem_etag", bool(etag), etag)
    req304 = rf.get("/qr/imagem/", HTTP_IF_NONE_MATCH=etag)
    req304.user = AnonymousUser()
    img304 = qr_publico_imagem(req304)
    check("imagem_304", img304.status_code == 304)

    antigo = obter_conteudo().imagem_hash
    u, created = User.objects.get_or_create(
        username="smoke_qr_staff2",
        defaults={"is_staff": True},
    )
    if created:
        u.set_password("x")
        u.save()
    elif not u.is_staff:
        u.is_staff = True
        u.save(update_fields=["is_staff"])
    ok, err = gravar_imagem(_jpeg((180, 60, 20)), "image/jpeg", usuario=u)
    check("gravar_imagem", ok, err)
    novo = obter_conteudo().imagem_hash
    check("hash_mudou", bool(novo) and novo != antigo, f"{antigo}->{novo}")
    # Upload no admin não altera a página pública (HTML do kit).
    body2 = qr_publico_pagina(rf.get("/qr/")).content
    check(
        "pagina_segue_kit_apos_upload",
        hashlib.sha256(body2).hexdigest() == HTML_ANIVERSARIO_SHA256,
    )

    # Admin GET/POST com staff (decorators aplicados).
    req_adm = rf.get("/qr/admin/")
    req_adm.user = u
    adm = qr_publico_admin(req_adm)
    check("admin_staff_200", adm.status_code == 200 and b"QR do banner" in adm.content)

    upload = SimpleUploadedFile("x.jpg", _jpeg((10, 10, 200)), content_type="image/jpeg")
    req_post = rf.post("/qr/admin/", data={})
    req_post.user = u
    req_post.FILES["imagem"] = upload
    # CSRF: view não usa csrf_exempt; RequestFactory POST precisa de csrf_exempt bypass
    from django.views.decorators.csrf import csrf_exempt

    post_view = csrf_exempt(qr_publico_admin)
    # Re-wrap staff checks already on original — call underlying with csrf exempt wrapper
    # Mais simples: chamar gravar via POST handler logic already tested; aqui só POST view:
    post = post_view(req_post)
    check(
        "admin_post",
        post.status_code == 200 and b"Imagem atualizada" in post.content,
        str(post.status_code),
    )

    # Anônimo no admin deve ser redirecionado pelo login_required
    req_anon = rf.get("/qr/admin/")
    req_anon.user = AnonymousUser()
    try:
        anon = qr_publico_admin(req_anon)
        check("admin_anon_bloqueado", anon.status_code in (302, 301), str(anon.status_code))
    except Exception as exc:  # pragma: no cover
        check("admin_anon_bloqueado", False, str(exc))

    # Smoke grava JPEG de teste — devolve o flyer seed v2.
    seed = garantir_conteudo_padrao(forcar_seed=True)
    check(
        "seed_restaurado",
        bool(seed.imagem) and (seed.html_corpo or "").startswith("seed:aniversario"),
        f"bytes={len(bytes(seed.imagem or b''))}",
    )

    print("---")
    if fails:
        print(f"SMOKE_FAIL {fails}")
        return 1
    print("SMOKE_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
