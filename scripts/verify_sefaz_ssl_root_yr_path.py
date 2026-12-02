#!/usr/bin/env python
"""Prova path SEFAZ-SSL-ROOT-YR — Ciência/XML no Ambiente Nacional.

Cobre: PEMs no disco · bundle com Root YR · TLS no AN (sem mTLS) ·
contrato verify= no cliente · fluxo Ciência mockado · NFC-e SP não regressa.
Não exige certificado A1 nem PIN.
"""
from __future__ import annotations

import os
import socket
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")

import django

django.setup()

import certifi
import requests
from cryptography import x509
from cryptography.hazmat.backends import default_backend

from produtos import sefaz_ssl_util
from produtos.sefaz_dfe_client import nfe_manifestar_ciencia_operacao
from produtos.sefaz_ssl_util import sefaz_ca_bundle_path, sefaz_requests_verify

CERTS = ROOT / "produtos" / "certs" / "icpbrasil"
AN_HOST = "www.nfe.fazenda.gov.br"
AN_URL = f"https://{AN_HOST}/NFeRecepcaoEvento4/NFeRecepcaoEvento4.asmx"
SP_URL = "https://nfce.fazenda.sp.gov.br/ws/NFeRecepcaoEvento4.asmx"
CNPJ = "48900774000103"
CHAVE = "35260848900774000103550010000012341000012345"

PASS = 0
FAIL = 0


def check(nome: str, cond: bool, detalhe: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  OK  {nome}" + (f" · {detalhe}" if detalhe else ""))
    else:
        FAIL += 1
        print(f" FAIL {nome}" + (f" · {detalhe}" if detalhe else ""))


def host_up(host: str, port: int = 443) -> bool:
    try:
        with socket.create_connection((host, port), timeout=8):
            return True
    except OSError:
        return False


def provar_pems() -> None:
    print("=== PEMs / bundle ===")
    for name in sefaz_ssl_util._EXTRA_PEM_FILES:
        path = CERTS / name
        check(f"pem {name}", path.is_file(), str(path.relative_to(ROOT)))

    root = x509.load_pem_x509_certificate(
        (CERTS / "ISRG-Root-YR.pem").read_bytes(), default_backend()
    )
    check("Root YR subject", "Root YR" in root.subject.rfc4514_string())
    check("Root YR issuer ISRG X1", "ISRG Root X1" in root.issuer.rfc4514_string())

    sefaz_ssl_util.sefaz_ca_bundle_path.cache_clear()
    bundle = Path(sefaz_ca_bundle_path())
    text = bundle.read_text(encoding="ascii")
    yr_body = (
        (CERTS / "ISRG-Root-YR.pem")
        .read_text(encoding="ascii")
        .split("BEGIN CERTIFICATE-----", 1)[1]
        .split("-----END", 1)[0]
        .strip()[:64]
    )
    check("bundle inclui Root YR", yr_body in text, f"size={bundle.stat().st_size}")
    check("bundle inclui certifi", "ISRG Root X1" in text or len(text) > 100_000)
    icp = (CERTS / "AC-SOLUTI-SSL-EV-G4.pem").read_text(encoding="ascii")
    icp_body = icp.split("BEGIN CERTIFICATE-----", 1)[1].split("-----END", 1)[0].strip()[:48]
    check("bundle ainda tem ICP SOLUTI", icp_body in text)


def provar_tls_live() -> None:
    print("=== TLS live ===")
    if not host_up(AN_HOST):
        check("AN alcançável", False, "rede/firewall")
        return
    check("AN alcançável", True)

    try:
        requests.get(AN_URL, verify=certifi.where(), timeout=25)
        check("certifi sozinho falha no AN (esperado)", False, "inesperado: TLS ok sem Root YR")
    except requests.exceptions.SSLError as exc:
        check(
            "certifi sozinho falha no AN (esperado)",
            "CERTIFICATE_VERIFY_FAILED" in str(exc) or "SSL" in str(exc),
            "CERTIFICATE_VERIFY_FAILED",
        )
    except Exception as exc:
        check("certifi sozinho falha no AN (esperado)", False, str(exc)[:120])

    try:
        r = requests.get(AN_URL, verify=sefaz_requests_verify(), timeout=25)
        check("bundle SEFAZ TLS ok no AN", r.status_code < 500, f"HTTP {r.status_code}")
    except requests.exceptions.SSLError as exc:
        check("bundle SEFAZ TLS ok no AN", False, str(exc)[:160])

    if host_up("nfce.fazenda.sp.gov.br"):
        try:
            r = requests.get(SP_URL, verify=sefaz_requests_verify(), timeout=25)
            check("NFC-e SP TLS ok com bundle", r.status_code < 500, f"HTTP {r.status_code}")
        except requests.exceptions.SSLError as exc:
            check("NFC-e SP TLS ok com bundle", False, str(exc)[:160])
    else:
        print("  SKIP NFC-e SP (host offline)")


def provar_contrato_cliente() -> None:
    print("=== Contrato Ciência (verify=) ===")
    enviado: dict = {}

    def postar(url, **kwargs):
        enviado["url"] = url
        enviado["verify"] = kwargs.get("verify")
        enviado["has_cert"] = "cert" in kwargs
        return SimpleNamespace(
            status_code=200,
            text="""
            <soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope">
              <soap:Body><retEnvEvento xmlns="http://www.portalfiscal.inf.br/nfe">
                <cStat>128</cStat>
                <retEvento><infEvento>
                  <cStat>135</cStat>
                  <xMotivo>Evento registrado e vinculado a NF-e</xMotivo>
                  <nProt>135260000000099</nProt>
                </infEvento></retEvento>
              </retEnvEvento></soap:Body>
            </soap:Envelope>
            """,
        )

    cfg = {
        "cert_path": "certificado.pfx",
        "cert_password": "senha",
        "cnpj": CNPJ,
        "uf": "SP",
        "tp_amb": 1,
    }

    def assinar(evento, *_a):
        from lxml import etree

        return etree.tostring(evento, encoding="unicode"), None

    with (
        patch("produtos.sefaz_dfe_client.distribuicao_dfe_configurada", return_value=True),
        patch("produtos.sefaz_dfe_client.dfe_bloqueio_pc_local", return_value=None),
        patch("produtos.sefaz_dfe_client._cfg_dist_dfe", return_value=cfg),
        patch("produtos.nfce_sp_emissao_util._assinar_evento_xml", side_effect=assinar),
        patch(
            "produtos.nfce_sp_emissao_util._cert_pem_temporario",
            return_value=("cert.pem", "key.pem", []),
        ),
        patch("produtos.sefaz_dfe_client.requests.post", side_effect=postar),
    ):
        out = nfe_manifestar_ciencia_operacao(CHAVE)

    check("ciência ok cStat 135", bool(out.get("ok") and out.get("c_stat") == "135"))
    check(
        "URL Ambiente Nacional",
        "www.nfe.fazenda.gov.br/NFeRecepcaoEvento4" in str(enviado.get("url") or ""),
    )
    verify_val = enviado.get("verify")
    check(
        "requests.post usa sefaz_requests_verify()",
        isinstance(verify_val, str) and verify_val.endswith(".pem") and Path(verify_val).is_file(),
        str(verify_val)[:60],
    )
    # Conteúdo do verify deve carregar Root YR
    if isinstance(verify_val, str) and Path(verify_val).is_file():
        vtext = Path(verify_val).read_text(encoding="ascii")
        yr = (
            (CERTS / "ISRG-Root-YR.pem")
            .read_text(encoding="ascii")
            .split("BEGIN CERTIFICATE-----", 1)[1]
            .split("-----END", 1)[0]
            .strip()[:48]
        )
        check("verify do POST contém Root YR", yr in vtext)
    else:
        check("verify do POST contém Root YR", False)

    src = (ROOT / "produtos" / "sefaz_dfe_client.py").read_text(encoding="utf-8")
    check("fonte: ciência chama sefaz_requests_verify", "verify=sefaz_requests_verify()" in src)
    check("fonte: distDFe chama sefaz_requests_verify", src.count("verify=sefaz_requests_verify()") >= 3)

    nfce_src = (ROOT / "produtos" / "nfce_sp_emissao_util.py").read_text(encoding="utf-8")
    check(
        "fonte: NFC-e SP usa mesmo bundle",
        "sefaz_requests_verify" in nfce_src and "verify=sefaz_requests_verify()" in nfce_src,
    )


def provar_fluxo_inbox() -> None:
    print("=== Fluxo inbox Ciência+XML (mock) ===")
    from produtos import dfe_inbox_util as inbox

    class FakeRow:
        pk = 7
        cnpj = CNPJ
        chave = CHAVE
        schema = "resumo"
        xml = "<resNFe/>"
        manifestacao_status = ""
        manifestacao_protocolo = ""
        manifestacao_mensagem = ""
        manifestacao_em = None

        def save(self, **_k):
            return None

        def refresh_from_db(self):
            return None

    row = FakeRow()

    def ciencia(_chave, **_kw):
        return {
            "ok": True,
            "c_stat": "135",
            "x_motivo": "Evento registrado",
            "protocolo": "135260000000099",
        }

    def download(_chave):
        row.schema = "nfe"
        row.xml = "<nfeProc/>"
        return {"ok": True, "c_stat": 138}

    with (
        patch("produtos.dfe_inbox_util.dfe_inbox_obter", return_value=row),
        patch("produtos.sefaz_dfe_client._cfg_dist_dfe", return_value={"cnpj": CNPJ}),
        patch("produtos.sefaz_dfe_client.nfe_manifestar_ciencia_operacao", side_effect=ciencia),
        patch("produtos.dfe_inbox_util.dfe_executar_download_por_chave", side_effect=download),
        patch("produtos.dfe_inbox_util.dfe_inbox_listar", return_value=[]),
    ):
        out = inbox.dfe_manifestar_ciencia_e_baixar(row.pk)

    check("inbox: XML completo após ciência", bool(out.get("ok") and out.get("xml_completo")))
    check("inbox: status ciência", row.manifestacao_status == "ciencia")


def provar_rota() -> None:
    print("=== Rota UI ===")
    from django.urls import reverse

    url = reverse("api_entrada_nota_dfe_inbox_ciencia", args=[7])
    check("rota ciência", url == "/api/entrada-nota/dfe-inbox/7/ciencia/")


def main() -> int:
    print("=== verify_sefaz_ssl_root_yr_path ===")
    sefaz_ssl_util.sefaz_ca_bundle_path.cache_clear()
    try:
        provar_pems()
        provar_tls_live()
        provar_contrato_cliente()
        provar_fluxo_inbox()
        provar_rota()
    finally:
        sefaz_ssl_util.sefaz_ca_bundle_path.cache_clear()
    print(f"\nRESULTADO: {PASS} ok · {FAIL} fail")
    print("VERIFY_OK" if not FAIL else "VERIFY_FAIL")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
