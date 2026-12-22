"""Regressões do assinador e dos fluxos fiscais, sem envio à SEFAZ."""
import base64
import datetime
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID
from django.contrib.auth import get_user_model
from django.test import TransactionTestCase
from django.urls import reverse
from lxml import etree
import requests
import xmlsec

from produtos.models import ItemVendaAgro, NfceDocumentoAgro, VendaAgro
from produtos.nfce_sp_emissao_util import (
    _anexar_suplementar_qrcode,
    _assinar_evento_xml,
    _assinar_nfe_xml,
)
from produtos.sefaz_dfe_client import _assinar_dist_dfe_xml
from produtos.sefaz_signxml_util import criar_sefaz_xml_signer
from produtos.sefaz_xml_fiscal_util import tostring_sem_prefixos

NS = 'http://www.portalfiscal.inf.br/nfe'
DS = 'http://www.w3.org/2000/09/xmldsig#'
SCHEMAS = Path(__file__).parent / 'schemas' / 'nfe'


class FiscalSignerFixture:
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'Certificado ficticio')])
        now = datetime.datetime.now(datetime.timezone.utc)
        cls.cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name)
                    .public_key(cls.key.public_key()).serial_number(x509.random_serial_number())
                    .not_valid_before(now - datetime.timedelta(days=1))
                    .not_valid_after(now + datetime.timedelta(days=1))
                    .sign(cls.key, hashes.SHA256()))
        cls.cert_pem = cls.cert.public_bytes(serialization.Encoding.PEM)
        cls.key_pem = cls.key.private_bytes(serialization.Encoding.PEM,
                                             serialization.PrivateFormat.PKCS8,
                                             serialization.NoEncryption())
        cls.pfx = Path(cls.temp.name) / 'ficticio.pfx'
        cls.pfx.write_bytes(pkcs12.serialize_key_and_certificates(
            b'teste', cls.key, cls.cert, None, serialization.BestAvailableEncryption(b'teste')))

    def verify_signed(self, signed, target_tag):
        doc = etree.fromstring(signed.encode())
        sig = doc.find(f'{{{DS}}}Signature')
        self.assertIsNotNone(sig)
        self.assertIsNone(sig.prefix)
        # A base da loja só inclui PL_010f. Na teste, valide também o pacote
        # mais novo; se o pacote existir, seu XSD de assinatura é obrigatório.
        versions = ('PL_010f', 'PL_010h') if (SCHEMAS / 'PL_010h').is_dir() else ('PL_010f',)
        for version in versions:
            with self.subTest(schema=version):
                schema = etree.XMLSchema(etree.parse(str(SCHEMAS / version / 'xmldsig-core-schema_v1.01.xsd')))
                schema.assertValid(sig)
        info = sig.find(f'{{{DS}}}SignedInfo')
        self.assertEqual(info.find(f'{{{DS}}}SignatureMethod').get('Algorithm'), DS + 'rsa-sha1')
        ref = info.find(f'{{{DS}}}Reference')
        self.assertEqual(ref.find(f'{{{DS}}}DigestMethod').get('Algorithm'), DS + 'sha1')
        targets = doc.xpath('descendant-or-self::*[@Id=$value]', value=ref.get('URI')[1:])
        self.assertEqual(len(targets), 1)
        self.assertEqual(targets[0].tag, f'{{{NS}}}{target_tag}')
        # Verificador independente do componente que assina: RSA sobre SignedInfo C14N.
        canonical = etree.tostring(etree.fromstring(etree.tostring(info)), method='c14n', exclusive=False, with_comments=False)
        self.cert.public_key().verify(base64.b64decode(sig.findtext(f'{{{DS}}}SignatureValue')),
                                      canonical, padding.PKCS1v15(), hashes.SHA1())
        # XMLSec verifica também a referência e o digest do conteúdo fiscal real.
        xmlsec.tree.add_ids(doc, ['Id'])
        ctx = xmlsec.SignatureContext()
        ctx.key = xmlsec.Key.from_memory(self.cert_pem, xmlsec.KeyFormat.CERT_PEM, None)
        ctx.verify(sig)
        return doc


class SefazSignXMLTests(FiscalSignerFixture, unittest.TestCase):
    def test_nfce_e_qrcode(self):
        xml = f'<NFe xmlns="{NS}"><infNFe Id="TESTE"><ide><mod>65</mod></ide></infNFe></NFe>'
        signed, error = _assinar_nfe_xml(xml, str(self.pfx), 'teste', 'TESTE')
        self.assertIsNone(error)
        signed = tostring_sem_prefixos(_anexar_suplementar_qrcode(signed, 'https://example.invalid/?teste', 2))
        self.verify_signed(signed, 'infNFe')

    def test_nfe_modelo_55(self):
        xml = f'<NFe xmlns="{NS}"><infNFe Id="TESTE"><ide><mod>55</mod></ide></infNFe></NFe>'
        signed, error = _assinar_nfe_xml(xml, str(self.pfx), 'teste', 'TESTE')
        self.assertIsNone(error)
        self.verify_signed(signed, 'infNFe')

    def test_cancelamento(self):
        xml = f'<evento xmlns="{NS}"><infEvento Id="TESTE"><tpEvento>110111</tpEvento></infEvento></evento>'
        signed, error = _assinar_evento_xml(xml, str(self.pfx), 'teste', 'TESTE')
        self.assertIsNone(error)
        self.verify_signed(signed, 'infEvento')

    def test_distribuicao_dfe(self):
        xml = f'<distDFeInt xmlns="{NS}"><tpAmb>2</tpAmb></distDFeInt>'
        signed, error = _assinar_dist_dfe_xml(xml, str(self.pfx), 'teste')
        self.assertIsNone(error)
        self.verify_signed(signed, 'distDFeInt')

    def test_referencia_invalida_ou_duplicada(self):
        root = etree.fromstring(f'<NFe xmlns="{NS}"><infNFe Id="X"/><infNFe Id="X"/></NFe>')
        for ref in ('#X', '#ausente', 'https://example.invalid/X'):
            with self.subTest(ref=ref), self.assertRaises(ValueError):
                criar_sefaz_xml_signer().sign(root, key=self.key_pem, cert=self.cert_pem, reference_uri=ref)

    def test_documento_adulterado_nao_valida(self):
        xml = f'<NFe xmlns="{NS}"><infNFe Id="TESTE"><ide><mod>65</mod></ide></infNFe></NFe>'
        signed, error = _assinar_nfe_xml(xml, str(self.pfx), 'teste', 'TESTE')
        self.assertIsNone(error)
        doc = self.verify_signed(signed, 'infNFe')
        doc.find(f'.//{{{NS}}}mod').text = '55'
        ctx = xmlsec.SignatureContext()
        ctx.key = xmlsec.Key.from_memory(self.cert_pem, xmlsec.KeyFormat.CERT_PEM, None)
        with self.assertRaises(xmlsec.VerificationError):
            ctx.verify(doc.find(f'{{{DS}}}Signature'))

    def test_xml_ja_assinado_e_dtd_sao_rejeitados(self):
        signer = criar_sefaz_xml_signer()
        root = etree.fromstring(f'<NFe xmlns="{NS}"><infNFe Id="TESTE"/></NFe>')
        signed = signer.sign(root, key=self.key_pem, cert=self.cert_pem, reference_uri='#TESTE')
        with self.assertRaises(ValueError):
            signer.sign(signed, key=self.key_pem, cert=self.cert_pem, reference_uri='#TESTE')
        dtd = etree.fromstring(f'<!DOCTYPE NFe [<!ENTITY foo "x">]><NFe xmlns="{NS}"><infNFe Id="TESTE">&foo;</infNFe></NFe>', parser=etree.XMLParser(resolve_entities=False))
        with self.assertRaises(ValueError):
            signer.sign(dtd, key=self.key_pem, cert=self.cert_pem, reference_uri='#TESTE')


class NfceXMLSecFluxoTests(FiscalSignerFixture, TransactionTestCase):
    """Postgres e execução reais; catálogo sintético e HTTP simulado."""

    def setUp(self):
        self.venda = VendaAgro.objects.create(total=10, forma_pagamento="Dinheiro")
        ItemVendaAgro.objects.create(
            venda=self.venda, codigo="TESTE", descricao="Produto fictício",
            quantidade=1, valor_unitario=10, valor_total=10,
        )
        self.cfg = {
            "tp_amb": 2, "serie": 901, "cnpj": "11222333000181",
            "razao_social": "Emitente ficticio", "fantasia": "Teste",
            "logradouro": "Rua Ficticia", "numero": "1", "bairro": "Centro",
            "cmun": "3550308", "cidade": "Sao Paulo", "uf": "SP", "cep": "01001000",
            "ie": "123456789012", "csc_id": 1, "csc_token": "TOKEN-FICTICIO",
            "cert_path": str(self.pfx), "cert_password": "teste",
        }
        self._mock("produtos.views_nfce._mongo_conn", return_value=(None, None))
        self._mock("produtos.views_nfce.nfce_configurada", return_value=True)
        self._mock("produtos.nfce_sp_emissao_util.nfce_configurada", return_value=True)
        self._mock("produtos.nfce_venda_util.nfce_configurada", return_value=True)
        self._mock("produtos.nfce_sp_emissao_util.nfce_cfg", return_value=self.cfg)
        self._mock(
            "produtos.nfce_sp_emissao_util.fiscal_por_produto_id",
            side_effect=lambda *a, **k: {
                "ncm": "23099020", "cfop": "5102", "csosn": "102", "origem": "0",
            },
        )
        self.http = self._mock("produtos.nfce_sp_emissao_util.requests.post", side_effect=self._sefaz)

    def _mock(self, target, **kwargs):
        patcher = patch(target, **kwargs)
        mocked = patcher.start()
        self.addCleanup(patcher.stop)
        return mocked

    def _sefaz(self, _url, *, data, **_kwargs):
        soap = data.decode()
        self.assertIn("nfeDadosMsg", soap)
        nfe = re.search(r'<NFe(?:\s[^>]*)?>.*?</NFe>', soap, re.DOTALL)
        self.assertIsNotNone(nfe)
        doc = self.verify_signed(nfe.group(), "infNFe")
        for version in ("PL_010f", "PL_010h"):
            path = SCHEMAS / version / "nfe_v4.00.xsd"
            if version == "PL_010f" or path.parent.is_dir():
                with self.subTest(schema_nfe=version):
                    etree.XMLSchema(etree.parse(str(path))).assertValid(doc)
        self.assertEqual(doc.findtext(f".//{{{NS}}}mod"), "65")
        self.assertEqual(doc.findtext(f".//{{{NS}}}tpAmb"), "2")
        self.assertIsNone(doc.find(f".//{{{NS}}}dest"))
        self.assertTrue(doc.findtext(f".//{{{NS}}}qrCode"))
        chave = doc.find(f"{{{NS}}}infNFe").get("Id").removeprefix("NFe")
        self.assertEqual(len(chave), 44)
        response = requests.Response()
        response.status_code = 200
        response.encoding = "utf-8"
        response._content = (
            f'<retEnviNFe xmlns="{NS}" versao="4.00"><cStat>104</cStat>'
            f'<protNFe versao="4.00"><infProt><chNFe>{chave}</chNFe><nProt>135260000000001</nProt>'
            '<cStat>100</cStat><xMotivo>Resposta simulada</xMotivo>'
            '</infProt></protNFe></retEnviNFe>'
        ).encode()
        return response

    def _pos_venda(self):
        from produtos.views_nfce import _emitir_nfce_pos_venda_sync

        return _emitir_nfce_pos_venda_sync(self.venda, {"nfce_sem_identificacao": True})

    def test_emissao_pos_venda_grava_cupom_e_reutiliza(self):
        primeiro = self._pos_venda()
        self.assertTrue(primeiro["ok"], primeiro)
        doc = NfceDocumentoAgro.objects.get(venda=self.venda)
        self.assertEqual(doc.status, NfceDocumentoAgro.Status.AUTORIZADA)
        self.assertEqual(doc.protocolo, "135260000000001")
        self.assertIn("<nfeProc ", doc.xml_autorizado)
        self.assertEqual(doc.chave, primeiro["chave"])
        reutilizado = self._pos_venda()
        self.assertTrue(reutilizado["reutilizada"])
        self.assertEqual(reutilizado["documento_id"], doc.pk)
        self.http.assert_called_once()

    def test_reemitir_sem_identificacao_recupera_erro_sha1_sem_duplicar_venda(self):
        anterior = NfceDocumentoAgro.objects.create(
            venda=self.venda, status=NfceDocumentoAgro.Status.ERRO, numero=1,
            serie=self.cfg["serie"], emitente_cnpj=self.cfg["cnpj"],
            mensagem_sefaz="SHA1-based algorithms are not supported", tp_amb=2,
        )
        self.client.force_login(get_user_model().objects.create_user("operador-ficticio"))
        url = reverse("api_venda_agro_nfce_emitir", args=[self.venda.pk])
        body = {"nfce_sem_identificacao": True}
        response = self.client.post(
            url, body, content_type="application/json",
        )
        self.assertEqual(response.status_code, 200, response.content)
        payload = response.json()
        self.assertTrue(payload["nfce_painel"]["autorizada"])
        atual = NfceDocumentoAgro.objects.get(venda=self.venda)
        self.assertEqual(atual.status, NfceDocumentoAgro.Status.AUTORIZADA)
        self.assertEqual(atual.pk, payload["nfce"]["documento_id"])
        self.assertNotEqual(atual.pk, anterior.pk)
        self.assertGreater(atual.numero, anterior.numero)
        self.assertTrue(atual.consumidor_sem_identificacao)
        self.assertEqual(atual.dest_cpf, "")
        repeticao = self.client.post(url, body, content_type="application/json")
        self.assertEqual(repeticao.status_code, 200, repeticao.content)
        self.assertTrue(repeticao.json()["nfce"]["reutilizada"])
        self.assertEqual(list(VendaAgro.objects.values_list("pk", flat=True)), [self.venda.pk])
        self.assertEqual(NfceDocumentoAgro.objects.count(), 1)
        self.http.assert_called_once()
