"""Regressão do assinador fiscal, sem banco de dados ou envio à SEFAZ."""
import base64
import datetime
import tempfile
import unittest
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID
from lxml import etree
import xmlsec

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


class SefazSignXMLTests(unittest.TestCase):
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
        for version in ('PL_010f', 'PL_010h'):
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
