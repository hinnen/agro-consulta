"""Assinatura XML fiscal (NFe/NFC-e e eventos) conforme perfil SEFAZ.

RSA-SHA1 e digest SHA-1 são restritos a esta integração legada. Não altera
políticas criptográficas globais nem habilita algoritmos antigos no SignXML.
"""
from __future__ import annotations

from copy import deepcopy
from lxml import etree
import xmlsec


class SefazXMLSigner:
    """Adapter restrito ao perfil XMLDSig enveloped da SEFAZ."""

    def sign(self, data, *, key, cert, reference_uri=None):
        if not isinstance(data, etree._Element):
            raise TypeError("Esperado elemento XML fiscal")
        if data.getroottree().docinfo.doctype or any(isinstance(n, etree._Entity) for n in data.iter()):
            raise ValueError("DTD e entidades não são permitidos em XML fiscal")
        root = deepcopy(data)
        if root.xpath('descendant-or-self::ds:Signature', namespaces={'ds': xmlsec.Namespace.DS}):
            raise ValueError("XML fiscal já contém assinatura")
        if reference_uri is None:
            root_id = root.get('Id')
            if not root_id:
                raise ValueError("Elemento fiscal sem Id")
            reference_uri = '#' + root_id
        if not isinstance(reference_uri, str) or not reference_uri.startswith('#') or len(reference_uri) < 2:
            raise ValueError("Referência fiscal deve apontar para Id local")
        target = reference_uri[1:]
        if len(root.xpath('descendant-or-self::*[@Id=$value]', value=target)) != 1:
            raise ValueError("Id fiscal ausente ou duplicado")
        xmlsec.tree.add_ids(root, ['Id'])
        signature = xmlsec.template.create(root, xmlsec.Transform.C14N, xmlsec.Transform.RSA_SHA1, ns=None)
        root.append(signature)
        ref = xmlsec.template.add_reference(signature, xmlsec.Transform.SHA1, uri=reference_uri)
        xmlsec.template.add_transform(ref, xmlsec.Transform.ENVELOPED)
        xmlsec.template.add_transform(ref, xmlsec.Transform.C14N)
        key_info = xmlsec.template.ensure_key_info(signature)
        x509 = xmlsec.template.add_x509_data(key_info)
        xmlsec.template.x509_data_add_certificate(x509)
        # O serializador fiscal já existente remove whitespace entre tags.
        # Remover a formatação adicionada pelo template *antes* de assinar.
        for node in signature.iter():
            if node.text and not node.text.strip():
                node.text = None
            if node.tail and not node.tail.strip():
                node.tail = None
        signing_key = xmlsec.Key.from_memory(key, xmlsec.KeyFormat.PEM, None)
        signing_key.load_cert_from_memory(cert, xmlsec.KeyFormat.CERT_PEM)
        ctx = xmlsec.SignatureContext()
        ctx.key = signing_key
        ctx.sign(signature)
        return root


def criar_sefaz_xml_signer() -> SefazXMLSigner:
    return SefazXMLSigner()
