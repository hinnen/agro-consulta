"""Recuperação administrativa NFC-e SP. Não repete transmissões incertas."""
import hashlib
import hmac
import json
import re
from collections import Counter
from datetime import datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from django.conf import settings
from django.core.serializers.json import DjangoJSONEncoder
from django.db import connection
from django.utils import timezone
from lxml import etree

from produtos.models import NfceDocumentoAgro, NfceReemissaoAuditoriaAgro, VendaAgro
from produtos.nfce_config_util import nfce_cfg
from produtos.nfce_emissao_lock import trava_emissao_nfce
from produtos.nfce_fiscal_produto_util import fiscal_por_produto_id
from produtos.nfce_sp_emissao_util import NS, _cert_pem_temporario, _dv_chave, _emitir_nfce_para_venda, documento_dest_nfce
from produtos.sefaz_soap_util import montar_envelope_nfe_dados_msg
from produtos.sefaz_ssl_util import sefaz_requests_verify

SP = ZoneInfo("America/Sao_Paulo")
ERRO_SHA1 = "SHA1-based algorithms are not supported for signing"
VALIDADE = timedelta(hours=24)
URL_CONSULTA = "https://nfce.fazenda.sp.gov.br/ws/NFeConsultaProtocolo4.asmx"
WSDL_CONSULTA = f"{NS}/wsdl/NFeConsultaProtocolo4"


class BloqueioFiscal(Exception):
    """Mensagens fixas, sem documento do cliente, chave ou resposta bruta."""


def json_canonico(value):
    return json.dumps(value, cls=DjangoJSONEncoder, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def _assinatura(value):
    banco = [connection.settings_dict.get(campo) for campo in ("ENGINE", "NAME", "HOST", "PORT")]
    return hmac.digest(settings.SECRET_KEY.encode(), json_canonico(["nfce-recuperacao-v1", banco, value]), "sha256").hex()


def _conferir(condicao, motivo):
    if not condicao:
        raise BloqueioFiscal(motivo)


def _loja(venda):
    return venda.deposito if venda.deposito in ("centro", "vila") else "indefinida"


def _snapshot(venda, inicio, corte, *, auditoria=None, carregar_certificado=False):
    loja = _loja(venda)
    _conferir(inicio <= venda.criado_em < corte, "fora_do_periodo")
    _conferir(venda.nfce_solicitada, "nao_solicitada")
    _conferir(loja != "indefinida", "loja_indefinida")
    _conferir(not venda.devolvida_em and not venda.devolucoes.exists(), "devolvida")
    itens = list(venda.itens.order_by("pk"))
    _conferir(itens and all(i.quantidade > 0 and not i.quantidade_devolvida for i in itens), "itens_indefinidos_ou_devolvidos")
    doc = NfceDocumentoAgro.objects.filter(venda=venda).first()
    _conferir(doc is not None, "sem_documento_fiscal")
    _conferir(doc.status not in (doc.Status.CANCELADA, doc.Status.AUTORIZADA), "autorizada_ou_cancelada")
    _conferir(not (doc.protocolo or doc.xml_autorizado or doc.qr_code_url), "evidencia_de_transmissao")
    _conferir(doc.tp_amb == 1, "fora_producao")
    _conferir(doc.status == doc.Status.ERRO, "estado_nao_elegivel")
    _conferir(doc.mensagem_sefaz == ERRO_SHA1, "outro_erro")
    _conferir(venda.criado_em <= doc.criado_em < corte, "erro_fora_do_recorte")
    _conferir(not NfceReemissaoAuditoriaAgro.objects.filter(venda=venda).exclude(pk=auditoria).exists(), "ja_auditada")
    cfg = nfce_cfg(loja, carregar_certificado=carregar_certificado)
    cnpj = cfg.get("cnpj")
    serie = cfg.get("serie")
    chave = doc.chave
    _conferir(
        cfg.get("ativo") and cfg.get("loja") == loja and cfg.get("tp_amb") == 1
        and cfg.get("uf") == "SP"
        and cnpj != nfce_cfg("vila" if loja == "centro" else "centro", carregar_certificado=False).get("cnpj")
        and re.fullmatch(r"[0-9]{14}", cnpj or "") and cnpj == doc.emitente_cnpj
        and serie == doc.serie and doc.numero > 0,
        "emitente_ou_serie_divergente",
    )
    _conferir(
        re.fullmatch(r"[0-9]{44}", chave or "") and chave[:2] == "35"
        and chave[6:22] == cnpj + "65" and int(chave[22:25]) == doc.serie
        and int(chave[25:34]) == doc.numero and chave[34] == "1" and chave[-1] == _dv_chave(chave[:-1]),
        "chave_anterior_indefinida",
    )
    cpf = doc.dest_cpf
    sem_id = doc.consumidor_sem_identificacao
    _conferir((sem_id and not cpf) or (not sem_id and cpf and documento_dest_nfce(cpf) == cpf), "destinatario_indefinido")
    _conferir(not NfceDocumentoAgro.objects.filter(chave=chave).exclude(pk=doc.pk).exists(),
              "chave_anterior_em_outra_venda")
    # Não completar dados tributários faltantes com defaults ou espelho externo.
    fiscal = [fiscal_por_produto_id(i.produto_id_externo, aplicar_defaults_sn=False) for i in itens]
    _conferir(all(all(re.fullmatch(rf"[0-9]{{{n}}}", row.get(k, "")) for k, n in (
        ("ncm", 8), ("cfop", 4), ("csosn", 3), ("origem", 1), ("cst_pis_cofins", 2),
    )) for row in fiscal), "cadastro_fiscal_incompleto")
    emitente = {k: cfg.get(k) for k in (
        "cnpj", "serie", "loja", "tp_amb", "uf", "ie", "razao_social", "fantasia",
        "logradouro", "numero", "bairro", "cmun", "cidade", "cep", "fone",
        "csc_id", "proximo_numero_inicial",
    )}
    evid = _assinatura({
        "doc": [doc.pk, chave, cpf, sem_id, doc.criado_em.isoformat()],
        "venda": [venda.pk, venda.criado_em.isoformat(), venda.cliente_nome, venda.cliente_documento,
                  venda.total, venda.frete, venda.forma_pagamento, venda.pagamentos_json],
        "itens": [[i.pk, i.produto_id_externo, i.codigo, i.descricao, i.quantidade, i.valor_unitario,
                   i.valor_total, i.unidade] for i in itens],
        "fiscal": fiscal, "emitente": emitente,
    })
    return doc, cfg, fiscal, evid


def gerar_manifesto(inicio, fim, lotes, agora, *, excluir_ids=()):
    inicio_dt = datetime.combine(inicio, time.min, tzinfo=SP)
    corte = min(datetime.combine(fim + timedelta(days=1), time.min, tzinfo=SP), agora.astimezone(SP))
    _conferir(inicio <= fim and inicio_dt < corte and 1 <= lotes <= 32, "intervalo_ou_lotes_invalidos")
    elegiveis, excluidos, resumo = [], [], Counter()
    faltam_exclusoes = set(excluir_ids)
    vendas = VendaAgro.objects.filter(criado_em__gte=inicio_dt, criado_em__lt=corte).order_by("criado_em", "pk")
    for venda in vendas.iterator():
        dia = venda.criado_em.astimezone(SP).date().isoformat()
        loja = _loja(venda)
        try:
            if venda.pk in faltam_exclusoes:
                faltam_exclusoes.remove(venda.pk)
                raise BloqueioFiscal("reconciliacao_externa_pendente")
            doc, _, _, evid = _snapshot(venda, inicio_dt, corte)
        except BloqueioFiscal as exc:
            excluidos.append({"id": venda.pk, "dia": dia, "loja": loja, "motivo": str(exc)})
            resumo[dia, loja, str(exc)] += 1
        else:
            elegiveis.append({"id": venda.pk, "documento": doc.pk, "dia": dia, "loja": loja, "evidencia": evid})
            resumo[dia, loja, "elegivel"] += 1
    _conferir(not faltam_exclusoes, "exclusao_fora_do_recorte")
    elegiveis.sort(key=lambda e: (e["dia"], e["loja"], e["id"]))
    for i, row in enumerate(elegiveis):
        row["lote"] = i % lotes + 1
    manifesto = {
        "versao": 1, "timezone": SP.key, "gerado_em": agora.astimezone(SP).isoformat(),
        "inicio": inicio_dt.isoformat(), "fim_solicitado": fim.isoformat(), "corte_exclusivo": corte.isoformat(),
        "lotes": lotes, "totais_lote": [sum(e["lote"] == n for e in elegiveis) for n in range(1, lotes + 1)],
        "totais": [{"dia": d, "loja": l, "motivo": m, "quantidade": n}
                   for (d, l, m), n in sorted(resumo.items())],
        "elegiveis": elegiveis, "excluidos": excluidos,
    }
    return {"manifesto": manifesto, "integridade": _assinatura(manifesto)}


def carregar_manifesto(path, aprovado, agora):
    with Path(path).open("rb") as arquivo:
        raw = arquivo.read(25_000_001)
    _conferir(len(raw) <= 25_000_000, "manifesto_grande_demais")
    digest = hashlib.sha256(raw).hexdigest()
    _conferir(hmac.compare_digest(digest, aprovado), "sha256_nao_aprovado")
    envelope = json.loads(raw)
    m = envelope["manifesto"]
    _conferir(hmac.compare_digest(envelope["integridade"], _assinatura(m)), "manifesto_de_outro_ambiente_ou_alterado")
    gerado = datetime.fromisoformat(m["gerado_em"])
    inicio = datetime.fromisoformat(m["inicio"])
    corte = datetime.fromisoformat(m["corte_exclusivo"])
    _conferir(
        m["versao"] == 1 and m["timezone"] == SP.key and inicio < corte <= gerado <= agora
        and agora - gerado <= VALIDADE, "manifesto_expirado_ou_invalido",
    )
    return m, digest, inicio, corte


def consultar_chave_anterior(chave, cfg):
    """Só libera 217 verificável. Inclusive 100, 101 e timeout param o lote."""
    xml = f'<consSitNFe xmlns="{NS}" versao="4.00"><tpAmb>1</tpAmb><xServ>CONSULTAR</xServ><chNFe>{chave}</chNFe></consSitNFe>'
    soap, headers = montar_envelope_nfe_dados_msg(WSDL_CONSULTA, xml, "nfeConsultaNF")
    cert, key, cleanup = _cert_pem_temporario(cfg["cert_path"], cfg["cert_password"])
    try:
        try:
            resposta = requests.post(
                URL_CONSULTA, data=soap.encode(), headers=headers, cert=(cert, key),
                verify=sefaz_requests_verify(), timeout=(3, 12), allow_redirects=False,
            )
            if resposta.status_code != 200:
                return "consulta_http"
            parser = etree.XMLParser(resolve_entities=False, no_network=True)
            root = etree.fromstring(resposta.content, parser)
        except (requests.RequestException, etree.XMLSyntaxError):
            return "consulta_inconclusiva"
        retornos = root.xpath("descendant-or-self::n:retConsSitNFe", namespaces={"n": NS})
        if root.getroottree().docinfo.doctype or len(retornos) != 1:
            return "consulta_inconclusiva"
        ret = retornos[0]
        get = lambda tag: ret.findtext(f"{{{NS}}}{tag}")
        if get("tpAmb") != "1" or get("cUF") != "35" or get("chNFe") != chave:
            return "consulta_inconclusiva"
        status = get("cStat") or ""
        if status == "217" and not any(ret.find(f".//{{{NS}}}{tag}") is not None for tag in ("protNFe", "procEventoNFe", "nProt")):
            return "217"
        return "consulta_" + status if re.fullmatch(r"[0-9]{3}", status) else "consulta_inconclusiva"
    finally:
        for path in cleanup:
            Path(path).unlink(missing_ok=True)


class Tentativa:
    def __init__(self, audit, inicio, corte, cfg, fiscal):
        self.audit, self.inicio, self.corte = audit, inicio, corte
        self.cfg, self.fiscal = cfg, fiscal

    def conferir_config(self, cfg):
        _conferir(cfg == self.cfg, "configuracao_mudou")

    def fiscal_rows(self):
        return [r.copy() for r in self.fiscal]

    def antes_de_transmitir(self, chave, cfg):
        self.conferir_config(cfg)
        venda = VendaAgro.objects.get(pk=self.audit.venda_id)
        _, _, _, evid = _snapshot(venda, self.inicio, self.corte, auditoria=self.audit.pk)
        _conferir(evid == self.audit.evidencia, "venda_mudou_antes_do_envio")
        _conferir(chave != self.audit.chave_anterior, "chave_ja_usada")
        _conferir(connection.get_autocommit() and not connection.in_atomic_block, "auditoria_exige_autocommit")
        self.audit.estado = "em_transmissao"
        self.audit.chave_nova = chave
        self.audit.save(update_fields=["estado", "chave_nova", "atualizado_em"])


def executar_venda(row, digest, inicio, corte, *, piloto, referencia):
    with trava_emissao_nfce(row["id"]) as adquirido:
        _conferir(adquirido, "venda_em_processamento")
        venda = VendaAgro.objects.filter(pk=row["id"]).first()
        _conferir(venda is not None, "venda_ausente")
        audit = NfceReemissaoAuditoriaAgro.objects.filter(venda=venda).first()
        if audit:
            # Nunca reabrir uma tentativa. Uma autorização local compatível
            # após queda pós-gravação pode ser reconhecida sem nova transmissão.
            if audit.manifesto == digest and audit.chave_nova and NfceDocumentoAgro.objects.filter(
                venda=venda, status=NfceDocumentoAgro.Status.AUTORIZADA, chave=audit.chave_nova,
                tp_amb=1,
            ).exclude(protocolo="").exclude(xml_autorizado="").exists():
                audit.estado = "autorizada"
                audit.resultado = "autorizada"
                audit.save(update_fields=["estado", "resultado", "atualizado_em"])
                return "ja_autorizada"
            _conferir(False, "tentativa_anterior_exige_reconciliacao")
        doc, cfg, fiscal, evid = _snapshot(venda, inicio, corte, carregar_certificado=True)
        _conferir(evid == row["evidencia"] and doc.pk == row["documento"] and _loja(venda) == row["loja"], "venda_mudou_desde_manifesto")
        _conferir(connection.vendor == "postgresql" and connection.get_autocommit() and not connection.in_atomic_block, "auditoria_exige_postgres_autocommit")
        if piloto:
            _conferir(not NfceReemissaoAuditoriaAgro.objects.filter(
                manifesto=digest, loja=row["loja"], piloto=True,
            ).exists(), "piloto_ja_registrado_na_loja")
        audit = NfceReemissaoAuditoriaAgro.objects.create(
            venda=venda, documento_anterior_id=doc.pk, manifesto=digest, loja=row["loja"],
            lote=row["lote"], piloto=piloto, estado="reservada",
            chave_anterior=doc.chave, evidencia=evid, referencia_aprovacao=_assinatura(referencia),
        )
        consulta = consultar_chave_anterior(doc.chave, cfg)
        audit.consulta_anterior = consulta
        audit.save(update_fields=["consulta_anterior", "atualizado_em"])
        if consulta != "217":
            audit.estado = "reconciliar"
            audit.save(update_fields=["estado", "atualizado_em"])
            raise BloqueioFiscal("chave_anterior_exige_reconciliacao")
        out = _emitir_nfce_para_venda(
            venda, cpf_dest=doc.dest_cpf, sem_identificacao=doc.consumidor_sem_identificacao,
            recuperacao=Tentativa(audit, inicio, corte, cfg, fiscal),
        )
        _conferir(not out.get("reutilizada"), "venda_mudou_durante_recuperacao")
        if out.get("ok"):
            audit.estado, audit.resultado = "autorizada", "autorizada"
        else:
            status = str(out.get("c_stat") or "")
            audit.estado = "reconciliar"
            audit.resultado = status if re.fullmatch(r"[0-9]{3}", status) else "inconclusiva"
        audit.save(update_fields=["estado", "resultado", "atualizado_em"])
        _conferir(out.get("ok"), "resultado_exige_reconciliacao")
        return "autorizada"
