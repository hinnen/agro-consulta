import hashlib
import io
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from unittest import skipUnless
from unittest.mock import patch

import requests
from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import connection, connections
from django.db.migrations.executor import MigrationExecutor
from django.test import TransactionTestCase
from django.test.utils import CaptureQueriesContext
from django.urls import reverse

from produtos.models import (
    DevolucaoVendaAgro, ItemVendaAgro, MovimentoCaixa, NfceDocumentoAgro,
    NfceNumeracaoAgro, NfceReemissaoAuditoriaAgro, Produto, ProdutoGestaoOverlayAgro, VendaAgro,
)
from produtos.nfce_reemissao_pendentes import ERRO_SHA1, NS, SP, URL_CONSULTA
from produtos.nfce_sp_emissao_util import _montar_chave, emitir_nfce_para_venda
from produtos.tests_sefaz_signxml import FiscalSignerFixture

CMD = "reemitir_nfce_pendentes"


@skipUnless(connection.vendor == "postgresql", "Prova de autocommit e trava PostgreSQL")
class ReemitirNfcePendentesTests(FiscalSignerFixture, TransactionTestCase):
    def setUp(self):
        self.agora = datetime(2026, 12, 22, 15, 20, tzinfo=SP)
        self.cfgs = {}
        for loja, cnpj in (("centro", "11222333000181"), ("vila", "11222333000262")):
            self.cfgs[loja] = {
                "ativo": True, "loja": loja, "tp_amb": 1, "serie": 11, "cnpj": cnpj,
                "razao_social": "Emitente ficticio", "fantasia": "Teste",
                "logradouro": "Rua Ficticia", "numero": "1", "bairro": "Centro",
                "cmun": "3550308", "cidade": "Sao Paulo", "uf": "SP", "cep": "01001000",
                "ie": "123456789012", "csc_id": 1, "csc_token": "TOKEN-FICTICIO",
                "cert_path": str(self.pfx), "cert_password": "teste",
            }
        self.mock("django.utils.timezone.now", return_value=self.agora)
        self.mock("produtos.nfce_reemissao_pendentes.nfce_cfg", side_effect=lambda loja, **kw: self.cfgs[loja].copy())
        self.mock("produtos.nfce_sp_emissao_util.nfce_cfg", side_effect=lambda loja: self.cfgs[loja].copy())
        self.mock("produtos.nfce_sp_emissao_util.nfce_configurada", return_value=True)
        Produto.objects.create(produto_externo_id="TESTE", nome="Produto fictício", ncm="23099020")
        ProdutoGestaoOverlayAgro.objects.create(produto_externo_id="TESTE", cadastro_extras={
            "ncm_aprovado": "23099020", "ncm_comprovacao": True,
            "fiscal": {"ncm": "23099020", "cfop": "5102", "csosn": "102", "origem": "0", "cst_pis_cofins": "49"},
        })
        self.mock("produtos.views_nfce.nfce_configurada", return_value=True)
        self.mock("produtos.nfce_venda_util.nfce_configurada", return_value=True)
        self.http = self.mock("requests.post", side_effect=self.sefaz)
        self.consulta_status = "217"
        self.aut_status = "100"
        self.digval_errado = False
        self.evento = None
        self.liberar = None
        self.aut_xml = []
        self.doc_num = 0

    def mock(self, name, **kwargs):
        p = patch(name, **kwargs)
        self.addCleanup(p.stop)
        return p.start()

    def criar_venda(self, loja="centro", cpf="", sem=True, dia=21, **campos_doc):
        self.doc_num += 1
        v = VendaAgro.objects.create(
            total=10, forma_pagamento="Dinheiro", deposito=loja, nfce_solicitada=True,
            cliente_nome="CONSUMIDOR-FICTICIO",
            pagamentos_json=[{"forma": "Dinheiro", "valor": 10}],
        )
        hora = self.agora.replace(day=dia) - timedelta(minutes=5)
        VendaAgro.objects.filter(pk=v.pk).update(criado_em=hora)
        ItemVendaAgro.objects.create(venda=v, codigo="TESTE", descricao="Produto fictício",
               produto_id_externo="TESTE", quantidade=1, valor_unitario=10, valor_total=10)
        cfg = self.cfgs.get(loja, self.cfgs["centro"])
        chave = _montar_chave(cnpj=cfg["cnpj"], serie=11, numero=self.doc_num,
                             tp_emis="1", c_nf="12345678", dh_emi=hora)
        doc = NfceDocumentoAgro.objects.create(venda=v, **({
            "status": "erro", "mensagem_sefaz": ERRO_SHA1, "tp_amb": 1, "numero": self.doc_num,
            "serie": 11, "chave": chave, "emitente_cnpj": cfg["cnpj"], "dest_cpf": cpf,
            "consumidor_sem_identificacao": sem,
        } | campos_doc))
        NfceDocumentoAgro.objects.filter(pk=doc.pk).update(criado_em=hora)
        return v

    def sefaz(self, url, *, data, **kwargs):
        from lxml import etree

        self.assertIs(kwargs["allow_redirects"], False)
        tree = etree.fromstring(data)
        resposta = requests.Response()
        resposta.status_code, resposta.encoding = 200, "utf-8"
        if url == URL_CONSULTA:
            chave = tree.findtext(f".//{{{NS}}}chNFe")
            resposta._content = (
                f'<retConsSitNFe xmlns="{NS}"><tpAmb>1</tpAmb><cUF>35</cUF>'
                f'<cStat>{self.consulta_status}</cStat><chNFe>{chave}</chNFe></retConsSitNFe>'
            ).encode()
            return resposta
        nfe = tree.find(f".//{{{NS}}}NFe")
        self.assertIsNotNone(nfe)
        inf = nfe.find(f"{{{NS}}}infNFe")
        chave = inf.get("Id")[3:]
        digest = nfe.findtext(".//{http://www.w3.org/2000/09/xmldsig#}DigestValue")
        # Outra conexão já vê a chave antes de qualquer tráfego externo.
        with ThreadPoolExecutor() as pool:
            def obter_trilha():
                try:
                    return NfceReemissaoAuditoriaAgro.objects.get(chave_nova=chave).estado
                finally:
                    connections.close_all()
            self.assertEqual(pool.submit(obter_trilha).result(timeout=5), "em_transmissao")
        self.aut_xml.append(nfe)
        if self.evento:
            self.evento.set()
            self.assertTrue(self.liberar.wait(8))
        if self.aut_status == "timeout":
            raise requests.Timeout("Resposta simuladamente perdida")
        resposta._content = (
            f'<retEnviNFe xmlns="{NS}" versao="4.00"><tpAmb>1</tpAmb><cStat>104</cStat>'
            f'<protNFe versao="4.00"><infProt><tpAmb>1</tpAmb><chNFe>{chave}</chNFe><nProt>135260000000001</nProt>'
            f'<digVal>{digest if not self.digval_errado else "AQID"}</digVal>'
            f'<cStat>{self.aut_status}</cStat><xMotivo>Resposta simulada</xMotivo>'
            '</infProt></protNFe></retEnviNFe>'
        ).encode()
        return resposta

    def dry(self, *args):
        out = io.StringIO()
        call_command(CMD, "--inicio", "2026-12-21", "--fim", "2026-12-22",
                     "--lotes", "4", "--dry-run", *args, stdout=out, stderr=io.StringIO())
        raw = out.getvalue().encode()
        path = Path(self.temp.name) / f"manifesto-{self._testMethodName}.json"
        path.write_bytes(raw)
        return json.loads(raw)["manifesto"], path, hashlib.sha256(raw).hexdigest()

    def executar(self, path, digest, lote=1, piloto=None, **opcoes):
        out = io.StringIO()
        call_command(CMD, manifesto=path, aprovar_sha256=digest, lote=lote,
                     confirmar_contabil=True, referencia_contabil="TESTE-0001", piloto=piloto, stdout=out, **opcoes)
        return out.getvalue()

    def test_dry_run_balanceia_congela_sem_salvar_nem_enviar(self):
        for i in range(9):
            self.criar_venda(loja="vila" if i % 2 else "centro", dia=21 + i % 2)
        for kwargs in ({"mensagem_sefaz": ERRO_SHA1 + "."}, {"tp_amb": 2}, {"status": "cancelada"},
                       {"protocolo": "123"}, {"xml_autorizado": "<nfeProc/>"}, {"cpf": "", "sem": False}):
            self.criar_venda(**kwargs)
        v = self.criar_venda()
        VendaAgro.objects.filter(pk=v.pk).update(nfce_solicitada=False)
        DevolucaoVendaAgro.objects.create(venda=self.criar_venda())
        self.criar_venda(loja="desconhecida")
        futura = self.criar_venda(dia=22)
        VendaAgro.objects.filter(pk=futura.pk).update(criado_em=self.agora + timedelta(minutes=1))
        documentos = list(NfceDocumentoAgro.objects.values())
        with CaptureQueriesContext(connection) as queries:
            m, path, _ = self.dry()
        unexpected = [q["sql"] for q in queries.captured_queries
                      if not q["sql"].startswith(("SELECT", "SET TRANSACTION", "BEGIN", "COMMIT", "DECLARE"))]
        self.assertFalse(unexpected, unexpected)
        self.assertEqual(m["totais_lote"], [3, 2, 2, 2])
        self.assertEqual(datetime.fromisoformat(m["corte_exclusivo"]), self.agora)
        self.assertEqual(sum(r["quantidade"] for r in m["totais"]), 18)
        self.assertEqual({row["motivo"] for row in m["excluidos"]}, {
            "outro_erro", "fora_producao", "autorizada_ou_cancelada", "evidencia_de_transmissao",
            "destinatario_indefinido", "nao_solicitada", "devolvida", "loja_indefinida",
        })
        self.assertNotIn(str(futura.pk), [str(row["id"]) for row in m["elegiveis"] + m["excluidos"]])
        self.assertNotIn(b"CONSUMIDOR-FICTICIO", path.read_bytes())
        self.assertNotIn(self.cfgs["centro"]["cnpj"].encode(), path.read_bytes())
        self.assertEqual(list(NfceDocumentoAgro.objects.values()), documentos)
        self.assertFalse(NfceReemissaoAuditoriaAgro.objects.exists())
        self.assertFalse(NfceNumeracaoAgro.objects.exists())
        self.http.assert_not_called()

    def test_exclusao_de_historico_pendente_precisa_existir_no_recorte(self):
        v = self.criar_venda()
        m, _, _ = self.dry("--excluir-id", str(v.pk))
        self.assertEqual(m["elegiveis"], [])
        self.assertEqual(m["excluidos"][0]["motivo"], "reconciliacao_externa_pendente")
        with self.assertRaisesMessage(CommandError, "exclusao_fora_do_recorte"):
            self.dry("--excluir-id", str(v.pk + 100))
        self.http.assert_not_called()

    def test_ncm_sem_evidencia_cadastral_nao_usa_default(self):
        v = self.criar_venda()
        ProdutoGestaoOverlayAgro.objects.filter(produto_externo_id="TESTE").update(cadastro_extras={})
        m, _, _ = self.dry()
        self.assertEqual(m["excluidos"], [
            {"id": v.pk, "dia": "2026-12-21", "loja": "centro", "motivo": "cadastro_fiscal_incompleto"},
        ])
        self.http.assert_not_called()

    def test_aprovacao_atualidade_e_dados_revalidados(self):
        v = self.criar_venda()
        _, path, digest = self.dry()
        with self.assertRaisesMessage(CommandError, "sha256_nao_aprovado"):
            self.executar(path, "a" * 64, piloto=v.pk)
        with patch("django.utils.timezone.now", return_value=self.agora + timedelta(hours=25)):
            with self.assertRaisesMessage(CommandError, "manifesto_expirado"):
                self.executar(path, digest, piloto=v.pk)
        NfceDocumentoAgro.objects.filter(venda=v).update(dest_cpf="39053344705", consumidor_sem_identificacao=False)
        with self.assertRaisesMessage(CommandError, "mudou_desde_manifesto"):
            self.executar(path, digest, piloto=v.pk)
        self.http.assert_not_called()

    def test_pilotos_dados_originais_e_sem_duplicar(self):
        centro = self.criar_venda(cpf="39053344705", sem=False)
        vila = self.criar_venda(loja="vila", cpf="11222333000181", sem=False)
        sem = self.criar_venda(loja="vila")
        m, path, digest = self.dry()
        lotes = {r["id"]: r["lote"] for r in m["elegiveis"]}
        vendas = list(VendaAgro.objects.order_by("pk").values())
        itens = list(ItemVendaAgro.objects.order_by("pk").values())
        caixa = list(MovimentoCaixa.objects.order_by("pk").values())
        with self.assertRaisesMessage(CommandError, "Falta piloto"):
            self.executar(path, digest, lote=lotes[centro.pk], confirmar_prova_caixa=True)
        for v in (centro, vila):
            self.executar(path, digest, lote=lotes[v.pk], piloto=v.pk)
        with self.assertRaisesMessage(CommandError, "piloto_ja_registrado_na_loja"):
            self.executar(path, digest, lote=lotes[sem.pk], piloto=sem.pk)
        with CaptureQueriesContext(connection) as queries:
            self.executar(path, digest, lote=lotes[sem.pk], confirmar_prova_caixa=True)
        writes = [q["sql"] for q in queries.captured_queries if q["sql"].startswith(("UPDATE", "INSERT", "DELETE"))]
        self.assertTrue(writes)
        self.assertTrue(all(any(f'"produtos_{t}"' in sql.split(" WHERE ")[0]
                                for t in ("nfcenumeracaoagro", "nfcedocumentoagro", "nfcereemissaoauditoriaagro"))
                            for sql in writes), writes)
        self.assertIn("ja_autorizada", self.executar(path, digest, lote=lotes[sem.pk], confirmar_prova_caixa=True))
        self.assertEqual(self.http.call_count, 6)
        self.assertEqual([x.findtext(f".//{{{NS}}}CPF") for x in self.aut_xml], ["39053344705", None, None])
        self.assertEqual(self.aut_xml[1].findtext(f".//{{{NS}}}dest/{{{NS}}}CNPJ"), "11222333000181")
        self.assertIsNone(self.aut_xml[2].find(f".//{{{NS}}}dest"))
        self.assertEqual([x.findtext(f".//{{{NS}}}emit/{{{NS}}}CNPJ") for x in self.aut_xml],
                         [self.cfgs["centro"]["cnpj"], self.cfgs["vila"]["cnpj"], self.cfgs["vila"]["cnpj"]])
        self.assertEqual(list(VendaAgro.objects.order_by("pk").values()), vendas)
        self.assertEqual(list(ItemVendaAgro.objects.order_by("pk").values()), itens)
        self.assertEqual(list(MovimentoCaixa.objects.order_by("pk").values()), caixa)

    def test_consulta_ja_autorizada_ou_inconclusiva_interrompe(self):
        v = self.criar_venda()
        _, path, digest = self.dry()
        self.consulta_status = "100"
        with self.assertRaisesMessage(CommandError, "chave_anterior_exige_reconciliacao"):
            self.executar(path, digest, piloto=v.pk)
        self.assertEqual(NfceReemissaoAuditoriaAgro.objects.get(venda=v).consulta_anterior, "consulta_100")
        self.assertFalse(NfceNumeracaoAgro.objects.exists())
        self.http.assert_called_once()

    def test_protocolo_de_outro_xml_nao_e_autorizacao(self):
        v = self.criar_venda()
        _, path, digest = self.dry()
        self.digval_errado = True
        with self.assertRaisesMessage(CommandError, "resultado_exige_reconciliacao"):
            self.executar(path, digest, piloto=v.pk)
        self.assertEqual(NfceReemissaoAuditoriaAgro.objects.get(venda=v).estado, "reconciliar")
        self.assertEqual(NfceDocumentoAgro.objects.get(venda=v).status, "erro")
        self.assertEqual(self.http.call_count, 2)

    def test_autorizacao_ja_gravada_reconhecida_apos_falha_na_auditoria(self):
        v = self.criar_venda()
        _, path, digest = self.dry()
        save = NfceReemissaoAuditoriaAgro.save

        def interromper_ultima_gravacao(audit, *args, **kwargs):
            if audit.estado == "autorizada":
                raise RuntimeError("interrupção simulada após gravar documento")
            return save(audit, *args, **kwargs)

        with patch.object(NfceReemissaoAuditoriaAgro, "save", new=interromper_ultima_gravacao):
            with self.assertRaisesMessage(CommandError, "execução interrompida"):
                self.executar(path, digest, piloto=v.pk)
        self.assertEqual(NfceReemissaoAuditoriaAgro.objects.get(venda=v).estado, "em_transmissao")
        self.assertIn("ja_autorizada", self.executar(path, digest, piloto=v.pk))
        self.assertEqual(NfceReemissaoAuditoriaAgro.objects.get(venda=v).estado, "autorizada")
        self.assertEqual(self.http.call_count, 2)

    def test_migracao_aditiva_no_schema_isolado(self):
        venda = self.criar_venda()
        executor = MigrationExecutor(connection)
        node = ("produtos", "0171_nfce_reemissao_auditoria")
        migration = executor.loader.get_migration(*node)
        pre = executor.loader.project_state([node], at_end=False)
        with connection.schema_editor() as editor:
            editor.delete_model(NfceReemissaoAuditoriaAgro)
            migration.apply(pre, editor)
        self.assertTrue(VendaAgro.objects.filter(pk=venda.pk).exists())
        self.assertFalse(NfceReemissaoAuditoriaAgro.objects.exists())
        with connection.cursor() as cursor:
            constraints = connection.introspection.get_constraints(cursor, NfceReemissaoAuditoriaAgro._meta.db_table)
        self.assertTrue(constraints["nfce_recuperacao_um_piloto_loja"]["unique"])

    def test_204_539_timeout_nao_mudam_chave_nem_repetem(self):
        vendas = [self.criar_venda() for _ in range(3)]
        for status, v in zip(("204", "539", "timeout"), vendas):
            m, path, digest = self.dry()
            lotes = {r["id"]: r["lote"] for r in m["elegiveis"]}
            self.aut_status = status
            with self.assertRaisesMessage(CommandError, "resultado_exige_reconciliacao"):
                self.executar(path, digest, lote=lotes[v.pk], piloto=v.pk)
            audit = NfceReemissaoAuditoriaAgro.objects.get(venda=v)
            self.assertEqual(audit.estado, "reconciliar")
            self.assertEqual(audit.resultado, status if status.isnumeric() else "inconclusiva")
            self.assertNotEqual(audit.chave_nova, audit.chave_anterior)
            self.assertEqual(NfceDocumentoAgro.objects.get(venda=v).mensagem_sefaz, ERRO_SHA1)
            with self.assertRaisesMessage(CommandError, "tentativa_anterior_exige_reconciliacao"):
                self.executar(path, digest, lote=lotes[v.pk], piloto=v.pk)
        self.assertEqual(len(self.aut_xml), 3)
        self.assertEqual(self.http.call_count, 6)

    def test_falha_apos_transmitir_e_trava_compartilhada(self):
        v = self.criar_venda()
        _, path, digest = self.dry()
        self.evento, self.liberar = threading.Event(), threading.Event()
        self.client.force_login(get_user_model().objects.create_user("operador-ficticio"))
        url = reverse("api_venda_agro_nfce_emitir", args=[v.pk])

        def admin():
            try:
                self.executar(path, digest, piloto=v.pk)
            finally:
                connections.close_all()

        with (patch("produtos.nfce_sp_emissao_util._gravar_doc_nfce_venda", side_effect=RuntimeError),
              ThreadPoolExecutor() as pool):
            futuro = pool.submit(admin)
            try:
                self.assertTrue(self.evento.wait(8))
                manual = self.client.post(url, {"nfce_sem_identificacao": True}, content_type="application/json")
                self.assertEqual(manual.status_code, 409, manual.content)
                devolver = self.client.post(reverse("api_venda_agro_devolver", args=[v.pk]), {})
                self.assertEqual(devolver.status_code, 409, devolver.content)
                self.assertTrue(emitir_nfce_para_venda(v, sem_identificacao=True)["processando"])
                with self.assertRaisesMessage(CommandError, "venda_em_processamento"):
                    self.executar(path, digest, piloto=v.pk)
            finally:
                self.liberar.set()
            with self.assertRaisesMessage(CommandError, "execução interrompida"):
                futuro.result(timeout=8)
        audit = NfceReemissaoAuditoriaAgro.objects.get(venda=v)
        self.assertEqual(audit.estado, "em_transmissao")
        self.assertTrue(audit.chave_nova)
        with self.assertRaisesMessage(CommandError, "tentativa_anterior_exige_reconciliacao"):
            self.executar(path, digest, piloto=v.pk)
        self.assertIn("confira", emitir_nfce_para_venda(v, sem_identificacao=True)["erro"])
        self.assertEqual(self.http.call_count, 2)
