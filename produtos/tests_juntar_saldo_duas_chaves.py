import hashlib
import io
import json
import os
import tempfile
from datetime import timedelta
from decimal import Decimal as D
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.core.cache import cache
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase
from django.utils import timezone
from django.utils.http import urlencode

from estoque.models import AjusteRapidoEstoque as Ajuste
from produtos.management.commands import juntar_saldo_duas_chaves as cmd
from produtos.estoque_movimentos_cadastro_util import montar_movimentos_produto
from produtos.models import ItemVendaAgro, Produto, VendaAgro
from produtos.views import aplicar_baixa_estoque_venda_agro

# gm: (cadastro C, V), (outra C, V), (parte da outra anterior à contagem C, V), (depois C, V)
CASOS = {
    "GM0110-10": ((1, 0), (4, -4), (4, -4), (1, 0)),
    "GM6042": ((1, 3), (-1, None), (0, 0), (0, 3)),
    "GM6044": ((4, -2), (-3, None), (0, 0), (1, -2)),
    "GM6057": ((0, 0), (None, -1), (0, 0), (0, -1)),
    "GM6058": ((1, None), (-1, None), (0, 0), (0, 0)),
    "GM6060": ((0, None), (-1, None), (0, 0), (-1, 0)),
    "GM6065": ((3, -1), (-6, -3), (0, 0), (-3, -4)),
    "GM6066": ((0, None), (None, -2), (0, 0), (0, -2)),
    "GM6068": ((0, 0), (None, -1), (0, -1), (0, 0)),
    "GM6071": ((17, 0), (-2, None), (0, 0), (15, 0)),
    "GM6072": ((4, 0), (-1, -1), (0, 0), (3, -1)),
    "GM6074": ((-2, -2), (-3, -1), (-2, 0), (-3, -3)),
    "GM6075": ((2, 0), (-1, None), (0, 0), (1, 0)),
    "GM6076": ((8, 0), (-1, None), (0, 0), (7, 0)),
    "GM6084": ((7, 0), (-2, None), (-1, 0), (6, 0)),
    "GM6090": ((0, 0), (-3, -1), (0, 0), (-3, -1)),
    "GM6091": ((2, 0), (-2, None), (-1, 0), (1, 0)),
    "GM6100": ((None, 0), (-1, None), (0, 0), (-1, 0)),
}
DEPS = ("centro", "vila")


class JuntarSaldoDuasChavesTests(TestCase):
    def setUp(self):
        p = patch.dict(os.environ, {"AGRO_FONTE_ESTOQUE": "ledger", "AGRO_FONTE_CATALOGO": "agro_pg"})
        p.start()
        self.addCleanup(p.stop)
        self.arquivo = os.path.join(tempfile.mkdtemp(), "juncao.json")
        self.client.force_login(get_user_model().objects.create_superuser("s", "s@s.co", "x"))
        self.chaves = {}
        for n, (gm, (cad, outra, antes, _)) in enumerate(CASOS.items()):
            chave = f'"PRODUTO ALTERADO COM SUCESSO. Produto {gm} - x'
            self.chaves[n] = chave
            Produto.objects.create(
                codigo_interno=f"t{n}", codigo_nfe=gm, nome=gm, preco_venda=1,
                produto_externo_id=chave, erp_produto_id=f"erp{n}",
            )
            for i, dep in enumerate(DEPS):
                if antes[i]:
                    self._linha(f"erp{n}", dep, antes[i], 9)
                if cad[i] is not None:
                    self._linha(chave, dep, cad[i], 5, "ajuste_pin")
                if outra[i] is not None and outra[i] != antes[i]:
                    self._linha(f"erp{n}", dep, outra[i], 2)
        self.assertEqual(list(CASOS), cmd.GMS)

    def _linha(self, chave, dep, saldo, horas, origem="baixa_venda_pdv"):
        # Como o sistema de antes gravava: na chave que vinha da tela.
        a = Ajuste(
            produto_externo_id=chave, deposito=dep, saldo_informado=saldo, diferenca_saldo=saldo,
            origem=origem,
        )
        Ajuste.objects.bulk_create([a])
        Ajuste.objects.filter(pk=a.pk).update(criado_em=timezone.now() - timedelta(hours=horas))

    def _vender(self, pid, qtd=1):
        v = VendaAgro.objects.create()
        ItemVendaAgro.objects.create(venda=v, produto_id_externo=pid, descricao="x", quantidade=qtd)
        r = aplicar_baixa_estoque_venda_agro(
            db=None, client_m=None, venda=v, deposito="centro", usuario_label="t"
        )
        self.assertEqual(len(r["aplicados"]), 1, r)

    def _telas(self, pid):
        """Centro e Vila na lista da Gestão, na busca da Gestão, no lápis e nos saldos do PDV."""
        cache.clear()
        p = Produto.objects.filter(produto_externo_id=pid).first() or Produto.objects.get(erp_produto_id=pid)

        def ler(url, **q):
            return self.client.get(f"{url}?{urlencode(q)}" if q else url).json()

        lista = [
            x for x in ler("/api/produtos/cadastro/", q=p.codigo_nfe)["produtos"]
            if x["codigo_nfe"] == p.codigo_nfe
        ]
        busca = ler("/api/buscar/", q=p.codigo_nfe, contexto="cadastro")["produtos"]
        busca = [x for x in busca if x["codigo_nfe"] == p.codigo_nfe]
        lapis = ler(f"/api/produtos/pdv-edicao-rapida/{p.erp_produto_id}/")["produto"]
        saldos = [x for x in ler("/api/pdv/saldos/")["rows"] if x[0] == p.produto_externo_id]
        vistos = {(float(x["saldo_centro"]), float(x["saldo_vila"])) for x in (*lista, *busca, lapis)}
        vistos |= {(float(x[1]), float(x[2])) for x in saldos}
        self.assertEqual((len(lista), len(busca), len(saldos), len(vistos)), (1, 1, 1, 1), vistos)
        return vistos.pop()

    def test_telas_antes_da_juncao(self):
        for n, (gm, caso) in enumerate(CASOS.items()):
            self.assertEqual(self._telas(self.chaves[n]), caso[3], gm)

        n = list(CASOS).index("GM6072")
        chave, erp = self.chaves[n], f"erp{n}"
        linhas_outra = Ajuste.objects.filter(produto_externo_id=erp).count()
        self._vender(chave)
        self.assertEqual(self._telas(chave), (2, -1))
        self._vender(erp)
        self.assertEqual(self._telas(chave), (1, -1))
        r = self.client.post(
            "/api/produtos/pdv-ajuste-estoque/",
            json.dumps({"produto_id": erp, "saldo_centro": 7}), content_type="application/json",
        )
        self.assertEqual(r.status_code, 200, r.content)
        self.assertEqual(self._telas(chave), (7, -1))
        self._vender(erp, 2)
        self.assertEqual(self._telas(chave), (5, -1))
        self.assertEqual(Ajuste.objects.filter(produto_externo_id=erp).count(), linhas_outra)
        for pid in (chave, erp):
            linhas = montar_movimentos_produto(produto_ids=[pid], deposito="centro")["linhas"]
            self.assertEqual(
                [(x["qtd_entrada"], x["qtd_saida"]) for x in linhas[:4]],
                [(0, 2), (6, 0), (0, 1), (0, 1)],
            )

        # Produto de dois números, fora dos 68: continua cada um na sua chave.
        Produto.objects.create(
            codigo_interno="n1", codigo_nfe="GM9001", nome="Normal", preco_venda=1,
            produto_externo_id="abc1", erp_produto_id="777",
        )
        self._linha("abc1", "centro", 4, 3)
        self._linha("777", "centro", 9, 2)
        self._vender("abc1")
        self.assertEqual(cmd._saldo(cmd._linhas("abc1", "centro").first()), 3)
        self.assertEqual(cmd._saldo(cmd._linhas("777", "centro").first()), 9)
        self.assertFalse(Ajuste.objects.filter(
            produto_externo_id="abc1", observacao__contains="saldo_unificado"
        ).exists())

    def _saldos(self, n):
        return tuple(
            tuple(cmd._saldo(cmd._linhas(chave, dep).first()) for dep in DEPS)
            for chave in (self.chaves[n], f"erp{n}")
        )

    def _rodar(self, modo, senha="teste", frase="pode juntar"):
        env = {"AGRO_LOJA_SENHA": senha, "AGRO_LOJA_FRASE": frase}
        with patch.dict(os.environ, env):
            call_command(
                "juntar_saldo_duas_chaves", modo, arquivo=self.arquivo, stdout=io.StringIO()
            )

    def test_conferir_aplicar_desfazer(self):
        # Venda depois do envio e antes da junção: entra uma vez só.
        n72 = list(CASOS).index("GM6072")
        self._vender(f"erp{n72}")
        inicio = {n: self._saldos(n) for n in self.chaves}
        total = Ajuste.objects.count()

        with patch.object(cmd, "SENHA_SHA256", hashlib.sha256(b"teste").hexdigest()):
            self._rodar("conferir")
            for senha, frase in (("errada", "pode juntar"), ("teste", "")):
                with self.assertRaises(CommandError):
                    self._rodar("aplicar", senha, frase)
            self.assertEqual(Ajuste.objects.count(), total)

            self._linha("erp1", "centro", -2, 0)
            with self.assertRaisesMessage(CommandError, "mudou depois"):
                self._rodar("aplicar")
            Ajuste.objects.order_by("-id").first().delete()
            self.assertEqual(Ajuste.objects.count(), total)

            self._rodar("aplicar")
            for n, (gm, caso) in enumerate(CASOS.items()):
                depois = (2, -1) if n == n72 else caso[3]
                self.assertEqual(self._saldos(n), (depois, (0, 0)), gm)
                self.assertEqual(self._telas(self.chaves[n]), depois, gm)
            depois = Ajuste.objects.count()
            for modo in ("aplicar", "conferir"):
                with self.assertRaisesMessage(CommandError, "já foi aplicada"):
                    self._rodar(modo)
            self.assertEqual(Ajuste.objects.count(), depois)

            # Venda de 1 no GM6071 entre aplicar e desfazer.
            n71 = list(CASOS).index("GM6071")
            self._vender(f"erp{n71}")
            self._rodar("desfazer", frase="pode desfazer")
            for n, gm in enumerate(CASOS):
                esperado = inicio[n]
                if n == n71:
                    esperado = ((D(16), D(0)), esperado[1])
                self.assertEqual(self._saldos(n), esperado, gm)
                visto = {n71: (14, 0), n72: (2, -1)}.get(n, CASOS[gm][3])
                self.assertEqual(self._telas(self.chaves[n]), visto, gm)
            with self.assertRaisesMessage(CommandError, "Não há junção"):
                self._rodar("desfazer", frase="pode desfazer")
