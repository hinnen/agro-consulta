import hashlib
import io
import os
import tempfile
from datetime import timedelta
from decimal import Decimal as D
from unittest.mock import patch

from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase
from django.utils import timezone

from estoque.models import AjusteRapidoEstoque as Ajuste
from produtos.management.commands import juntar_saldo_duas_chaves as cmd
from produtos.models import Produto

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
    def _linha(self, chave, dep, saldo, horas, origem="baixa_venda_pdv"):
        a = Ajuste.objects.create(
            produto_externo_id=chave, deposito=dep, saldo_informado=saldo, origem=origem
        )
        Ajuste.objects.filter(pk=a.pk).update(criado_em=timezone.now() - timedelta(hours=horas))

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
        self.arquivo = os.path.join(tempfile.mkdtemp(), "juncao.json")
        inicio = {n: self._saldos(n) for n in self.chaves}
        total = Ajuste.objects.count()

        with patch.object(cmd, "agro_estoque_ledger_ativo", return_value=True), patch.object(
            cmd, "SENHA_SHA256", hashlib.sha256(b"teste").hexdigest()
        ):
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
                self.assertEqual(self._saldos(n), (caso[3], (0, 0)), gm)
            depois = Ajuste.objects.count()
            for modo in ("aplicar", "conferir"):
                with self.assertRaisesMessage(CommandError, "já foi aplicada"):
                    self._rodar(modo)
            self.assertEqual(Ajuste.objects.count(), depois)

            # Venda de 1 no GM6071 entre aplicar e desfazer.
            n71 = list(CASOS).index("GM6071")
            Ajuste.objects.create(
                produto_externo_id=self.chaves[n71], deposito="centro", saldo_informado=14
            )
            self._rodar("desfazer", frase="pode desfazer")
            for n, gm in enumerate(CASOS):
                esperado = inicio[n]
                if n == n71:
                    esperado = ((D(16), D(0)), esperado[1])
                self.assertEqual(self._saldos(n), esperado, gm)
            with self.assertRaisesMessage(CommandError, "Não há junção"):
                self._rodar("desfazer", frase="pode desfazer")
