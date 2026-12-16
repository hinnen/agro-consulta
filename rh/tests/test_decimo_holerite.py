from datetime import date
from decimal import Decimal

from django.contrib.auth.models import User
from django.test import TestCase

from base.models import Empresa
from produtos.models import ClienteAgro
from rh.models import AjusteDecimoTerceiro, DecimoTerceiroFuncionario, Funcionario
from rh.services.folha_export import (
    brl,
    linhas_para_holerite_decimo,
    linhas_para_holerite_decimo_ano,
    liquido_holerite_decimo,
    liquido_holerite_decimo_ano,
    resumo_parcelas_ano,
    totais_holerite,
)


class DecimoHoleriteTests(TestCase):
    def setUp(self):
        empresa = Empresa.objects.create(nome_fantasia="Loja teste")
        pessoa = ClienteAgro.objects.create(nome="Maria")
        self.func = Funcionario.objects.create(
            cliente_agro=pessoa,
            empresa=empresa,
            nome_cache="Maria",
        )
        self.empresa = empresa
        self.decimo_1 = DecimoTerceiroFuncionario.objects.create(
            funcionario=self.func,
            empresa=empresa,
            ano=2026,
            parcela=DecimoTerceiroFuncionario.Parcela.PRIMEIRA,
            valor=Decimal("500.00"),
            data_vencimento=date(2026, 11, 30),
        )
        self.decimo_2 = DecimoTerceiroFuncionario.objects.create(
            funcionario=self.func,
            empresa=empresa,
            ano=2026,
            parcela=DecimoTerceiroFuncionario.Parcela.SEGUNDA,
            valor=Decimal("500.00"),
            data_vencimento=date(2026, 12, 20),
        )
        AjusteDecimoTerceiro.objects.create(
            decimo=self.decimo_2,
            tipo=AjusteDecimoTerceiro.Tipo.DESCONTO,
            descricao="INSS",
            valor=Decimal("75.50"),
        )

    def test_linhas_e_liquido_parcela_com_desconto(self):
        linhas = linhas_para_holerite_decimo(self.decimo_2)
        self.assertEqual(len(linhas), 2)
        self.assertIn("2ª PARCELA", linhas[0]["descricao"])
        liquido = liquido_holerite_decimo(self.decimo_2)
        self.assertEqual(liquido, Decimal("424.50"))
        totais = totais_holerite(linhas)
        self.assertEqual(
            totais["proventos_num"] - totais["descontos_num"],
            liquido,
        )
        self.assertEqual(brl(liquido), "424,50")

    def test_holerite_ano_junta_parcelas_e_total(self):
        decimos = [self.decimo_1, self.decimo_2]
        linhas = linhas_para_holerite_decimo_ano(decimos)
        self.assertEqual(len(linhas), 3)
        self.assertEqual(linhas[0]["codigo"], "001")
        self.assertEqual(linhas[2]["codigo"], "003")
        liquido = liquido_holerite_decimo_ano(decimos)
        self.assertEqual(liquido, Decimal("924.50"))
        totais = totais_holerite(linhas)
        self.assertEqual(totais["proventos_num"] - totais["descontos_num"], liquido)
        self.assertEqual(resumo_parcelas_ano(decimos), "1ª PARCELA + 2ª PARCELA")

    def test_acrescimo_na_parcela_soma_ao_liquido(self):
        AjusteDecimoTerceiro.objects.create(
            decimo=self.decimo_1,
            tipo=AjusteDecimoTerceiro.Tipo.ACRESCIMO,
            descricao="Bônus",
            valor=Decimal("50.00"),
        )
        liquido = liquido_holerite_decimo(self.decimo_1)
        self.assertEqual(liquido, Decimal("550.00"))
        linhas = linhas_para_holerite_decimo(self.decimo_1)
        self.assertEqual(len(linhas), 2)
        totais = totais_holerite(linhas)
        self.assertEqual(totais["proventos_num"] - totais["descontos_num"], liquido)

    def _login_rh(self):
        user = User.objects.create_user("holerite_demo", password="demo-local-only")
        user.first_name = "admin"
        user.save(update_fields=["first_name"])
        self.client.force_login(user)

    def test_urls_imprimir_retornam_200(self):
        self._login_rh()
        r1 = self.client.get(
            f"/rh/gestao/funcionarios/{self.func.pk}/decimo/{self.decimo_1.pk}/imprimir/"
        )
        self.assertEqual(r1.status_code, 200)
        self.assertIn(b"13\xc2\xba SAL\xc3\x81RIO", r1.content)
        self.assertIn(b"1\xc2\xaa PARCELA", r1.content)
        r2 = self.client.get(
            f"/rh/gestao/funcionarios/{self.func.pk}/decimo/ano/2026/imprimir/"
        )
        self.assertEqual(r2.status_code, 200)
        self.assertIn(b"1\xc2\xaa PARCELA + 2\xc2\xaa PARCELA", r2.content)
        self.assertIn(b"924,50", r2.content)

    def test_urls_403_sem_acesso_rh(self):
        user = User.objects.create_user("holerite_demo", password="demo-local-only")
        self.client.force_login(user)
        url = f"/rh/gestao/funcionarios/{self.func.pk}/decimo/{self.decimo_1.pk}/imprimir/"
        self.assertEqual(self.client.get(url).status_code, 403)

    def test_url_404_decimo_de_outro_funcionario(self):
        outro = Funcionario.objects.create(
            cliente_agro=ClienteAgro.objects.create(nome="Outro"),
            empresa=self.empresa,
            nome_cache="Outro",
        )
        decimo_outro = DecimoTerceiroFuncionario.objects.create(
            funcionario=outro,
            empresa=self.empresa,
            ano=2026,
            parcela=DecimoTerceiroFuncionario.Parcela.PRIMEIRA,
            valor=Decimal("1.00"),
            data_vencimento=date(2026, 11, 30),
        )
        self._login_rh()
        url = f"/rh/gestao/funcionarios/{self.func.pk}/decimo/{decimo_outro.pk}/imprimir/"
        self.assertEqual(self.client.get(url).status_code, 404)

    def test_url_404_ano_sem_parcelas(self):
        self._login_rh()
        url = f"/rh/gestao/funcionarios/{self.func.pk}/decimo/ano/2020/imprimir/"
        self.assertEqual(self.client.get(url).status_code, 404)