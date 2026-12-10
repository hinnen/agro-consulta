# -*- coding: utf-8 -*-
"""
Path dos dois relatórios por fornecedor, com venda de verdade (não o sqlite da LAN).

1) /relatorios/mais-vendidos/ — filtro de fornecedor no ranking que já existe.
2) /relatorios/vendas-fornecedor/ — tela nova, um ou vários fornecedores.

Fornecedor = texto do cadastro. Overlay da gestão ganha. Vazio = "Sem fornecedor".
"""
from datetime import timedelta
from decimal import Decimal
from io import BytesIO

from django.test import Client, RequestFactory, SimpleTestCase, TestCase, override_settings
from django.urls import reverse
from django.utils import timezone
from openpyxl import load_workbook

from produtos import relatorios_central_views as views
from produtos import relatorios_vendas_util as ru
from produtos.models import ItemVendaAgro, Produto, ProdutoGestaoOverlayAgro, VendaAgro

TAG = "relfornpath"
PID_A = f"{TAG}_a"
PID_B = f"{TAG}_b"
PID_C = f"{TAG}_c"
PID_D = f"{TAG}_d"
FORN_PETS = f"Agro Pets {TAG}"
FORN_VELHO = f"Velho {TAG}"
FORN_SUL = f"Jardim Sul {TAG}"
CAT_RAC = f"Rac {TAG}"
CAT_JAR = f"Jar {TAG}"


def _venda(*, deposito: str, total: str, suf: str) -> VendaAgro:
    v = VendaAgro.objects.create(
        cliente_nome=f"RelForn {TAG} {suf}",
        total=Decimal(total),
        forma_pagamento="Dinheiro",
        deposito=deposito,
    )
    VendaAgro.objects.filter(pk=v.pk).update(criado_em=timezone.now() - timedelta(days=1))
    return v


def _item(venda: VendaAgro, pid: str, qtd: str, valor: str) -> None:
    ItemVendaAgro.objects.create(
        venda=venda,
        produto_id_externo=pid,
        codigo="GM",
        descricao=pid,
        quantidade=Decimal(qtd),
        valor_unitario=Decimal(valor) / Decimal(qtd),
        valor_total=Decimal(valor),
    )


def _xlsx_pos1(content: bytes) -> list[tuple]:
    wb = load_workbook(BytesIO(content))
    ws = wb.active
    return [row for row in ws.iter_rows(min_row=1, values_only=True) if row and row[0] == 1]


@override_settings(ALLOWED_HOSTS=["testserver", "127.0.0.1", "localhost", "*"])
class RelFornecedorPathTests(TestCase):
    @classmethod
    def setUpTestData(cls):
        Produto.objects.create(
            produto_externo_id=PID_A,
            nome=f"Racao A {TAG}",
            categoria=CAT_RAC,
            fornecedor_texto=FORN_PETS,
            codigo_interno=f"GM-{TAG}-A",
            custo=Decimal("20"),
        )
        Produto.objects.create(
            produto_externo_id=PID_B,
            nome=f"Racao B {TAG}",
            categoria=CAT_RAC,
            fornecedor_texto=FORN_VELHO,
            codigo_interno=f"GM-{TAG}-B",
            custo=Decimal("10"),
        )
        ProdutoGestaoOverlayAgro.objects.create(
            produto_externo_id=PID_B,
            fornecedor_texto=FORN_PETS,
        )
        Produto.objects.create(
            produto_externo_id=PID_C,
            nome=f"Vaso {TAG}",
            categoria=CAT_JAR,
            fornecedor_texto="",
            codigo_interno=f"GM-{TAG}-C",
            custo=Decimal("5"),
        )
        Produto.objects.create(
            produto_externo_id=PID_D,
            nome=f"Mangueira {TAG}",
            categoria=CAT_JAR,
            fornecedor_texto=FORN_SUL,
            codigo_interno=f"GM-{TAG}-D",
            custo=Decimal("8"),
        )
        vc = _venda(deposito="centro", total="150.00", suf="centro")
        _item(vc, PID_A, "2", "100.00")
        _item(vc, PID_B, "1", "50.00")
        vv = _venda(deposito="vila", total="40.00", suf="vila")
        _item(vv, PID_D, "3", "30.00")
        _item(vv, PID_C, "1", "10.00")
        vd = _venda(deposito="vila", total="999.00", suf="devolvida")
        _item(vd, PID_D, "1", "999.00")
        VendaAgro.objects.filter(pk=vd.pk).update(devolvida_em=timezone.now())
        agora = timezone.now()
        cls.desde = agora - timedelta(days=7)
        cls.ate = agora + timedelta(hours=1)

    def test_overlay_e_ranking(self):
        meta = ru.mapa_produtos_meta([PID_A, PID_B, PID_C, PID_D])
        self.assertEqual(meta[PID_A]["fornecedor"], FORN_PETS)
        self.assertEqual(meta[PID_B]["fornecedor"], FORN_PETS)
        self.assertEqual(meta[PID_C]["fornecedor"], "Sem fornecedor")
        self.assertEqual(meta[PID_D]["fornecedor"], FORN_SUL)

        todos = {r["produto_id"]: r for r in ru.ranking_produtos(self.desde, self.ate, limite=0)}
        self.assertAlmostEqual(todos[PID_A]["valor"], 100, places=2)
        self.assertAlmostEqual(todos[PID_D]["valor"], 30, places=2)
        self.assertIn(PID_C, todos)

        pets = {
            r["produto_id"]: r
            for r in ru.ranking_produtos(
                self.desde, self.ate, fornecedor=[FORN_PETS.lower()], limite=0
            )
        }
        self.assertEqual(set(pets), {PID_A, PID_B})
        self.assertEqual(pets[PID_A]["fornecedor"], FORN_PETS)

        varios = ru.ranking_produtos(
            self.desde, self.ate, fornecedor=[FORN_PETS, FORN_SUL], limite=0
        )
        self.assertEqual({r["produto_id"] for r in varios}, {PID_A, PID_B, PID_D})

        vazio = ru.ranking_produtos(
            self.desde, self.ate, fornecedor=[FORN_SUL], categoria=[CAT_RAC], limite=0
        )
        self.assertEqual(vazio, [])

        centro = ru.ranking_produtos(
            self.desde, self.ate, deposito="centro", fornecedor=[FORN_PETS], limite=0
        )
        self.assertEqual({r["produto_id"] for r in centro}, {PID_A, PID_B})
        vila = ru.ranking_produtos(
            self.desde, self.ate, deposito="vila", fornecedor=[FORN_PETS], limite=0
        )
        self.assertEqual(vila, [])

        sem = ru.ranking_produtos(
            self.desde,
            self.ate,
            fornecedor=["Sem fornecedor"],
            categoria=[CAT_JAR],
            limite=0,
        )
        self.assertEqual({r["produto_id"] for r in sem}, {PID_C})

    def test_tela_nova_e_grupo_antigo(self):
        grupos, meta_g = ru.vendas_por_grupo_relatorio(
            self.desde, self.ate, agrupar="fornecedor", categoria=[CAT_RAC, CAT_JAR]
        )
        gm = {r["grupo"]: r for r in grupos}
        self.assertEqual(meta_g["col_grupo"], "Fornecedor")
        self.assertAlmostEqual(gm[FORN_PETS]["valor"], 150, places=2)
        self.assertEqual(gm[FORN_PETS]["skus"], 2)
        self.assertAlmostEqual(gm[FORN_SUL]["valor"], 30, places=2)
        self.assertAlmostEqual(gm["Sem fornecedor"]["valor"], 10, places=2)

        um, _ = ru.vendas_por_grupo_relatorio(
            self.desde, self.ate, agrupar="fornecedor", fornecedor=[FORN_SUL]
        )
        self.assertEqual([r["grupo"] for r in um], [FORN_SUL])
        dois, meta2 = ru.vendas_por_grupo_relatorio(
            self.desde,
            self.ate,
            agrupar="fornecedor",
            fornecedor=[FORN_PETS.lower(), FORN_SUL],
        )
        self.assertEqual({r["grupo"] for r in dois}, {FORN_PETS, FORN_SUL})
        self.assertEqual(meta2["fornecedor"], [FORN_PETS, FORN_SUL])

        g_vila, _ = ru.vendas_por_grupo_relatorio(
            self.desde, self.ate, agrupar="fornecedor", deposito="vila"
        )
        gv = {r["grupo"]: r["valor"] for r in g_vila}
        self.assertNotIn(FORN_PETS, gv)
        self.assertAlmostEqual(gv[FORN_SUL], 30, places=2)

        cat, _ = ru.vendas_por_grupo_relatorio(self.desde, self.ate, agrupar="categoria")
        cm = {r["grupo"]: r["valor"] for r in cat}
        self.assertAlmostEqual(cm[CAT_RAC], 150, places=2)
        self.assertNotIn(FORN_PETS, cm)
        legado = ru.vendas_por_grupo(self.desde, self.ate)
        self.assertIsInstance(legado, list)
        self.assertTrue(legado)

    def test_http_ranking_tela_nova_e_excel(self):
        with override_settings(ALLOWED_HOSTS=["testserver", "127.0.0.1", "localhost", "*"]):
            self._http_ranking_tela_nova_e_excel()

    def _http_ranking_tela_nova_e_excel(self):
        c = Client()
        hub = c.get(reverse("relatorios_hub"))
        self.assertEqual(hub.status_code, 200)
        hb = hub.content.decode()
        self.assertIn("vendas-fornecedor", hb)
        self.assertIn("mais-vendidos", hb)
        self.assertIn("Vendas por fornecedor", hb)

        rank = c.get(
            reverse("relatorios_mais_vendidos"),
            {"periodo": "30d", "fornecedor": [FORN_PETS, FORN_SUL]},
        )
        self.assertEqual(rank.status_code, 200)
        rb = rank.content.decode()
        self.assertIn('name="fornecedor"', rb)
        self.assertIn(f'value="{FORN_PETS}"', rb)
        self.assertIn(f"Racao A {TAG}", rb)
        self.assertIn(f"Mangueira {TAG}", rb)
        self.assertNotIn(f"Vaso {TAG}", rb)
        self.assertIn(">Fornecedor<", rb)

        xrank = c.get(
            reverse("relatorios_mais_vendidos"),
            {"periodo": "30d", "fornecedor": FORN_SUL, "export": "xlsx"},
        )
        self.assertIn("spreadsheetml", xrank["Content-Type"])
        linhas = _xlsx_pos1(xrank.content)
        self.assertEqual(len(linhas), 1)
        self.assertEqual(linhas[0][2], f"Mangueira {TAG}")
        self.assertEqual(linhas[0][3], FORN_SUL)

        nova = c.get(
            reverse("relatorios_vendas_fornecedor"),
            {"periodo": "30d", "fornecedor": [FORN_PETS, FORN_SUL]},
        )
        self.assertEqual(nova.status_code, 200)
        nb = nova.content.decode()
        self.assertIn("Vendas por fornecedor", nb)
        self.assertIn('name="fornecedor"', nb)
        self.assertIn('name="deposito"', nb)
        self.assertIn('name="visao"', nb)
        self.assertNotIn('name="agrupar"', nb)
        self.assertIn("vg-table-root", nb)
        tabela = nb.split("vg-table-root", 1)[-1]
        self.assertIn(FORN_PETS, tabela)
        self.assertIn(FORN_SUL, tabela)
        self.assertNotIn("Sem fornecedor", tabela)

        xv = c.get(
            reverse("relatorios_vendas_fornecedor"),
            {
                "periodo": "30d",
                "fornecedor": FORN_PETS,
                "deposito": "centro",
                "export": "xlsx",
            },
        )
        self.assertIn("spreadsheetml", xv["Content-Type"])
        grupos_xls = [row[1] for row in _xlsx_pos1(xv.content)]
        self.assertEqual(grupos_xls, [FORN_PETS])

        comp = c.get(
            reverse("relatorios_vendas_fornecedor"),
            {"visao": "comparativo", "n_meses": "2", "fornecedor": FORN_SUL},
        )
        self.assertEqual(comp.status_code, 200)
        cb = comp.content.decode()
        self.assertIn("Comparativo", cb)
        self.assertIn(FORN_SUL, cb)

        grupo = c.get(
            reverse("relatorios_vendas_grupo"),
            {"periodo": "30d", "fornecedor": FORN_SUL, "agrupar": "categoria"},
        )
        self.assertEqual(grupo.status_code, 200)
        gb = grupo.content.decode()
        self.assertIn('name="agrupar"', gb)
        self.assertIn(CAT_RAC, gb)
        self.assertIn(CAT_JAR, gb)


class RelFornecedorContratoTests(SimpleTestCase):
    def test_parse_e_limpar(self):
        rf = RequestFactory()
        got = ru.filtros_fornecedor_request(
            rf.get("/", {"fornecedor": [FORN_PETS, "", FORN_PETS.lower(), FORN_SUL]})
        )
        self.assertEqual(got, [FORN_PETS, FORN_SUL])
        self.assertIsNone(ru.filtros_fornecedor_request(rf.get("/")))
        limpo = views._qs_limpar_catalogo(
            rf.get(
                "/",
                {
                    "periodo": "30d",
                    "deposito": "vila",
                    "categoria": "X",
                    "fornecedor": [FORN_PETS, FORN_SUL],
                },
            )
        )
        self.assertIn("periodo=30d", limpo)
        self.assertIn("deposito=vila", limpo)
        self.assertNotIn("fornecedor=", limpo)
        self.assertNotIn("categoria=", limpo)

    def test_rotas_e_pdv(self):
        self.assertEqual(reverse("relatorios_mais_vendidos"), "/relatorios/mais-vendidos/")
        self.assertEqual(reverse("relatorios_vendas_fornecedor"), "/relatorios/vendas-fornecedor/")
        self.assertEqual(reverse("relatorios_vendas_grupo"), "/relatorios/vendas-grupo/")
        from pathlib import Path

        root = Path(__file__).resolve().parents[1]
        pdv = (root / "produtos/static/produtos/js/consulta_produtos.js").read_text(
            encoding="utf-8", errors="replace"
        )
        self.assertNotIn("relatorios_vendas_fornecedor", pdv)
        hub = (root / "produtos/templates/produtos/relatorios_hub.html").read_text(
            encoding="utf-8", errors="replace"
        )
        self.assertIn("relatorios_vendas_fornecedor", hub)
        self.assertIn("relatorios_mais_vendidos", hub)
