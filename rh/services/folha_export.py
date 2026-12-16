"""Impressão da folha (duas vias) e Excel da lista de fechamentos."""
from __future__ import annotations

from decimal import Decimal
from io import BytesIO

from openpyxl import Workbook
from openpyxl.styles import Font
from openpyxl.utils import get_column_letter

_MENOS = {"VALE", "DESCONTO"}
_MAIS = {"SALARIO_BASE", "ACRESCIMO"}
_MESES = (
    "Janeiro",
    "Fevereiro",
    "Março",
    "Abril",
    "Maio",
    "Junho",
    "Julho",
    "Agosto",
    "Setembro",
    "Outubro",
    "Novembro",
    "Dezembro",
)


def brl(valor) -> str:
    q = Decimal(valor or 0).quantize(Decimal("0.01"))
    neg = q < 0
    q = abs(q)
    txt = f"{q:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"-{txt}" if neg else txt


def competencia_por_extenso(fechamento) -> str:
    d = fechamento.competencia
    return f"{_MESES[d.month - 1]}/{d.year}"


def _hora_confiavel(vale) -> str:
    """Hora só quando o registro nasceu no mesmo dia do vale. Sem hora inventada."""
    criado = getattr(vale, "criado_em", None)
    if not criado or not getattr(vale, "data", None):
        return ""
    from django.utils import timezone

    local = timezone.localtime(criado) if timezone.is_aware(criado) else criado
    if local.date() != vale.data:
        return ""
    return local.strftime(" %H:%M")


def _descricao_impressa(item, vales: dict, nome_funcionario: str) -> str:
    if item.tipo == "VALE":
        vale = vales.get(str(item.referencia_id or ""))
        if vale is not None:
            return f"Vale — {vale.data:%d/%m/%Y}{_hora_confiavel(vale)} — {nome_funcionario}"
        return f"Vale — {nome_funcionario}"
    if item.tipo == "SALARIO_BASE":
        return "Salário base"
    prefixo = "Acréscimo" if item.tipo == "ACRESCIMO" else "Desconto"
    nome = (item.descricao or "").strip()
    if nome.lower().startswith(prefixo.lower()):
        return nome
    return f"{prefixo} — {nome}" if nome else prefixo


def linhas_para_holerite(fechamento) -> list[dict]:
    """Linhas da via. Pagamento de salário não entra na soma; fica no valor pago."""
    itens = [it for it in fechamento.itens.all() if it.tipo in _MENOS or it.tipo in _MAIS]
    ids = [
        it.referencia_id
        for it in itens
        if it.tipo == "VALE" and it.referencia_tipo == "ValeFuncionario" and it.referencia_id
    ]
    vales = {}
    if ids:
        from rh.models import ValeFuncionario

        vales = {str(v.pk): v for v in ValeFuncionario.objects.filter(pk__in=ids)}
    nome = fechamento.funcionario.nome_exibicao
    linhas = []
    for it in itens:
        provento = it.valor if it.tipo in _MAIS else None
        desconto = it.valor if it.tipo in _MENOS else None
        linhas.append(
            {
                "codigo": f"{len(linhas) + 1:03d}",
                "descricao": _descricao_impressa(it, vales, nome),
                "referencia": "—",
                "provento": brl(provento) if provento is not None else "—",
                "desconto": brl(desconto) if desconto is not None else "—",
                "provento_num": provento or Decimal("0"),
                "desconto_num": desconto or Decimal("0"),
            }
        )
    if linhas:
        return linhas
    base = [
        ("Salário base", fechamento.salario_base_na_competencia, None),
        ("Acréscimos", fechamento.outros_proventos, None),
        ("Vales", None, fechamento.total_vales),
        ("Descontos", None, fechamento.outros_descontos),
    ]
    for desc, provento, desconto in base:
        valor = provento if provento is not None else desconto
        if not valor:
            continue
        linhas.append(
            {
                "codigo": f"{len(linhas) + 1:03d}",
                "descricao": desc,
                "referencia": "—",
                "provento": brl(provento) if provento else "—",
                "desconto": brl(desconto) if desconto else "—",
                "provento_num": provento or Decimal("0"),
                "desconto_num": desconto or Decimal("0"),
            }
        )
    return linhas


def totais_holerite(linhas: list[dict]) -> dict:
    proventos = sum((ln["provento_num"] for ln in linhas), Decimal("0"))
    descontos = sum((ln["desconto_num"] for ln in linhas), Decimal("0"))
    return {
        "proventos": brl(proventos),
        "descontos": brl(descontos),
        "proventos_num": proventos,
        "descontos_num": descontos,
    }


def _parcela_holerite_label(decimo) -> str:
    from rh.models import DecimoTerceiroFuncionario

    rotulo = (decimo.get_parcela_display() or "").strip()
    if decimo.parcela == DecimoTerceiroFuncionario.Parcela.PRIMEIRA:
        return "1ª PARCELA"
    if decimo.parcela == DecimoTerceiroFuncionario.Parcela.SEGUNDA:
        return "2ª PARCELA"
    if decimo.parcela == DecimoTerceiroFuncionario.Parcela.UNICA:
        return "PARCELA ÚNICA"
    return rotulo.upper() if rotulo else "—"


def linhas_para_holerite_decimo(decimo) -> list[dict]:
    """Linhas do holerite do 13º: valor da parcela + ajustes; líquido = valor_liquido()."""
    from rh.models import AjusteDecimoTerceiro

    parcela_txt = _parcela_holerite_label(decimo)
    base = Decimal(decimo.valor or 0)
    linhas = []
    if base:
        linhas.append(
            {
                "codigo": f"{len(linhas) + 1:03d}",
                "descricao": f"13º salário — {parcela_txt}",
                "referencia": str(decimo.ano),
                "provento": brl(base),
                "desconto": "—",
                "provento_num": base,
                "desconto_num": Decimal("0"),
            }
        )
    for ajuste in decimo.ajustes.all().order_by("id"):
        valor = Decimal(ajuste.valor or 0)
        if valor <= 0:
            continue
        desc = (ajuste.descricao or "").strip()
        if ajuste.tipo == AjusteDecimoTerceiro.Tipo.ACRESCIMO:
            prefixo = "Acréscimo"
            provento, desconto = valor, None
        else:
            prefixo = "Desconto"
            provento, desconto = None, valor
        if desc.lower().startswith(prefixo.lower()):
            texto = desc
        else:
            texto = f"{prefixo} — {desc}" if desc else prefixo
        linhas.append(
            {
                "codigo": f"{len(linhas) + 1:03d}",
                "descricao": texto,
                "referencia": "—",
                "provento": brl(provento) if provento is not None else "—",
                "desconto": brl(desconto) if desconto is not None else "—",
                "provento_num": provento or Decimal("0"),
                "desconto_num": desconto or Decimal("0"),
            }
        )
    return linhas


def liquido_holerite_decimo(decimo) -> Decimal:
    return decimo.valor_liquido()


def _ordem_parcela_decimo(decimo) -> int:
    from rh.models import DecimoTerceiroFuncionario

    ordem = {
        DecimoTerceiroFuncionario.Parcela.PRIMEIRA: 0,
        DecimoTerceiroFuncionario.Parcela.SEGUNDA: 1,
        DecimoTerceiroFuncionario.Parcela.UNICA: 2,
    }
    return ordem.get(decimo.parcela, 9)


def decimos_ano_ordenados(decimos) -> list:
    return sorted(decimos, key=lambda d: (_ordem_parcela_decimo(d), d.pk))


def resumo_parcelas_ano(decimos) -> str:
    partes = [_parcela_holerite_label(d) for d in decimos_ano_ordenados(decimos)]
    return " + ".join(partes) if partes else "—"


def linhas_para_holerite_decimo_ano(decimos) -> list[dict]:
    """Holerite único do ano: linhas de cada parcela na ordem 1ª, 2ª, única."""
    linhas: list[dict] = []
    for decimo in decimos_ano_ordenados(decimos):
        for ln in linhas_para_holerite_decimo(decimo):
            copia = dict(ln)
            copia["codigo"] = f"{len(linhas) + 1:03d}"
            linhas.append(copia)
    return linhas


def liquido_holerite_decimo_ano(decimos) -> Decimal:
    total = sum((d.valor_liquido() for d in decimos), Decimal("0"))
    return total.quantize(Decimal("0.01"))


def xlsx_fechamentos(fechamentos) -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = "Fechamentos"
    headers = [
        "Funcionário",
        "Competência",
        "Empresa",
        "Status",
        "Salário base",
        "Vales",
        "Acréscimos",
        "Descontos",
        "Líquido previsto",
        "Valor pago",
        "Observações",
    ]
    ws.append(headers)
    for cell in ws[1]:
        cell.font = Font(bold=True)
    for f in fechamentos:
        ws.append(
            [
                f.funcionario.nome_exibicao,
                f"{f.competencia:%m/%Y}",
                getattr(f.empresa, "nome_fantasia", "") or "",
                f.get_status_display(),
                float(f.salario_base_na_competencia or 0),
                float(f.total_vales or 0),
                float(f.outros_proventos or 0),
                float(f.outros_descontos or 0),
                float(f.valor_liquido_previsto or 0),
                float(f.valor_pago or 0),
                f.observacoes or "",
            ]
        )
    for col in range(5, 11):
        for row in ws.iter_rows(min_row=2, min_col=col, max_col=col):
            for cell in row:
                cell.number_format = "#,##0.00"
    widths = [28, 14, 22, 14, 14, 12, 14, 14, 16, 14, 40]
    for i, w in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(i)].width = w
    ws.auto_filter.ref = ws.dimensions
    ws.freeze_panes = "A2"
    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()
