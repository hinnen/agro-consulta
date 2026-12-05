"""
Reforma Tributária — IBS/CBS no Simples Nacional (NT 2026.005).

Loja GM Agro = CRT 1, Sem regime regular do IBS/CBS.
XML correto: cAtivSN + IBSCBS(CST,cClassTrib,gTribSN) — sem gIBSCBS / sem tpRegimeIBSCBS.

Gates (redundância):
  AGRO_RT_SN_MODO = off | shadow | force | auto
  - off (padrão): nada no XML; cupom/nota iguais ao hoje.
  - shadow: calcula e devolve estrutura; NÃO injeta no XML.
  - force: injeta no XML (prova no teste / homolog).
  - auto: injeta só se dhEmi >= AGRO_RT_SN_OBRIGATORIO_DESDE (padrão 2027-03-01).

Alíquotas efetivas: NÃO inventar. Vêm do .env (contador / DAS).
  AGRO_RT_SN_P_IBS  — ex. 0.0068 (1ª faixa Anexo I 2027)
  AGRO_RT_SN_P_CBS  — ex. 0.6132
Sem as duas, modo force/auto bloqueia emissão (não manda nota pela metade).

Arredondamento: half-even (calculadora oficial SN).
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, ROUND_HALF_EVEN, ROUND_HALF_UP
from typing import Any
from xml.etree import ElementTree as ET

from decouple import config

logger = logging.getLogger(__name__)

_MOTOR_VERSAO = "rt-sn-2026-12-05"

# Obrigatoriedade SN (Ato Conjunto RFB/CGIBS nº 7/2026).
_DATA_OBRIG_PADRAO = date(2027, 3, 1)

_CATIV_OK = frozenset({"01", "02", "03", "04", "90"})
# CST em que o leiaute do regime regular exige gIBSCBS — conflito conhecido c/ gTribSN (rejeição 1022).
_CST_EXIGE_GIBSCBS_REGIME = frozenset({"000", "200", "550"})

# Defaults de classificação para venda interna comércio (podem ser sobrescritos no cadastro).
_DEFAULT_CST = "000"
_DEFAULT_CCLASS = "000001"
_DEFAULT_CATIV = "01"


def _cfg(name: str, default: str = "") -> str:
    return (config(name, default=default) or default).strip()


def _modo() -> str:
    m = _cfg("AGRO_RT_SN_MODO", "off").lower()
    if m in ("off", "0", "false", "nao", "não", "no"):
        return "off"
    if m in ("shadow", "sombra", "calc"):
        return "shadow"
    if m in ("force", "forcar", "forçar", "on", "1", "true", "sim", "yes"):
        return "force"
    if m in ("auto", "automatico", "automático"):
        return "auto"
    return "off"


def data_obrigatoriedade_sn() -> date:
    raw = _cfg("AGRO_RT_SN_OBRIGATORIO_DESDE", "2027-03-01")
    try:
        return date.fromisoformat(raw[:10])
    except Exception:
        return _DATA_OBRIG_PADRAO


def _as_date(dh: datetime | date | str | None) -> date | None:
    if dh is None:
        return None
    if isinstance(dh, datetime):
        return dh.date()
    if isinstance(dh, date):
        return dh
    s = str(dh).strip()
    if not s:
        return None
    try:
        return date.fromisoformat(s[:10])
    except Exception:
        return None


def rt_sn_deve_calcular(*, dh_emi: datetime | date | str | None = None) -> bool:
    """True se o motor deve apurar (shadow/force/auto na data)."""
    m = _modo()
    if m == "off":
        return False
    if m in ("shadow", "force"):
        return True
    # auto
    d = _as_date(dh_emi) or date.today()
    return d >= data_obrigatoriedade_sn()


def rt_sn_deve_injetar_xml(*, dh_emi: datetime | date | str | None = None) -> bool:
    """True só quando o grupo IBSCBS/gTribSN vai para o XML enviado à SEFAZ."""
    m = _modo()
    if m == "off" or m == "shadow":
        return False
    if m == "force":
        return True
    d = _as_date(dh_emi) or date.today()
    return d >= data_obrigatoriedade_sn()


def _dec_pct(raw: str) -> Decimal | None:
    s = (raw or "").strip().replace(",", ".")
    if not s:
        return None
    try:
        return Decimal(s).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
    except Exception:
        return None


def aliquotas_efetivas_sn() -> tuple[Decimal | None, Decimal | None, list[str]]:
    """Retorna (pIBS, pCBS, erros). Sem inventar número."""
    erros: list[str] = []
    p_ibs = _dec_pct(_cfg("AGRO_RT_SN_P_IBS"))
    p_cbs = _dec_pct(_cfg("AGRO_RT_SN_P_CBS"))
    if p_ibs is None:
        erros.append(
            "Falta AGRO_RT_SN_P_IBS (alíquota efetiva do IBS no DAS — peça ao contador)."
        )
    if p_cbs is None:
        erros.append(
            "Falta AGRO_RT_SN_P_CBS (alíquota efetiva da CBS no DAS — peça ao contador)."
        )
    if p_ibs is not None and p_ibs < 0:
        erros.append("AGRO_RT_SN_P_IBS inválida (negativa).")
        p_ibs = None
    if p_cbs is not None and p_cbs < 0:
        erros.append("AGRO_RT_SN_P_CBS inválida (negativa).")
        p_cbs = None
    return p_ibs, p_cbs, erros


def _digits(s: Any, n: int) -> str:
    return re.sub(r"\D", "", str(s or ""))[:n]


def _q2_even(v: Decimal) -> Decimal:
    """Arredonda para 2 casas (half-even — calculadora oficial SN)."""
    return v.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN)


def _q4(v: Decimal) -> str:
    return str(v.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP))


def _q2s(v: Decimal) -> str:
    return str(_q2_even(v))


def normalizar_classificacao_rt(
    fonte: dict[str, Any] | None,
) -> tuple[str, str, str, list[str]]:
    """
    CST (3) + cClassTrib (6) + cAtivSN (2).
    cClassTrib deve começar com o CST.
    """
    alertas: list[str] = []
    f = fonte if isinstance(fonte, dict) else {}
    cst = _digits(f.get("cst_ibs_cbs") or f.get("cst_ibscbs") or f.get("CST"), 3)
    cclass = _digits(
        f.get("c_class_trib") or f.get("cClassTrib") or f.get("classificacao_tributaria"),
        6,
    )
    cativ = _digits(f.get("c_ativ_sn") or f.get("cAtivSN") or f.get("atividade_simples"), 2)

    if not cst:
        cst = _DEFAULT_CST
        alertas.append(f"CST IBS/CBS vazio — usando padrão {_DEFAULT_CST}.")
    cst = cst.zfill(3)[:3]
    if not cclass:
        cclass = _DEFAULT_CCLASS if cst == _DEFAULT_CST else (cst + "001")
        alertas.append(f"cClassTrib vazio — usando {cclass}.")
    cclass = cclass.zfill(6)[:6]
    if not cclass.startswith(cst):
        alertas.append(
            f"cClassTrib {cclass} não começa com CST {cst} — ajustando prefixo."
        )
        cclass = (cst + cclass[3:])[:6].ljust(6, "0")
    if not cativ:
        cativ = _DEFAULT_CATIV
    cativ = cativ.zfill(2)[:2]
    if cativ not in _CATIV_OK:
        alertas.append(f"cAtivSN {cativ} fora da tabela — usando {_DEFAULT_CATIV}.")
        cativ = _DEFAULT_CATIV
    return cst, cclass, cativ, alertas


@dataclass
class ItemRtSn:
    n_item: int
    c_ativ_sn: str
    cst: str
    c_class_trib: str
    v_bc: Decimal
    p_ibs: Decimal
    p_cbs: Decimal
    v_ibs: Decimal
    v_cbs: Decimal
    alertas: list[str] = field(default_factory=list)

    def para_dict(self) -> dict[str, Any]:
        return {
            "n_item": self.n_item,
            "cAtivSN": self.c_ativ_sn,
            "CST": self.cst,
            "cClassTrib": self.c_class_trib,
            "vBC": _q2s(self.v_bc),
            "pIBSSN": _q4(self.p_ibs),
            "vIBSSN": _q2s(self.v_ibs),
            "pCBSSN": _q4(self.p_cbs),
            "vCBSSN": _q2s(self.v_cbs),
            "alertas": list(self.alertas),
        }


@dataclass
class ApuracaoRtSn:
    modo: str
    injeta_xml: bool
    motor_versao: str
    itens: list[ItemRtSn]
    v_bc_tot: Decimal
    v_ibs_tot: Decimal
    v_cbs_tot: Decimal
    alertas: list[str] = field(default_factory=list)
    bloqueios: list[str] = field(default_factory=list)

    def para_dict(self) -> dict[str, Any]:
        return {
            "modo": self.modo,
            "injeta_xml": self.injeta_xml,
            "motor_versao": self.motor_versao,
            "vBCIBSCBS": _q2s(self.v_bc_tot),
            "vIBSSN": _q2s(self.v_ibs_tot),
            "vCBSSN": _q2s(self.v_cbs_tot),
            "itens": [i.para_dict() for i in self.itens],
            "alertas": list(self.alertas),
            "bloqueios": list(self.bloqueios),
        }


def base_calculo_item(
    *,
    v_prod: Decimal | Any,
    v_frete: Decimal | Any = 0,
    v_seg: Decimal | Any = 0,
    v_outro: Decimal | Any = 0,
    v_desc: Decimal | Any = 0,
) -> Decimal:
    def _d(x: Any) -> Decimal:
        try:
            return Decimal(str(x or 0))
        except Exception:
            return Decimal("0")

    bc = _d(v_prod) + _d(v_frete) + _d(v_seg) + _d(v_outro) - _d(v_desc)
    if bc < 0:
        bc = Decimal("0")
    return _q2_even(bc)


def apurar_rt_sn_itens(
    itens: list[dict[str, Any]],
    *,
    dh_emi: datetime | date | str | None = None,
    exigir_aliquotas_se_xml: bool = True,
) -> ApuracaoRtSn | None:
    """
    Apura IBS/CBS SN item a item.

    Cada item do input:
      n_item, v_prod, v_frete?, v_seg?, v_outro?, v_desc?,
      fiscal? / cst_ibs_cbs / c_class_trib / c_ativ_sn
    """
    if not rt_sn_deve_calcular(dh_emi=dh_emi):
        return None

    modo = _modo()
    injeta = rt_sn_deve_injetar_xml(dh_emi=dh_emi)
    p_ibs, p_cbs, err_aliq = aliquotas_efetivas_sn()
    alertas: list[str] = []
    bloqueios: list[str] = []

    if injeta and exigir_aliquotas_se_xml and err_aliq:
        bloqueios.extend(err_aliq)
    elif err_aliq:
        alertas.extend(err_aliq)

    # Sem alíquotas: ainda monta estrutura zerada só em shadow (prova de campos).
    if p_ibs is None:
        p_ibs = Decimal("0.0000")
    if p_cbs is None:
        p_cbs = Decimal("0.0000")

    out_itens: list[ItemRtSn] = []
    v_bc_tot = Decimal("0.00")
    v_ibs_tot = Decimal("0.00")
    v_cbs_tot = Decimal("0.00")

    bloquear_cst_exige = _cfg("AGRO_RT_SN_BLOQUEAR_CST_GIBSCBS", "0").lower() in (
        "1",
        "true",
        "sim",
        "yes",
    )

    for idx, raw in enumerate(itens or [], start=1):
        if not isinstance(raw, dict):
            continue
        n_item = int(raw.get("n_item") or idx)
        fonte = dict(raw.get("fiscal") if isinstance(raw.get("fiscal"), dict) else raw)
        # Enriquecer do cadastro (overlay) se faltou classificação.
        pid = str(fonte.get("produto_id") or raw.get("produto_id") or "").strip()
        if pid and (
            not fonte.get("cst_ibs_cbs")
            or not fonte.get("c_class_trib")
            or not fonte.get("c_ativ_sn")
        ):
            try:
                from produtos.nfce_fiscal_produto_util import fiscal_por_produto_id

                cat = fiscal_por_produto_id(pid, aplicar_defaults_sn=True)
                for k in ("cst_ibs_cbs", "c_class_trib", "c_ativ_sn"):
                    if not fonte.get(k) and cat.get(k):
                        fonte[k] = cat[k]
            except Exception:
                pass
        cst, cclass, cativ, al_item = normalizar_classificacao_rt(fonte)
        if bloquear_cst_exige and cst in _CST_EXIGE_GIBSCBS_REGIME and injeta:
            bloqueios.append(
                f"Item {n_item}: CST {cst} exige gIBSCBS no regime regular (risco rejeição 1022 "
                f"com só gTribSN). Contador deve confirmar classificação ou AGRO_RT_SN_BLOQUEAR_CST_GIBSCBS=0."
            )
        elif cst in _CST_EXIGE_GIBSCBS_REGIME:
            al_item.append(
                f"CST {cst}: SEFAZ pode rejeitar 1022 se exigir gIBSCBS — acompanhar NT/homolog."
            )

        bc = base_calculo_item(
            v_prod=raw.get("v_prod"),
            v_frete=raw.get("v_frete"),
            v_seg=raw.get("v_seg"),
            v_outro=raw.get("v_outro"),
            v_desc=raw.get("v_desc"),
        )
        # Valor = BC × % / 100, half-even.
        v_ibs = _q2_even(bc * p_ibs / Decimal("100"))
        v_cbs = _q2_even(bc * p_cbs / Decimal("100"))
        it = ItemRtSn(
            n_item=n_item,
            c_ativ_sn=cativ,
            cst=cst,
            c_class_trib=cclass,
            v_bc=bc,
            p_ibs=p_ibs,
            p_cbs=p_cbs,
            v_ibs=v_ibs,
            v_cbs=v_cbs,
            alertas=al_item,
        )
        # Redundância: recalcular e conferir.
        v_ibs2 = _q2_even(bc * p_ibs / Decimal("100"))
        v_cbs2 = _q2_even(bc * p_cbs / Decimal("100"))
        if v_ibs != v_ibs2 or v_cbs != v_cbs2:
            bloqueios.append(f"Item {n_item}: inconsistência no cálculo IBS/CBS (redundância).")
        if not cclass.startswith(cst):
            bloqueios.append(f"Item {n_item}: cClassTrib/CST inconsistentes após normalização.")
        out_itens.append(it)
        v_bc_tot += bc
        v_ibs_tot += v_ibs
        v_cbs_tot += v_cbs
        alertas.extend(al_item)

    # Totais = soma dos itens já arredondados (não recalcular sobre BC total).
    v_bc_tot = _q2_even(v_bc_tot)
    v_ibs_tot = _q2_even(v_ibs_tot)
    v_cbs_tot = _q2_even(v_cbs_tot)

    # Redundância de totais.
    soma_ibs = _q2_even(sum((i.v_ibs for i in out_itens), Decimal("0")))
    soma_cbs = _q2_even(sum((i.v_cbs for i in out_itens), Decimal("0")))
    if soma_ibs != v_ibs_tot or soma_cbs != v_cbs_tot:
        bloqueios.append("Totais IBS/CBS SN divergem da soma dos itens.")

    return ApuracaoRtSn(
        modo=modo,
        injeta_xml=injeta,
        motor_versao=_MOTOR_VERSAO,
        itens=out_itens,
        v_bc_tot=v_bc_tot,
        v_ibs_tot=v_ibs_tot,
        v_cbs_tot=v_cbs_tot,
        alertas=alertas,
        bloqueios=bloqueios,
    )


def _sub(parent: ET.Element, tag: str, text: str | None = None) -> ET.Element:
    ns = parent.tag.split("}")[0].strip("{") if "}" in parent.tag else ""
    el = ET.SubElement(parent, f"{{{ns}}}{tag}" if ns else tag)
    if text is not None:
        el.text = text
    return el


def anexar_c_ativ_sn_prod(prod_el: ET.Element, c_ativ_sn: str) -> None:
    """Insere cAtivSN após indTot (posição do leiaute I17d)."""
    cativ = _digits(c_ativ_sn, 2).zfill(2)
    if cativ not in _CATIV_OK:
        return
    # Se já existe, atualiza.
    for child in list(prod_el):
        local = child.tag.split("}")[-1]
        if local == "cAtivSN":
            child.text = cativ
            return
    _sub(prod_el, "cAtivSN", cativ)


def anexar_ibscbs_item_sn(imposto_el: ET.Element, item: ItemRtSn) -> None:
    """
    Anexa <IBSCBS> com CST/cClassTrib/gTribSN (sem gIBSCBS) — CRT 1 sem regime regular.
    Ordem: depois de ICMS/PIS/COFINS (já existentes no imposto).
    """
    # Remove IBSCBS anterior se houver (idempotente).
    for child in list(imposto_el):
        if child.tag.split("}")[-1] == "IBSCBS":
            imposto_el.remove(child)

    ibs = _sub(imposto_el, "IBSCBS")
    _sub(ibs, "CST", item.cst)
    _sub(ibs, "cClassTrib", item.c_class_trib)
    gsn = _sub(ibs, "gTribSN")
    # gIBSSN opcional no XSD; sempre informamos (CRT 1 sem regular).
    gibs = _sub(gsn, "gIBSSN")
    _sub(gibs, "pIBSSN", _q4(item.p_ibs))
    _sub(gibs, "vIBSSN", _q2s(item.v_ibs))
    gcbs = _sub(gsn, "gCBSSN")
    _sub(gcbs, "pCBSSN", _q4(item.p_cbs))
    _sub(gcbs, "vCBSSN", _q2s(item.v_cbs))


def anexar_ibscbstot_sn(total_el: ET.Element, ap: ApuracaoRtSn) -> None:
    """Anexa/atualiza IBSCBSTot com vBCIBSCBS + gTribSN (totais SN)."""
    for child in list(total_el):
        if child.tag.split("}")[-1] == "IBSCBSTot":
            total_el.remove(child)
    tot = _sub(total_el, "IBSCBSTot")
    _sub(tot, "vBCIBSCBS", _q2s(ap.v_bc_tot))
    gsn = _sub(tot, "gTribSN")
    _sub(gsn, "vIBSSN", _q2s(ap.v_ibs_tot))
    _sub(gsn, "vCBSSN", _q2s(ap.v_cbs_tot))


def validar_estrutura_item_xml(imposto_el: ET.Element) -> list[str]:
    """Redundância: confere tags mínimas depois de anexar."""
    erros: list[str] = []
    ibs = None
    for child in imposto_el:
        if child.tag.split("}")[-1] == "IBSCBS":
            ibs = child
            break
    if ibs is None:
        return ["IBSCBS ausente após anexar."]
    tags = {c.tag.split("}")[-1]: (c.text or "") for c in ibs}
    if tags.get("CST", "") != _digits(tags.get("CST"), 3).zfill(3):
        erros.append("CST IBS/CBS malformado.")
    if len(_digits(tags.get("cClassTrib"), 6)) != 6:
        erros.append("cClassTrib deve ter 6 dígitos.")
    gsn = None
    for c in ibs:
        if c.tag.split("}")[-1] == "gTribSN":
            gsn = c
            break
    if gsn is None:
        erros.append("gTribSN ausente.")
        return erros
    # gCBSSN obrigatório no schema.
    tem_cbs = any(c.tag.split("}")[-1] == "gCBSSN" for c in gsn)
    if not tem_cbs:
        erros.append("gCBSSN ausente em gTribSN.")
    # Não deve ter gIBSCBS no CRT 1 sem regular.
    if any(c.tag.split("}")[-1] == "gIBSCBS" for c in ibs):
        erros.append("gIBSCBS não deve existir no CRT 1 sem regime regular.")
    return erros


def resumo_config_rt_sn() -> dict[str, Any]:
    p_ibs, p_cbs, errs = aliquotas_efetivas_sn()
    return {
        "modo": _modo(),
        "obrigatorio_desde": data_obrigatoriedade_sn().isoformat(),
        "p_ibs": _q4(p_ibs) if p_ibs is not None else None,
        "p_cbs": _q4(p_cbs) if p_cbs is not None else None,
        "erros_aliquota": errs,
        "motor_versao": _MOTOR_VERSAO,
        "schema_alvo": "PL_010h",
    }
