"""Tempo de atendimento do Zap. A fila e os indicadores usam a mesma agenda."""
from datetime import datetime, time, timedelta

from django.utils import timezone

from produtos.atendimento_whatsapp_bot_config import (
    _escolha_feriado, _hm_time, carregar_bot_leve, horario_da_loja,
)


class RelogioAtendimento:
    """Uma fotografia da configuração e do horário por consulta, sem alterar mensagens."""

    def __init__(self, cfg=None, agora=None):
        self.cfg = cfg if cfg is not None else carregar_bot_leve()
        self.agora = agora or timezone.now()
        self.comercial = bool(self.cfg.get("contar_so_expediente"))
        self.compartilhado = bool(self.cfg.get("expediente_compartilhado"))
        self.pausar_som = bool(self.cfg.get("pausar_lembrete_fora"))
        self.fuso = timezone.get_current_timezone()
        self._grades = {}
        self._janelas = {}
        self._acumulado = {}

    def _turno(self, loja, dia):
        especial = _escolha_feriado(self.cfg, loja, dia)
        if especial["modo"] == "fechado":
            return None
        if especial["modo"] == "outro":
            turno = especial
        else:
            if loja not in self._grades:
                self._grades[loja] = horario_da_loja(self.cfg, loja)
            turno = self._grades[loja][str((dia.weekday() + 1) % 7)]
            if not turno["ativo"]:
                return None
        inicio = _hm_time(turno["ini"])
        fim = _hm_time(turno["fim"])
        return inicio, fim

    def _intervalos(self, loja, dia):
        # Cortar na meia-noite permite aplicar o feriado da data seguinte.
        if _escolha_feriado(self.cfg, loja, dia)["modo"] == "aberto":
            anterior = self._turno(loja, dia - timedelta(days=1))
            if anterior and anterior[0] > anterior[1]:
                yield time.min, anterior[1]
        turno = self._turno(loja, dia)
        if turno:
            inicio, fim = turno
            yield inicio, None if inicio > fim else fim

    def _janelas_dia(self, area, dia):
        chave = (area, dia)
        if chave not in self._janelas:
            lojas = ("centro", "vila") if area == "ambas" else (area,)
            intervalos = []
            for loja in lojas:
                for ini, fim in self._intervalos(loja, dia):
                    a = datetime.combine(dia, ini, self.fuso)
                    b = datetime.combine(dia, fim, self.fuso) if fim is not None else datetime.combine(
                        dia + timedelta(days=1), time.min, self.fuso
                    )
                    if a < b:
                        intervalos.append((a, b))
            # Hora em que as duas lojas estão abertas conta uma única vez.
            uniao = []
            for a, b in sorted(intervalos):
                if uniao and a <= uniao[-1][1]:
                    uniao[-1] = (uniao[-1][0], max(b, uniao[-1][1]))
                else:
                    uniao.append((a, b))
            self._janelas[chave] = uniao
        return self._janelas[chave]

    def _area(self, loja):
        if self.compartilhado:
            return "ambas"
        return "vila" if loja == "vila" else "centro"

    def aberto(self, loja):
        agora = timezone.localtime(self.agora, self.fuso)
        return any(a <= agora < b for a, b in self._janelas_dia(self._area(loja), agora.date()))

    def _ate(self, area, instante):
        # Prefixo em segundos úteis a partir de uma meia-noite de referência.
        # Cada dia completo é calculado só uma vez, mesmo com muitas conversas.
        dia = instante.date()
        if area not in self._acumulado:
            hoje = timezone.localtime(self.agora, self.fuso).date()
            self._acumulado[area] = {hoje: 0}
        totais = self._acumulado[area]
        if dia not in totais:
            borda = min(totais) if dia < min(totais) else max(totais)
            passo = timedelta(days=1 if borda < dia else -1)
            while borda != dia:
                proxima = borda + passo
                janelas = self._janelas_dia(area, min(borda, proxima))
                duracao = sum((b - a).total_seconds() for a, b in janelas)
                totais[proxima] = totais[borda] + passo.days * duracao
                borda = proxima
        return totais[dia] + sum(
            (min(b, instante) - a).total_seconds()
            for a, b in self._janelas_dia(area, dia) if instante > a
        )

    def segundos(self, loja, inicio, fim=None):
        fim = fim or self.agora
        if not inicio or fim <= inicio:
            return 0
        if not self.comercial:
            return (fim - inicio).total_seconds()
        area = self._area(loja)
        inicio = timezone.localtime(inicio, self.fuso)
        fim = timezone.localtime(fim, self.fuso)
        if inicio.date() == fim.date():
            return sum(
                (min(fim, b) - max(inicio, a)).total_seconds()
                for a, b in self._janelas_dia(area, inicio.date()) if a < fim and b > inicio
            )
        return max(0, self._ate(area, fim) - self._ate(area, inicio))
