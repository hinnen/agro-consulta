"""Configuração do bot WhatsApp — Postgres (multi-PC). Chave default = esta loja; outras depois."""
from __future__ import annotations

import copy
import re
from datetime import datetime, time, timedelta

from django.db import transaction
from django.utils import timezone

CHAVE_DEFAULT = "default"

# 0=Dom … 6=Sáb (igual JS getDay).
LINK_CENTRO = "https://sistvale.com.br/centro"
_LINHAS_HORARIO = "• Hoje: {horarioatual}\n• Próximo dia: {horariodiaseguinte}"
TOM_AVISO_NORMAL = (
    "Olá! 👋 Você falou com a GM Agro Mais da {loja}.\n"
    "\n"
    "🔔 Agora estamos fora do horário de atendimento.\n"
    "\n"
    "🕒 *Horário*\n"
    f"{_LINHAS_HORARIO}\n"
    "\n"
    "💬 Pode deixar seu pedido ou sua dúvida aqui. A gente responde quando voltar!"
)
TOM_AVISO_ANTES = TOM_AVISO_NORMAL
TOM_AVISO_VILA_CENTRO = (
    "Olá! 👋 Você falou com a GM Agro Mais da {loja}.\n"
    "\n"
    "🔔 A Vila está fechada agora. O Centro ainda atende hoje, até às {fecha}.\n"
    "\n"
    "🕒 *Horário*\n"
    f"{_LINHAS_HORARIO}\n"
    "\n"
    "💬 Pode deixar seu pedido ou sua dúvida aqui. A gente responde quando voltar.\n"
    "\n"
    f"📍 Como chegar no Centro: {LINK_CENTRO}"
)
# Textos da versão com {horarios}. Na tela e no envio voltam ao padrão com variáveis.
_TOM_BLOCO_ANTIGO = TOM_AVISO_NORMAL.replace(_LINHAS_HORARIO, "{horarios}")
_TOM_VILA_ANTIGO = TOM_AVISO_VILA_CENTRO.replace(_LINHAS_HORARIO, "{horarios}")


def _grade_horario(ativos: dict[int, tuple[str, str]]) -> dict:
    out: dict = {}
    for d in range(7):
        if d in ativos:
            ini, fim = ativos[d]
            out[str(d)] = {"ativo": True, "ini": ini, "fim": fim}
        else:
            out[str(d)] = {"ativo": False, "ini": "08:00", "fim": "18:00"}
    return out


# Vila: seg–sáb 08:00–18:00, domingo fechado.
HORARIO_VILA = _grade_horario({d: ("08:00", "18:00") for d in range(1, 7)})
# Centro: seg–sex 08:00–19:00, sábado 08:00–17:00, domingo 09:00–13:00.
HORARIO_CENTRO = _grade_horario(
    {
        0: ("09:00", "13:00"),
        1: ("08:00", "19:00"),
        2: ("08:00", "19:00"),
        3: ("08:00", "19:00"),
        4: ("08:00", "19:00"),
        5: ("08:00", "19:00"),
        6: ("08:00", "17:00"),
    }
)

# Datas que se repetem todo ano. O padrão de cada uma é aberto.
_FERIADOS_FIXOS = (
    (1, 1, "Feriado nacional", "Confraternização Universal"),
    (4, 21, "Feriado nacional", "Tiradentes"),
    (5, 1, "Feriado nacional", "Dia do Trabalhador"),
    (6, 23, "Feriado municipal", "Aniversário de Jacupiranga"),
    (7, 9, "Feriado estadual", "Data Magna do Estado de São Paulo"),
    (9, 7, "Feriado nacional", "Independência do Brasil"),
    (10, 12, "Feriado nacional", "Nossa Senhora Aparecida"),
    (11, 2, "Feriado nacional", "Finados"),
    (11, 15, "Feriado nacional", "Proclamação da República"),
    (11, 20, "Feriado estadual", "Dia da Consciência Negra"),
    (12, 8, "Feriado municipal", "Nossa Senhora da Conceição"),
    (12, 25, "Feriado nacional", "Natal"),
)
# Decreto 2.444, de 19/11/2025, só o calendário de 2026.
# Ponte e ponto facultativo desse decreto não são inventados em outro ano.
_PONTOS_SO_2026 = (
    ("2026-01-02", "Ponto facultativo", "Ponte Ano Novo"),
    ("2026-02-16", "Ponto facultativo", "Ponte de Carnaval"),
    ("2026-02-17", "Ponto facultativo", "Carnaval"),
    ("2026-02-18", "Ponto facultativo", "Cinzas"),
    ("2026-04-20", "Ponto facultativo", "Ponte de Tiradentes"),
    ("2026-06-05", "Ponto facultativo", "Ponte de Corpus Christi"),
    ("2026-06-22", "Ponto facultativo", "Ponte do aniversário do município"),
    ("2026-07-10", "Ponto facultativo", "Ponte da Data Magna"),
    ("2026-10-28", "Ponto facultativo", "Dia do Servidor Público"),
    ("2026-12-07", "Ponto facultativo", "Ponte de Nossa Senhora da Conceição"),
)


def _pascoa(ano: int):
    """Domingo de Páscoa, calendário gregoriano."""
    a = ano % 19
    b = ano // 100
    c = ano % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    ell = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * ell) // 451
    mes = (h + ell - 7 * m + 114) // 31
    dia = ((h + ell - 7 * m + 114) % 31) + 1
    return datetime(ano, mes, dia)


def feriados_do_ano(ano: int) -> list[tuple[str, str, str]]:
    """Fixos, Paixão e Corpus Christi. Em 2026, também o decreto daquele ano."""
    por_data: dict[str, tuple[str, str, str]] = {}

    def add(iso: str, tipo: str, nome: str) -> None:
        por_data.setdefault(iso, (iso, tipo, nome))

    for mes, dia, tipo, nome in _FERIADOS_FIXOS:
        add(f"{int(ano):04d}-{int(mes):02d}-{int(dia):02d}", tipo, nome)
    pascoa = _pascoa(int(ano))
    add((pascoa - timedelta(days=2)).date().isoformat(), "Feriado nacional", "Paixão de Cristo")
    add((pascoa + timedelta(days=60)).date().isoformat(), "Ponto facultativo", "Corpus Christi")
    if int(ano) == 2026:
        for iso, tipo, nome in _PONTOS_SO_2026:
            add(iso, tipo, nome)
    return [por_data[chave] for chave in sorted(por_data)]


def anos_na_tela(agora: datetime | None = None) -> list[int]:
    """Ano corrente. Em dezembro, também o seguinte."""
    momento = agora or datetime.now()
    ano = int(momento.year)
    if int(momento.month) >= 12:
        return [ano, ano + 1]
    return [ano]


def calendario_feriados(agora: datetime | None = None) -> list[tuple[str, str, str]]:
    itens: list[tuple[str, str, str]] = []
    for ano in anos_na_tela(agora):
        itens.extend(feriados_do_ano(ano))
    itens.sort(key=lambda item: item[0])
    return itens


def _eh_data_catalogo(iso: str) -> bool:
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", str(iso or ""))
    if not m:
        return False
    ano = int(m.group(1))
    if ano < 2000 or ano > 2100:
        return False
    return any(item[0] == iso for item in feriados_do_ano(ano))


FERIADOS_2026 = tuple(feriados_do_ano(2026))

# Textos atuais da GM Agro — viram o padrão se o campo ficar vazio.
BOT_DEFAULT: dict = {
    "bot_ligado": True,
    "nome_empresa": "GM Agro",
    # Nome que o Zap da loja usa ao enviar (pushName). Não é nome de cliente.
    "nome_zap_loja": "",
    "atraso_resposta_seg": 2,
    "atraso_entre_msgs_seg": 2,
    # Poll da ponte: saída loja→cliente (entrada do cliente = socket, na hora)
    "poll_saida_seg": 10,
    # Sync em massa agenda+fotos (1×/dia no PC da ponte, após este horário)
    "sync_agenda_fotos_hora": "00:00",
    "horario_ativo": True,
    "horario_ini": "08:00",
    "horario_fim": "18:00",
    "horario_dias": [1, 2, 3, 4, 5, 6],
    # Legado: um horário só. No ensaio ele é o da Vila. O aviso usa o mapa de cada loja.
    "horario_por_dia": copy.deepcopy(HORARIO_VILA),
    "horario_por_dia_vila": copy.deepcopy(HORARIO_VILA),
    "horario_por_dia_centro": copy.deepcopy(HORARIO_CENTRO),
    # Escolha por data. Vazio = aberto no horário do dia da semana. Não fecha sozinho.
    "feriados_centro": {},
    "feriados_vila": {},
    "msg_fora_horario": TOM_AVISO_NORMAL,
    "msg_fora_horario_centro": "",
    "msg_fora_horario_vila": "",
    "msg_antes_abrir_centro": "",
    "msg_antes_abrir_vila": "",
    "msg_vila_centro_aberto": "",
    "ainda_atende_fora": False,
    "aviso_fora_ligado": True,
    "aviso_fora_minutos": 60,
    "aviso_fora_uma_vez": False,
    "aviso_fora_so_texto": False,
    "separar_lojas": True,
    "fila_atencao_min": 5,
    "fila_apoio_min": 10,
    "contar_so_expediente": False,
    "expediente_compartilhado": False,
    "pausar_lembrete_fora": False,
    "enviar_boas_vindas": True,
    "msg_boas_vindas": "Olá! Bem-vindo à *{empresa}*.",
    "saudacao_so_primeira_do_dia": False,
    "saudacao_nao_repetir_hoje": False,
    "saudacao_so_em_horario": False,
    "saudacao_atraso_seg": 0,
    "saudacao_depois_menu": True,
    "saudacao_midia_url": "",
    "arquivo_auto_ligado": False,
    "arquivo_auto_horas_silencio": 24,
    "arquivo_auto_apos_ok_horas": 12,
    "arquivo_auto_nunca_com_nao_lidas": True,
    "nome_fontes": "cadastro,agenda,perfil,telefone",
    "ordem": "fiado_depois_loja",
    "msg_menu": (
        "Olá! Você quer falar com qual loja?\n\n"
        "1 — Centro (Jacupiranga)\n"
        "2 — Vila Elias\n\n"
        "Responda *1* ou *2*.\n\n"
        "Para ver o fiado em aberto, escreva *fiado*."
    ),
    "msg_pedir_de_novo": (
        "Responda *1* para o Centro ou *2* para a Vila Elias. Para o fiado, escreva *fiado*."
    ),
    # Vazio = o texto padrão que vai junto dos botões. O menu de 1 e 2 fica acima.
    "msg_botoes_loja": "",
    "repetir_menu": True,
    "loja1_id": "centro",
    "loja1_rotulo": "Centro (Jacupiranga)",
    "loja1_palavras": "1, centro, loja centro, jacupiranga, c",
    "msg_ok_loja1": "Certo! Você está falando com a loja do *Centro*. Em breve alguém atende por aqui.",
    "loja2_id": "vila",
    "loja2_rotulo": "Vila Elias",
    "loja2_palavras": "2, vila, vila elias, loja vila, v",
    "zap_tel_centro": "",
    "zap_tel_vila": "",
    "msg_ok_loja2": "Certo! Você está falando com a loja da *Vila Elias*. Em breve alguém atende por aqui.",
    "fiado_ligado": True,
    "fiado_palavras": (
        "fiado, meu fiado, saldo, saldo fiado, consulta fiado, consultar fiado, "
        "quanto eu devo, quanto devo, o que eu devo, divida, minha divida"
    ),
    "fiado_max_parcelas": 8,
    "msg_fiado_aberto": (
        "*Fiado em aberto*\n\n"
        "Olá, {nome}.\n"
        "Total: *{total}*\n\n"
        "{linhas}\n\n"
        "Para pagar, passe na loja."
    ),
    "msg_fiado_vazio": "Olá, {nome}. Você *não* tem fiado em aberto neste cadastro.",
    "msg_fiado_sem_cadastro": (
        "Não achamos cadastro com este WhatsApp.\n"
        "Confira se o número na loja é o mesmo deste celular."
    ),
    "msg_fiado_varios": (
        "Encontramos mais de um cadastro com este WhatsApp. "
        "Fale com a loja (responda *1* ou *2*) para conferir o fiado."
    ),
    "fiado_manda_menu": True,
    "ausencia_ligada": True,
    "msg_ausencia": "No momento a loja está ocupada. Já já alguém responde por aqui.",
    # Transferência Centro↔Vila: avisar o cliente no Zap (desligável no Bot)
    "xfer_avisar_cliente": True,
    # Centro/Vila: vazio = as duas usam o horário e os textos de cima (o que já está salvo).
    "por_loja": {},
}

# Recursos extras (pacote WA-REC-OFF) — importados e mesclados; todos False.
from produtos.atendimento_whatsapp_recursos import RECURSO_IDS, RECURSOS_DEFAULT  # noqa: E402

BOT_DEFAULT.update(copy.deepcopy(RECURSOS_DEFAULT))

OPCOES_EXPEDIENTE = ("contar_so_expediente", "expediente_compartilhado", "pausar_lembrete_fora")
BOOL_KEYS = OPCOES_EXPEDIENTE + (
    "bot_ligado",
    "horario_ativo",
    "ainda_atende_fora",
    "aviso_fora_ligado",
    "aviso_fora_uma_vez",
    "aviso_fora_so_texto",
    "separar_lojas",
    "enviar_boas_vindas",
    "saudacao_so_primeira_do_dia",
    "saudacao_nao_repetir_hoje",
    "saudacao_so_em_horario",
    "saudacao_depois_menu",
    "arquivo_auto_ligado",
    "arquivo_auto_nunca_com_nao_lidas",
    "repetir_menu",
    "fiado_ligado",
    "fiado_manda_menu",
    "ausencia_ligada",
    "xfer_avisar_cliente",
) + tuple(RECURSO_IDS)

# O que muda o atendimento de cada loja. O resto (ligar o bot, atraso, arquivo, nome) é do número.
LOJAS_CFG = ("centro", "vila")
CHAVES_POR_LOJA = (
    "horario_ativo",
    "horario_por_dia",
    "horario_ini",
    "horario_fim",
    "horario_dias",
    "msg_fora_horario",
    "ainda_atende_fora",
    "aviso_fora_ligado",
    "aviso_fora_minutos",
    "aviso_fora_uma_vez",
    "aviso_fora_so_texto",
    "ausencia_ligada",
    "msg_ausencia",
    "msg_horario_loja",
    "msg_comprovante_venda",
    "msg_entrega_saiu",
    "msg_entrega_caminho",
    "msg_entrega_chegou",
    "msg_lista_espera",
)
_BOOL_POR_LOJA = (
    "horario_ativo",
    "ainda_atende_fora",
    "aviso_fora_ligado",
    "aviso_fora_uma_vez",
    "aviso_fora_so_texto",
    "ausencia_ligada",
)
_TEXTO_POR_LOJA = (
    "msg_fora_horario",
    "msg_ausencia",
    "msg_horario_loja",
    "msg_comprovante_venda",
    "msg_entrega_saiu",
    "msg_entrega_caminho",
    "msg_entrega_chegou",
    "msg_lista_espera",
)


def _as_bool(v, default: bool = False) -> bool:
    if isinstance(v, bool):
        return v
    if v is None:
        return default
    if isinstance(v, (int, float)):
        return v != 0
    s = str(v).strip().lower()
    if s in ("0", "false", "off", "nao", "não", "n", "no", ""):
        return False
    if s in ("1", "true", "on", "sim", "s", "yes"):
        return True
    return default


def cfg_flag(cfg: dict | None, key: str, default: bool | None = None) -> bool:
    if default is None:
        default = bool(BOT_DEFAULT.get(key, False))
    if not cfg or not isinstance(cfg, dict):
        return default
    if key not in cfg:
        return default
    return _as_bool(cfg.get(key), default)


def _parse_hm_str(s, default: str = "08:00") -> str:
    raw = str(s or default).strip()
    parts = raw.split(":")
    try:
        hh = max(0, min(23, int(parts[0])))
        mm = max(0, min(59, int(parts[1] if len(parts) > 1 else 0)))
        return f"{hh:02d}:{mm:02d}"
    except (TypeError, ValueError):
        return default


def _hm_time(s: str) -> time:
    parts = str(s or "08:00").strip().split(":")
    try:
        return time(int(parts[0]), int(parts[1] if len(parts) > 1 else 0))
    except (TypeError, ValueError):
        return time(8, 0)


def normalizar_horario_por_dia(cfg: dict | None, padrao: dict | None = None) -> dict:
    """Mapa 0–6 → {ativo, ini, fim}. Monta a partir do legado se faltar."""
    c = cfg if isinstance(cfg, dict) else {}
    base_padrao = padrao if isinstance(padrao, dict) and padrao else (BOT_DEFAULT.get("horario_por_dia") or {})
    padrao = base_padrao
    raw = c.get("horario_por_dia")
    if not isinstance(raw, dict) or not raw:
        ini = _parse_hm_str(c.get("horario_ini"), "08:00")
        fim = _parse_hm_str(c.get("horario_fim"), "18:00")
        dias = c.get("horario_dias") or []
        if not isinstance(dias, list):
            dias = []
        dias_set = {int(d) for d in dias if str(d).isdigit() and 0 <= int(d) <= 6}
        out: dict = {}
        for d in range(7):
            out[str(d)] = {"ativo": d in dias_set, "ini": ini, "fim": fim}
        return out
    out = {}
    for d in range(7):
        k = str(d)
        base = padrao.get(k) or {"ativo": d != 0, "ini": "08:00", "fim": "18:00"}
        item = raw.get(k)
        if item is None:
            item = raw.get(d)
        if not isinstance(item, dict):
            item = {}
        out[k] = {
            "ativo": _as_bool(item.get("ativo"), bool(base.get("ativo"))),
            "ini": _parse_hm_str(item.get("ini"), str(base.get("ini") or "08:00")),
            "fim": _parse_hm_str(item.get("fim"), str(base.get("fim") or "18:00")),
        }
    return out


def _espelhar_horario_legado(limpo: dict) -> None:
    """Mantém horario_ini/fim/dias alinhados (compatível com código antigo)."""
    hpd = limpo.get("horario_por_dia") or {}
    if not isinstance(hpd, dict):
        hpd = {}
    ativos: list[int] = []
    for d in range(7):
        item = hpd.get(str(d)) or {}
        if isinstance(item, dict) and item.get("ativo"):
            ativos.append(d)
    limpo["horario_dias"] = ativos
    if ativos:
        first = hpd.get(str(ativos[0])) or {}
        limpo["horario_ini"] = _parse_hm_str(first.get("ini"), "08:00")
        limpo["horario_fim"] = _parse_hm_str(first.get("fim"), "18:00")
    else:
        limpo["horario_ini"] = "08:00"
        limpo["horario_fim"] = "18:00"


def _sanear_bloco_loja(bloco: dict, fallback: dict) -> dict:
    tmp = {k: copy.deepcopy(fallback.get(k)) for k in CHAVES_POR_LOJA}
    for k, v in bloco.items():
        if k in tmp:
            tmp[k] = v
    for k in _BOOL_POR_LOJA:
        tmp[k] = _as_bool(tmp.get(k), bool(fallback.get(k, BOT_DEFAULT.get(k, False))))
    tmp["horario_por_dia"] = normalizar_horario_por_dia(tmp)
    _espelhar_horario_legado(tmp)
    try:
        tmp["aviso_fora_minutos"] = max(0, min(1440, int(tmp.get("aviso_fora_minutos") or 0)))
    except (TypeError, ValueError):
        tmp["aviso_fora_minutos"] = int(fallback.get("aviso_fora_minutos") or 60)
    for k in _TEXTO_POR_LOJA:
        tmp[k] = str(tmp.get(k) if tmp.get(k) is not None else "")[:2000]
    return {k: tmp[k] for k in CHAVES_POR_LOJA}


def _normalizar_por_loja(out: dict) -> None:
    raw = out.get("por_loja")
    if not isinstance(raw, dict):
        out["por_loja"] = {}
        return
    limpo: dict = {}
    for loja in LOJAS_CFG:
        bloco = raw.get(loja)
        if isinstance(bloco, dict) and bloco:
            limpo[loja] = _sanear_bloco_loja(bloco, out)
    out["por_loja"] = limpo


def juntar_por_loja(prev, incoming):
    """None = mantém o que já está. {} = limpa (voltar ao padrão). Loja citada troca só ela."""
    base: dict = {}
    if isinstance(prev, dict):
        for loja in LOJAS_CFG:
            bloco = prev.get(loja)
            if isinstance(bloco, dict) and bloco:
                base[loja] = copy.deepcopy(bloco)
    if incoming is None:
        return base
    if not isinstance(incoming, dict) or not incoming:
        return {} if isinstance(incoming, dict) else base
    for loja in LOJAS_CFG:
        if loja not in incoming:
            continue
        bloco = incoming.get(loja)
        if isinstance(bloco, dict) and bloco:
            base[loja] = bloco
        else:
            base.pop(loja, None)
    return base


def cfg_da_loja(cfg: dict | None, loja_id: str | None) -> dict:
    """Horário e textos da loja. Sem bloco salvo, devolve o padrão do número (as duas iguais)."""
    c = cfg if isinstance(cfg, dict) else {}
    lid = str(loja_id or "").strip().lower()
    if lid not in LOJAS_CFG:
        return c
    raw = c.get("por_loja")
    bloco = raw.get(lid) if isinstance(raw, dict) else None
    if not isinstance(bloco, dict) or not bloco:
        return c
    out = dict(c)
    for k in CHAVES_POR_LOJA:
        if k in bloco and bloco.get(k) is not None:
            out[k] = bloco[k]
    return out


def _normalizar_feriados(raw) -> dict:
    """Só grava Fechado ou Outro horário. Aberto não precisa estar salvo."""
    if not isinstance(raw, dict):
        return {}
    out: dict = {}
    for chave, item in raw.items():
        dia = str(chave or "")
        if not _eh_data_catalogo(dia) or not isinstance(item, dict):
            continue
        modo = str(item.get("modo") or "aberto").strip().lower()
        if modo == "fechado":
            out[dia] = {"modo": "fechado"}
        elif modo == "outro":
            out[dia] = {
                "modo": "outro",
                "ini": _parse_hm_str(item.get("ini"), "08:00"),
                "fim": _parse_hm_str(item.get("fim"), "18:00"),
            }
    return out


def _combinar_feriados(anterior, enviado, datas_tela: set[str]) -> dict:
    """A tela manda o ano visível. Escolha de data que não está na tela continua salva."""
    prev = _normalizar_feriados(anterior)
    novo = _normalizar_feriados(enviado)
    tela = {str(dia) for dia in datas_tela}
    out = {dia: item for dia, item in prev.items() if dia not in tela}
    for dia, item in novo.items():
        if dia in tela:
            out[dia] = item
    return out


def _merge(base: dict, extra: dict | None) -> dict:
    out = copy.deepcopy(base)
    extra_hpd = None
    if extra and isinstance(extra, dict):
        extra_hpd = extra.get("horario_por_dia")
        for k, v in extra.items():
            if k in out:
                out[k] = v
    for k in BOOL_KEYS:
        out[k] = _as_bool(out.get(k), bool(BOT_DEFAULT.get(k, False)))
    if isinstance(extra_hpd, dict) and extra_hpd:
        out["horario_por_dia"] = normalizar_horario_por_dia(out)
    else:
        # Config antiga: só ini/fim/dias → monta por dia
        out["horario_por_dia"] = normalizar_horario_por_dia(
            {
                "horario_ini": out.get("horario_ini"),
                "horario_fim": out.get("horario_fim"),
                "horario_dias": out.get("horario_dias"),
                "horario_por_dia": None,
            }
        )
    _espelhar_horario_legado(out)
    _normalizar_por_loja(out)
    _aplicar_horarios_lojas(out, extra if isinstance(extra, dict) else None)
    out["feriados_centro"] = _normalizar_feriados(out.get("feriados_centro"))
    out["feriados_vila"] = _normalizar_feriados(out.get("feriados_vila"))
    return out


def _mapa_horario(raw, padrao: dict) -> dict:
    if isinstance(raw, dict) and raw:
        return normalizar_horario_por_dia({"horario_por_dia": raw}, padrao=padrao)
    return normalizar_horario_por_dia({"horario_por_dia": padrao}, padrao=padrao)


def _mapa_horario_loja(extra: dict, out: dict, chave: str, loja: str, padrao: dict, *, legado: bool) -> dict:
    """Mapa novo da tela. Se a loja ainda não salvou esse mapa, usa o horário que ela já tinha."""
    raw = extra.get(chave)
    if isinstance(raw, dict) and raw:
        return _mapa_horario(raw, padrao)
    por = out.get("por_loja") if isinstance(out.get("por_loja"), dict) else {}
    bloco = por.get(loja) if isinstance(por, dict) else None
    if isinstance(bloco, dict) and isinstance(bloco.get("horario_por_dia"), dict) and bloco.get("horario_por_dia"):
        return _mapa_horario(bloco["horario_por_dia"], padrao)
    if legado:
        return normalizar_horario_por_dia(out, padrao=padrao)
    return _mapa_horario(padrao, padrao)


def _aplicar_horarios_lojas(out: dict, extra: dict | None) -> None:
    """Cada loja tem o seu horário. O mapa único já salvo continua sendo o da Vila."""
    extra = extra if isinstance(extra, dict) else {}
    out["horario_por_dia_vila"] = _mapa_horario_loja(
        extra, out, "horario_por_dia_vila", "vila", HORARIO_VILA, legado=True
    )
    out["horario_por_dia_centro"] = _mapa_horario_loja(
        extra, out, "horario_por_dia_centro", "centro", HORARIO_CENTRO, legado=False
    )


def carregar_bot(*, chave: str = CHAVE_DEFAULT) -> dict:
    from produtos.models import WhatsAppBotConfigAgro

    obj, _ = WhatsAppBotConfigAgro.objects.get_or_create(chave=(chave or CHAVE_DEFAULT)[:32])
    return _merge(BOT_DEFAULT, obj.dados if isinstance(obj.dados, dict) else {})


def carregar_bot_leve(*, chave: str = CHAVE_DEFAULT, ttl_seg: float = 20.0) -> dict:
    """Cache curto p/ poll da ponte — evita get_or_create a cada 5–10s no mesmo worker."""
    import time

    k = (chave or CHAVE_DEFAULT)[:32]
    cache = getattr(carregar_bot_leve, "_cache", None)
    if not isinstance(cache, dict):
        cache = {}
        carregar_bot_leve._cache = cache  # type: ignore[attr-defined]
    agora = time.monotonic()
    hit = cache.get(k)
    if hit and (agora - float(hit.get("t") or 0)) < float(ttl_seg or 20):
        return dict(hit["dados"])
    dados = carregar_bot(chave=k)
    cache[k] = {"t": agora, "dados": dados}
    return dict(dados)


CAMPOS_FILA = ("fila_atencao_min", "fila_apoio_min")


def validar_tempos_fila(dados: dict) -> dict:
    if not isinstance(dados, dict):
        raise ValueError("Informe os dois tempos da fila.")
    atencao, apoio = (dados.get(k) for k in CAMPOS_FILA)
    if any(type(n) is not int or not 1 <= n <= 1440 for n in (atencao, apoio)):
        raise ValueError("Use minutos inteiros de 1 a 1440.")
    if apoio <= atencao:
        raise ValueError("O tempo de apoio precisa ser maior que o de atenção.")
    return {"fila_atencao_min": atencao, "fila_apoio_min": apoio}


def _opcoes_expediente(dados: dict) -> dict:
    opcoes = {k: dados[k] for k in OPCOES_EXPEDIENTE if k in dados}
    if any(type(v) is not bool for v in opcoes.values()):
        raise ValueError("Opção de expediente inválida.")
    return opcoes


def salvar_tempos_fila(dados: dict, *, usuario: str = "") -> dict:
    """Salvar só os tempos não deve regravar horários, permissões ou textos."""
    from produtos.models import WhatsAppBotConfigAgro

    if not isinstance(dados, dict):
        raise ValueError("Ajustes de atendimento inválidos.")
    tempos = _opcoes_expediente(dados)
    if not tempos or any(k in dados for k in CAMPOS_FILA):
        tempos.update(validar_tempos_fila(dados))
    with transaction.atomic():
        obj, _ = WhatsAppBotConfigAgro.objects.select_for_update().get_or_create(chave=CHAVE_DEFAULT)
        obj.dados = {**(obj.dados or {}), **tempos}
        obj.atualizado_por = usuario[:120]
        obj.save()
    getattr(carregar_bot_leve, "_cache", {}).pop(CHAVE_DEFAULT, None)
    return _merge(BOT_DEFAULT, obj.dados)


@transaction.atomic
def salvar_bot(dados: dict, *, chave: str = CHAVE_DEFAULT, usuario: str = "") -> dict:
    from produtos.models import WhatsAppBotConfigAgro

    obj, _ = WhatsAppBotConfigAgro.objects.select_for_update().get_or_create(chave=(chave or CHAVE_DEFAULT)[:32])
    prev_dados = obj.dados if isinstance(obj.dados, dict) else {}
    pacote = dict(dados) if isinstance(dados, dict) else {}
    # Telas antigas e salvamentos de outras abas podem omitir os tempos.
    _opcoes_expediente(pacote)
    for k in CAMPOS_FILA + OPCOES_EXPEDIENTE:
        pacote.setdefault(k, prev_dados.get(k, BOT_DEFAULT[k]))
    validar_tempos_fila(pacote)
    if "por_loja" in pacote:
        pacote["por_loja"] = juntar_por_loja(prev_dados.get("por_loja"), pacote.get("por_loja"))
    else:
        pacote["por_loja"] = juntar_por_loja(prev_dados.get("por_loja"), None)
    limpo = _merge(BOT_DEFAULT, pacote)
    try:
        limpo["atraso_resposta_seg"] = max(0, min(120, int(limpo.get("atraso_resposta_seg") or 0)))
    except (TypeError, ValueError):
        limpo["atraso_resposta_seg"] = 1
    try:
        limpo["atraso_entre_msgs_seg"] = max(0, min(60, int(limpo.get("atraso_entre_msgs_seg") or 0)))
    except (TypeError, ValueError):
        limpo["atraso_entre_msgs_seg"] = 1
    try:
        limpo["poll_saida_seg"] = max(8, min(30, int(limpo.get("poll_saida_seg") or 10)))
    except (TypeError, ValueError):
        limpo["poll_saida_seg"] = 10
    sh = str(limpo.get("sync_agenda_fotos_hora") or "00:00").strip()
    if len(sh) == 5 and sh[2] == ":" and sh[:2].isdigit() and sh[3:].isdigit():
        hh, mm = int(sh[:2]), int(sh[3:])
        if 0 <= hh <= 23 and 0 <= mm <= 59:
            limpo["sync_agenda_fotos_hora"] = f"{hh:02d}:{mm:02d}"
        else:
            limpo["sync_agenda_fotos_hora"] = "00:00"
    else:
        limpo["sync_agenda_fotos_hora"] = "00:00"
    try:
        limpo["saudacao_atraso_seg"] = max(0, min(120, int(limpo.get("saudacao_atraso_seg") or 0)))
    except (TypeError, ValueError):
        limpo["saudacao_atraso_seg"] = 0
    try:
        limpo["arquivo_auto_horas_silencio"] = max(1, min(720, int(limpo.get("arquivo_auto_horas_silencio") or 24)))
    except (TypeError, ValueError):
        limpo["arquivo_auto_horas_silencio"] = 24
    try:
        limpo["arquivo_auto_apos_ok_horas"] = max(1, min(720, int(limpo.get("arquivo_auto_apos_ok_horas") or 12)))
    except (TypeError, ValueError):
        limpo["arquivo_auto_apos_ok_horas"] = 12
    limpo["saudacao_midia_url"] = str(limpo.get("saudacao_midia_url") or "").strip()[:500]
    try:
        limpo["aviso_fora_minutos"] = max(0, min(1440, int(limpo.get("aviso_fora_minutos") or 0)))
    except (TypeError, ValueError):
        limpo["aviso_fora_minutos"] = 60
    try:
        limpo["fiado_max_parcelas"] = max(1, min(20, int(limpo.get("fiado_max_parcelas") or 8)))
    except (TypeError, ValueError):
        limpo["fiado_max_parcelas"] = 8
    dias = limpo.get("horario_dias") or []
    if not isinstance(dias, list):
        dias = []
    limpo["horario_dias"] = sorted({int(d) for d in dias if str(d).isdigit() and 0 <= int(d) <= 6})
    limpo["horario_por_dia"] = normalizar_horario_por_dia(limpo)
    _espelhar_horario_legado(limpo)
    fontes = []
    for p in str(limpo.get("nome_fontes") or "").replace(";", ",").split(","):
        k = p.strip().lower()
        if k in ("cadastro", "agenda", "perfil", "telefone") and k not in fontes:
            fontes.append(k)
    for k in ("cadastro", "agenda", "perfil", "telefone"):
        if k not in fontes:
            fontes.append(k)
    limpo["nome_fontes"] = ",".join(fontes)
    limpo["pix_chave"] = str(limpo.get("pix_chave") or "").strip()[:200]
    limpo["pix_titular"] = str(limpo.get("pix_titular") or "").strip()[:120]
    limpo["pix_palavras"] = str(limpo.get("pix_palavras") or "").strip()[:400]
    # Template Pix sujo (ex.: {1399…} colado) → volta ao padrão limpo
    tpl_pix = str(limpo.get("msg_pix_chave") or "")
    probe = (
        tpl_pix.replace("{chave}", "x")
        .replace("{titular}", "x")
        .replace("{titular_linha}", "x")
        .replace("{empresa}", "x")
    )
    if "{" in probe or "}" in probe or not tpl_pix.strip():
        limpo["msg_pix_chave"] = str(BOT_DEFAULT.get("msg_pix_chave") or "")
    prev = prev_dados
    datas_tela = dados.get("feriados_datas_tela") if isinstance(dados, dict) else None
    if isinstance(datas_tela, list):
        tela = {str(dia) for dia in datas_tela}
        for chave_f in ("feriados_centro", "feriados_vila"):
            limpo[chave_f] = _combinar_feriados(prev.get(chave_f), limpo.get(chave_f), tela)
    if not str(limpo.get("nome_zap_loja") or "").strip():
        limpo["nome_zap_loja"] = str(prev.get("nome_zap_loja") or "")[:120]
    obj.dados = limpo
    obj.atualizado_por = (usuario or "")[:120]
    obj.save()
    try:
        cache = getattr(carregar_bot_leve, "_cache", None)
        if isinstance(cache, dict):
            cache.pop((chave or CHAVE_DEFAULT)[:32], None)
    except Exception:
        pass
    return limpo


def avisos_bot(cfg: dict | None) -> list[str]:
    """Avisos amigáveis após salvar / ao abrir o Bot."""
    c = cfg or {}
    out: list[str] = []
    if cfg_flag(c, "feat_fiado_pix") and not str(c.get("pix_chave") or "").strip():
        out.append("Fiado + Pix está ligado, mas a Chave Pix está vazia — cole a chave e salve de novo.")
    return out


def resetar_bot(*, chave: str = CHAVE_DEFAULT, usuario: str = "") -> dict:
    return salvar_bot(copy.deepcopy(BOT_DEFAULT), chave=chave, usuario=usuario)


def _sem_acento(s: str) -> str:
    import unicodedata

    n = unicodedata.normalize("NFD", s or "")
    return "".join(c for c in n if unicodedata.category(c) != "Mn")


def _palavras(raw: str) -> list[str]:
    out = []
    for p in str(raw or "").split(","):
        t = _sem_acento(p.strip().lower())
        if t:
            out.append(t)
    return out


def _casa_palavra(texto: str, palavras: list[str]) -> bool:
    t = (texto or "").strip()
    if not t:
        return False
    for p in palavras:
        if t == p:
            return True
        if len(p) >= 3 and p in t:
            return True
    return False


def _js_day(agora: datetime) -> int:
    # Form usa 0=dom, 1=seg … 6=sáb (igual JS getDay).
    return (int(agora.weekday()) + 1) % 7


def loja_esta_aberta(hpd: dict, agora: datetime) -> bool:
    dia = (hpd or {}).get(str(_js_day(agora))) or {}
    if not dia.get("ativo"):
        return False
    ini = _hm_time(str(dia.get("ini") or "08:00"))
    fim = _hm_time(str(dia.get("fim") or "18:00"))
    hh = agora.time().replace(second=0, microsecond=0)
    if ini <= fim:
        return ini <= hh <= fim
    return hh >= ini or hh <= fim


def horario_da_loja(cfg: dict | None, loja: str) -> dict:
    """Horário salvo da loja. Sem mapa da Vila, vale o horário único já gravado."""
    c = cfg if isinstance(cfg, dict) else {}
    loja_n = (loja or "").strip().lower()
    if loja_n == "centro":
        raw = c.get("horario_por_dia_centro")
        if isinstance(raw, dict) and raw:
            return _mapa_horario(raw, HORARIO_CENTRO)
        return _mapa_horario(HORARIO_CENTRO, HORARIO_CENTRO)
    raw = c.get("horario_por_dia_vila")
    if isinstance(raw, dict) and raw:
        return _mapa_horario(raw, HORARIO_VILA)
    return normalizar_horario_por_dia(c, padrao=HORARIO_VILA)


def fora_do_horario(cfg: dict, agora: datetime | None = None) -> bool:
    if not cfg_flag(cfg, "horario_ativo"):
        return False
    agora = agora or timezone.localtime()
    return not loja_esta_aberta(normalizar_horario_por_dia(cfg), agora)


def _e_modelo_aviso_antigo(raw: str) -> bool:
    texto = str(raw or "").strip()
    if not texto:
        return True
    base = _sem_acento(texto).lower()
    if "proximo expediente" in base:
        return True
    if "fora do horario" in base and "deixe sua mensagem" in base:
        return True
    if "{cliente}" in texto and "fora do horario" in base:
        return True
    if "{horarios}" in texto and "horarios da loja" in base:
        return True
    bruto = texto.strip()
    if bruto in {_TOM_BLOCO_ANTIGO.strip(), _TOM_VILA_ANTIGO.strip()}:
        return True
    return False


_PADRAO_SITUACAO = {
    "fora": TOM_AVISO_NORMAL,
    "antes": TOM_AVISO_ANTES,
    "vila_centro": TOM_AVISO_VILA_CENTRO,
}
_CHAVE_SITUACAO = {
    ("centro", "fora"): "msg_fora_horario_centro",
    ("vila", "fora"): "msg_fora_horario_vila",
    ("centro", "antes"): "msg_antes_abrir_centro",
    ("vila", "antes"): "msg_antes_abrir_vila",
    ("vila", "vila_centro"): "msg_vila_centro_aberto",
}


def _texto_situacao(cfg: dict | None, loja: str, situacao: str) -> str:
    """Texto editável da situação. Vazio ou modelo antigo usa o padrão."""
    c = cfg or {}
    chave = _CHAVE_SITUACAO.get(((loja or "").strip().lower(), situacao), "")
    raw = str(c.get(chave) or "").strip() if chave else ""
    if situacao == "fora" and _e_modelo_aviso_antigo(raw):
        da = cfg_da_loja(c, (loja or "").strip().lower())
        raw = str(da.get("msg_fora_horario") or c.get("msg_fora_horario") or "").strip()
    if _e_modelo_aviso_antigo(raw):
        return _PADRAO_SITUACAO[situacao]
    return raw


def textos_aviso_para_tela(bot: dict | None, agora: datetime | None = None) -> dict:
    """Na tela, texto vazio ou o aviso antigo vira o padrão editável."""
    out = dict(bot or {})
    if _e_modelo_aviso_antigo(str(out.get("msg_fora_horario") or "")):
        out["msg_fora_horario"] = TOM_AVISO_NORMAL
    fora_visto = str(out.get("msg_fora_horario") or TOM_AVISO_NORMAL)
    por = out.get("por_loja") if isinstance(out.get("por_loja"), dict) else {}
    for loja, chave in (("centro", "msg_fora_horario_centro"), ("vila", "msg_fora_horario_vila")):
        bloco = por.get(loja) if isinstance(por.get(loja), dict) else None
        if not isinstance(bloco, dict):
            continue
        salvo = str(bloco.get("msg_fora_horario") or "").strip()
        if salvo and not _e_modelo_aviso_antigo(salvo) and _e_modelo_aviso_antigo(str(out.get(chave) or "")):
            out[chave] = salvo
    campos = (
        ("msg_fora_horario_centro", fora_visto),
        ("msg_fora_horario_vila", fora_visto),
        ("msg_antes_abrir_centro", TOM_AVISO_ANTES),
        ("msg_antes_abrir_vila", TOM_AVISO_ANTES),
        ("msg_vila_centro_aberto", TOM_AVISO_VILA_CENTRO),
    )
    for chave, padrao in campos:
        if _e_modelo_aviso_antigo(str(out.get(chave) or "")):
            out[chave] = padrao
    out["feriados_calendario"] = [
        {"data": data, "tipo": tipo, "nome": nome} for data, tipo, nome in calendario_feriados(agora)
    ]
    return out


def _fmt_hora_fala(hm: str) -> str:
    s = str(hm or "").strip()
    m = re.match(r"^(\d{1,2}):(\d{2})$", s)
    if not m:
        return s
    hora = str(int(m.group(1)))
    minuto = m.group(2)
    if minuto == "00":
        return f"{hora}h"
    return f"{hora}h{minuto}"


def _rotulo_aviso(cfg: dict | None, loja: str) -> str:
    c = cfg or {}
    loja_n = (loja or "").strip().lower()
    id_vila = str(c.get("loja2_id") or "vila").strip().lower()
    id_centro = str(c.get("loja1_id") or "centro").strip().lower()
    if loja_n == "vila" or loja_n == id_vila:
        return str(c.get("loja2_rotulo") or "Vila Elias").strip() or "Vila Elias"
    if loja_n == "centro" or loja_n == id_centro:
        return str(c.get("loja1_rotulo") or "Centro").strip() or "Centro"
    return ""


def _faixa_dia(dia: dict) -> str:
    return f"{_fmt_hora_fala(str(dia.get('ini') or ''))} às {_fmt_hora_fala(str(dia.get('fim') or ''))}"


_VARS_DIA = {
    "{horariodomingo}": 0,
    "{horariosegundafeira}": 1,
    "{horariotercafeira}": 2,
    "{horarioquartafeira}": 3,
    "{horarioquintafeira}": 4,
    "{horariosextafeira}": 5,
    "{horariosabado}": 6,
}


def _valor_dia(hpd: dict | None, js: int) -> str:
    dia = (hpd or {}).get(str(js)) or {}
    if not dia.get("ativo"):
        return "fechado"
    return _faixa_dia(dia)


def _escolha_feriado(cfg: dict | None, loja: str, dia) -> dict:
    chave = "feriados_vila" if (loja or "").strip().lower() == "vila" else "feriados_centro"
    raw = (cfg or {}).get(chave) or {}
    item = raw.get(dia.isoformat()) if isinstance(raw, dict) else None
    if not isinstance(item, dict):
        return {"modo": "aberto"}
    modo = str(item.get("modo") or "aberto").strip().lower()
    if modo not in ("fechado", "outro"):
        return {"modo": "aberto"}
    return item


def _texto_na_data(hpd: dict | None, dia, cfg: dict | None, loja: str) -> str:
    """Linha do dia: fechado, outro horário, ou a grade. Sem escolha, a grade vale."""
    from datetime import date as _date

    if not isinstance(dia, _date):
        return "fechado"
    js = (int(dia.weekday()) + 1) % 7
    escolha = _escolha_feriado(cfg, loja, dia)
    if escolha.get("modo") == "fechado":
        return "fechado"
    if escolha.get("modo") == "outro":
        return _faixa_dia(
            {
                "ini": _parse_hm_str(escolha.get("ini"), "08:00"),
                "fim": _parse_hm_str(escolha.get("fim"), "18:00"),
            }
        )
    return _valor_dia(hpd, js)


def _texto_seguinte(hpd: dict | None, agora: datetime, cfg: dict | None, loja: str) -> str:
    from datetime import timedelta

    base = agora.date()
    for delta in range(1, 15):
        dia = base + timedelta(days=delta)
        if _texto_na_data(hpd, dia, cfg, loja) != "fechado":
            return _texto_na_data(hpd, dia, cfg, loja)
    return "fechado"


def _substituir_variaveis(
    texto: str,
    hpd: dict | None,
    agora: datetime,
    cfg: dict | None = None,
    loja: str = "",
) -> str:
    t = str(texto or "").replace("{horarios}", "{horarioatual}\n{horariodiaseguinte}")
    t = t.replace("{horarioatual}", _texto_na_data(hpd, agora.date(), cfg, loja))
    t = t.replace("{horariodiaseguinte}", _texto_seguinte(hpd, agora, cfg, loja))
    for nome, js in _VARS_DIA.items():
        t = t.replace(nome, _valor_dia(hpd, js))
    return t


def _quebrar_bullets(texto: str) -> str:
    """Cada • fica numa linha. Espaço entre eles vira quebra de verdade."""
    t = str(texto or "").replace("\r\n", "\n").replace("\r", "\n")
    return re.sub(r"[ \t]+•", "\n•", t)


def _tem_variavel_horario(texto: str) -> bool:
    if "{horarios}" in texto or "{horarioatual}" in texto or "{horariodiaseguinte}" in texto:
        return True
    return any(nome in texto for nome in _VARS_DIA)


def _montar_aviso(
    modelo: str,
    loja_lbl: str,
    hpd: dict | None,
    agora: datetime,
    fecha: str = "",
    bloco: str = "",
    cfg: dict | None = None,
    loja: str = "",
) -> str:
    t = str(modelo or TOM_AVISO_NORMAL).replace("\r\n", "\n").replace("\r", "\n")
    if bloco:
        if _LINHAS_HORARIO in t:
            t = t.replace(_LINHAS_HORARIO, bloco)
        elif "{horarios}" in t:
            t = t.replace("{horarios}", bloco)
        elif not _tem_variavel_horario(t):
            t = t.rstrip() + "\n\n🕒 *Horário*\n" + bloco
    elif not _tem_variavel_horario(t):
        t = t.rstrip() + "\n\n🕒 *Horário*\n" + _LINHAS_HORARIO
    t = _substituir_variaveis(t, hpd, agora, cfg, loja)
    t = t.replace("{fecha}", fecha)
    if loja_lbl:
        t = t.replace("{loja}", loja_lbl)
    else:
        t = t.replace(" da {loja}", "")
        t = t.replace("{loja}", "")
    return _quebrar_bullets(t)


def _loja_aberta_agora(hpd: dict | None, agora: datetime, cfg: dict | None, loja: str) -> bool:
    escolha = _escolha_feriado(cfg, loja, agora.date())
    if escolha.get("modo") == "fechado":
        return False
    if escolha.get("modo") == "outro":
        ini = _hm_time(_parse_hm_str(escolha.get("ini"), "08:00"))
        fim = _hm_time(_parse_hm_str(escolha.get("fim"), "18:00"))
        hh = agora.time().replace(second=0, microsecond=0)
        if ini <= fim:
            return ini <= hh <= fim
        return hh >= ini or hh <= fim
    return loja_esta_aberta(hpd or {}, agora)


def loja_aberta_com_escolha(cfg: dict | None, loja: str, agora: datetime) -> bool:
    """Grade do dia, ou a escolha da data (aberto, fechado, outro horário)."""
    return _loja_aberta_agora(horario_da_loja(cfg, loja), agora, cfg, loja or "")


def _fim_fala(hpd: dict | None, agora: datetime, cfg: dict | None, loja: str) -> str:
    escolha = _escolha_feriado(cfg, loja, agora.date())
    if escolha.get("modo") == "outro":
        return _fmt_hora_fala(_parse_hm_str(escolha.get("fim"), "18:00"))
    dia = (hpd or {}).get(str(_js_day(agora))) or {}
    return _fmt_hora_fala(str(dia.get("fim") or ""))


def _antes_de_abrir(hpd: dict | None, agora: datetime, cfg: dict | None = None, loja: str = "") -> bool:
    escolha = _escolha_feriado(cfg, loja, agora.date())
    if escolha.get("modo") == "fechado":
        return False
    if escolha.get("modo") == "outro":
        ini = _hm_time(_parse_hm_str(escolha.get("ini"), "08:00"))
        hh = agora.time().replace(second=0, microsecond=0)
        return hh < ini
    hoje = (hpd or {}).get(str(_js_day(agora))) or {}
    if not hoje.get("ativo"):
        return False
    ini = _hm_time(str(hoje.get("ini") or "08:00"))
    hh = agora.time().replace(second=0, microsecond=0)
    return hh < ini


def aviso_fora_da_conversa(cfg: dict | None, loja: str, agora: datetime | None = None) -> str | None:
    """Texto do aviso, ou None se essa loja está aberta (ou ainda dá para escolher uma aberta).

    Especial só na Vila, e só com o Centro ainda aberto. Não existe o aviso inverso.
    O normal vale quando a loja da conversa está fechada e a outra também,
    ou quando não há loja aberta para indicar.
    """
    if not cfg_flag(cfg, "horario_ativo"):
        return None
    agora = agora or timezone.localtime()
    loja_n = (loja or "").strip().lower()
    hc = horario_da_loja(cfg, "centro")
    hv = horario_da_loja(cfg, "vila")
    if loja_n == "vila":
        if _loja_aberta_agora(hv, agora, cfg, "vila"):
            return None
        if _loja_aberta_agora(hc, agora, cfg, "centro"):
            return _montar_aviso(
                _texto_situacao(cfg, "vila", "vila_centro"),
                _rotulo_aviso(cfg, "vila"),
                hv,
                agora,
                _fim_fala(hc, agora, cfg, "centro"),
                cfg=cfg,
                loja="vila",
            )
        situacao = "antes" if _antes_de_abrir(hv, agora, cfg, "vila") else "fora"
        return _montar_aviso(
            _texto_situacao(cfg, "vila", situacao),
            _rotulo_aviso(cfg, "vila"),
            hv,
            agora,
            cfg=cfg,
            loja="vila",
        )
    if loja_n == "centro":
        if _loja_aberta_agora(hc, agora, cfg, "centro"):
            return None
        situacao = "antes" if _antes_de_abrir(hc, agora, cfg, "centro") else "fora"
        return _montar_aviso(
            _texto_situacao(cfg, "centro", situacao),
            _rotulo_aviso(cfg, "centro"),
            hc,
            agora,
            cfg=cfg,
            loja="centro",
        )
    if _loja_aberta_agora(hc, agora, cfg, "centro") or _loja_aberta_agora(hv, agora, cfg, "vila"):
        return None
    situacao = "antes" if (
        _antes_de_abrir(hc, agora, cfg, "centro") and _antes_de_abrir(hv, agora, cfg, "vila")
    ) else "fora"
    bloco = (
        f"*{_rotulo_aviso(cfg, 'centro')}*\n"
        f"• Hoje: {_texto_na_data(hc, agora.date(), cfg, 'centro')}\n"
        f"• Próximo dia: {_texto_seguinte(hc, agora, cfg, 'centro')}\n"
        f"\n*{_rotulo_aviso(cfg, 'vila')}*\n"
        f"• Hoje: {_texto_na_data(hv, agora.date(), cfg, 'vila')}\n"
        f"• Próximo dia: {_texto_seguinte(hv, agora, cfg, 'vila')}"
    )
    return _montar_aviso(
        _texto_situacao(cfg, "", situacao),
        "",
        hc,
        agora,
        bloco=bloco,
        cfg=cfg,
        loja="centro",
    )


def delays_bot(cfg: dict, n_msgs: int) -> list[int]:
    a = int(cfg.get("atraso_resposta_seg") or 0)
    e = int(cfg.get("atraso_entre_msgs_seg") or 0)
    out = []
    acc = a
    for i in range(max(0, n_msgs)):
        out.append(acc)
        acc += e
    return out
