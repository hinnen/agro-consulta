"""Configuração do bot WhatsApp — Postgres (multi-PC). Chave default = esta loja; outras depois."""
from __future__ import annotations

import copy
from datetime import datetime, time

from django.utils import timezone

CHAVE_DEFAULT = "default"

# Textos atuais da GM Agro — viram o padrão se o campo ficar vazio.
BOT_DEFAULT: dict = {
    "bot_ligado": True,
    "nome_empresa": "GM Agro",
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
    # 0=Dom … 6=Sáb (JS getDay). Domingo fechado; seg–sáb 08–18.
    "horario_por_dia": {
        "0": {"ativo": False, "ini": "08:00", "fim": "18:00"},
        "1": {"ativo": True, "ini": "08:00", "fim": "18:00"},
        "2": {"ativo": True, "ini": "08:00", "fim": "18:00"},
        "3": {"ativo": True, "ini": "08:00", "fim": "18:00"},
        "4": {"ativo": True, "ini": "08:00", "fim": "18:00"},
        "5": {"ativo": True, "ini": "08:00", "fim": "18:00"},
        "6": {"ativo": True, "ini": "08:00", "fim": "18:00"},
    },
    "msg_fora_horario": (
        "Olá! Agora estamos *fora do horário* (seg–sáb 8h–18h).\n"
        "Deixe sua mensagem que a loja responde no próximo expediente."
    ),
    "ainda_atende_fora": False,
    "aviso_fora_ligado": True,
    "aviso_fora_minutos": 60,
    "aviso_fora_uma_vez": False,
    "aviso_fora_so_texto": False,
    "separar_lojas": True,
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
    "repetir_menu": True,
    "loja1_id": "centro",
    "loja1_rotulo": "Centro (Jacupiranga)",
    "loja1_palavras": "1, centro, loja centro, jacupiranga, c",
    "msg_ok_loja1": "Certo! Você está falando com a loja do *Centro*. Em breve alguém atende por aqui.",
    "loja2_id": "vila",
    "loja2_rotulo": "Vila Elias",
    "loja2_palavras": "2, vila, vila elias, loja vila, v",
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

BOOL_KEYS = (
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


def normalizar_horario_por_dia(cfg: dict | None) -> dict:
    """Mapa 0–6 → {ativo, ini, fim}. Monta a partir do legado se faltar."""
    c = cfg if isinstance(cfg, dict) else {}
    padrao = BOT_DEFAULT.get("horario_por_dia") or {}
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


def cfg_atendimento(cfg: dict | None, loja_id: str | None) -> dict:
    """Pendente ou sem loja: horário e textos do número (seg–sáb 08–18, o que já existia).
    Centro ou Vila: o bloco daquela loja."""
    c = cfg if isinstance(cfg, dict) else {}
    lid = str(loja_id or "").strip().lower()
    if lid not in LOJAS_CFG:
        return c
    return cfg_da_loja(c, lid)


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
    return out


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


def salvar_bot(dados: dict, *, chave: str = CHAVE_DEFAULT, usuario: str = "") -> dict:
    from produtos.models import WhatsAppBotConfigAgro

    prev_obj = WhatsAppBotConfigAgro.objects.filter(chave=(chave or CHAVE_DEFAULT)[:32]).first()
    prev_dados = prev_obj.dados if prev_obj and isinstance(prev_obj.dados, dict) else {}
    pacote = dict(dados) if isinstance(dados, dict) else {}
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
    obj, _ = WhatsAppBotConfigAgro.objects.get_or_create(chave=(chave or CHAVE_DEFAULT)[:32])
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


def fora_do_horario(cfg: dict, agora: datetime | None = None) -> bool:
    if not cfg_flag(cfg, "horario_ativo"):
        return False
    agora = agora or timezone.localtime()
    wd = int(agora.weekday())  # 0=seg … 6=dom
    # Form usa 0=dom, 1=seg … 6=sáb (igual JS getDay)
    js_day = (wd + 1) % 7
    hpd = normalizar_horario_por_dia(cfg)
    dia = hpd.get(str(js_day)) or {}
    if not dia.get("ativo"):
        return True
    ini = _hm_time(str(dia.get("ini") or "08:00"))
    fim = _hm_time(str(dia.get("fim") or "18:00"))
    hh = agora.time().replace(second=0, microsecond=0)
    if ini <= fim:
        return not (ini <= hh <= fim)
    return not (hh >= ini or hh <= fim)


def delays_bot(cfg: dict, n_msgs: int) -> list[int]:
    a = int(cfg.get("atraso_resposta_seg") or 0)
    e = int(cfg.get("atraso_entre_msgs_seg") or 0)
    out = []
    acc = a
    for i in range(max(0, n_msgs)):
        out.append(acc)
        acc += e
    return out
