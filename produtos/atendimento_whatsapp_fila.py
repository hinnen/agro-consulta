"""Fila compartilhada. Estado do atendimento e início da espera vêm do Postgres."""
from datetime import timedelta

from django.core.cache import cache
from django.db.models import Count, DateTimeField, OuterRef, Q, Subquery, Value
from django.db.models.fields.json import KeyTextTransform
from django.db.models.functions import Cast, Coalesce
from django.utils import timezone

from produtos.atendimento_whatsapp_tempo import RelogioAtendimento
from produtos.models import WhatsAppConversaAgro as Conversa, WhatsAppMensagemAgro as Mensagem


def _entradas(cid):
    return Mensagem.objects.filter(
        conversa_id=cid, direcao=Mensagem.DIRECAO_IN, apagada=False,
    ).exclude(tipo_midia__in=["reaction", "recado"]).order_by("-id")


def iniciar_espera(conv, quando, *, mensagem_id=None):
    # Não reiniciar quando chegar uma segunda pergunta ou mudar a loja.
    extras = dict(conv.extras or {})
    if not conv.aguardando_loja or conv.arquivada:
        extras["fila_desde"] = quando.isoformat()
    elif not extras.get("fila_desde") and conv.pk:
        # Primeira atualização de uma espera anterior à implantação.
        anterior = _entradas(conv.pk).exclude(pk=mensagem_id).values_list("criado_em", flat=True).first()
        extras["fila_desde"] = (anterior or conv.ultima_em or quando).isoformat()
    conv.extras = extras
    conv.aguardando_loja = True


def com_inicio(qs):
    # Fios anteriores ao novo marcador usam a última entrada conhecida, nunca
    # o horário do menu automático. COALESCE evita a subconsulta nos novos.
    entrada = _entradas(OuterRef("pk"))
    return qs.annotate(inicio_fila=Coalesce(
        Cast(KeyTextTransform("fila_desde", "extras"), DateTimeField()),
        Subquery(entrada.values("criado_em")[:1]), "ultima_em", "criado_em",
    ))


def fila_aberta():
    # Uma busca/abertura sem mensagem pode criar um contato sem loja.
    # Só a chegada de cliente ou o repasse cria uma pendência.
    return com_inicio(Conversa.objects.filter(arquivada=False, aguardando_loja=True))


def contar_fila(cfg=None):
    relogio = RelogioAtendimento(cfg)
    limite = relogio.cfg["fila_apoio_min"] * 60
    if relogio.comercial or relogio.pausar_som:
        return _contar_com_horario(relogio, limite)
    vila = Q(loja=Conversa.LOJA_VILA)
    corte = Cast(Value(relogio.agora - timedelta(seconds=limite)), DateTimeField())
    apoio = Q(inicio_fila__lte=corte)
    return fila_aberta().aggregate(
        todas=Count("pk"), centro=Count("pk", filter=~vila), vila=Count("pk", filter=vila),
        pendente=Count("pk", filter=Q(loja=Conversa.LOJA_PENDENTE)),
        alerta_centro=Count("pk", filter=~vila | apoio),
        alerta_vila=Count("pk", filter=vila | apoio),
    )


def _contar_com_horario(relogio, limite):
    # Só os campos da contagem. Nenhum texto de mensagem nem consulta por contato.
    totais = dict(todas=0, centro=0, vila=0, pendente=0, alerta_centro=0, alerta_vila=0)
    abertas = {loja: relogio.aberto(loja) for loja in ("centro", "vila")}
    if relogio.pausar_som:
        totais.update(som_todas=0, som_centro=0, som_vila=0)
    for loja, inicio in fila_aberta().order_by().values_list("loja", "inicio_fila"):
        area = "vila" if loja == "vila" else "centro"
        totais["todas"] += 1
        totais[area] += 1
        totais["pendente"] += int(loja == Conversa.LOJA_PENDENTE)
        apoio = relogio.segundos(area, inicio) >= limite
        tocar = relogio.pausar_som and abertas[area]
        if tocar:
            totais["som_todas"] += 1
        for destino in ("centro", "vila"):
            if destino == area or apoio:
                totais["alerta_" + destino] += 1
                if tocar:
                    totais["som_" + destino] += 1
    return totais


def pagina_fila(relogio, inicio, limite):
    qs = fila_aberta().order_by("inicio_fila", "id")
    if not relogio.comercial or relogio.compartilhado:
        # Com um único calendário, a ordem cronológica permanece válida.
        return list(qs[inicio:inicio + limite])
    # Duas agendas diferentes podem inverter a ordem. Comparar antes do corte,
    # sem trazer o conteúdo de todos os clientes para o servidor.
    vila = Q(loja=Conversa.LOJA_VILA)
    candidatos = []
    for grupo in (vila, ~vila):
        for pk, loja, marco in qs.filter(grupo).values_list("pk", "loja", "inicio_fila")[:inicio + limite]:
            candidatos.append((-int(relogio.segundos(loja, marco)), marco, pk))
    ids = [pk for _, _, pk in sorted(candidatos)[inicio:inicio + limite]]
    por_id = {c.pk: c for c in qs.filter(pk__in=ids)}
    return [por_id[pk] for pk in ids if pk in por_id]


# Sinal visual passageiro no servidor do Zap. Não reserva conversa, não
# grava o que a pessoa escreve e não altera o estado da fila nem o PIN.
def chave_digitacao(cid):
    return f"wa:digitando:equipe:{cid}"


def sinalizar_digitacao(cid, aba, nome):
    dado = {"aba": aba, "nome": nome, "ate": int(timezone.now().timestamp()) + 12}
    cache.set(chave_digitacao(cid), dado, timeout=12)


def digitacoes(ids):
    try:
        return cache.get_many([chave_digitacao(cid) for cid in ids])
    except Exception:
        # Indisponibilidade do sinal nunca deve impedir leitura ou resposta.
        return {}
