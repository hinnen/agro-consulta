"""Configuração comercial do Delivery. Uma ficha por principal canônico."""
import hashlib
import json
import re
import unicodedata
import uuid
from django.core import signing
from django.core.cache import cache
from django.utils import timezone
from django.contrib.auth.decorators import login_required
from django.db import transaction
from django.http import JsonResponse
from django.views.decorators.http import require_http_methods
from .delivery_travas import MARCAS_LIBERADO, VALOR_LIBERADO

# Só nesta rota. O PIN das outras telas não muda.
PIN_TENTATIVAS = 5
PIN_ESPERA = 60


def _chave_pin(user):
    return 'delivery_pin_falhas_%s' % user.pk


def pin_marca_bloqueado(user):
    return int(cache.get(_chave_pin(user)) or 0) >= PIN_TENTATIVAS


def registrar_pin_errado(user):
    chave = _chave_pin(user)
    cache.set(chave, int(cache.get(chave) or 0) + 1, PIN_ESPERA)


def limpar_pin_errado(user):
    cache.delete(_chave_pin(user))
from .models import (DeliveryFicha as Ficha, DeliveryTermo as Termo, Produto,
                     ProdutoGestaoOverlayAgro as Overlay, ProdutoMarcaVariacaoAgro,
                     ProdutoGrupoVarianteAgro, ProdutoCadastroAlteracaoAgro as Log)

CORES = ['#697481','#145be5','#db5600','#803bb8']
TABELAS = [Produto, Overlay, ProdutoMarcaVariacaoAgro, ProdutoGrupoVarianteAgro]
KG = {'KG','KGS','KG.','QUILO','KILO'}
MODOS = ('auto','granel','fechada')


def exigir(cond, msg):
    if not cond:
        raise ValueError(msg)


def limpo(s, limite=200):
    exigir(isinstance(s,str) and len(s)<=limite and '\0' not in s,'Confira o texto e o tamanho.')
    return ' '.join(s.split())


def chave(s):
    return ''.join(c for c in unicodedata.normalize('NFD',s.casefold()) if not unicodedata.combining(c))


def canon(pid):
    from .produto_id_alias_util import chave_overlay_canonica
    return chave_overlay_canonica(str(pid)) or str(pid)


def cores():
    d=dict(Termo.objects.filter(tipo='cor').values_list('chave','valor'))
    return [d.get(str(i),c) for i,c in enumerate(CORES)]


def listas():
    from .catalogo_agro import FACETAS_GESTAO_CACHE_KEY, facetas_gestao
    dados=cache.get(FACETAS_GESTAO_CACHE_KEY)
    if isinstance(dados,dict):
        dados=dados.get('facetas',dados)
    marcas=dados.get('marcas') if isinstance(dados,dict) else None
    if not isinstance(marcas,list):
        marcas=cache.get('delivery_marcas_v2')
        if marcas is None:
            marcas=facetas_gestao()['marcas']
            cache.set('delivery_marcas_v2',marcas,45)
    linhas={}
    sabores=[]
    for t in Termo.objects.filter(tipo__in=['linha','sabor']).order_by('valor'):
        if t.tipo=='linha':
            linhas.setdefault(t.dados.get('marca',''),[]).append(t.valor)
        else:
            sabores.append(t.valor)
    return dict(marca=marcas,linhas=linhas,sabor=sabores,cores=cores())


def salvar(pid,data,op):
    from .lista_delivery_util import obter_overlay_para_patch
    from .catalogo_agro import invalidar_cache_catalogo_slim_pdv,invalidar_cache_facetas_gestao
    pid=canon(pid)
    exigir(isinstance(data,dict),'Ficha inválida.')
    f=Ficha.objects.select_for_update().filter(pk=pid).first()
    exigir(data.get('revisao')==(f.revisao if f else 0),'Edição concorrente. Reabra o cartão.')
    ativa=data.get('ativa') is not False
    if data.get('ativa') is False and not any(data.get(k) for k in ('marca','linha','sabor','segmento','proteina','titulo_manual')):
        if f:
            f.ativa=False
            f.revisao+=1
            f.save()
        return
    marca=limpo(data.get('marca'),120)
    linha=limpo(data.get('linha',''),120)
    sabor=limpo(data.get('sabor',''))
    comp=limpo(data.get('complementar',''))
    if ativa:
        exigir(marca and marca in op['marca'],'Selecione uma marca cadastrada.')
    elif marca:
        exigir(marca in op['marca'],'Selecione uma marca cadastrada.')
    exigir(not linha or linha in op['linhas'].get(marca,[]),'Linha não pertence à marca.')
    exigir(not sabor or sabor in op['sabor'],'Selecione o sabor principal.')
    exigir(not comp or (sabor and comp in op['sabor'] and comp!=sabor),'Confira o sabor secundário.')
    seg,prot=data.get('segmento'),data.get('proteina')
    exigir(type(seg) is int and 1<=seg<=4,'Escolha o segmento.')
    exigir(prot is None or type(prot) is int and 1<=prot<=100,'Proteína inteira entre 1 e 100 ou vazia.')
    if ativa:
        ov=obter_overlay_para_patch(pid)
        if marca and ov.marca!=marca:
            ov.marca=marca
            ov.save(update_fields=['marca','atualizado_em'])
            transaction.on_commit(invalidar_cache_catalogo_slim_pdv)
            transaction.on_commit(invalidar_cache_facetas_gestao)
    Ficha(produto_id=pid,ativa=ativa,linha=linha,sabor=sabor,complementar=comp,segmento=seg,proteina=prot,
          titulo_manual=limpo(data.get('titulo_manual','')),revisao=(f.revisao if f else 0)+1
          ).save(force_insert=not f,force_update=bool(f))


def formas(ids):
    return dict(Termo.objects.filter(tipo='forma',chave__in=ids).values_list('chave','valor'))


def carregar_editor(item):
    pid=canon(item['id'])
    item['ficha']=Ficha.objects.filter(pk=pid).values().first()
    itens=item.get('tamanhos',[])
    item['precos']={str(t['id']):t.get('preco') for t in itens}
    item['formas']=formas(list(item['precos']))
    item['marca']=next((t['marca'] for t in itens if str(t['id'])==pid),'')
    if item['ficha']:
        item['ficha']['marca']=item['marca']


def salvar_formas(item,valores):
    ids={str(x['id']) for x in item['tamanhos']}
    exigir(isinstance(valores,dict) and set(valores)<=ids,'Tamanhos alterados, reabra.')
    for pid,v in valores.items():
        exigir(v in MODOS,'Forma de venda inválida.')
        Termo.objects.update_or_create(tipo='forma',chave=canon(pid),defaults={'valor':v})


def granel(e,forma='auto'):
    return forma=='granel' or (forma=='auto' and str(e.get('unidade') or '').strip().upper() in KG)


def aplicar(itens):
    if not itens:
        return
    fs=Ficha.objects.filter(ativa=True).in_bulk([str(x['id']) for x in itens])
    ids_forma=[canon(str(e['id'])) for x in itens for e in x['embalagens']]
    modos=formas(ids_forma)
    paleta=cores() if fs else CORES
    for x in itens:
        for e in x['embalagens']:
            e['granel']=granel(e,modos.get(canon(str(e['id'])),'auto'))
            e['por_valor']=bool(VALOR_LIBERADO)
        disponiveis=[e for e in x['embalagens'] if not e.get('esgotado') and (e.get('preco') or 0)>0]
        soltos=[e for e in disponiveis if e['granel']]
        x['por_kg']=bool(soltos)
        x['preco_desde']=len(disponiveis)>1
        if disponiveis:
            x['preco_lista']=min(e['preco'] for e in (soltos or disponiveis))
        f=fs.get(str(x['id']))
        niveis=[x.get(k+'_nome') for k in ('subcategoria','subcategoria2','subcategoria3','subcategoria4')]
        titulo_auto=' · '.join(filter(None,niveis)) or x.get('categoria_nome') or x['nome']
        titulo_card=(x.get('titulo') or '').strip()
        if not f:
            # Só desenho. Não grava ficha. Sabor e proteína vazios o cartão esconde.
            x['ficha']=dict(marca=x.get('marca') or '',linha='',sabor='',complementar='',
                            segmento=None,cor=CORES[0],proteina=None,titulo=titulo_card or titulo_auto)
            continue
        titulo=f.titulo_manual or titulo_card or titulo_auto
        x['ficha']=dict(marca=x['marca'],linha=f.linha,sabor=f.sabor,complementar=f.complementar,
                        segmento=f.segmento,cor=paleta[f.segmento-1],proteina=f.proteina,titulo=titulo)
        x['nome']=' | '.join(filter(None,[' '.join(filter(None,[x['marca'],f.linha])),titulo,f.sabor,f.complementar]))


def arquivar(f):
    if f:
        Termo.objects.create(tipo='arquivo',chave=uuid.uuid4().hex,valor=f.pk,
                             dados={field.name:getattr(f,field.name) for field in f._meta.fields})


def _copiar_ficha(f, destino, revisao):
    """A chave é o ID do cartão. Trocar a chave exige apagar e gravar de novo."""
    Ficha.objects.create(
        produto_id=destino,
        ativa=True,
        complementar=f.complementar,
        linha=f.linha,
        sabor=f.sabor,
        segmento=f.segmento,
        proteina=f.proteina,
        titulo_manual=f.titulo_manual,
        revisao=revisao,
    )


def transferir(origem, destino, copiar=False):
    origem, destino = canon(origem), canon(destino)
    if origem == destino:
        return
    fichas = Ficha.objects.select_for_update().in_bulk([origem, destino])
    f = fichas.get(origem)
    if not f:
        return
    anterior = fichas.get(destino)
    arquivar(anterior)
    arquivar(f)
    revisao = max(f.revisao, anterior.revisao if anterior else 0) + 1
    if anterior:
        anterior.delete()
    if copiar:
        _copiar_ficha(f, destino, revisao)
        return
    f.delete()
    _copiar_ficha(f, destino, revisao)


def conciliar(pid,antes,depois,escolhas):
    pid=canon(pid)
    antigos={canon(i) for i,p in antes.items() if p==pid}
    novos={canon(i) for i,p in depois.items() if p==pid}
    for filho in sorted(novos-antigos-{pid}):
        f=Ficha.objects.select_for_update().filter(pk=filho,ativa=True).first()
        if not f:
            continue
        escolha=escolhas.get(filho)
        if Ficha.objects.filter(pk=pid,ativa=True).exists():
            exigir(escolha in ('pai','filho'),'FICHA_UNIR|'+filho)
        else:
            escolha='filho'
        if escolha=='filho':
            transferir(filho,pid)
        else:
            arquivar(f)
            f.ativa=False
            f.revisao+=1
            f.save()
    for filho in sorted(antigos-novos-{pid}):
        if Ficha.objects.filter(pk=pid,ativa=True).exists():
            exigir(escolhas.get(filho) in ('copiar','separar'),'FICHA_SEPARAR|'+filho)
            if escolhas[filho]=='copiar':
                transferir(pid,filho,True)


def auditar(request,campo,antes,depois,operador):
    Log.objects.create(produto_externo_id='__faceta__',campo=campo,campo_label='Gestão Delivery',
                       valor_antes=antes,valor_depois=depois+' · PIN '+operador,usuario=request.user,origem=Log.Origem.MODAL)


def linha_id(marca,nome):
    return hashlib.sha256((marca+'\0'+chave(nome)).encode()).hexdigest()


def invalidar():
    from .catalogo_agro import invalidar_cache_catalogo_slim_pdv,invalidar_cache_facetas_gestao
    invalidar_cache_catalogo_slim_pdv()
    invalidar_cache_facetas_gestao()
    cache.delete_many(['delivery_marcas_v2','delivery_equivalencias_v2'])


def atualizar(t,pk,antes,novo):
    args={'marca':novo}
    if any(c.name=='atualizado_em' for c in t._meta.fields):
        args['atualizado_em']=timezone.now()
    exigir(t.objects.filter(pk=pk,marca=antes).update(**args)==1,'Conflito de edição. Operação cancelada.')


def rotulo_linha(t,row):
    if row is None:
        return ''
    if t is Produto:
        return (row.nome or row.codigo_interno or row.produto_externo_id or str(row.pk))[:80]
    pid=getattr(row,'produto_externo_id',None)
    if pid:
        p=Produto.objects.filter(produto_externo_id=pid).first()
        if p:
            return (p.nome or pid)[:80]
        return str(pid)[:80]
    return str(row.pk)


def lote_marca(request,data,operador):
    tipo=data['tipo']
    reversao=tipo=='desfazer'
    fora=[]
    lote=None
    if reversao:
        lote=Termo.objects.select_for_update().filter(tipo='lote',chave=data.get('lote')).first()
        exigir(lote and not lote.dados.get('desfeito'),'Lote indisponível.')
        antes,novo=lote.valor,lote.dados['origem']
        ids=[]
        for t,pks in zip(TABELAS,lote.dados['ids']):
            rows={r.pk:r for r in t.objects.select_for_update().filter(pk__in=pks)}
            ok=[]
            for pk in pks:
                row=rows.get(pk)
                if row is not None and row.marca==antes:
                    ok.append(pk)
                else:
                    nome=rotulo_linha(t,row) or str(pk)
                    if nome not in fora:
                        fora.append(nome)
            ids.append(ok)
        exigir(Termo.objects.filter(tipo='anterior',chave=novo,valor=antes,dados__lote=lote.chave).exists(),'Equivalência alterada.')
    else:
        antes,novo=limpo(data.get('antes'),120),limpo(data.get('valor'),120)
        exigir(antes and len(novo)>=2 and antes!=novo,'Confira as grafias.')
        exigir(not Termo.objects.filter(tipo='anterior',chave__in=[antes,novo]).exists(),'Resolva a equivalência existente antes de juntar.')
        ids=[list(t.objects.select_for_update().filter(marca=antes).order_by('pk').values_list('pk',flat=True)) for t in TABELAS]
        exigir(any(ids) or antes in listas()['marca'],'Marca de origem desconhecida.')
    origem,destino=(novo,antes) if reversao else (antes,novo)
    linhas=list(Termo.objects.select_for_update().filter(tipo='linha',dados__marca=origem))
    ref=[tipo,request.user.pk,antes,novo,ids,data.get('lote'),[t.pk for t in linhas],fora]
    digest=hashlib.sha256(json.dumps(ref,default=str).encode()).hexdigest()
    if not data.get('token'):
        return JsonResponse(dict(ok=True,contagens=list(map(len,ids)),antes=antes,valor=novo,fora=fora,
                                 token=signing.dumps(digest,salt='marca2')))
    try:
        exigir(signing.loads(data['token'],salt='marca2',max_age=180)==digest,'Impacto alterado.')
    except signing.BadSignature as exc:
        raise ValueError('Confirmação expirada.') from exc
    exigir(operador,'PIN inválido.')
    for t,pks in zip(TABELAS,ids):
        for pk in pks:
            atualizar(t,pk,antes,novo)
    quando=timezone.now().isoformat()
    if reversao:
        if not fora:
            Termo.objects.filter(tipo='anterior',chave=novo,dados__lote=lote.chave).delete()
            Termo.objects.filter(tipo='linha', dados__lote=lote.chave).delete()
        lote.dados['desfeito']=True
        lote.dados['desfeito_por']=operador
        lote.dados['desfeito_em']=quando
        lote.dados['fora']=fora
        lote.save()
    else:
        carimbos=[]
        for t,pks in zip(TABELAS,ids):
            if any(c.name=='atualizado_em' for c in t._meta.fields):
                carimbos.append({str(pk): (quando_linha.isoformat() if quando_linha else '') for pk,quando_linha in t.objects.filter(pk__in=pks).values_list('pk','atualizado_em')})
            else:
                carimbos.append({})
        lote=Termo.objects.create(tipo='lote',chave=uuid.uuid4().hex,valor=novo,dados={'origem':antes,'ids':ids,'carimbos':carimbos,'operador':operador,'quando':quando})
        Termo.objects.create(tipo='anterior',chave=antes,valor=novo,dados={'lote':lote.chave})
        for linha in linhas:
            Termo.objects.get_or_create(tipo='linha',chave=linha_id(novo,linha.valor),
                  defaults={'valor':linha.valor,'dados':{'marca':novo,'lote':lote.chave}})
    auditar(request,'faceta_marca',antes,novo,operador)
    auditar(request,'marca_delivery',antes,novo+' '+lote.chave+' '+tipo,operador)
    transaction.on_commit(invalidar)
    return JsonResponse({'ok':True,'valor':novo,'lote':lote.chave,'fora':fora,'operador':operador})


@login_required(login_url='/entrar/')
@require_http_methods(['GET','POST'])
def opcoes(request):
    staff=request.user.is_staff
    if request.method=='GET':
        return JsonResponse(dict(ok=True,staff=staff,marcas=MARCAS_LIBERADO,**listas()))
    from .views import validar_pin_operador,rotulo_operador_pin
    try:
        data=json.loads(request.body)
        exigir(isinstance(data,dict),'Pedido inválido.')
        tipo=data.get('tipo')
        if tipo in ('corrigir','desfazer') and not MARCAS_LIBERADO:
            return JsonResponse({'erro':'Fluxo de marca pendente de validação no teste.'},status=403)
        if tipo=='cores' and not staff:
            return JsonResponse({'erro':'Restrito à gestão.'},status=403)
        operador=''
        if tipo not in ('corrigir','desfazer') or data.get('token'):
            if pin_marca_bloqueado(request.user):
                return JsonResponse({'erro':'Muitas tentativas de PIN. Aguarde um minuto.'},status=429)
            pin=str(data.get('pin') or '').strip()
            ok,erro=validar_pin_operador(pin)
            if not (ok and pin):
                registrar_pin_errado(request.user)
                exigir(False, erro or 'PIN inválido.')
            operador=rotulo_operador_pin(pin)
            if not operador:
                registrar_pin_errado(request.user)
                exigir(False,'PIN inválido.')
            limpar_pin_errado(request.user)
        with transaction.atomic():
            if tipo in ('corrigir','desfazer'):
                return lote_marca(request,data,operador)
            if tipo=='cores':
                valores=data.get('cores')
                exigir(isinstance(valores,list) and len(valores)==4 and all(isinstance(c,str) and re.fullmatch('#[a-fA-F0-9]{6}',c) for c in valores),'Cores inválidas.')
                auditar(request,'cores_delivery',str(cores()),str(valores),operador)
                for i,c in enumerate(valores):
                    Termo.objects.update_or_create(tipo='cor',chave=str(i),defaults={'valor':c})
                return JsonResponse({'ok':True})
            exigir(tipo in ('linha','sabor'),'Termo inválido.')
            valor=limpo(data.get('valor'),120 if tipo=='linha' else 200)
            exigir(bool(valor),'Preencha o nome.')
            marca=limpo(data.get('marca',''),120) if tipo=='linha' else ''
            if tipo=='linha':
                exigir(marca and marca in listas()['marca'],'Escolha a marca.')
            termo,criado=Termo.objects.get_or_create(tipo=tipo,chave=linha_id(marca,valor),
                             defaults={'valor':valor,'dados':{'marca':marca}})
            if criado:
                auditar(request,'delivery_'+tipo,'',termo.valor,operador)
            return JsonResponse(dict(ok=True,valor=termo.valor))
    except (ValueError,TypeError) as exc:
        return JsonResponse({'erro':str(exc)[:200]},status=400)
