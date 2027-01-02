window.GMAdmin=(()=>{
const {esc,labelsCadastro,colors,card,detail}=GMV,$=id=>document.getElementById(id);
const labels=labelsCadastro||GMV.labels;
const api='/api/produtos/gestao/delivery/opcoes/';
async function request(data){
 const res=await fetch(data?.tipo==='marca'?'/api/produtos/cadastro/faceta-nova/':api,data?{method:'POST',headers:{'Content-Type':'application/json','X-CSRFToken':document.querySelector('[name=csrfmiddlewaretoken]').value},body:JSON.stringify(data)}:{});
 const j=await res.json(); if(!res.ok||!j.ok)throw Error(j.erro||'Falha no cadastro');return j;
}
function pedirTexto(titulo,valor){
 return new Promise(resolve=>{
  const box=document.createElement('div');
  box.className='fixed inset-0 flex items-center justify-center p-4 bg-slate-900/50';
  box.style.zIndex='120';
  box.innerHTML='<div class="bg-white rounded-2xl border-2 border-emerald-200 shadow-xl max-w-lg w-full p-5"><h4 class="text-base font-black uppercase text-slate-800 mb-1">'+esc(titulo)+'</h4><p class="text-xs font-semibold text-slate-600 mb-3">Só use se não achar na lista.</p><label class="block mb-4"><span class="text-[11px] font-black uppercase text-slate-500 mb-1 block">Nome novo</span><input type="text" class="w-full min-h-[50px] px-3 rounded-lg border-2 border-slate-200 text-base font-bold" autocomplete="off"></label><p class="hidden text-sm font-bold text-red-700 mb-2" data-erro></p><div class="flex justify-end gap-2"><button type="button" class="min-h-[50px] px-4 rounded-xl text-sm font-black uppercase border-2 border-slate-200 text-slate-700" data-nao>Cancelar</button><button type="button" class="min-h-[50px] px-5 rounded-xl text-sm font-black uppercase bg-emerald-600 text-white border-2 border-emerald-700" data-sim>Continuar</button></div></div>';
  document.body.append(box);
  const inp=box.querySelector('input'); inp.value=valor||'';
  const fecha=v=>{box.remove();resolve(v)};
  box.querySelector('[data-nao]').onclick=()=>fecha('');
  box.querySelector('[data-sim]').onclick=()=>{const t=inp.value.trim();if(t.length<2){const e=box.querySelector('[data-erro]');e.textContent='Informe o nome.';e.classList.remove('hidden');return}fecha(t)};
  inp.addEventListener('keydown',ev=>{if(ev.key==='Enter'){ev.preventDefault();box.querySelector('[data-sim]').click()}if(ev.key==='Escape')fecha('')});
  setTimeout(()=>inp.focus(),30);
 });
}
function pedirConfirma(texto){
 return new Promise(resolve=>{
  const box=document.createElement('div');
  box.className='fixed inset-0 flex items-center justify-center p-4 bg-slate-900/50';
  box.style.zIndex='125';
  box.innerHTML='<div class="bg-white rounded-2xl border-2 border-emerald-200 shadow-xl max-w-lg w-full p-5"><p class="text-sm font-bold text-slate-800 mb-4">'+esc(texto)+'</p><div class="flex justify-end gap-2"><button type="button" class="min-h-[50px] px-4 rounded-xl text-sm font-black uppercase border-2 border-slate-200 text-slate-700" data-nao>Não</button><button type="button" class="min-h-[50px] px-5 rounded-xl text-sm font-black uppercase bg-emerald-600 text-white border-2 border-emerald-700" data-sim>Sim, só alterar</button></div></div>';
  document.body.append(box);
  const fecha=v=>{box.remove();resolve(v)};
  box.querySelector('[data-nao]').onclick=()=>fecha(false);
  box.querySelector('[data-sim]').onclick=()=>fecha(true);
 });
}
function pin(){
 return new Promise(resolve=>{
  const box=document.createElement('div');
  box.className='fixed inset-0 flex items-center justify-center p-4 bg-slate-950/90';
  box.style.zIndex='130';
  const keys=['1','2','3','4','5','6','7','8','9','clear','0','ok'];
  box.innerHTML='<div class="w-full max-w-sm rounded-2xl border border-slate-600/80 bg-slate-900 shadow-2xl overflow-hidden text-slate-100"><div class="px-5 pt-5 pb-2 text-center border-b border-slate-700/80"><p class="text-[10px] font-black uppercase tracking-[0.2em] text-emerald-400/90">SisVale</p><h2 class="mt-1 text-lg font-black text-white">PIN do operador</h2><p class="text-xs text-slate-400 mt-1 font-semibold">Digite seu PIN</p></div><div class="p-5 space-y-4"><input type="password" maxlength="12" inputmode="numeric" autocomplete="off" class="w-full text-center text-2xl font-black tracking-[0.4em] py-3 rounded-xl border-2 border-slate-600 bg-slate-800 text-white outline-none" placeholder="····"><div class="grid grid-cols-3 gap-2 select-none">'+keys.map(k=>'<button type="button" data-d="'+k+'" class="py-3.5 rounded-xl font-black '+(k==='ok'?'bg-emerald-600 border border-emerald-500 text-sm uppercase text-white':k==='clear'?'bg-slate-800 border border-slate-600 text-xs uppercase text-amber-400':'bg-slate-800 border border-slate-600 text-lg text-white')+'">'+(k==='clear'?'Limpar':k==='ok'?'OK':k)+'</button>').join('')+'</div><button type="button" class="w-full py-2 text-xs font-bold uppercase text-slate-400" data-nao>Cancelar</button></div></div>';
  document.body.append(box);
  const inp=box.querySelector('input');
  const fecha=v=>{box.remove();resolve(v)};
  box.querySelector('[data-nao]').onclick=()=>fecha('');
  box.querySelectorAll('[data-d]').forEach(b=>b.onclick=()=>{
   const d=b.getAttribute('data-d');
   if(d==='clear')inp.value='';
   else if(d==='ok')fecha(inp.value.trim());
   else if(inp.value.length<12)inp.value+=d;
  });
  inp.addEventListener('keydown',ev=>{if(ev.key==='Enter')fecha(inp.value.trim());if(ev.key==='Escape')fecha('')});
  setTimeout(()=>inp.focus(),30);
 });
}
function fill(el,options,value){
 el.replaceChildren(new Option('Selecione…',''));
 const lista=[...options];
 if(value&&!lista.includes(value))lista.push(value);
 lista.forEach(v=>el.add(new Option(v,v)));
 el.value=value||'';
}
const fold=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').trim().toLowerCase().replace(/\s*,\s*/g,', ');
function suggest(t,opts,extra){
 const texto=[t,extra].filter(Boolean).join(' | ');
 let [base='',sabor='']=String(t||'').split('|').map(x=>x.trim()),m=texto.match(/\b(\d{1,3})\s*%/);
 base=base.replace(/\b\d{1,3}\s*%/,'').trim();
 let marca=[...opts.marca].sort((a,b)=>b.length-a.length).find(x=>(fold(base)+' ').startsWith(fold(x)+' ')||(' '+fold(texto)+' ').includes(' '+fold(x)+' '))||'';
 const linhaFonte=marca?base.replace(new RegExp(marca.replace(/[.*+?^${}()|[\]\\]/g,'\\$&'),'i'),'').trim():base;
 const sabores=[...(opts.sabor||[])].sort((a,b)=>b.length-a.length);
 const saborAchado=sabores.find(x=>fold(texto).includes(fold(x)))||'';
 return {marca,linha:linhaFonte,sabor:sabor||saborAchado,proteina:m&&+m[1]<=100?+m[1]:null};
}
let current,read=()=>null,observer;
function mount(item,opts,demo=false){
 const form=$('gm-fields'),pre=$('gm-preview'),f=item.ficha||{},hint=suggest(item.titulo||item.nome||'',opts,[item.categoria,item.subcategoria,item.nome].filter(Boolean).join(' '));
 let page=false;
 const keys=['marca','linha','sabor','complementar'];
 const linhas=()=>opts.linhas?.[$('gm-marca').value]||[];
 const valores=k=>k==='linha'?linhas():opts[k==='complementar'?'sabor':k];
 document.querySelectorAll('#cfg-tams [data-tam-id]').forEach(row=>{
    const id=row.dataset.tamId;
    let el=document.createElement('select');el.dataset.forma=id;el.setAttribute('aria-label','Forma de venda '+id);
    el.style.cssText='display:block;min-height:44px;border:1px solid #abc;border-radius:8px;max-width:100%;margin-top:6px';
    for(let [v,t] of [['auto','Automático'],['granel','A granel'],['fechada','Embalagem fechada']])el.add(new Option(t,v));
    el.value=item.formas?.[id]||'auto';row.cells[0].append(el);
 });
 form.innerHTML= '<label><input type="checkbox" id="gm-enable" '+(item.ficha&&item.ficha.ativa!==false&&item.ficha.revisao?'checked':'')+'> Usar ficha separada neste cartão</label>'+
 '<p class="hint">Desmarcada, o cartão do cliente não usa a ficha. Categoria, proteína, título e foto continuam salvos.</p>'+
 (!(item.ficha&&item.ficha.revisao)?'<div class="hint">Sugestão opcional · '+esc([hint.marca,hint.linha,hint.sabor,hint.proteina?hint.proteina+'%':''].filter(Boolean).join(' · '))+' <button type="button" class="back" id="gm-suggest">Usar sugestão</button><small>Não é obrigatório. Só preenche o que já existe no cadastro. Confira antes de salvar.</small></div>':'')+
 '<div class="fields">'+keys.map(k=>'<label>'+({marca:'Marca',linha:'Linha',sabor:'Sabor principal',complementar:'Sabor secundário'})[k]+'<span class="rowgm"><select id="gm-'+k+'"></select><button type="button" aria-label="Cadastrar '+k+'" id="new-'+k+'">+</button></span></label>').join('')+
 '<label>Segmento<select id="gm-seg"><option value="">Selecione…</option>'+labels.map((t,i)=>'<option value="'+(i+1)+'">'+t+'</option>').join('')+'</select></label><label>Proteína (%)<input type="number" step="1" min="1" max="100" id="gm-prot"></label><input type="hidden" id="gm-manual"></div><button type="button" id="gm-edit" class="back">Corrigir marca no cadastro e PDV</button>';
 pre.innerHTML='<div class="tabs"><button type="button" class="mode">Cartão da lista</button><button type="button" class="mode">Página do produto</button></div><div class="preview"></div>';
 const box=pre.querySelector('.preview');
 function data(){
   let prot=$('gm-prot');
   const titulo=($('cfg-titulo')&&$('cfg-titulo').value.trim())||$('gm-manual').value.trim();
   return {revisao:f.revisao||0,marca:$('gm-marca').value,linha:$('gm-linha').value,sabor:$('gm-sabor').value,complementar:$('gm-complementar').value,segmento:+$('gm-seg').value,proteina:prot.value?Number(prot.value):null,titulo_manual:titulo};
 }
 function draw(){
  let v=data(),enabled=$('gm-enable').checked;
  if($('cfg-titulo'))$('cfg-titulo').closest('label').hidden=false;
  const nivel=id=>{let el=$(id);return +el?.value>0?el.selectedOptions[0]?.textContent:''};
  const tituloTela=($('cfg-titulo')&&$('cfg-titulo').value.trim())||v.titulo_manual;
  v.titulo=tituloTela||['cfg-sub','cfg-sub2','cfg-sub3','cfg-sub4'].map(nivel).filter(Boolean).join(' · ')||nivel('cfg-cat')||item.categoria;
  if($('cfg-titulo')&&!$('cfg-titulo').value)$('cfg-titulo').placeholder=v.titulo||'Vazio = nome das categorias';
  v.cor=opts.cores[v.segmento-1];
  let list=(item.tamanhos||[]).map(t=>{
   let id=String(t.id||t.produto_id),row=Array.from(document.querySelectorAll('#cfg-tams [data-tam-id]')).find(r=>r.dataset.tamId===id);
   let rotulo=row?.querySelector('[data-tam-peso]').value||t.rotulo||t.peso_texto||t.nome;
   const modo=row?.querySelector('[data-forma]')?.value||item.formas?.[id]||'auto';
   const granel=modo==='granel'||modo==='auto'&&['KG','KG.','KGS','KILO','QUILO'].includes((t.unidade||'').trim().toUpperCase());
   return {id,rotulo,preco:item.precos?.[id],granel,ordem:+row?.querySelector('[data-tam-ordem]').value||9999};
  }).sort((a,b)=>a.ordem-b.ordem);
  if(!list.length)list=[{id:item.id,rotulo:'Único',preco:item.precos?.[item.id]}];
  let kg=list.filter(x=>x.granel&&x.preco>0).map(x=>x.preco);
  let img=$('cfg-foto-prev');
  let prices=list.map(x=>x.preco).filter(x=>x!=null);
  if(kg.length)prices=kg;
  let p={nome:v.marca+' '+v.linha,imagem:img?img.getAttribute('src'):item.foto,fotos:item.fotos||[],descricao:$('cfg-desc')?.value,ficha:v,embalagens:list,preco_lista:prices.length?Math.min(...prices):null,por_kg:!!kg.length,preco_desde:list.length>1,categoria_nome:nivel('cfg-cat')||item.categoria||'',subcategoria_nome:nivel('cfg-sub')||item.subcategoria||'',subcategoria2_nome:nivel('cfg-sub2')||'',subcategoria3_nome:nivel('cfg-sub3')||'',subcategoria4_nome:nivel('cfg-sub4')||''};
  pre.querySelectorAll('.mode:not(.detail *)').forEach((b,i)=>{b.setAttribute('aria-pressed',String(!!i===page));b.onclick=()=>{page=!!i;draw()}});
  if(page)detail(box,p,list[0].id,()=>{page=false;draw()},(e,r)=>alert('Simulação · '+GMV.money(r.total)));
  else card(box,p,()=>{page=true;draw()});
 }
 function apply(src){
   keys.forEach(k=>{
     const atual=src[k]||'';
     const lista=valores(k);
     fill($('gm-'+k),lista,lista.includes(atual)?atual:(lista.find(v=>fold(v)===fold(atual))||atual));
   });
   $('gm-seg').value=src.segmento||'';$('gm-prot').value=src.proteina??'';$('gm-manual').value=src.titulo_manual||'';
   if($('cfg-titulo')&&src.titulo_manual)$('cfg-titulo').value=src.titulo_manual;
   draw();
 }
 async function change(k){
  try{
   let tipo=k==='complementar'?'sabor':k,marca=$('gm-marca').value;
   if(k==='linha'&&!marca)throw Error('Selecione uma marca primeiro.');
   let valor=await pedirTexto('Cadastrar '+tipo,hint[k]||'');
   if(!valor)return;
   if(demo){
    if(k==='linha')opts.linhas[marca]??=[];
    if(!valores(k).includes(valor))valores(k).push(valor);
   }else{
    const senha=await pin();if(!senha)return;
    let j=await request({tipo,marca,valor,pin:senha});
    if(k==='marca'&&j.precisa_confirmar){
     const atual=j.grafia_atual||'';
     const alterar=await pedirConfirma('A marca «'+atual+'» já existe. Quer só alterar a grafia para «'+valor+'»?');
     if(!alterar){valor=atual||valor;opts=await request();}
     else{
      j=await request({tipo,marca,valor,pin:senha,confirmar_grafia:true});
      valor=j.valor||valor;opts=await request();
     }
    }else{
     valor=j.valor||valor;opts=await request();
    }
    if(!form.contains($('gm-'+k))||current!==item)return;
   }
   fill($('gm-'+k),valores(k),valor);
   if(k==='marca')fill($('gm-linha'),linhas(),'');
   if(tipo==='sabor'){let outro=k==='sabor'?'complementar':'sabor';fill($('gm-'+outro),opts.sabor,$('gm-'+outro).value)}
   draw();
  }catch(e){alert(e.message)}
 }
 keys.forEach(k=>$('new-'+k).onclick=()=>change(k));
 $('gm-marca').onchange=()=>fill($('gm-linha'),linhas(),'');
 $('gm-edit').hidden=!opts.marcas;
 $('gm-edit').onclick=()=>window.open('/catalogo/gestao/#gm-cores','_blank','noopener');
 if($('gm-suggest'))$('gm-suggest').onclick=()=>{apply(hint)};
 read=()=>{
   const enabled=$('gm-enable').checked;
   let v=data();
   v.ativa=enabled;
   const filled=!!(v.marca||v.linha||v.sabor||v.complementar||v.segmento||v.proteina||v.titulo_manual);
   if(!filled)return (!enabled&&item.ficha&&f.ativa)?{ativa:false,revisao:f.revisao||0}:null;
   if(enabled){
     if(!v.marca||!v.segmento||!$('gm-prot').validity.valid)throw Error('Confira marca, segmento e proteína inteira.');
   }else if(v.proteina!=null&&!$('gm-prot').validity.valid){
     throw Error('Proteína inteira entre 1 e 100.');
   }
   if(!v.segmento){
     if(f.segmento)v.segmento=+f.segmento;
     else return null;
   }
   return v;
 };
 const panel=$('dl-cfg')||form;
 panel.oninput=panel.onchange=e=>{if(!pre.contains(e.target))queueMicrotask(draw)};
 observer?.disconnect();
 if($('cfg-foto-prev')){observer=new MutationObserver(draw);observer.observe($('cfg-foto-prev'),{attributes:true,attributeFilter:['src']})}
 apply({marca:item.marca||'',...f});
}
async function open(item){
 current=item;read=()=>{throw Error('Aguarde os cadastros. Se houver falha, reabra o cartão.')};
 $('gm-fields').textContent='Carregando opções…';$('gm-preview').textContent='';
 try{const opts=await request();if(current===item)mount(item,opts)}catch(e){$('gm-fields').textContent='Erro ao abrir ficha. Reabra o cartão.'}
}
async function palette(root){
 const opts=await request();
 root.innerHTML='<b>Cores dos segmentos</b><div class="fields">'+labels.map((n,i)=>'<label>'+n+'<input type="color" value="'+opts.cores[i]+'"></label>').join('')+'</div><button type="button" class="cta">Salvar cores</button>';
 const area=document.createElement('div');area.className='tabs';root.append(area);
 if(opts.marcas) for(const tipo of ['corrigir','desfazer']){
  let b=document.createElement('button');b.type='button';b.className='back';area.append(b);
  b.textContent=tipo==='corrigir'?'Corrigir ou unificar marca':'Desfazer lote de marca';
  b.onclick=async()=>{try{
    let data={tipo};
    if(tipo==='corrigir'){
      data.antes=await pedirTexto('Grafia exata de origem');if(!data.antes)return;
      data.valor=await pedirTexto('Grafia de destino. Se já existir, as marcas serão unificadas.');if(!data.valor)return;
    }else{data.lote=await pedirTexto('Identificador do lote');if(!data.lote)return}
    const r=await request(data);
    const fora=(r.fora&&r.fora.length)?'\nFicam de fora, porque a marca mudou no meio: '+r.fora.join(', ')+'.':'';
    if(!confirm('Alteração global '+r.antes+' → '+r.valor+'\nProdutos, sobrescritas, variações e grupos, respectivamente: '+r.contagens.join(', ')+'.'+fora+' O relatório histórico será reagrupado. Confirmar?'))return;
    data.token=r.token;data.pin=await pin();if(!data.pin)return;
    const res=await request(data);
    if(res.fora&&res.fora.length)alert('Desfeito. Ficaram de fora: '+res.fora.join(', ')+'.');
    await pedirTexto('Concluído. Identificador do lote',res.lote);
  }catch(e){alert(e.message)}};
 }
 root.querySelector('button').onclick=async()=>{try{const p=await pin();if(!p)return;await request({tipo:'cores',pin:p,cores:Array.from(root.querySelectorAll('input'),x=>x.value)});alert('Cores salvas.')}catch(e){alert(e.message)}};
}
async function marcas(root){
 const opts=await request();
 if(!opts.marcas){root.hidden=true;return}
 root.hidden=false;
 root.innerHTML='<b>Marca no cadastro e no PDV</b>';
 const area=document.createElement('div');area.className='tabs';root.append(area);
 for(const tipo of ['corrigir','desfazer']){
  let b=document.createElement('button');b.type='button';b.className='back';area.append(b);
  b.textContent=tipo==='corrigir'?'Corrigir ou unificar marca':'Desfazer lote de marca';
  b.onclick=async()=>{try{
    let data={tipo};
    if(tipo==='corrigir'){
      data.antes=await pedirTexto('Grafia exata de origem');if(!data.antes)return;
      data.valor=await pedirTexto('Grafia de destino. Se já existir, as marcas serão unificadas.');if(!data.valor)return;
    }else{data.lote=await pedirTexto('Identificador do lote');if(!data.lote)return}
    const r=await request(data);
    const fora=(r.fora&&r.fora.length)?'\nFicam de fora, porque a marca mudou no meio: '+r.fora.join(', ')+'.':'';
    if(!confirm('Alteração global '+r.antes+' → '+r.valor+'\nProdutos, sobrescritas, variações e grupos, respectivamente: '+r.contagens.join(', ')+'.'+fora+' O relatório histórico será reagrupado. Confirmar?'))return;
    data.token=r.token;data.pin=await pin();if(!data.pin)return;
    const res=await request(data);
    if(res.fora&&res.fora.length)alert('Desfeito. Ficaram de fora: '+res.fora.join(', ')+'.');
    await pedirTexto('Concluído. Identificador do lote',res.lote);
  }catch(e){alert(e.message)}};
 }
}
return {mount,open,palette,marcas,suggest,read:()=>read()};
})();
