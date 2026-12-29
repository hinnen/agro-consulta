window.GMAdmin=(()=>{
const {esc,labels,colors,card,detail}=GMV,$=id=>document.getElementById(id);
const api='/api/produtos/gestao/delivery/opcoes/';
async function request(data){
 const res=await fetch(data?.tipo==='marca'?'/api/produtos/cadastro/faceta-nova/':api,data?{method:'POST',headers:{'Content-Type':'application/json','X-CSRFToken':document.querySelector('[name=csrfmiddlewaretoken]').value},body:JSON.stringify(data)}:{});
 const j=await res.json(); if(!res.ok||!j.ok)throw Error(j.erro||'Falha no cadastro');return j;
}
function pin(){
 return new Promise(resolve=>{
 const d=document.createElement('dialog');d.className='gm';d.style.cssText='padding:20px;margin:auto;border-radius:15px;max-width:94vw';
 d.innerHTML='<form method="dialog"><label>PIN do operador<input autofocus required type="password" maxlength="12" autocomplete="off" inputmode="numeric" style="display:block;border:1px solid #888;margin:12px 0"></label><button class="back" formnovalidate value="não">Cancelar</button> <button class="cta" value="sim">Confirmar</button></form>';
 document.body.append(d);d.onclose=()=>{resolve(d.returnValue==='sim'?d.querySelector('input').value:'');d.remove()};d.showModal();
 });
}
function fill(el,options,value){
 el.replaceChildren(new Option('Selecione…',''));
 options.forEach(v=>el.add(new Option(v,v)));
 el.value=value||'';
}
const fold=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').trim().toLowerCase().replace(/\s*,\s*/g,', ');
function suggest(t,opts){
 let [base='',sabor='']=t.split('|').map(x=>x.trim()),m=base.match(/\b(\d{1,3})\s*%/);
 base=base.replace(/\b\d{1,3}\s*%/,'').trim();
 let marca=[...opts.marca].sort((a,b)=>b.length-a.length).find(x=>(fold(base)+' ').startsWith(fold(x)+' '))||'';
 return {marca,linha:marca?base.slice(marca.length).trim():base,sabor:t.split('|').length>=3?sabor:'',proteina:m&&+m[1]<=100?+m[1]:null};
}
let current,read=()=>null,observer;
function mount(item,opts,demo=false){
 const form=$('gm-fields'),pre=$('gm-preview'),f=item.ficha||{},hint=suggest(item.titulo||'',opts);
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
 form.innerHTML='<label><input type="checkbox" id="gm-enable" '+(item.ficha?.ativa!==false&&item.ficha?'checked':'')+'> Usar ficha separada neste cartão</label>'+
 (!item.ficha?'<div class="hint">Sugestão para revisar · '+esc([hint.marca,hint.linha,hint.sabor,hint.proteina?hint.proteina+'%':''].filter(Boolean).join(' · '))+' <button type="button" class="back" id="gm-suggest">Usar sugestão</button><small>Somente valores cadastrados serão selecionados. Confira antes de salvar.</small></div>':'')+
 '<div class="fields">'+keys.map(k=>'<label>'+({marca:'Marca',linha:'Linha',sabor:'Sabor principal',complementar:'Sabor secundário'})[k]+'<span class="rowgm"><select id="gm-'+k+'"></select><button type="button" aria-label="Cadastrar '+k+'" id="new-'+k+'">+</button></span></label>').join('')+
 '<label>Segmento<select id="gm-seg"><option value="">Selecione…</option>'+labels.map((t,i)=>'<option value="'+(i+1)+'">'+t+'</option>').join('')+'</select></label><label>Proteína (%)<input type="number" step="1" min="1" max="100" id="gm-prot"></label><label>Título manual (vazio usa as categorias)<input maxlength="200" id="gm-manual"></label></div><button type="button" id="gm-edit" class="back">Corrigir marca no cadastro e PDV</button>';
 pre.innerHTML='<div class="tabs"><button type="button" class="mode">Cartão da lista</button><button type="button" class="mode">Página do produto</button></div><div class="preview"></div>';
 const box=pre.querySelector('.preview');
 function data(){
   let prot=$('gm-prot');
   return {revisao:f.revisao||0,marca:$('gm-marca').value,linha:$('gm-linha').value,sabor:$('gm-sabor').value,complementar:$('gm-complementar').value,segmento:+$('gm-seg').value,proteina:prot.value?Number(prot.value):null,titulo_manual:$('gm-manual').value.trim()};
 }
 function draw(){
  let v=data(),enabled=$('gm-enable').checked;
  if($('cfg-titulo'))$('cfg-titulo').closest('label').hidden=enabled;
  const nivel=id=>{let el=$(id);return +el?.value>0?el.selectedOptions[0]?.textContent:''};
  v.titulo=v.titulo_manual||['cfg-sub','cfg-sub2','cfg-sub3','cfg-sub4'].map(nivel).filter(Boolean).join(' · ')||nivel('cfg-cat')||item.categoria;
  $('gm-manual').placeholder=v.titulo||'Automático';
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
  let p={nome:v.marca+' '+v.linha,imagem:img?img.getAttribute('src'):item.foto,descricao:$('cfg-desc')?.value,ficha:v,embalagens:list,preco_lista:prices.length?Math.min(...prices):null,por_kg:!!kg.length,preco_desde:!kg.length&&prices.length>1};
  pre.querySelectorAll('.mode:not(.detail *)').forEach((b,i)=>{b.setAttribute('aria-pressed',String(!!i===page));b.onclick=()=>{page=!!i;draw()}});
  if(page)detail(box,p,list[0].id,()=>{page=false;draw()},(e,r)=>alert('Simulação · '+GMV.money(r.total)));
  else card(box,p,()=>{page=true;draw()});
 }
 function apply(src){
   keys.forEach(k=>fill($('gm-'+k),valores(k),valores(k).find(v=>fold(v)===fold(src[k]||''))));
   $('gm-seg').value=src.segmento||'';$('gm-prot').value=src.proteina??'';$('gm-manual').value=src.titulo_manual||'';
   draw();
 }
 async function change(k){
  try{
   let tipo=k==='complementar'?'sabor':k,marca=$('gm-marca').value;
   if(k==='linha'&&!marca)throw Error('Selecione uma marca primeiro.');
   let valor=prompt('Cadastrar '+tipo,hint[k]||'')?.trim();
   if(!valor)return;
   if(demo){
    if(k==='linha')opts.linhas[marca]??=[];
    if(!valores(k).includes(valor))valores(k).push(valor);
   }else{
    const senha=await pin();if(!senha)return;
    let j=await request({tipo,marca,valor,pin:senha});
    valor=j.valor||valor;opts=await request();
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
 if($('gm-suggest'))$('gm-suggest').onclick=()=>{$('gm-enable').checked=true;apply(hint)};
 read=()=>{
   if(!$('gm-enable').checked)return item.ficha&&f.ativa?{ativa:false,revisao:f.revisao}:null;
   let v=data();if(!v.marca||!v.segmento||!$('gm-prot').validity.valid)throw Error('Confira marca, segmento e proteína inteira.');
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
      data.antes=prompt('Grafia exata de origem')?.trim();if(!data.antes)return;
      data.valor=prompt('Grafia de destino. Se já existir, as marcas serão unificadas.')?.trim();if(!data.valor)return;
    }else{data.lote=prompt('Identificador do lote')?.trim();if(!data.lote)return}
    const r=await request(data);
    const fora=(r.fora&&r.fora.length)?'\nFicam de fora, porque a marca mudou no meio: '+r.fora.join(', ')+'.':'';
    if(!confirm('Alteração global '+r.antes+' → '+r.valor+'\nProdutos, sobrescritas, variações e grupos, respectivamente: '+r.contagens.join(', ')+'.'+fora+' O relatório histórico será reagrupado. Confirmar?'))return;
    data.token=r.token;data.pin=await pin();if(!data.pin)return;
    const res=await request(data);
    if(res.fora&&res.fora.length)alert('Desfeito. Ficaram de fora: '+res.fora.join(', ')+'.');
    prompt('Concluído. Identificador do lote',res.lote);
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
      data.antes=prompt('Grafia exata de origem')?.trim();if(!data.antes)return;
      data.valor=prompt('Grafia de destino. Se já existir, as marcas serão unificadas.')?.trim();if(!data.valor)return;
    }else{data.lote=prompt('Identificador do lote')?.trim();if(!data.lote)return}
    const r=await request(data);
    const fora=(r.fora&&r.fora.length)?'\nFicam de fora, porque a marca mudou no meio: '+r.fora.join(', ')+'.':'';
    if(!confirm('Alteração global '+r.antes+' → '+r.valor+'\nProdutos, sobrescritas, variações e grupos, respectivamente: '+r.contagens.join(', ')+'.'+fora+' O relatório histórico será reagrupado. Confirmar?'))return;
    data.token=r.token;data.pin=await pin();if(!data.pin)return;
    const res=await request(data);
    if(res.fora&&res.fora.length)alert('Desfeito. Ficaram de fora: '+res.fora.join(', ')+'.');
    prompt('Concluído. Identificador do lote',res.lote);
  }catch(e){alert(e.message)}};
 }
}
return {mount,open,palette,marcas,suggest,read:()=>read()};
})();
