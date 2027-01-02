window.GMV=(()=>{
"use strict";
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>'&#'+c.charCodeAt(0)+';');
const money=c=>'R$ '+(Number(c)/100).toFixed(2).replace('.',',');
const cents=n=>Math.round(Number(n)*100);
const labels=['Essencial','Premium','Premium Especial','Super Premium'];
const labelsCadastro=['Standard','Premium','Premium Especial','Super Premium'];
const colors=['#657180','#075cf5','#de5a00','#7937ac'];
const kg=g=>g<1000?g+' g':(g/1000).toLocaleString('pt-BR',{maximumFractionDigits:3})+' kg';
const peso=g=>g<1000?g+' g':(g/1000).toLocaleString('pt-BR')+' kg';
const icons={tick:'<path d="M4 12l5 5L20 6"/>',cart:'<path d="M1 3h3l3 13h13l2-10H5"/><circle cx="9" cy="20" r="1"/><circle cx="18" cy="20" r="1"/>'};
function icon(i){return '<svg width="21" height="21" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">'+icons[i]+'</svg>'}
function calc(mode,n,p){
 if(!Number.isSafeInteger(n)||n<=0||!Number.isSafeInteger(p)||p<1)return null;
 if(mode==='un')return n<=99?{qtd:n,total:p*n}:null;
 if(mode==='g'&&n%100)return null;
 const g=mode==='g'?n:Math.max(500,Math.ceil((n*1000-500)/p));
 if(g<500||g>99000||mode==='brl'&&(2*n<p||n>99*p))return null;
 return {modo:mode,entrada:n,gramas:g,total:mode==='g'?Math.round(p*n/1000):n,preco_centavos:p};
}
function cor(v){return colors[(v&&v.segmento)-1]||colors[0]}
function theme(v){let c=cor(v);return 'style="--cat:'+c+';--tone:'+c+'"'}
// Faixas comerciais da GM (PB mínima em %), na ordem de labels. Não são notas nutricionais.
const faixasPB={
 gatoFilhote:[[26,32],[28,34],[31,36],[32,40]],
 gatoCastrado:[[24,29],[28,33],[30,37],[32,42]],
 gatoAdulto:[[24,28],[27,32],[30,35],[32,39]],
 filhoteP:[[22,27],[24,28],[26,30],[27,32]],
 filhote:[[20,27],[24,28],[26,30],[27,32]],
 adultoP:[[18,22],[20,24],[22,26],[23,30]],
 adulto:[[17,21],[19,23],[21,25],[24,30]],
 seniorP:[null,null,[22,27],[24,30]],
 senior:[null,null,[23,27],[24,30]]
};
function perfilPB(p,v){
 p=p||{};
 const normalizar=itens=>itens.filter(Boolean).join(' ').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
 const perfil=normalizar([p.categoria_nome,p.subcategoria_nome,p.subcategoria2_nome,p.subcategoria3_nome,p.subcategoria4_nome,p.categoria_slug,p.subcategoria_slug,p.path,(p.path_slugs||[]).join(' '),v.titulo]);
 const completo=normalizar([perfil,p.nome,v.linha]);
 const especie=/\b(gat[oa]s?|felin[oa]s?|cao|caes|cachorr[oa]s?|canin[oa]s?)\b/.test(perfil)?perfil:completo;
 const t=perfil||completo;
 if(/\b(umid[oa]s?|saches?|pates?|light|obesidade|renal|urinari[oa]|coadjuvantes?|terapeutic[oa]s?|alta performance|controle de peso|petiscos?|biscoitos?|obesos?|weight control|gastrointestinal|diabetic[oa]|hipoalergenic[oa]s?)\b/.test(completo))return;
 const gato=/\b(gat[oa]s?|felin[oa]s?|cats?|kittens?)\b/.test(especie);
 const cao=/\b(cao|caes|cachorr[oa]s?|canin[oa]s?|dogs?|puppy)\b/.test(especie);
 if(gato===cao)return;
 const filhote=/\b(filhotes?|junior|puppy|kittens?)\b/.test(t);
 const senior=/\b(senior|seniores|senio|idos[oa]s?)\b/.test(t)||/\b7\s*\+/.test(t);
 const adulto=/\badult[oa]s?\b/.test(t);
 const castrado=/\bcastrad[oa]s?\b/.test(t.replace(/\b(nao|sem)\s+castrad[oa]s?/g,''));
 if(filhote&&(senior||adulto||castrado))return;
 if(gato)return senior?null:filhote?'gatoFilhote':castrado?'gatoCastrado':adulto?'gatoAdulto':null;
 if(castrado||!(senior||filhote||adulto))return;
 const pequeno=/\b(pequen[oa]s?|mini|minis|miniatura)\b/.test(t);
 const geral=/\b(medi[oa]s?|grandes?|gigantes?|tod[oa]s)\b/.test(t);
 if(pequeno&&geral||senior&&!pequeno&&!geral)return;
 return (senior?'senior':filhote?'filhote':'adulto')+(pequeno?'P':'');
}
function seal(v,p){
 if(!v||!v.proteina)return '';
 const valor=Number(String(v.proteina).replace(',','.'));
 const faixa=faixasPB[perfilPB(p,v)]?.[v.segmento-1];
 let estilo='border-color:'+cor(v),extra='';
 if(faixa&&valor>0&&valor<=100){
  const [min,max]=faixa;
  const pct=Math.max(0,Math.min(100,100*(valor-min)/(max-min)));
  const dica='Proteína bruta mínima. Faixa de referência GM para '+labels[v.segmento-1]+' neste perfil: '+min+'% a '+max+'%. O anel indica a posição na faixa, não a qualidade da ração.';
  estilo='border-color:transparent;background:linear-gradient(white,white) padding-box,conic-gradient(currentColor '+pct+'%,#dce2e8 0) border-box;box-shadow:none;cursor:help';
  extra=' data-pb title="'+esc(dica)+'"';
 }
 return '<span class="seal"'+extra+' style="'+estilo+';color:'+cor(v)+'"><b>'+esc(v.proteina)+'%</b>proteína</span>';
}
function ligarFaixa(root){
 const selo=root.querySelector('[data-pb]');
 if(!selo)return;
 const ancora=selo.closest('.summary,.hero');
 if(!ancora)return;
 const nota=document.createElement('div');
 nota.className='note';
 nota.hidden=true;
 nota.setAttribute('role','status');
 nota.textContent=selo.title;
 ancora.after(nota);
 function alternar(){
  nota.hidden=!nota.hidden;
  selo.setAttribute('aria-expanded',String(!nota.hidden));
 }
 selo.setAttribute('aria-expanded','false');
 selo.onclick=e=>{e.stopPropagation();alternar()};
 if(!selo.closest('button')){
  selo.tabIndex=0;
  selo.setAttribute('role','button');
  selo.onkeydown=e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();e.stopPropagation();selo.click()}};
 }
}
function marca(v){return [v&&v.marca,v&&v.linha].filter(Boolean).join(' ')}
function info(v,mini,p){
 v=v||{};
 return (mini?seal(v,p):'')+'<span class="brand">'+esc(marca(v))+'</span>'+(mini?'<span class="name">'+esc(v.titulo||'')+'</span>':'')+(v.sabor?'<span class="taste">Sabor '+esc(v.sabor)+'</span>':'')+(v.complementar?'<span class="extra">com '+esc(v.complementar)+'</span>':'')+
 (v.segmento?'<span class="segment">'+labels[v.segmento-1]+'<span class="bars" aria-label="'+v.segmento+' de 4">'+[1,2,3,4].map(i=>'<i style="height:'+(i*23+8)+'%" class="'+(i<=v.segmento?'on':'')+'"></i>').join('')+'</span></span>':'');
}
const fotoVista=new Map();
function branco(d,i){return d[i]>245&&d[i+1]>245&&d[i+2]>245&&d[i+3]>20}
function apararFoto(img){
 if(!img||img.dataset.aparada)return;
 const pronto=()=>{
  img.dataset.aparada='1';
  const chave=img.getAttribute('src')||'';
  if(fotoVista.has(chave)){const prontoSrc=fotoVista.get(chave); if(prontoSrc)img.src=prontoSrc; return}
  try{
   const w=img.naturalWidth,h=img.naturalHeight;
   if(!w||!h)return;
   const c=document.createElement('canvas'); c.width=w; c.height=h;
   const ctx=c.getContext('2d',{willReadFrequently:true});
   ctx.drawImage(img,0,0);
   const d=ctx.getImageData(0,0,w,h).data;
   const canto=i=>branco(d,i);
   if(![0,(w-1)*4,(h-1)*w*4,((h-1)*w+w-1)*4].every(canto)){fotoVista.set(chave,'');return}
   let minX=w,minY=h,maxX=-1,maxY=-1;
   for(let y=0;y<h;y++)for(let x=0;x<w;x++){
    const i=(y*w+x)*4;
    if(d[i+3]<20||branco(d,i))continue;
    if(x<minX)minX=x; if(y<minY)minY=y; if(x>maxX)maxX=x; if(y>maxY)maxY=y;
   }
   if(maxX<0||(minX<3&&minY<3&&maxX>w-4&&maxY>h-4)){fotoVista.set(chave,'');return}
   minX=Math.max(0,minX-2); minY=Math.max(0,minY-2); maxX=Math.min(w-1,maxX+2); maxY=Math.min(h-1,maxY+2);
   const cw=maxX-minX+1,ch=maxY-minY+1;
   const out=document.createElement('canvas'); out.width=cw; out.height=ch;
   out.getContext('2d').drawImage(c,minX,minY,cw,ch,0,0,cw,ch);
   const url=out.toDataURL('image/png');
   fotoVista.set(chave,url); img.src=url;
  }catch(e){fotoVista.set(chave,'')}
 };
 if(img.complete&&img.naturalWidth)pronto(); else img.addEventListener('load',pronto,{once:true});
}
function photo(p,full){
 let u=p.imagem_full||p.imagem;
 return u?'<img class="customPhoto" alt="'+esc(marca(p.ficha)||p.nome||'')+'" src="'+esc(u)+'">':'<span class="customPhoto semFoto">Sem foto</span>';
}
function fotosExtras(p){
 let fotos=Array.isArray(p.fotos)?p.fotos.filter(Boolean):[];
 if(fotos.length<2)return '';
 return '<div class="fotosMais">'+fotos.map((u,i)=>'<button type="button" class="fotoMais" data-foto="'+esc(u)+'" aria-label="Foto '+(i+1)+'"><img alt="" src="'+esc(u)+'"></button>').join('')+'</div>';
}
function apararRaiz(root){root.querySelectorAll('img.customPhoto').forEach(apararFoto)}
function variosTamanhos(p){
 return (Array.isArray(p.embalagens)&&p.embalagens.length>1)||!!p.preco_desde;
}
function precoLista(p){
 if(p.preco_lista==null&&p.preco==null)return '—';
 const varios=variosTamanhos(p);
 return (varios?'<small>a partir de</small>':'')+'<span class="precoLinha">'+money(cents(p.preco_lista??p.preco))+(p.por_kg?'<span class="suffix">/kg</span>':'')+(varios&&p.por_kg?'<span class="lado">quilo e saco</span>':'')+'</span>';
}
function card(root,p,open){
 let v=p.ficha||{marca:p.marca,titulo:p.nome};
 root.classList.add('gm');
 root.innerHTML='<article class="frame card" '+theme(v)+'><button type="button" class="photoBtn">'+photo(p,false)+'</button><div class="text"><button type="button" class="summary">'+info(v,true,p)+'</button><div class="actions"><div class="cost">'+precoLista(p)+'</div><button type="button" class="cta">Ver tamanhos</button></div></div></article>';
 root.querySelectorAll('button').forEach(b=>b.onclick=open);
 ligarFaixa(root);
 apararRaiz(root);
}
function rotulo(e){return e.granel?'A granel':String(e.rotulo||e.peso_texto||e.nome||'Único').replace(/^(\d+)\s*kg$/i,'Saco de $1 kg')}
function detail(root,p,initial,back,add){
 let v=p.ficha||{marca:p.marca,titulo:p.nome}, list=p.embalagens||[], index=Math.max(0,list.findIndex(e=>String(e.id)===String(initial)));
 let mode,n,result;
 root.classList.add('gm','screen');
 root.innerHTML='<div class="product"><header class="top"><button type="button" class="back">‹ Voltar</button><h1>'+esc(v.titulo||p.nome||'')+'</h1></header><div class="productGrid"><section class="frame detailFrame" '+theme(v)+'><div class="hero">'+photo(p,true)+seal(v,p)+'</div>'+fotosExtras(p)+info(v,false)+'</section><section class="purchase"><h2>Escolha o tamanho</h2><div data-options></div><div class="controls"><label for="qtd">Quantidade</label><div class="step"><button type="button" data-step="-1" aria-label="Diminuir">−</button><input id="qtd" inputmode="decimal" autocomplete="off" maxlength="11"><button type="button" data-step="1" aria-label="Aumentar">+</button></div></div><div class="mode"><span class="note" aria-live="polite"></span><button type="button" class="link" id="toggle" hidden></button></div>'+(p.descricao?'<details class="info"><summary>Descrição</summary>'+esc(p.descricao)+'</details>':'')+(p.nutricao?'<details class="info"><summary>Informações nutricionais</summary>'+esc(p.nutricao)+'</details>':'')+'<footer class="dock"><div class="line">Total<span class="cost" aria-live="polite"></span></div><button type="button" class="cta" data-buy>'+icon('cart')+'Adicionar ao carrinho</button></footer></section></div></div>';
 root.querySelectorAll('.fotoMais').forEach(b=>b.onclick=()=>{let img=root.querySelector('.hero img.customPhoto'); if(img){img.src=b.getAttribute('data-foto'); apararFoto(img)}});
 const q=sel=>root.querySelector(sel);
 q('.back').onclick=back;
 list.forEach((e,i)=>{
  let b=document.createElement('button'); b.type='button'; b.className='option'; b.dataset.sku=String(i); b.disabled=!!e.esgotado;
  b.innerHTML='<span class="radio">'+icon('tick')+'</span>'+esc(rotulo(e))+'<strong>'+(e.esgotado?'Esgotado':e.preco==null?'—':money(cents(e.preco))+(e.granel?'/kg':''))+'</strong>';
  b.onclick=()=>choose(i); q('[data-options]').append(b);
 });
 const input=q('#qtd'), toggle=q('#toggle'), msg=q('.note'), buy=q('[data-buy]');
 function atual(){return list[index]}
 function preco(){return cents(atual().preco)}
 function update(){
  let e=atual(), price=preco();
  result=e&&e.preco!=null?calc(mode,n,price):null;
  q('.dock .cost').textContent=result?money(result.total):'—';
  buy.disabled=!result||!!(e&&e.esgotado);
  msg.classList.toggle('error',!result);
  msg.textContent=!e||e.preco==null?'Preço indisponível':!result?(mode==='un'?'Escolha de 1 a 99.':mode==='g'?'Mínimo 0,5 kg. Passos de 0,1 kg até 99 kg.':'De '+money(Math.ceil(price/2))+' até '+money(price*99)):mode==='brl'?'Aprox. '+peso(result.gramas):mode==='g'?'Mín. 500 g · passos de 100 g':'';
  root.querySelectorAll('[data-step]').forEach(b=>b.disabled=!!result&&(b.dataset.step==='1'?n>=max():n<=min()));
 }
 function min(){return mode==='un'?1:mode==='g'?500:Math.ceil(preco()/2)}
 function max(){return mode==='un'?99:mode==='g'?99000:preco()*99}
 function display(){input.value=mode==='un'?String(n):mode==='g'?(n/1000).toLocaleString('pt-BR')+' kg':money(n)}
 function choose(i,m,val){
  index=i; let e=list[i];
  mode=m||(e.granel?'g':'un');
  n=val??(mode==='un'?1:mode==='g'?1000:preco());
  root.querySelectorAll('[data-sku]').forEach((b,k)=>b.setAttribute('aria-pressed',String(i===k)));
  q('label').textContent=mode==='brl'?'Valor (R$)':'Quantidade';
  input.setAttribute('aria-label',mode==='g'?'Peso em kg':q('label').textContent);
  let granel=!!e.granel, valor=granel&&!!e.por_valor;
  q('.mode').hidden=!granel;
  toggle.hidden=!valor;
  toggle.textContent=mode==='g'?'Comprar por valor':'Comprar por peso';
  display(); update();
 }
 root.querySelectorAll('[data-step]').forEach(b=>b.onclick=()=>{n=Math.max(min(),Math.min(max(),(result?n:0)+Number(b.dataset.step)*(mode==='un'?1:100)));display();update()});
 toggle.onclick=()=>choose(index,mode==='g'?'brl':'g');
 input.onfocus=()=>{if(result)input.value=String(n/(mode==='g'?1000:mode==='brl'?100:1)).replace('.',',');input.select()};
 input.oninput=()=>{
  const v=input.value.trim().replace(',','.');
  n=(mode==='un'?/^\d+$/:mode==='g'?/^\d*(\.\d{1,3})?$/:/^\d*(\.\d{1,2})?$/).test(v)?Math.round(Number(v)*(mode==='un'?1:mode==='g'?1000:100)):0;update();
 };
 input.onblur=()=>{if(result)display()};
 input.onkeydown=e=>{if(e.key==='Enter')input.blur()};
 buy.onclick=()=>{if(result&&atual()&&!atual().esgotado)add(atual(),result)};
 choose(index);
 ligarFaixa(root);
 apararRaiz(root);
}
function cartItem(p,e,qtd,medida){
 let v=p.ficha||{marca:p.marca,titulo:p.nome};
 let texto=!e?'Revise a apresentação':e.granel&&medida?'A granel · '+(medida.modo==='brl'?'≈ ':'')+peso(medida.gramas):rotulo(e||{})+' × '+qtd;
 let total=medida?medida.total:cents(e&&e.preco)*qtd;
 return '<article class="frame cartItem" '+theme(v)+'>'+photo(p,false)+'<div><span class="brand">'+esc(marca(v))+'</span><h2>'+esc(v.titulo||p.nome||'')+'</h2><div class="taste">'+esc([v.sabor,v.complementar].filter(Boolean).join(', '))+'</div><div class="line"><b>'+esc(texto)+'</b><span class="cost">'+(e&&e.preco!=null?money(total):'—')+'</span></div><div class="line"><button type="button" class="link" data-edit>Alterar</button><button type="button" class="link" style="color:#a23125" data-remove>Remover</button></div></div></article>';
}
return {card,detail,cartItem,apararRaiz,calc,labels,labelsCadastro,colors,esc,money,kg,peso};
})();
