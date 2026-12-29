window.GMV=(()=>{
"use strict";
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>'&#'+c.charCodeAt(0)+';');
const money=c=>(c/100).toLocaleString('pt-BR',{style:'currency',currency:'BRL'});
const cents=n=>Math.round(Number(n)*100);
const labels=['Standard','Premium','Premium Especial','Super Premium'];
const colors=['#697481','#145be5','#db5600','#803bb8'];
const kg=g=>(g/1000).toLocaleString('pt-BR',{maximumFractionDigits:3})+' kg';
function calc(mode,n,p){
 if(!Number.isSafeInteger(n)||n<=0||!Number.isSafeInteger(p)||p<1)return null;
 if(mode==='un')return n<=99?{qtd:n,total:p*n}:null;
 if(mode==='g'&&n%100)return null;
 const g=mode==='g'?n:Math.max(500,Math.ceil((n*1000-500)/p));
 if(g<500||g>99000||mode==='brl'&&(2*n<p||n>99*p))return null;
 return {modo:mode,entrada:n,gramas:g,total:mode==='g'?Math.round(p*n/1000):n,preco_centavos:p};
}
function theme(v){
 let c=/^#[a-f0-9]{6}$/i.test(v.cor)?v.cor:colors[v.segmento-1]||'#697481';
 let rgb=c.slice(1).match(/../g).map(x=>parseInt(x,16));
 const lum=()=>rgb.reduce((a,x,i)=>a+[.2126,.7152,.0722][i]*Math.pow((x/255+.055)/1.055,2.4),0);
 while(lum()>.18)rgb=rgb.map(n=>Math.floor(n*.94));
 return '--cor:'+c+';--tinta:rgb('+rgb.join(',')+')';
}
function seal(v){return v.proteina?'<span class="seal"><b>'+esc(v.proteina)+'%</b>proteína</span>':''}
function info(v,mini){
 return '<div class="summary">'+(mini?seal(v):'')+'<div class="brand">'+esc([v.marca,v.linha].filter(Boolean).join(' '))+'</div>'+
 (mini?'<div class="name">'+esc(v.titulo)+'</div>':'')+
 (v.sabor?'<div class="taste '+(mini?'clip':'')+'" title="'+esc(v.sabor)+'">'+esc(v.sabor)+'</div>':'')+
 (v.complementar?'<div class="gm-extra '+(mini?'clip':'')+'">com '+esc(v.complementar)+'</div>':'')+
 (v.segmento?'<div class="segment">'+labels[v.segmento-1]+'<span class="bars" role="img" aria-label="Segmento '+v.segmento+' de 4">'+[1,2,3,4].map(i=>'<i class="'+(i<=v.segmento?'on':'')+'" style="height:'+i*4+'px"></i>').join('')+'</span></div>':'')+'</div>';
}
function photo(p,full){
 let u=full?p.imagem_full||p.imagem:p.imagem;
 return u?'<img alt="'+esc(p.nome)+'" loading="lazy" src="'+esc(u)+'">':'<span>Sem foto</span>';
}
function card(root,p,open){
 let v=p.ficha;
 root.classList.add('gm');
 root.innerHTML='<div class="boxgm mini" style="'+theme(v)+'"><button class="whole" type="button">'+photo(p,false)+'</button><div style="min-width:0"><button type="button" class="whole">'+info(v,true)+'</button><div class="rowgm"><div class="price">'+(p.esgotado?'Esgotado':(p.preco_desde?'<small>a partir de</small>':'')+(p.preco_lista==null&&p.preco==null?'—':money(cents(p.preco_lista??p.preco))+(p.por_kg?'/kg':'')))+'</div><button type="button" class="cta" '+(p.esgotado?'disabled':'')+'>'+(p.embalagens.length>1?'Ver tamanhos':'Ver produto')+'</button></div></div></div>';
 root.querySelectorAll('button').forEach(b=>b.onclick=open);
}
function detail(root,p,initial,back,add){
 let v=p.ficha||{marca:p.marca,titulo:p.nome}, list=p.embalagens, index=Math.max(0,list.findIndex(e=>String(e.id)===String(initial)));
 root.classList.add('gm');
 root.innerHTML='<div class="detail"><div class="rowgm heading"><button class="back" type="button">‹ Voltar</button>'+esc(v.titulo)+'</div><div class="boxgm" style="'+theme(v)+'"><div class="hero">'+photo(p,true)+seal(v)+'</div>'+info(v,false)+'</div><div class="sub">Escolha o tamanho</div><div data-options></div><div data-control></div>'+
 [['Descrição',p.descricao],['Informações nutricionais',p.nutricao]].map(([key,val])=>val?'<details><summary>'+key+'</summary>'+esc(val)+'</details>':'').join('')+
 '<div class="dock"><div class="rowgm">Total <span class="price" aria-live="polite"></span></div><button class="cta" type="button"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M1 3h3l3 13h13l2-10H5"/><circle cx="9" cy="20" r="1"/><circle cx="18" cy="20" r="1"/></svg>Adicionar ao carrinho</button></div></div>';
 const $=k=>root.querySelector(k);
 $('.back').onclick=back;
 list.forEach((e,i)=>{
   let b=document.createElement('button'); b.type='button';b.className='choice rowgm'; b.disabled=!!e.esgotado;
   let label=e.granel?'A granel':String(e.rotulo||e.peso_texto||e.nome||'Único').replace(/^(\d+)\s*kg$/i,'Saco de $1 kg');
   b.innerHTML=esc(label)+'<strong>'+(e.esgotado?'Esgotado':e.preco==null?'—':money(cents(e.preco))+(e.granel?'/kg':''))+'</strong>';
   b.onclick=()=>choose(i);$('[data-options]').append(b);
 });
 function choose(i){
   index=i;const e=list[i],p=cents(e.preco),ctrl=$('[data-control]');
   root.querySelectorAll('.choice').forEach((b,j)=>b.setAttribute('aria-pressed',String(j===i)));
   let mode=e.granel?'g':'un', result;
   ctrl.innerHTML=(e.granel?'<div class="rowgm"><button type="button" class="mode">Por peso</button><button type="button" class="mode">Por valor</button></div>':'')+'<div class="rowgm qty"><span></span><div class="step"><button type="button" aria-label="Diminuir">−</button><input inputmode="decimal" maxlength="9"><button type="button" aria-label="Aumentar">+</button></div></div><small aria-live="polite"></small>';
   const input=ctrl.querySelector('input'),msg=ctrl.querySelector('small'),buttons=ctrl.querySelectorAll('.step button');
   function update(){
     const s=input.value.trim().replace(',','.');
     const n=/^\d+(\.\d{1,2})?$/.test(s)?Math.round(Number(s)*(mode==='brl'?100:1)):0;
     result=mode!=='brl'&&s.includes('.')?null:calc(mode,n,p);
     msg.className=result?'':'err';
     msg.textContent=e.preco==null?'Preço indisponível':result?(mode==='brl'?'Peso aproximado de '+kg(result.gramas):mode==='g'?'A partir de 500 g, de 100 em 100 g.':''):mode==='brl'?'Informe entre '+money(Math.ceil(p/2))+' e '+money(99*p):mode==='g'?'Use de 500 a 99.000 g, em passos de 100 g.':'Escolha de 1 a 99.';
     $('.price').textContent=result?money(result.total):'—';
     $('.cta').disabled=!result||!!e.esgotado;
   }
   function set(n){input.value=mode==='brl'?(n/100).toFixed(2).replace('.',','):String(n);update()}
   function reset(m){
     if(e.granel&&e.por_valor===false){ctrl.querySelectorAll('.mode')[1].disabled=true;}
     mode=m;ctrl.querySelectorAll('.mode').forEach((b,j)=>{b.setAttribute('aria-pressed',String(j===Number(m==='brl')));b.onclick=()=>reset(j?'brl':'g')});
     input.setAttribute('aria-label',ctrl.querySelector('.qty span').textContent=m==='brl'?'Valor (R$)':m==='g'?'Peso (g)':'Quantidade');
     set(m==='brl'?p:m==='g'?1000:1);
   }
   buttons.forEach((b,j)=>b.onclick=()=>{let n=(result?.entrada||result?.qtd||0)+(j?1:-1)*(mode==='un'?1:100);set(Math.max(mode==='un'?1:mode==='g'?500:Math.ceil(p/2),Math.min(n,mode==='un'?99:mode==='g'?99000:99*p)))});
   input.oninput=update;reset(mode);
   $('.cta').onclick=()=>{if(result&&!e.esgotado)add(e,result)};
 }
 choose(index);
}
return {card,detail,calc,labels,colors,esc,money,kg};
})();
