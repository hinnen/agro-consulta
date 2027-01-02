const assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const window={};
const element=()=>({dataset:{},append(){},setAttribute(){},classList:{toggle(){},add(){}}});
const document={createElement:element};
vm.runInNewContext(fs.readFileSync(__dirname+'/../produtos/static/produtos/gm/ficha.js','utf8'),{window,document});
function card(titulo,segmento,proteina,p={}){
 const root={classList:{add(){}},querySelectorAll:()=>[],querySelector:()=>null};
 window.GMV.card(root,{...p,ficha:{titulo,segmento,proteina}},()=>{});
 return root.innerHTML;
}
let count=0;
for(const titulo of ['Gato Filhote','Gato Castrado','Gato Adulto não castrado','Cachorro Filhote raças pequenas','Cães Filhotes todos os tamanhos','Cão Adulto pequeno','Cachorro Adulto todos os tamanhos','Cão Sênior pequeno','Cães Sênior médias e grandes']){
 for(let seg=1;seg<=4;seg++){
 const html=card(titulo,seg,32);
 assert.equal(html.includes('data-pb'),!(titulo.includes('Sênior')&&seg<3),titulo);
 count++;
 }}
for(const [seg,val,resultado] of [[3,32,29],[2,30,40],[3,35,71],[3,19,0],[3,45,100]]){
 assert.equal(Math.round(Number(card('Gato Castrado',seg,val).match(/currentColor ([\d.]+)%/)[1])),resultado);
}
assert(!card('Gato Castrado',3,null).includes('class="seal"'));
for(const t of ['Gato Adulto Light','Outro','Gato Filhote Castrado','Cão Adulto Renal'])assert(!card(t,3,32).includes('data-pb'));
assert(card('Adulto',3,32,{categoria_nome:'Gatos',nome:'Special Dog | Adulto'}).includes('30% a 35%'));
assert(card('Castrado',3,32,{categoria_nome:'Gato'}).includes('30% a 37%'));
assert(card('Adultos',2,22,{categoria_slug:'caes',subcategoria_slug:'caes-adultos',path:'caes/caes-adultos',path_slugs:['caes','caes-adultos'],nome:'Caomil | Adultos | Carne'}).includes('19% a 23%'));
assert(!card('Cão Adulto',2,22,{nome:'Sachê carne'}).includes('data-pb'));
for(const granel of [true,false]){
 const fields={},selo=element();
 let nota;
 selo.closest=sel=>sel==='button'?null:{after:n=>nota=n};
 const root={...element(),querySelectorAll:()=>[],querySelector:k=>k==='[data-pb]'?selo:(fields[k]??=element())};
 let result;
 window.GMV.detail(root,{ficha:{titulo:'Gato Castrado',segmento:3,proteina:35},embalagens:[{id:1,granel,preco:19.90}]},1,()=>{},(e,r)=>result=r);
 assert(root.innerHTML.includes('30% a 37%'));
 assert(nota.hidden);
 selo.onclick({stopPropagation(){}});
 assert(!nota.hidden);
 selo.onclick({stopPropagation(){}});
 assert(nota.hidden);
 fields['[data-buy]'].onclick();
 assert.equal(result.total,1990);
}
console.log('OK',count,'combinações, limites, filtros, detalhe e compra simulada');