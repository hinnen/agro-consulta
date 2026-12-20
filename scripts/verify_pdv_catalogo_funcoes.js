/* Executa as funções reais do PDV: patch local não pode gravar carimbo de outra aba. */
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const store = {};
const session = {};
function mem(bag) {
  return {
    getItem(k) { return Object.prototype.hasOwnProperty.call(bag, k) ? bag[k] : null; },
    setItem(k, v) { bag[k] = String(v); },
    removeItem(k) { delete bag[k]; },
  };
}

function fakeEl() {
  return {
    style: {},
    value: '',
    textContent: '',
    classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
    setAttribute() {},
    getAttribute() { return null; },
    appendChild() {},
    addEventListener() {},
    removeEventListener() {},
    querySelector() { return fakeEl(); },
    querySelectorAll() { return []; },
    focus() {},
    click() {},
  };
}
const listeners = { storage: [] };
const document = {
  hidden: false,
  getElementById() { return fakeEl(); },
  querySelector() { return fakeEl(); },
  querySelectorAll() { return []; },
  addEventListener() {},
  dispatchEvent() { return true; },
  createElement() { return { style: {}, setAttribute() {}, appendChild() {} }; },
  body: fakeEl(),
  documentElement: { style: {} },
  addEventListener() {},
};
const window = {
  __AGRO_PDV_CATALOG_TEST__: true,
  document,
  localStorage: mem(store),
  sessionStorage: mem(session),
  location: { origin: 'http://teste.local', href: 'http://teste.local/pdv/', search: '' },
  addEventListener(type, fn) { (listeners[type] || (listeners[type] = [])).push(fn); },
  dispatchEvent(ev) {
    (listeners[ev.type] || []).forEach((fn) => fn(ev));
    return true;
  },
  setTimeout(fn) { fn(); return 1; },
  clearTimeout() {},
  setInterval() { return 1; },
  clearInterval() {},
  matchMedia() { return { matches: false, addListener() {} }; },
  navigator: { userAgent: 'teste' },
  CustomEvent: function (name, init) { this.type = name; this.detail = init && init.detail; },
  StorageEvent: function (type, init) { this.type = type; this.key = init && init.key; },
  Event: function (type) { this.type = type; },
};
window.window = window;
window.self = window;
window.AgroPdvState = {
  getState() { return { clienteMode: 'unset' }; },
  recalcularTodasPromocoes() {},
  subscribe() {},
};

const context = vm.createContext(window);
context.global = window;
context.StorageEvent = window.StorageEvent;
context.CustomEvent = window.CustomEvent;

const src = fs.readFileSync(
  path.join(__dirname, '..', 'produtos/static/produtos/js/pdv_wizard.js'),
  'utf8'
);
vm.runInContext(src, context, { timeout: 5000 });

const api = window.AgroPdvCatalogTest;
if (!api) {
  console.log('FAIL funções reais não ficaram disponíveis');
  process.exit(1);
}

let ok = 0;
const fails = [];
function check(cond, msg) {
  if (cond) ok += 1;
  else fails.push(msg);
}

const velho = [{ id: '1', nome: 'Racao', codigo: 'GM1', preco_venda: 10 }];
api.aplicar(velho, 'carimbo-aba-antiga');
window.localStorage.setItem(
  'agro_pdv_catalog_cache_v4',
  JSON.stringify({
    saved_at: Date.now(),
    catalog_version: 'slim-novo',
    catalog_updated_at: 'carimbo-outra-aba',
    produtos: [{ id: '1', nome: 'Racao nova', codigo: 'GM1', preco_venda: 12 }],
  })
);
window.localStorage.setItem(
  'agro_pdv_catalog_patch_queue_v1',
  JSON.stringify({ items: [{ patch: { id: '1', preco_venda: 11 } }] })
);
const patched = api.patchLocal(true);
const saved = JSON.parse(window.localStorage.getItem('agro_pdv_catalog_cache_v4'));
check(patched === true, 'patch local aplicou');
check(saved.catalog_updated_at === 'carimbo-aba-antiga', 'salvou o carimbo da lista carregada');
check(saved.catalog_updated_at !== 'carimbo-outra-aba', 'não gravou carimbo da outra aba');
check(Number(saved.produtos[0].preco_venda) === 11, 'preço parcial ficou na lista');
check(api.urlSlim().indexOf('carimbo-aba-antiga') >= 0, 'pedido slim usa o carimbo carregado');

/* Terceira aba: lê o compartilhado gravado pela aba antiga. */
const terceiraStamp = saved.catalog_updated_at || '';
const terceiraUrl = terceiraStamp
  ? '/api/pdv/catalogo-slim/?catalog_updated_at=' + encodeURIComponent(terceiraStamp)
  : '/api/pdv/catalogo-slim/';
check(terceiraUrl.indexOf('carimbo-aba-antiga') >= 0, 'terceira aba leva o carimbo da lista salva');
check(terceiraUrl.indexOf('carimbo-outra-aba') < 0, 'terceira aba não leva carimbo alheio');

api.aplicar([{ id: '2', nome: 'Sem carimbo', codigo: 'GM2' }], '');
check(api.urlSlim() === '/api/pdv/catalogo-slim/', 'sem carimbo pede lista completa');

window.localStorage.setItem(
  'agro_pdv_catalog_cache_v4',
  JSON.stringify({
    saved_at: Date.now(),
    catalog_version: 'slim-storage',
    catalog_updated_at: 'carimbo-storage',
    produtos: [{ id: '3', nome: 'Foto', codigo: 'GM3', imagem: '/foto/3' }],
  })
);
api.storage('agro_pdv_catalog_cache_v4');
check(api.carimbo() === 'carimbo-storage', 'evento storage atualiza o carimbo junto da lista');
check(api.catalogo()[0] && api.catalogo()[0].id === '3', 'evento storage troca a lista');

console.log('checks_ok=' + ok + ' fails=' + fails.length);
fails.forEach((f) => console.log('FAIL ' + f));
if (fails.length) process.exit(1);
console.log('VERIFY_PDV_CATALOGO_FUNCOES_OK');
