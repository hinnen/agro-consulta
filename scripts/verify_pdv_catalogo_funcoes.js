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
context.URL = URL;
context.fetch = function () {
  return Promise.reject(new Error('fetch não configurado'));
};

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
check(!saved.catalog_updated_at, 'alteração parcial invalida o carimbo');
check(saved.catalog_updated_at !== 'carimbo-outra-aba', 'não gravou carimbo da outra aba');
check(Number(saved.produtos[0].preco_venda) === 11, 'preço parcial ficou na lista');
check(api.urlSlim() === '/api/pdv/catalogo-slim/', 'depois do patch pede lista completa');

/* Catálogo novo recebe patch atrasado. Próxima carga sem carimbo recupera o preço do servidor. */
api.aplicar([{ id: '1', nome: 'Racao', codigo: 'GM1', preco_venda: 15 }], 'carimbo-catalogo-novo');
window.localStorage.setItem(
  'agro_pdv_catalog_patch_queue_v1',
  JSON.stringify({ items: [{ patch: { id: '1', preco_venda: 9 } }] })
);
api.patchLocal(true);
check(api.carimbo() === '', 'patch atrasado tirou o carimbo do catálogo novo');
check(Number(api.catalogo()[0].preco_venda) === 9, 'patch atrasado chegou a alterar o preço local');
check(api.urlSlim() === '/api/pdv/catalogo-slim/', 'próximo pedido vai sem carimbo');

const salvoDepoisDoPatch = JSON.parse(window.sessionStorage.getItem('agro_pdv_wizard_catalog_v12') || 'null');
check(salvoDepoisDoPatch && Number(salvoDepoisDoPatch.produtos[0].preco_venda) === 9, 'preço atrasado ficou guardado no catálogo');
check(salvoDepoisDoPatch && !salvoDepoisDoPatch.catalog_updated_at, 'catálogo guardado ficou sem carimbo');

let pediuComCarimbo = false;
window.fetch = function (url) {
  const href = String(url);
  if (href.indexOf('/api/pdv/catalogo-slim/') >= 0) {
    if (href.indexOf('catalog_updated_at=') >= 0) pediuComCarimbo = true;
    return Promise.resolve({
      ok: true,
      status: 200,
      json: async () => ({
        ok: true,
        slim: true,
        produtos: [{ id: '1', nome: 'Racao', codigo: 'GM1', preco_venda: 15 }],
        catalog_version: 'slim-servidor',
        catalog_updated_at: 'carimbo-servidor',
      }),
      text: async () => '',
    });
  }
  const body = JSON.stringify({ ok: true, produtos: [], catalog_version: 'catalogo-full-off' });
  return Promise.resolve({
    ok: true,
    status: 200,
    json: async () => JSON.parse(body),
    text: async () => body,
  });
};

api.carregar().then(function () {
  check(!pediuComCarimbo, 'próximo carregamento não reaproveitou carimbo velho');
  check(Number(api.catalogo()[0].preco_venda) === 15, 'próximo carregamento recuperou o preço correto');
  check(api.carimbo() === 'carimbo-servidor', 'só o catálogo do servidor manteve carimbo');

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
}).catch(function (err) {
  console.log('FAIL carga ' + (err && err.message ? err.message : err));
  process.exit(1);
});
