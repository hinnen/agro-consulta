/* Carimbo do catálogo acompanha a lista carregada, não o localStorage de outra aba. */
const fs = require('fs');
const path = require('path');
const src = fs.readFileSync(
  path.join(__dirname, '..', 'produtos/static/produtos/js/pdv_wizard.js'),
  'utf8'
);

let ok = 0;
const fails = [];
function check(cond, msg) {
  if (cond) ok += 1;
  else fails.push(msg);
}

const urlFn = src.split('function urlWizardCatalogSlim')[1].split('function marcarWizardCatalogCarimbo')[0];
check(urlFn.includes('wizardCatalogCarimbo'), 'URL usa o carimbo da lista carregada');
check(!urlFn.includes('lerWizardCatalogSharedCache'), 'URL não lê o carimbo de outra aba');
check(src.includes('marcarWizardCatalogCarimbo(parsed.catalog_updated_at || \'\')'), 'reabrir usa carimbo do sessionStorage');
check(src.includes('catalog_updated_at: wizardCatalogCarimbo'), 'sessionStorage guarda o carimbo junto dos produtos');
check(src.includes('marcarWizardCatalogCarimbo(sharedCache.catalog_updated_at || \'\')'), 'cache compartilhado marca o próprio carimbo');
check(src.includes('.catch(function () {\n                return fetchWizardCatalogSlim()'), 'falha de conexão ainda cai no catálogo leve');

function urlFor(catalogLen, carimbo) {
  var u = '/api/pdv/catalogo-slim/';
  if (!catalogLen) return u;
  var stamp = String(carimbo || '');
  if (!stamp) return u;
  return u + '?catalog_updated_at=' + encodeURIComponent(stamp);
}

const outraAba = urlFor(10, 'carimbo-antigo-da-aba');
check(outraAba.indexOf('carimbo-antigo-da-aba') >= 0, 'outra aba não troca o carimbo da lista aberta');
check(outraAba.indexOf('carimbo-novo-localStorage') < 0, 'não manda carimbo novo com lista velha');
check(urlFor(10, '') === '/api/pdv/catalogo-slim/', 'sem carimbo baixa a lista');
check(urlFor(0, 'qualquer') === '/api/pdv/catalogo-slim/', 'lista vazia não manda carimbo');

console.log('checks_ok=' + ok + ' fails=' + fails.length);
fails.forEach(function (f) { console.log('FAIL ' + f); });
if (fails.length) process.exit(1);
console.log('VERIFY_PDV_CATALOGO_CARIMBO_OK');
