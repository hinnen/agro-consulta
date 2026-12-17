// Simula respostas no cliente, sem navegador, PIN ou requisição real.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const js = fs.readFileSync(path.join(__dirname, '../produtos/static/produtos/js/pdv_repasse_vila.js'), 'utf8');
const helper = js.slice(js.indexOf('  function fetchRepasseJson('), js.indexOf('  function avisarConfirmacaoIncerta('));
let calls = 0;
const context = vm.createContext({});
const read = vm.runInContext(`${helper}\nfetchRepasseJson`, context);
function response(status, contentType, json, redirected = false) {
  context.fetch = async () => {
    calls += 1;
    return { status, ok: status < 400, redirected, headers: { get: () => contentType }, json };
  };
}
async function check() {
  response(200, 'application/json', async () => ({ ok: true, ja_registrada: true }));
  assert.equal((await read('/teste')).ja_registrada, true);
  response(400, 'application/json', async () => ({ ok: false, erro: 'Saldo insuficiente' }));
  assert.equal((await read('/teste')).erro, 'Saldo insuficiente');
  response(502, 'text/html');
  await assert.rejects(read('/teste'), /servidor \(502\)/);
  response(200, 'text/html', undefined, true);
  await assert.rejects(read('/teste'), /Sessão ou acesso/);
  response(200, 'application/json', async () => { throw new SyntaxError(); });
  await assert.rejects(read('/teste'), /Resposta inesperada/);
  context.fetch = async () => { calls += 1; throw new TypeError(); };
  await assert.rejects(read('/teste'), /Falha de rede/);
  assert.equal(calls, 6, 'Não repete requisição automaticamente');
  console.log('VERIFY_REPASSE_RESPOSTA_OK');
}
check().catch((error) => { console.error(error); process.exitCode = 1; });
