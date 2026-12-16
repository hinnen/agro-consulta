#!/usr/bin/env node
'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const root = path.resolve(__dirname, '..');
const files = [
  {
    label: 'painel Entregas',
    path: 'produtos/templates/produtos/entregas_painel.html',
    helper: 'htmlAvisoLocalizacaoClienteEntregador',
    separacao: 'htmlPagSeparacao',
    via: 'htmlPagEntregador',
    cupom: 'htmlPagCupom',
  },
  {
    label: 'PDV',
    path: 'produtos/static/produtos/js/pdv_wizard.js',
    helper: 'wizardPrintHtmlAvisoLocalizacaoClienteEntregador',
    separacao: 'wizardPrintHtmlSeparacao',
    via: 'wizardPrintHtmlEntregador',
    cupom: 'wizardPrintHtmlCupom',
  },
];

let checks = 0;
function check(name, fn) {
  fn();
  checks += 1;
  console.log(`  OK  ${name}`);
}

function functionSource(source, name) {
  const match = source.match(new RegExp(`function ${name}\\(e\\) \\{[\\s\\S]*?\\n\\s*\\}`));
  assert.ok(match, `Função ${name} não encontrada`);
  return match[0];
}

function region(source, start, end) {
  const from = source.indexOf(`function ${start}(`);
  const to = source.indexOf(`function ${end}(`, from + 1);
  assert.ok(from >= 0 && to > from, `Trecho ${start} → ${end} não encontrado`);
  return source.slice(from, to);
}

for (const item of files) {
  const source = fs.readFileSync(path.join(root, item.path), 'utf8');
  const helper = vm.runInNewContext(`(${functionSource(source, item.helper)})`);
  const via = region(source, item.via, item.cupom);
  const sep = region(source, item.separacao, item.via);
  const cupomStart = source.indexOf(`function ${item.cupom}(`);
  const cupomEnd = source.indexOf('\n  function ', cupomStart + 1);
  const cupom = source.slice(cupomStart, cupomEnd < 0 ? undefined : cupomEnd);

  check(`${item.label}: avisa quando Plus Code ausente`, () => {
    for (const data of [{}, { plus_code: '' }, { plus_code: '   ' }]) {
      const html = helper(data);
      assert.match(html, /ATENÇÃO/);
      assert.match(html, /PEGAR LOCALIZAÇÃO DO CLIENTE/);
    }
  });
  check(`${item.label}: não avisa quando Plus Code salvo`, () => {
    assert.equal(helper({ plus_code: '8X5R+7M9 Jacupiranga' }), '');
  });
  check(`${item.label}: aviso só entra na via do entregador`, () => {
    const renderCall = `h += ${item.helper}(e);`;
    assert.ok(via.includes(renderCall));
    assert.ok(!sep.includes(renderCall));
    assert.ok(!cupom.includes(renderCall));
  });
}

console.log(`VERIFY_OK ${checks}/${checks}`);
