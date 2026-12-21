/**
 * Config do bot WhatsApp — grava Postgres.
 */
(function () {
  'use strict';

  var DIAS = [
    { v: 0, n: 'Dom' },
    { v: 1, n: 'Seg' },
    { v: 2, n: 'Ter' },
    { v: 3, n: 'Qua' },
    { v: 4, n: 'Qui' },
    { v: 5, n: 'Sex' },
    { v: 6, n: 'Sab' },
  ];

  var CHECKS = [
    'bot_ligado',
    'horario_ativo',
    'ainda_atende_fora',
    'aviso_fora_ligado',
    'aviso_fora_uma_vez',
    'aviso_fora_so_texto',
    'separar_lojas',
    'enviar_boas_vindas',
    'saudacao_so_primeira_do_dia',
    'saudacao_nao_repetir_hoje',
    'saudacao_so_em_horario',
    'arquivo_auto_ligado',
    'arquivo_auto_nunca_com_nao_lidas',
    'repetir_menu',
    'fiado_ligado',
    'fiado_manda_menu',
    'ausencia_ligada',
    'xfer_avisar_cliente',
    'feat_pdv_abre_zap',
    'feat_pdv_aviso_msg',
    'feat_respostas_prontas',
    'feat_xfer_nota',
    'feat_fiado_pix',
    'feat_orcamento_zap',
    'feat_lembrete_fiado',
    'feat_comprovante_venda',
    'feat_entrega_status',
    'feat_pedir_loja_aviso',
    'feat_lista_espera',
    'feat_fornecedor_zap',
    'feat_menu_curto',
    'feat_audio_texto',
    'feat_relatorio_dia',
    'feat_vip_tag',
    'feat_ponte_backup',
    'feat_horario_bot',
  ];

  var RECURSOS_UI = [
    ['feat_pdv_abre_zap', 'PDV abre o Zap', 'Ícone do PDV abre o chat (em vez de «Em breve»).'],
    ['feat_pdv_aviso_msg', 'Aviso no PDV', 'Som + badge quando chega mensagem nova.'],
    ['feat_respostas_prontas', 'Respostas prontas', 'Botões de texto rápido no chat.'],
    ['feat_xfer_nota', 'Nota ao transferir', 'Observação interna ao passar Centro↔Vila.'],
    ['feat_fiado_pix', 'Fiado + Pix', 'Lembra Pix após o saldo; se pedir, manda a chave configurada.'],
    ['feat_orcamento_zap', 'Orçamento no Zap', 'No PDV: botão «Loja» ao lado do Enviar — manda pelo Zap da loja.'],
    ['feat_lembrete_fiado', 'Lembrete fiado', 'Avisar cliente marcado (atraso) — sem disparo em massa.'],
    ['feat_comprovante_venda', 'Comprovante de venda', 'Texto «sua compra» no Zap após venda.'],
    ['feat_entrega_status', 'Status de entrega', 'Avisar cliente: saiu / a caminho / chegou.'],
    ['feat_pedir_loja_aviso', 'Pedir loja → Zap', 'Avisa a outra loja quando pedido muda de status.'],
    ['feat_lista_espera', 'Lista de espera', 'Avisar quando produto sem estoque chegar.'],
    ['feat_fornecedor_zap', 'Folha p/ fornecedor', 'Manda a lista pelo Zap da loja se tiver número e texto.'],
    ['feat_menu_curto', 'Menu curto (F·H·A)', 'F fiado · H horário · A atendente.'],
    ['feat_audio_texto', 'Áudio → texto', 'Ligado: áudio novo ganha o texto aqui no PC. Sem texto, o botão Transcrever. O áudio continua. Desligado: para e não transcreve.'],
    ['feat_relatorio_dia', 'Relatório do dia', 'Resumo do dia aparece aqui em Ajustes, nesta aba.'],
    ['feat_vip_tag', 'VIP / alerta no chat', 'Marcar cliente (fiado alto, sempre Vila…).'],
    ['feat_ponte_backup', 'Ponte backup', 'Ainda não assume sozinho. O interruptor só fica guardado.'],
    ['feat_horario_bot', 'Horário reforçado', 'O bot manda o horário de cada dia, em vez de uma frase só.'],
  ];

  function montarRecursos() {
    var box = $('wa-bot-recursos');
    if (!box || box.getAttribute('data-ready') === '1') return;
    box.setAttribute('data-ready', '1');
    box.innerHTML = RECURSOS_UI.map(function (r) {
      return (
        '<label class="wa-sw" title="' +
        r[2].replace(/"/g, '&quot;') +
        '"><span><b>' +
        r[1] +
        '</b><br/><span class="text-xs font-semibold text-slate-500">' +
        r[2] +
        '</span></span><input type="checkbox" name="' +
        r[0] +
        '" /></label>'
      );
    }).join('');
  }

  var FONTES_NOME = [
    { v: 'cadastro', n: 'Cadastro da loja' },
    { v: 'agenda', n: 'Nome salvo no celular' },
    { v: 'perfil', n: 'Nome do perfil no Zap' },
    { v: 'telefone', n: 'Telefone' },
  ];

  function csrf() {
    var inp = document.querySelector('[name=csrfmiddlewaretoken]');
    if (inp && inp.value) return inp.value;
    var m = document.cookie.match(/csrftoken=([^;]+)/);
    return m ? decodeURIComponent(m[1]) : '';
  }

  function $(id) {
    return document.getElementById(id);
  }

  function form() {
    return $('wa-bot-form');
  }

  function aviso(ok, t) {
    var box = $('wa-bot-msg');
    if (!box) return;
    box.textContent = t;
    box.className = 'wa-toast show ' + (ok ? 'ok' : 'bad');
  }

  function montarHorarioPorDia(mapa, boxId) {
    var box = $(boxId || 'wa-bot-horario-dias');
    if (!box) return;
    box.innerHTML = '';
    var src = mapa && typeof mapa === 'object' ? mapa : {};
    var temMapa = Object.keys(src).length > 0;
    DIAS.forEach(function (d) {
      var item = src[String(d.v)] || src[d.v] || {};
      var temDia = !!(src[String(d.v)] || src[d.v]);
      var ativo;
      if (temDia && Object.prototype.hasOwnProperty.call(item, 'ativo')) {
        ativo = !!(item.ativo === true || item.ativo === 1 || item.ativo === '1' || item.ativo === 'true');
      } else if (temMapa) {
        ativo = false;
      } else {
        ativo = d.v !== 0;
      }
      var ini = item.ini || '08:00';
      var fim = item.fim || '18:00';
      var row = document.createElement('div');
      row.className = 'wa-horario-dia' + (ativo ? '' : ' is-off');
      row.setAttribute('data-dia', String(d.v));
      row.innerHTML =
        '<label class="wa-horario-dia-nome">' +
        '<input type="checkbox" data-hpd-ativo="1"' +
        (ativo ? ' checked' : '') +
        ' />' +
        d.n +
        '</label>' +
        '<label class="wa-mini">Abre<input type="time" data-hpd-ini="1" value="' +
        String(ini).replace(/"/g, '') +
        '"' +
        (ativo ? '' : ' disabled') +
        ' /></label>' +
        '<label class="wa-mini">Fecha<input type="time" data-hpd-fim="1" value="' +
        String(fim).replace(/"/g, '') +
        '"' +
        (ativo ? '' : ' disabled') +
        ' /></label>';
      var chk = row.querySelector('[data-hpd-ativo]');
      var sync = function () {
        var on = !!(chk && chk.checked);
        row.classList.toggle('is-off', !on);
        row.querySelectorAll('[data-hpd-ini],[data-hpd-fim]').forEach(function (inp) {
          inp.disabled = !on;
        });
      };
      if (chk) chk.addEventListener('change', sync);
      box.appendChild(row);
    });
  }

  var LOJA_ATUAL = 'centro';
  var POR_LOJA = {};
  var BASE_LOJA = null;
  var CHAVES_LOJA_BOOL = [
    'horario_ativo',
    'ainda_atende_fora',
    'aviso_fora_ligado',
    'aviso_fora_uma_vez',
    'aviso_fora_so_texto',
    'ausencia_ligada',
  ];
  var CHAVES_LOJA_VAL = [
    'msg_fora_horario',
    'aviso_fora_minutos',
    'msg_ausencia',
    'msg_horario_loja',
    'msg_comprovante_venda',
    'msg_entrega_saiu',
    'msg_entrega_caminho',
    'msg_entrega_chegou',
    'msg_lista_espera',
  ];

  function lerBlocoLoja() {
    var f = form();
    var box = LOJA_ATUAL === 'centro' ? 'wa-bot-horario-centro' : 'wa-bot-horario-dias';
    var b = { horario_por_dia: lerHorarioPorDia(box) };
    CHAVES_LOJA_BOOL.forEach(function (k) {
      var el = f && f.querySelector('[name="' + k + '"]');
      b[k] = !!(el && el.checked);
    });
    CHAVES_LOJA_VAL.forEach(function (k) {
      var el = f && f.querySelector('[name="' + k + '"]');
      if (!el) return;
      b[k] = el.type === 'number' ? parseInt(el.value || '0', 10) : el.value;
    });
    return b;
  }

  function aplicarBlocoLoja(bloco) {
    var f = form();
    if (!f || !bloco) return;
    CHAVES_LOJA_BOOL.forEach(function (k) {
      var el = f.querySelector('[name="' + k + '"]');
      if (el && Object.prototype.hasOwnProperty.call(bloco, k)) el.checked = !!bloco[k];
    });
    CHAVES_LOJA_VAL.forEach(function (k) {
      var el = f.querySelector('[name="' + k + '"]');
      if (el && bloco[k] != null) el.value = bloco[k];
    });
  }

  function extrairBaseLoja(bot) {
    var b = { horario_por_dia: JSON.parse(JSON.stringify((bot && bot.horario_por_dia) || {})) };
    CHAVES_LOJA_BOOL.concat(CHAVES_LOJA_VAL).forEach(function (k) {
      if (bot && bot[k] != null) b[k] = bot[k];
    });
    if (bot && bot.horario_dias) b.horario_dias = bot.horario_dias;
    return b;
  }

  function blocoDaLoja(id) {
    var salvo = POR_LOJA[id];
    if (salvo && typeof salvo === 'object' && Object.keys(salvo).length) {
      var m = {};
      if (BASE_LOJA) {
        Object.keys(BASE_LOJA).forEach(function (k) {
          m[k] = BASE_LOJA[k];
        });
        m.horario_por_dia = JSON.parse(JSON.stringify(BASE_LOJA.horario_por_dia || {}));
      }
      Object.keys(salvo).forEach(function (k) {
        m[k] = salvo[k];
      });
      return m;
    }
    return BASE_LOJA;
  }

  function pintarLoja() {
    var box = $('wa-loja-pick');
    if (box) {
      box.querySelectorAll('button[data-loja]').forEach(function (b) {
        b.classList.toggle('is-on', b.getAttribute('data-loja') === LOJA_ATUAL);
      });
    }
    document.querySelectorAll('[data-loja-col]').forEach(function (el) {
      el.hidden = el.getAttribute('data-loja-col') !== LOJA_ATUAL;
    });
  }

  function lerHorarioPorDia(boxId) {
    var out = {};
    var root = '#' + (boxId || 'wa-bot-horario-dias');
    document.querySelectorAll(root + ' .wa-horario-dia').forEach(function (row) {
      var d = row.getAttribute('data-dia');
      if (d == null) return;
      var chk = row.querySelector('[data-hpd-ativo]');
      var ini = row.querySelector('[data-hpd-ini]');
      var fim = row.querySelector('[data-hpd-fim]');
      out[String(d)] = {
        ativo: !!(chk && chk.checked),
        ini: (ini && ini.value) || '08:00',
        fim: (fim && fim.value) || '18:00',
      };
    });
    return out;
  }

  function montarDias(sel) {
    /* legado: mantido vazio — dias vêm de horario_por_dia */
    var box = $('wa-bot-dias');
    if (box) box.innerHTML = '';
  }

  function lerDias() {
    var out = [];
    var mapa = lerHorarioPorDia();
    Object.keys(mapa).forEach(function (k) {
      if (mapa[k] && mapa[k].ativo) out.push(parseInt(k, 10));
    });
    return out;
  }

  function montarFontes(sel) {
    var ordem = String(sel || 'cadastro,agenda,perfil,telefone').split(',');
    var limpo = [];
    ordem.forEach(function (x) {
      var k = String(x || '').trim();
      if (k && limpo.indexOf(k) < 0) limpo.push(k);
    });
    FONTES_NOME.forEach(function (f) {
      if (limpo.indexOf(f.v) < 0) limpo.push(f.v);
    });
    [1, 2, 3, 4].forEach(function (i) {
      var el = form() && form().querySelector('[name="nome_fonte_' + i + '"]');
      if (!el) return;
      el.innerHTML = FONTES_NOME.map(function (f) {
        return '<option value="' + f.v + '">' + f.n + '</option>';
      }).join('');
      el.value = limpo[i - 1] || FONTES_NOME[i - 1].v;
    });
  }

  function lerFontes() {
    var out = [];
    [1, 2, 3, 4].forEach(function (i) {
      var el = form() && form().querySelector('[name="nome_fonte_' + i + '"]');
      var v = el ? el.value : '';
      if (v && out.indexOf(v) < 0) out.push(v);
    });
    FONTES_NOME.forEach(function (f) {
      if (out.indexOf(f.v) < 0) out.push(f.v);
    });
    return out.join(',');
  }

  var opcoesExpediente = ['contar_so_expediente', 'expediente_compartilhado', 'pausar_lembrete_fora'];
  var expedienteInicial = null;
  var temposIniciais = null;
  var outrosAjustesEditados = false;

  function preencher(bot) {
    var f = form();
    if (!f || !bot) return;
    temposIniciais = [bot.fila_atencao_min, bot.fila_apoio_min];
    var grupoHorario = $('wa-expediente');
    expedienteInicial = null;
    if (grupoHorario) {
      grupoHorario.hidden = !opcoesExpediente.every(function (k) { return typeof bot[k] === 'boolean'; });
      if (!grupoHorario.hidden) {
        expedienteInicial = {};
        opcoesExpediente.forEach(function (k) {
          expedienteInicial[k] = bot[k];
          f.elements[k].value = bot[k] ? '1' : '0';
        });
      }
    }
    outrosAjustesEditados = false;
    var grupoFila = f.querySelector('.wa-tempos-fila');
    if (grupoFila) {
      grupoFila.hidden = grupoFila.disabled = !temposIniciais.every(Number.isInteger);
      $('wa-erro-tempos').hidden = true;
    }
    CHECKS.forEach(function (k) {
      var el = f.querySelector('[name="' + k + '"]');
      if (el) el.checked = !!bot[k];
    });
    [
      'nome_empresa',
      'atraso_resposta_seg',
      'atraso_entre_msgs_seg',
      'poll_saida_seg',
      'sync_agenda_fotos_hora',
      'saudacao_atraso_seg',
      'saudacao_midia_url',
      'arquivo_auto_horas_silencio',
      'fila_atencao_min',
      'fila_apoio_min',
      'arquivo_auto_apos_ok_horas',
      'ordem',
      'msg_boas_vindas',
      'msg_menu',
      'msg_pedir_de_novo',
      'msg_botoes_loja',
      'loja1_rotulo',
      'loja1_palavras',
      'msg_ok_loja1',
      'loja2_rotulo',
      'loja2_palavras',
      'msg_ok_loja2',
      'zap_tel_centro',
      'zap_tel_vila',
      'fiado_palavras',
      'fiado_max_parcelas',
      'msg_fiado_aberto',
      'msg_fiado_vazio',
      'msg_fiado_sem_cadastro',
      'msg_fiado_varios',
      'msg_fora_horario',
      'aviso_fora_minutos',
      'msg_ausencia',
      'respostas_prontas',
      'msg_fiado_pix_extra',
      'pix_chave',
      'pix_titular',
      'pix_palavras',
      'msg_pix_chave',
      'msg_pix_sem_chave',
      'msg_menu_curto_extra',
      'msg_horario_loja',
      'msg_comprovante_venda',
      'msg_entrega_saiu',
      'msg_entrega_caminho',
      'msg_entrega_chegou',
      'msg_lembrete_fiado',
      'msg_lista_espera',
    ].forEach(function (k) {
      var el = f.querySelector('[name="' + k + '"]');
      if (el && bot[k] != null) el.value = bot[k];
    });
    // Mesmos limites do servidor e do campo na tela.
    var pollEl = f.querySelector('[name="poll_saida_seg"]');
    if (pollEl) {
      var pv = parseInt(pollEl.value || '10', 10);
      if (!(pv >= 8 && pv <= 30)) pollEl.value = '10';
    }
    montarHorarioPorDia(bot.horario_por_dia_centro || {}, 'wa-bot-horario-centro');
    montarHorarioPorDia(bot.horario_por_dia_vila || bot.horario_por_dia || {});
    [
      ['msg_fora_horario_centro', bot.msg_fora_horario || ''],
      ['msg_fora_horario_vila', bot.msg_fora_horario || ''],
      ['msg_antes_abrir_centro', ''],
      ['msg_antes_abrir_vila', ''],
      ['msg_vila_centro_aberto', ''],
    ].forEach(function (par) {
      var el = f.querySelector('[name="' + par[0] + '"]');
      if (!el) return;
      var valor = bot[par[0]];
      el.value = String(valor || '').trim() ? valor : par[1];
    });
    montarFontes(bot.nome_fontes || '');
    BASE_LOJA = extrairBaseLoja(bot);
    POR_LOJA = {};
    var rawLojas = bot.por_loja;
    if (rawLojas && typeof rawLojas === 'object') {
      ['centro', 'vila'].forEach(function (id) {
        if (rawLojas[id] && typeof rawLojas[id] === 'object' && Object.keys(rawLojas[id]).length) {
          POR_LOJA[id] = JSON.parse(JSON.stringify(rawLojas[id]));
        }
      });
    }
    aplicarBlocoLoja(blocoDaLoja(LOJA_ATUAL) || {});
    pintarLoja();
    pintarFeriados(bot);
  }

  function textoHtml(s) {
    return String(s || '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function horasDaGrade(loja, js) {
    var boxId = loja === 'vila' ? 'wa-bot-horario-dias' : 'wa-bot-horario-centro';
    var row = document.querySelector('#' + boxId + ' [data-dia="' + js + '"]');
    var ini = row && row.querySelector('[data-hpd-ini]');
    var fim = row && row.querySelector('[data-hpd-fim]');
    return {
      ini: (ini && ini.value) || '08:00',
      fim: (fim && fim.value) || '18:00',
    };
  }

  function pintarFeriados(bot) {
    var nomes = ['domingo', 'segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado'];
    var lista = (bot && bot.feriados_calendario) || [];
    ['centro', 'vila'].forEach(function (loja) {
      var box = document.getElementById('wa-feriados-' + loja);
      if (!box) return;
      var salvo = (bot && bot['feriados_' + loja]) || {};
      box.innerHTML = '';
      lista.forEach(function (item) {
        var data = String(item.data || '');
        var partes = data.split('-');
        if (partes.length < 3) return;
        var dt = new Date(Number(partes[0]), Number(partes[1]) - 1, Number(partes[2]));
        var escolha = salvo[data] || {};
        var modo = escolha.modo === 'fechado' || escolha.modo === 'outro' ? escolha.modo : 'aberto';
        var grade = horasDaGrade(loja, dt.getDay());
        var ini = String(escolha.ini || grade.ini).replace(/"/g, '');
        var fim = String(escolha.fim || grade.fim).replace(/"/g, '');
        var row = document.createElement('div');
        row.className = 'wa-feriado';
        row.setAttribute('data-feriado', data);
        row.innerHTML =
          '<div class="wa-feriado-quando"><b>' +
          textoHtml(partes[2] + '/' + partes[1] + '/' + partes[0]) +
          '</b><span>' +
          textoHtml(nomes[dt.getDay()] || '') +
          '</span></div>' +
          '<select data-fer-modo="1" aria-label="Horário em ' +
          textoHtml(data) +
          '">' +
          '<option value="aberto"' + (modo === 'aberto' ? ' selected' : '') + '>Aberto</option>' +
          '<option value="fechado"' + (modo === 'fechado' ? ' selected' : '') + '>Fechado</option>' +
          '<option value="outro"' + (modo === 'outro' ? ' selected' : '') + '>Outro horário</option>' +
          '</select>' +
          '<div class="wa-feriado-nome"><span class="wa-feriado-tipo">' +
          textoHtml(item.tipo) +
          '</span>' +
          textoHtml(item.nome) +
          '</div>' +
          '<label class="wa-fer-hora"' + (modo === 'outro' ? '' : ' hidden') + '>Abre<input type="time" data-fer-ini="1" value="' +
          ini +
          '" /></label>' +
          '<label class="wa-fer-hora"' + (modo === 'outro' ? '' : ' hidden') + '>Fecha<input type="time" data-fer-fim="1" value="' +
          fim +
          '" /></label>';
        var sel = row.querySelector('[data-fer-modo]');
        sel.addEventListener('change', function () {
          var outro = sel.value === 'outro';
          Array.prototype.forEach.call(row.querySelectorAll('.wa-fer-hora'), function (lab) {
            lab.hidden = !outro;
          });
        });
        box.appendChild(row);
      });
    });
    var anos = [];
    lista.forEach(function (item) {
      var ano = String(item.data || '').slice(0, 4);
      if (ano && anos.indexOf(ano) < 0) anos.push(ano);
    });
    var titulo = anos.length > 1 ? 'Feriados de ' + anos.join(' e ') : anos.length ? 'Feriados de ' + anos[0] : 'Feriados';
    Array.prototype.forEach.call(document.querySelectorAll('.wa-feriados-titulo'), function (el) {
      el.textContent = titulo;
    });
  }

  function lerDatasFeriados() {
    var box = document.getElementById('wa-feriados-centro') || document.getElementById('wa-feriados-vila');
    var datas = [];
    if (!box) return datas;
    Array.prototype.forEach.call(box.querySelectorAll('[data-feriado]'), function (row) {
      var data = row.getAttribute('data-feriado');
      if (data) datas.push(data);
    });
    return datas;
  }

  function lerFeriados(loja) {
    var box = document.getElementById('wa-feriados-' + loja);
    var out = {};
    if (!box) return out;
    Array.prototype.forEach.call(box.querySelectorAll('[data-feriado]'), function (row) {
      var sel = row.querySelector('[data-fer-modo]');
      var modo = sel ? sel.value : 'aberto';
      var data = row.getAttribute('data-feriado');
      if (!data || modo === 'aberto') return;
      if (modo === 'fechado') {
        out[data] = { modo: 'fechado' };
        return;
      }
      var ini = row.querySelector('[data-fer-ini]');
      var fim = row.querySelector('[data-fer-fim]');
      out[data] = {
        modo: 'outro',
        ini: (ini && ini.value) || '08:00',
        fim: (fim && fim.value) || '18:00',
      };
    });
    return out;
  }

  function mostrarHorarioLoja(qual) {
    var loja = qual === 'vila' ? 'vila' : 'centro';
    var paneC = $('wa-hor-pane-centro');
    var paneV = $('wa-hor-pane-vila');
    if (paneC) paneC.hidden = loja !== 'centro';
    if (paneV) paneV.hidden = loja !== 'vila';
    var bar = $('wa-hor-lojas');
    if (!bar) return;
    Array.prototype.forEach.call(bar.querySelectorAll('button[data-hor-loja]'), function (btn) {
      var on = btn.getAttribute('data-hor-loja') === loja;
      btn.classList.toggle('is-on', on);
      btn.setAttribute('aria-selected', on ? 'true' : 'false');
    });
  }

  function coletar() {
    var f = form();
    var o = {};
    CHECKS.forEach(function (k) {
      var el = f.querySelector('[name="' + k + '"]');
      o[k] = !!(el && el.checked);
    });
    Array.prototype.forEach.call(f.querySelectorAll('input, textarea, select'), function (el) {
      var n = el.name;
      if (!n || CHECKS.indexOf(n) >= 0 || opcoesExpediente.indexOf(n) >= 0) return;
      if (n.indexOf('nome_fonte_') === 0) return;
      if (el.type === 'number') o[n] = parseInt(el.value || '0', 10);
      else o[n] = el.value;
    });
    o.horario_por_dia = lerHorarioPorDia();
    o.horario_por_dia_vila = o.horario_por_dia;
    o.horario_por_dia_centro = lerHorarioPorDia('wa-bot-horario-centro');
    o.horario_dias = lerDias();
    o.nome_fontes = lerFontes();
    o.feriados_centro = lerFeriados('centro');
    o.feriados_vila = lerFeriados('vila');
    o.feriados_datas_tela = lerDatasFeriados();
    o.loja1_id = 'centro';
    o.loja2_id = 'vila';
    POR_LOJA[LOJA_ATUAL] = lerBlocoLoja();
    o.por_loja = {};
    ['centro', 'vila'].forEach(function (id) {
      if (POR_LOJA[id]) o.por_loja[id] = POR_LOJA[id];
    });
    if (BASE_LOJA) {
      CHAVES_LOJA_BOOL.concat(CHAVES_LOJA_VAL).forEach(function (k) {
        if (Object.prototype.hasOwnProperty.call(BASE_LOJA, k)) o[k] = BASE_LOJA[k];
      });
      o.horario_por_dia = BASE_LOJA.horario_por_dia;
      if (BASE_LOJA.horario_dias) o.horario_dias = BASE_LOJA.horario_dias;
    }
    return o;
  }

  function pintarRelatorio() {
    var el = $('wa-relatorio-dia');
    if (!el) return;
    var chk = document.querySelector('[name="feat_relatorio_dia"]');
    if (!chk || !chk.checked) {
      el.hidden = true;
      el.textContent = '';
      return;
    }
    fetch('/api/atendimento-whatsapp/recursos/', { credentials: 'same-origin' })
      .then(function (r) { return r.json(); })
      .then(function (j) {
        var d = j && j.relatorio_dia;
        if (!d) {
          el.hidden = true;
          return;
        }
        el.hidden = false;
        el.textContent =
          'Hoje: ' + (d.conversas_ativas || 0) + ' conversas · ' +
          (d.msgs_cliente || 0) + ' recebidas · ' + (d.msgs_loja || 0) + ' enviadas.';
      })
      .catch(function () { el.hidden = true; });
  }

  function carregar() {
    return fetch('/api/atendimento-whatsapp/bot/', { credentials: 'same-origin' }).then(function (r) {
      return r.json();
    }).then(function (j) {
      if (!j || !j.ok) throw new Error((j && j.erro) || 'Falha');
      preencher(j.bot);
      pintarRelatorio();
      if (j.avisos && j.avisos.length) aviso(false, j.avisos[0]);
    }).catch(function (e) {
      aviso(false, e.message || 'Não carregou');
    });
  }

  function salvar(payload) {
    return fetch('/api/atendimento-whatsapp/bot/salvar/', {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify(payload),
    }).then(function (r) {
      return r.text().then(function (txt) {
        var j = null;
        try {
          j = txt ? JSON.parse(txt) : null;
        } catch (e) {
          j = null;
        }
        if (!r.ok) {
          var msg =
            (j && j.erro) ||
            (r.status === 403
              ? 'Sessão/CSRF expirada — recarregue (Ctrl+F5) e tente de novo.'
              : 'Não salvou (HTTP ' + r.status + ').');
          throw new Error(msg);
        }
        return j || { ok: false, erro: 'Resposta inválida' };
      });
    });
  }

  function liberarSaveUi(btn) {
    if (!btn) return;
    btn.disabled = false;
    btn.textContent = 'Salvar';
  }

  function dispararSalvar() {
    var btn = $('wa-bot-save');
    if (btn && btn.disabled) return;
    if (!temposIniciais) {
      aviso(false, 'Espere os ajustes carregarem antes de salvar.');
      return;
    }
    var campoA = form().elements.fila_atencao_min;
    var campoB = form().elements.fila_apoio_min;
    var temFila = campoA && campoB && temposIniciais.every(Number.isInteger);
    var a = temFila && campoA.valueAsNumber, b = temFila && campoB.valueAsNumber;
    var erro = $('wa-erro-tempos');
    if (erro) erro.hidden = true;
    if (temFila && (!campoA.validity.valid || !campoB.validity.valid || b <= a)) {
      $('wa-bot-nav').querySelector('button[data-panel="lojas"]').click();
      erro.textContent = !campoA.validity.valid || !campoB.validity.valid
        ? 'Use minutos inteiros de 1 a 1440. O apoio precisa vir depois da atenção.'
        : 'O tempo de apoio precisa ser maior que o de atenção.';
      erro.hidden = false;
      (!campoA.validity.valid ? campoA : campoB).focus();
      return;
    }
    var mudouFila = temFila && (a !== temposIniciais[0] || b !== temposIniciais[1]);
    var mudancas = mudouFila ? { fila_atencao_min: a, fila_apoio_min: b } : {};
    if (expedienteInicial) {
      opcoesExpediente.forEach(function (k) {
        var valor = form().elements[k].value === '1';
        if (valor !== expedienteInicial[k]) mudancas[k] = valor;
      });
    }
    var soFila = Object.keys(mudancas).length > 0 && !outrosAjustesEditados;
    var dados;
    try {
      dados = soFila ? mudancas : Object.assign(coletar(), mudancas);
      if (!mudouFila) {
        delete dados.fila_atencao_min;
        delete dados.fila_apoio_min;
      }
    } catch (eColeta) {
      aviso(false, 'Não leu o formulário — recarregue a página.');
      return;
    }
    if (dados.feat_fiado_pix && !(String(dados.pix_chave || '').trim())) {
      aviso(false, 'Cole a Chave Pix na caixa verde (Recursos) antes de salvar.');
      var navPix = $('wa-bot-nav');
      var box = $('wa-pix-box');
      if (navPix) {
        var bRec = navPix.querySelector('button[data-panel="recursos"]');
        if (bRec) bRec.click();
      }
      if (box) {
        try {
          box.scrollIntoView({ behavior: 'smooth', block: 'center' });
        } catch (e) {}
      }
      var inp = $('id_pix_chave');
      if (inp) {
        try {
          inp.focus();
        } catch (e2) {}
      }
      return;
    }
    // Clamp visual: poll antigo < 8 sobe (min do input / anti-lentidão PDV)
    try {
      var poll = parseInt(dados.poll_saida_seg || 10, 10);
      if (!(poll >= 8 && poll <= 30)) dados.poll_saida_seg = 10;
    } catch (ePoll) {
      dados.poll_saida_seg = 10;
    }
    if (btn) {
      btn.disabled = true;
      btn.textContent = 'Salvando…';
    }
    salvar(soFila ? { tempos_fila: dados } : { bot: dados })
      .then(function (j) {
        if (!j || !j.ok) {
          aviso(false, (j && j.erro) || 'Não salvou');
          return;
        }
        preencher(j.bot);
        if (!soFila && window.waAudioTextoMudou) window.waAudioTextoMudou(!!(j.bot && j.bot.feat_audio_texto));
        window.dispatchEvent(new Event('wa-ajustes-salvos'));
        if (j.avisos && j.avisos.length) aviso(false, j.avisos[0]);
        else aviso(true, 'Salvo');
      })
      .catch(function (err) {
        aviso(false, (err && err.message) || 'Não salvou');
      })
      .then(function () {
        liberarSaveUi(btn);
      });
  }

  var f = form();
  if (!f) return;
  function marcarEdicao(ev) {
    if (!ev.target.closest('.wa-tempos-fila')) outrosAjustesEditados = true;
  }
  f.addEventListener('input', marcarEdicao);
  f.addEventListener('change', marcarEdicao);
  f.addEventListener('submit', function (ev) {
    ev.preventDefault();
    dispararSalvar();
  });
  var btnSave = $('wa-bot-save');
  if (btnSave) {
    btnSave.type = 'button';
    btnSave.addEventListener('click', function (ev) {
      ev.preventDefault();
      dispararSalvar();
    });
  }
  var rst = $('wa-bot-reset');
  if (rst) {
    rst.addEventListener('click', function () {
      if (!window.confirm('Voltar ao padrão?')) return;
      salvar({ reset: true })
        .then(function (j) {
          if (!j || !j.ok) {
            aviso(false, (j && j.erro) || 'Não resetou');
            return;
          }
          preencher(j.bot);
          if (window.waAudioTextoMudou) window.waAudioTextoMudou(false);
          window.dispatchEvent(new Event('wa-ajustes-salvos'));
          aviso(true, 'Padrão');
        })
        .catch(function (err) {
          aviso(false, (err && err.message) || 'Não resetou');
        });
    });
  }
  try {
    montarRecursos();
    montarHorarioPorDia({}, 'wa-bot-horario-centro');
    montarHorarioPorDia({});
  } catch (eUi) {
    aviso(false, 'Tela do Bot com falha parcial — Salvar ainda deve funcionar.');
  }
  var pickLoja = $('wa-loja-pick');
  if (pickLoja) {
    pickLoja.addEventListener('click', function (ev) {
      var b = ev.target.closest('button[data-loja]');
      if (!b) return;
      var id = b.getAttribute('data-loja');
      if (!id || id === LOJA_ATUAL) return;
      POR_LOJA[LOJA_ATUAL] = lerBlocoLoja();
      LOJA_ATUAL = id;
      aplicarBlocoLoja(blocoDaLoja(id) || {});
      pintarLoja();
    });
  }
  carregar();
  var horLojas = $('wa-hor-lojas');
  if (horLojas) {
    horLojas.addEventListener('click', function (ev) {
      var b = ev.target.closest('button[data-hor-loja]');
      if (!b) return;
      mostrarHorarioLoja(b.getAttribute('data-hor-loja'));
    });
  }
  var nav = $('wa-bot-nav');
  if (nav) {
    nav.addEventListener('click', function (ev) {
      var b = ev.target.closest('button[data-panel]');
      if (!b) return;
      var id = b.getAttribute('data-panel');
      nav.querySelectorAll('button').forEach(function (x) {
        x.classList.toggle('is-on', x === b);
      });
      document.querySelectorAll('#wa-bot-form .wa-panel').forEach(function (p) {
        p.classList.toggle('is-on', p.getAttribute('data-panel') === id);
      });
    });
  }

  function atualizarPreviaSaudacao() {
    var ta = $('wa-bv-txt');
    var prev = $('wa-bv-previa');
    if (!ta || !prev) return;
    var empEl = form().querySelector('[name="nome_empresa"]');
    var emp = (empEl && empEl.value) || 'GM Agro';
    var h = new Date();
    var hh = String(h.getHours()).padStart(2, '0') + ':' + String(h.getMinutes()).padStart(2, '0');
    var t = String(ta.value || '');
    t = t
      .replace(/\{empresa\}/g, emp)
      .replace(/\{cliente\}/g, 'Maria')
      .replace(/\{nome\}/g, 'Maria')
      .replace(/\{hora\}/g, hh)
      .replace(/\{loja\}/g, 'Centro');
    prev.textContent = t || '—';
  }
  var bvTxt = $('wa-bv-txt');
  if (bvTxt) {
    bvTxt.addEventListener('input', atualizarPreviaSaudacao);
  }
  var empInp = form().querySelector('[name="nome_empresa"]');
  if (empInp) empInp.addEventListener('input', atualizarPreviaSaudacao);
  var _preencher = preencher;
  preencher = function (bot) {
    _preencher(bot);
    atualizarPreviaSaudacao();
  };

  var vcfInp = $('wa-vcf-inp');
  var vcfMsg = $('wa-vcf-msg');
  if (vcfInp) {
    vcfInp.addEventListener('change', function () {
      var f = vcfInp.files && vcfInp.files[0];
      if (!f) return;
      if (vcfMsg) vcfMsg.textContent = 'Importando…';
      var fd = new FormData();
      fd.append('arquivo', f);
      fetch('/api/atendimento-whatsapp/agenda-vcf/', {
        method: 'POST',
        credentials: 'same-origin',
        headers: { 'X-CSRFToken': csrf() },
        body: fd,
      })
        .then(function (r) {
          return r.json().then(function (j) {
            return { okHttp: r.ok, j: j };
          });
        })
        .then(function (pack) {
          var j = pack.j || {};
          if (!pack.okHttp || !j.ok) {
            if (vcfMsg) vcfMsg.textContent = '';
            window.alert((j && j.erro) || 'Não importou a agenda.');
            return;
          }
          var txt = 'Pronto: ' + String(j.gravados || 0) + ' contato(s).';
          if (vcfMsg) vcfMsg.textContent = txt;
          window.alert(txt + ' Volte ao chat e busque pelo nome.');
        })
        .catch(function () {
          if (vcfMsg) vcfMsg.textContent = '';
          window.alert('Falha ao enviar o arquivo.');
        })
        .finally(function () {
          vcfInp.value = '';
        });
    });
  }
})();
