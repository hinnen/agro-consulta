(function () {
  'use strict';
  var U = window.AgroCadastroErpUtil;
  if (!U) return;
  var escapeHtml = U.escapeHtml;
  var fmtMoney = U.fmtMoney;
  var setLoading = U.setLoading;
  var resetLoading = U.resetLoading;
  var C = window.AgroCadastroErpLista || {};
  var CADASTRO_ERP_MODO = C.CADASTRO_ERP_MODO || 'lista';
  var CADASTRO_ERP_PID = C.CADASTRO_ERP_PID || '';
  var API = C.API || '';
  var URL_BUSCAR_PDV = C.URL_BUSCAR_PDV || '/api/buscar/';
  var API_DETALHE_TMPL = C.API_DETALHE_TMPL || '';
  var URL_CAD_ERP_PROD_TMPL = C.URL_CAD_ERP_PROD_TMPL || '';
  var URL_OVERLAY_SALVAR = C.URL_OVERLAY_SALVAR || '';
  var URL_AJUSTE_ESTOQUE = C.URL_AJUSTE_ESTOQUE || '';
  var URL_FACETAS = C.URL_FACETAS || '';
  var URL_FACETA_NOVA = C.URL_FACETA_NOVA || '';
  var URL_ERP_PENDENTES = C.URL_ERP_PENDENTES || '';
  var URL_ERP_SYNC_PENDENTES = C.URL_ERP_SYNC_PENDENTES || '';
  var URL_PENDENTES_PDV = C.URL_PENDENTES_PDV || '';
  var URL_PENDENTES_PDV_CONFERIDO = C.URL_PENDENTES_PDV_CONFERIDO || '';
  var PODE_EDITAR_OVERLAY = !!C.PODE_EDITAR_OVERLAY;
  var ERP_SYNC_HABILITADO = !!C.CADASTRO_ERP_SYNC_HABILITADO;
  var LOGIN_OVERLAY_HREF = C.LOGIN_OVERLAY_HREF || '';
  var PLACEHOLDER_PRODUTO = String(C.PLACEHOLDER_PRODUTO || '').trim();
  var btnErpPend = document.getElementById('cadastro-btn-erp-pendentes');
  var btnErpForcarTodos = document.getElementById('cadastro-btn-erp-forcar-todos');
  var lblErpPendN = document.getElementById('cadastro-erp-pend-n');
  var btnPendentesPdv = document.getElementById('cadastro-card-pendentes-pdv');
  var lblPendentesPdvN = document.getElementById('cadastro-pendentes-pdv-n');
  var filtroPendentePdvAtivo = false;

  function csrfTokErp() {
    return (U && U.csrf) ? U.csrf() : ((document.cookie.match(/csrftoken=([^;]+)/) || [])[1] || '');
  }

  function aplicarRespostaPendentesBadge(j) {
    var n = (j && j.ok && typeof j.n === 'number') ? j.n : 0;
    lblErpPendN.textContent = '(' + n + ')';
    if (n > 0) {
      if (btnErpPend) btnErpPend.classList.remove('hidden');
      if (btnErpForcarTodos) btnErpForcarTodos.classList.remove('hidden');
    } else {
      if (btnErpPend) btnErpPend.classList.add('hidden');
      if (btnErpForcarTodos) btnErpForcarTodos.classList.add('hidden');
    }
  }

  function fetchPendentesBadgePromise(opt) {
    var sig = opt && opt.signal;
    if (!ERP_SYNC_HABILITADO || !URL_ERP_PENDENTES || !lblErpPendN || !btnErpPend) return Promise.resolve();
    if (!PODE_EDITAR_OVERLAY) return Promise.resolve();
    return fetch(URL_ERP_PENDENTES, { credentials: 'same-origin', signal: sig })
      .then(function (r) { return r.json().catch(function () { return {}; }); })
      .then(aplicarRespostaPendentesBadge)
      .catch(function () { /* ignore */ });
  }

  function refreshPendentesBadge() {
    fetchPendentesBadgePromise();
  }
  window.agroCadastroErpRefreshPendentesBadge = refreshPendentesBadge;

  function aplicarRespostaPendentesPdv(j) {
    var n = (j && j.ok && typeof j.n === 'number') ? j.n : 0;
    if (lblPendentesPdvN) lblPendentesPdvN.textContent = '(' + n + ')';
    if (!btnPendentesPdv) return;
    if (n > 0 || filtroPendentePdvAtivo) {
      btnPendentesPdv.classList.remove('hidden');
      if (n > 0) btnPendentesPdv.classList.add('animate-pulse');
      else btnPendentesPdv.classList.remove('animate-pulse');
    } else {
      btnPendentesPdv.classList.add('hidden');
    }
    if (filtroPendentePdvAtivo) {
      btnPendentesPdv.classList.add('ring-4', 'ring-orange-200');
      btnPendentesPdv.title = 'Filtro ativo — clique de novo para limpar';
    } else {
      btnPendentesPdv.classList.remove('ring-4', 'ring-orange-200');
      btnPendentesPdv.title = 'Produtos criados no PDV que precisam conferência';
    }
  }

  function fetchPendentesPdvPromise(opt) {
    var sig = opt && opt.signal;
    if (!URL_PENDENTES_PDV || !btnPendentesPdv) return Promise.resolve();
    return fetch(URL_PENDENTES_PDV, { credentials: 'same-origin', signal: sig })
      .then(function (r) { return r.json().catch(function () { return {}; }); })
      .then(aplicarRespostaPendentesPdv)
      .catch(function () { /* ignore */ });
  }

  function refreshPendentesPdv() {
    fetchPendentesPdvPromise();
  }
  window.agroCadastroErpRefreshPendentesPdv = refreshPendentesPdv;

  function jsonOuErroHumano(response) {
    return response.text().then(function (text) {
      var raw = text || '';
      var t = raw.trim();
      var st = response.status;
      if (!t.length) throw new Error('Resposta vazia do servidor (HTTP ' + st + ').');
      var headLow = t.slice(0, 12).toLowerCase();
      if (headLow.indexOf('<!doctype') === 0 || (t.charAt(0) === '<' && raw.toLowerCase().indexOf('<html') !== -1)) {
        if (st === 401 || st === 403 || /login/i.test(raw.slice(0, 900))) {
          throw new Error('Sessão expirada. Entre no sistema de novo.');
        }
        throw new Error('Servidor devolveu HTML em vez de JSON (HTTP ' + st + '). Recarregue já logado.');
      }
      try {
        return JSON.parse(t);
      } catch (_e) {
        throw new Error('Resposta inválida — não é JSON (HTTP ' + st + ').');
      }
    });
  }

  function urlDetalheProduto(id) {
    return API_DETALHE_TMPL.replace(/\/x\//, '/' + encodeURIComponent(String(id)) + '/');
  }
  function urlCadastroErpProduto(pid) {
    return URL_CAD_ERP_PROD_TMPL.replace('__AGRO_PH__', encodeURIComponent(String(pid)));
  }
  var buscaEl = document.getElementById('cadastro-busca');
  var ativosEl = document.getElementById('filtro-ativos');
  var filtrarEl = document.getElementById('cadastro-filtrar');
  var listaEl = document.getElementById('cadastro-lista');
  var metaEl = document.getElementById('cadastro-lista-meta');
  var detalheEl = document.getElementById('cadastro-detalhe');
  var erroEl = document.getElementById('cadastro-erro');
  var prevEl = document.getElementById('cadastro-prev');
  var nextEl = document.getElementById('cadastro-next');
  var pagWrap = document.getElementById('cadastro-paginacao');
  var fMarcaEl = null;
  var fCatEl = null;
  var fFornEl = null;
  var fSubEl = null;
  var fSub2El = null;
  var fSub3El = null;
  var fSub4El = null;
  var fUnidadeEl = null;
  var fModeloEl = null;
  var fEstoqueLojaEl = document.getElementById('cadastro-f-estoque-loja');
  var fEstoqueSinalEl = document.getElementById('cadastro-f-estoque-sinal');
  var fDataTipoEl = document.getElementById('cadastro-f-data-tipo');
  var fDataDeEl = document.getElementById('cadastro-f-data-de');
  var fDataAteEl = document.getElementById('cadastro-f-data-ate');
  var fCustoMinEl = document.getElementById('cadastro-f-custo-min');
  var fCustoMaxEl = document.getElementById('cadastro-f-custo-max');
  var fVendaMinEl = document.getElementById('cadastro-f-venda-min');
  var fVendaMaxEl = document.getElementById('cadastro-f-venda-max');
  var fNcmEl = document.getElementById('cadastro-f-ncm');
  var fSemMarcaEl = document.getElementById('cadastro-f-sem-marca');
  var fSemCatEl = document.getElementById('cadastro-f-sem-cat');
  var fSomenteAgroEl = document.getElementById('cadastro-f-somente-agro');
  var fAplicarEl = document.getElementById('cadastro-f-aplicar');
  var fLimparEl = document.getElementById('cadastro-f-limpar');
  var fResumoEl = document.getElementById('cadastro-f-resumo');
  var fChipsEl = document.getElementById('cadastro-f-chips');

  var cadMsFacetas = {
    marca: [],
    categoria: [],
    subcategoria: [],
    subcategoria_2: [],
    subcategoria_3: [],
    subcategoria_4: [],
    fornecedor: [],
    unidade: [],
    modelo: []
  };
  var cadMsSelected = {
    marca: [],
    categoria: [],
    subcategoria: [],
    subcategoria_2: [],
    subcategoria_3: [],
    subcategoria_4: [],
    fornecedor: [],
    unidade: [],
    modelo: []
  };
  var cadMsLabels = {
    marca: 'Marca',
    categoria: 'Categoria',
    subcategoria: 'Sub',
    subcategoria_2: 'Sub 2',
    subcategoria_3: 'Sub 3',
    subcategoria_4: 'Sub 4',
    fornecedor: 'Fornecedor',
    unidade: 'Unidade',
    modelo: 'Modelo'
  };
  var CADASTRO_LISTA_COLSPAN = 10;
  var pagina = 1;
  var porPagina = 72;
  var debounceTimer = null;
  var carregarGen = 0;
  var carregarAbort = null;
  var buscaMergeSeq = 0;
  var buscaMergeTimer = null;
  var PDV_CACHE_KEY = 'agro_pdv_catalog_cache_v2';
  var _cadastroCatLocal = null;
  var _cadastroCatById = null;
  var _cadastroCatInited = false;
  var ultimos = [];
  var modoLista = true;
  var detalheReqSeq = 0;
  var ordenacaoAtual = { campo: null, direcao: 'asc' };
  var expandAj = null;
  var expandMm = null;
  var facetasCarregadas = false;

  function mostrarErro(msg) {
    if (!msg) {
      erroEl.classList.add('hidden');
      erroEl.textContent = '';
      erroEl.innerHTML = '';
      return;
    }
    erroEl.innerHTML = '';
    erroEl.textContent = msg;
    erroEl.classList.remove('hidden');
  }

  function cadastroMultiVals(keyOrSel) {
    if (typeof keyOrSel === 'string') {
      return (cadMsSelected[keyOrSel] || []).slice();
    }
    /* legado select — não usado mais */
    if (!keyOrSel) return [];
    var out = [];
    Array.prototype.forEach.call(keyOrSel.selectedOptions || [], function (o) {
      var v = String(o.value || '').trim();
      if (v) out.push(v);
    });
    return out;
  }

  function cadastroMsNorm(s) {
    return String(s || '')
      .normalize('NFD')
      .replace(/[\u0300-\u036f]/g, '')
      .toLowerCase()
      .trim();
  }

  function cadastroMsToggle(key, val, on) {
    var list = cadMsSelected[key] || [];
    var v = String(val || '').trim();
    if (!v) return;
    var i = list.indexOf(v);
    if (on === true || (on == null && i < 0)) {
      if (i < 0) list.push(v);
    } else if (i >= 0) {
      list.splice(i, 1);
    }
    cadMsSelected[key] = list;
    cadastroMsRenderBtn(key);
    cadastroMsRenderChips();
    cadastroAtualizarResumoFiltros();
  }

  function cadastroMsClearKey(key) {
    cadMsSelected[key] = [];
    cadastroMsRenderBtn(key);
  }

  function cadastroMsRenderBtn(key) {
    var root = document.querySelector('.cad-ms[data-ms="' + key + '"]');
    if (!root) return;
    var btn = root.querySelector('.cad-ms-btn');
    if (!btn) return;
    var n = (cadMsSelected[key] || []).length;
    var label = cadMsLabels[key] || key;
    btn.classList.toggle('is-on', n > 0);
    btn.innerHTML = escapeHtml(label) + (n ? ' <span class="cad-ms-count">' + n + '</span>' : '');
  }

  function cadastroMsRenderChips() {
    if (!fChipsEl) return;
    var html = '';
    Object.keys(cadMsSelected).forEach(function (key) {
      (cadMsSelected[key] || []).forEach(function (v) {
        html +=
          '<span class="cad-f-chip" data-ms-key="' +
          escapeHtml(key) +
          '" data-ms-val="' +
          escapeHtml(v) +
          '"><span title="' +
          escapeHtml((cadMsLabels[key] || key) + ': ' + v) +
          '">' +
          escapeHtml(cadMsLabels[key] || key) +
          ': ' +
          escapeHtml(v) +
          '</span><button type="button" aria-label="Remover">×</button></span>';
      });
    });
    fChipsEl.innerHTML = html;
  }

  function cadastroMsCloseAll(exceptRoot) {
    document.querySelectorAll('.cad-ms-panel').forEach(function (p) {
      if (exceptRoot && exceptRoot.contains(p)) return;
      p.classList.add('hidden');
    });
  }

  function cadastroMsFillPanel(root, q) {
    var key = root.getAttribute('data-ms');
    var panel = root.querySelector('.cad-ms-panel');
    if (!panel || !key) return;
    var selected = {};
    (cadMsSelected[key] || []).forEach(function (v) { selected[v] = true; });
    var nq = cadastroMsNorm(q);
    var opts = (cadMsFacetas[key] || []).filter(function (x) {
      if (!nq) return true;
      return cadastroMsNorm(x).indexOf(nq) >= 0;
    }).slice(0, 120);
    var listHtml = opts.map(function (x) {
      var checked = selected[x] ? ' checked' : '';
      return (
        '<label class="cad-ms-opt"><input type="checkbox" data-val="' +
        escapeHtml(x) +
        '"' +
        checked +
        '/><span>' +
        escapeHtml(x) +
        '</span></label>'
      );
    }).join('');
    if (!listHtml) {
      listHtml = '<p class="px-2 py-2 text-xs font-semibold text-slate-500">Nada encontrado.</p>';
    }
    var searchVal = panel.querySelector('input[type="search"]');
    var keepQ = searchVal ? searchVal.value : (q || '');
    panel.innerHTML =
      '<input type="search" placeholder="Buscar…" value="' +
      escapeHtml(keepQ) +
      '" autocomplete="off" />' +
      '<div class="cad-ms-list">' +
      listHtml +
      '</div>';
    var inp = panel.querySelector('input[type="search"]');
    if (inp) {
      inp.addEventListener('input', function () {
        cadastroMsFillPanel(root, inp.value);
        var again = panel.querySelector('input[type="search"]');
        if (again) {
          again.focus();
          try {
            var len = again.value.length;
            again.setSelectionRange(len, len);
          } catch (e) {}
        }
      });
    }
    panel.querySelectorAll('input[type="checkbox"]').forEach(function (cb) {
      cb.addEventListener('change', function () {
        cadastroMsToggle(key, cb.getAttribute('data-val'), cb.checked);
      });
    });
  }

  function cadastroMsWire() {
    document.querySelectorAll('.cad-ms').forEach(function (root) {
      var btn = root.querySelector('.cad-ms-btn');
      var panel = root.querySelector('.cad-ms-panel');
      if (!btn || !panel) return;
      btn.addEventListener('click', function (e) {
        e.preventDefault();
        e.stopPropagation();
        var open = !panel.classList.contains('hidden');
        cadastroMsCloseAll();
        if (open) return;
        panel.classList.remove('hidden');
        cadastroMsFillPanel(root, '');
        var inp = panel.querySelector('input[type="search"]');
        if (inp) setTimeout(function () { inp.focus(); }, 30);
      });
    });
    if (fChipsEl) {
      fChipsEl.addEventListener('click', function (e) {
        var btn = e.target.closest('button');
        var chip = e.target.closest('.cad-f-chip');
        if (!btn || !chip) return;
        cadastroMsToggle(chip.getAttribute('data-ms-key'), chip.getAttribute('data-ms-val'), false);
        cadastroMsRenderChips();
      });
    }
    document.addEventListener('mousedown', function (e) {
      if (e.target && e.target.closest && e.target.closest('.cad-ms')) return;
      cadastroMsCloseAll();
    });
  }

  function cadastroAppendMulti(params, key, vals) {
    (vals || []).forEach(function (v) {
      if (v) params.append(key, v);
    });
  }

  function cadastroAtualizarResumoFiltros() {
    if (!fResumoEl) return;
    var n = 0;
    Object.keys(cadMsSelected).forEach(function (k) {
      if ((cadMsSelected[k] || []).length) n += 1;
    });
    if (fEstoqueSinalEl && fEstoqueSinalEl.value) n += 1;
    if ((fDataDeEl && fDataDeEl.value) || (fDataAteEl && fDataAteEl.value)) n += 1;
    if (fCustoMinEl && fCustoMinEl.value.trim()) n += 1;
    if (fCustoMaxEl && fCustoMaxEl.value.trim()) n += 1;
    if (fVendaMinEl && fVendaMinEl.value.trim()) n += 1;
    if (fVendaMaxEl && fVendaMaxEl.value.trim()) n += 1;
    if (fNcmEl && fNcmEl.value) n += 1;
    if (fSemMarcaEl && fSemMarcaEl.checked) n += 1;
    if (fSemCatEl && fSemCatEl.checked) n += 1;
    if (fSomenteAgroEl && fSomenteAgroEl.checked) n += 1;
    fResumoEl.textContent = n ? (n + ' ativo(s)') : '';
  }

  function cadastroQueryParams(opts) {
    opts = opts || {};
    var params = new URLSearchParams();
    params.set('incluir_saldo', '1');
    if (ativosEl && ativosEl.checked) {
      params.set('ativo', '1');
    } else if (ativosEl) {
      params.set('inativos', '1');
    }
    var q = opts.q != null ? String(opts.q).trim() : ((buscaEl && buscaEl.value) ? buscaEl.value.trim() : '');
    if (q) {
      params.set('q', q);
      params.set('limit', String(opts.limit || 80));
    } else {
      params.set('pagina', String(opts.pagina != null ? opts.pagina : pagina));
      params.set('por_pagina', String(opts.porPagina != null ? opts.porPagina : porPagina));
    }
    if (ordenacaoAtual.campo) {
      params.set('sort', ordenacaoAtual.campo);
      params.set('dir', ordenacaoAtual.direcao);
    }

    cadastroAppendMulti(params, 'marca', cadastroMultiVals('marca'));
    cadastroAppendMulti(params, 'categoria', cadastroMultiVals('categoria'));
    cadastroAppendMulti(params, 'fornecedor', cadastroMultiVals('fornecedor'));
    cadastroAppendMulti(params, 'subcategoria', cadastroMultiVals('subcategoria'));
    cadastroAppendMulti(params, 'subcategoria_2', cadastroMultiVals('subcategoria_2'));
    cadastroAppendMulti(params, 'subcategoria_3', cadastroMultiVals('subcategoria_3'));
    cadastroAppendMulti(params, 'subcategoria_4', cadastroMultiVals('subcategoria_4'));
    cadastroAppendMulti(params, 'unidade', cadastroMultiVals('unidade'));
    cadastroAppendMulti(params, 'modelo', cadastroMultiVals('modelo'));

    if (fEstoqueLojaEl && fEstoqueLojaEl.value) params.set('estoque_loja', fEstoqueLojaEl.value);
    if (fEstoqueSinalEl && fEstoqueSinalEl.value) params.set('estoque_sinal', fEstoqueSinalEl.value);
    if ((fDataDeEl && fDataDeEl.value) || (fDataAteEl && fDataAteEl.value)) {
      params.set('data_tipo', (fDataTipoEl && fDataTipoEl.value) || 'cadastro');
      if (fDataDeEl && fDataDeEl.value) params.set('data_de', fDataDeEl.value);
      if (fDataAteEl && fDataAteEl.value) params.set('data_ate', fDataAteEl.value);
    }
    if (fCustoMinEl && fCustoMinEl.value.trim()) params.set('custo_min', fCustoMinEl.value.trim());
    if (fCustoMaxEl && fCustoMaxEl.value.trim()) params.set('custo_max', fCustoMaxEl.value.trim());
    if (fVendaMinEl && fVendaMinEl.value.trim()) params.set('venda_min', fVendaMinEl.value.trim());
    if (fVendaMaxEl && fVendaMaxEl.value.trim()) params.set('venda_max', fVendaMaxEl.value.trim());
    if (fNcmEl && fNcmEl.value) params.set('ncm', fNcmEl.value);
    if (fSemMarcaEl && fSemMarcaEl.checked) params.set('sem_marca', '1');
    if (fSemCatEl && fSemCatEl.checked) params.set('sem_categoria', '1');
    if (fSomenteAgroEl && fSomenteAgroEl.checked) params.set('somente_agro', '1');
    if (filtroPendentePdvAtivo) params.set('pendente_pdv', '1');
    return params;
  }

  /** Busca unificada: mesma rota do PDV com `contexto=cadastro` (+ custo e saldo). */
  function cadastroQueryParamsBusca(opts) {
    var base = cadastroQueryParams({
      q: opts.q,
      limit: opts.limit || cadastroLimiteBuscaPdv()
    });
    var params = new URLSearchParams();
    params.set('contexto', 'cadastro');
    params.set('compras', '1');
    base.forEach(function (val, key) {
      if (key === 'pagina' || key === 'por_pagina') return;
      params.append(key, val);
    });
    if (!params.has('incluir_saldo')) params.set('incluir_saldo', '1');
    return params;
  }

  function urlFetch() {
    if (!buscaEl) return API;
    return API + '?' + cadastroQueryParams().toString();
  }

  function dlRow(label, val) {
    var s = (val === undefined || val === null) ? '' : String(val).trim();
    if (!s) return '';
    return '<div class="flex flex-col sm:flex-row sm:gap-2 border-b border-slate-100 pb-2">' +
      '<dt class="font-black text-slate-400 uppercase text-[11px] tracking-wide shrink-0 sm:w-40">' + escapeHtml(label) + '</dt>' +
      '<dd class="font-semibold text-slate-800 break-words">' + escapeHtml(s) + '</dd></div>';
  }

  function dlRowHtml(label, innerHtml) {
    return '<div class="flex flex-col sm:flex-row sm:gap-2 border-b border-slate-100 pb-2">' +
      '<dt class="font-black text-slate-400 uppercase text-[11px] tracking-wide shrink-0 sm:w-40">' + escapeHtml(label) + '</dt>' +
      '<dd class="font-semibold text-slate-800 break-words">' + innerHtml + '</dd></div>';
  }

  function badgeSim(v) {
    return v
      ? '<span class="text-emerald-900 bg-emerald-100 px-2 py-1 rounded-lg text-xs font-black uppercase">Sim</span>'
      : '<span class="text-slate-600 bg-slate-100 px-2 py-1 rounded-lg text-xs font-black uppercase">Não</span>';
  }

  function fmtNumPt(n, dec) {
    if (n === undefined || n === null || n === '') return '—';
    var x = Number(n);
    if (!isFinite(x)) return '—';
    return x.toLocaleString('pt-BR', {
      minimumFractionDigits: dec != null ? dec : 2,
      maximumFractionDigits: dec != null ? dec : 4
    });
  }

  /** Quantidade de estoque: inteiro sem vírgula; senão até 2 casas (bater o olho). */
  function fmtSaldoQtd(n) {
    if (n === undefined || n === null || n === '') return '—';
    var x = Number(n);
    if (!isFinite(x)) return '—';
    if (Math.abs(x - Math.round(x)) < 1e-9) {
      return Math.round(x).toLocaleString('pt-BR');
    }
    return x.toLocaleString('pt-BR', { minimumFractionDigits: 0, maximumFractionDigits: 2 });
  }

  function cadastroSaldoTom(n) {
    if (n === undefined || n === null || n === '' || !isFinite(Number(n))) return 'vazio';
    var x = Number(n);
    if (x > 1e-9) return 'pos';
    if (x < -1e-9) return 'neg';
    return 'zero';
  }

  function htmlCelulaSaldoLista(p) {
    var sc = p.saldo_centro != null && isFinite(Number(p.saldo_centro)) ? Number(p.saldo_centro) : null;
    var sv = p.saldo_vila != null && isFinite(Number(p.saldo_vila)) ? Number(p.saldo_vila) : null;
    var st = p.saldo_total != null && isFinite(Number(p.saldo_total))
      ? Number(p.saldo_total)
      : (sc != null || sv != null ? (sc || 0) + (sv || 0) : null);
    var tom = cadastroSaldoTom(st);
    var totCls =
      tom === 'pos' ? 'cad-saldo-tot is-pos' :
      tom === 'neg' ? 'cad-saldo-tot is-neg' :
      tom === 'zero' ? 'cad-saldo-tot is-zero' : 'cad-saldo-tot is-empty';
    var pill = function (letra, val, titulo) {
      var t = cadastroSaldoTom(val);
      var cls =
        t === 'pos' ? 'cad-saldo-pill is-pos' :
        t === 'neg' ? 'cad-saldo-pill is-neg' :
        t === 'zero' ? 'cad-saldo-pill is-zero' : 'cad-saldo-pill is-empty';
      return '<span class="' + cls + '" title="' + escapeHtml(titulo) + '">' +
        '<span class="cad-saldo-pill-l">' + letra + '</span>' +
        '<span class="cad-saldo-pill-n">' + escapeHtml(fmtSaldoQtd(val)) + '</span></span>';
    };
    return '<div class="cad-saldo" title="Total = Centro + Vila">' +
      '<div class="' + totCls + '">' + escapeHtml(fmtSaldoQtd(st)) + '</div>' +
      '<div class="cad-saldo-lojas">' +
      pill('C', sc, 'Centro') +
      pill('V', sv, 'Vila Elias') +
      '</div></div>';
  }

  function renderTabelaComposicao(itens) {
    if (!itens || !itens.length) {
      return '<p class="text-sm text-slate-500 py-2">Nenhum item de composição neste cadastro (ou estrutura não reconhecida no Mongo).</p>';
    }
    var h = '<div class="overflow-x-auto rounded-xl border border-slate-200"><table class="w-full text-sm"><thead><tr class="bg-slate-50 text-[10px] font-black uppercase text-slate-500">' +
      '<th class="text-left px-3 py-2">Depósito</th><th class="text-left px-3 py-2">Produto</th><th class="text-left px-3 py-2">Código</th><th class="text-right px-3 py-2">Qtd</th></tr></thead><tbody>';
    itens.forEach(function (it) {
      h += '<tr class="border-t border-slate-100">' +
        '<td class="px-3 py-2 font-semibold text-slate-700">' + escapeHtml(it.deposito || '—') + '</td>' +
        '<td class="px-3 py-2">' + escapeHtml(it.nome || '—') + '</td>' +
        '<td class="px-3 py-2 font-mono text-xs">' + escapeHtml(it.codigo || '') + '</td>' +
        '<td class="px-3 py-2 text-right font-black">' + fmtNumPt(it.quantidade, 4) + '</td></tr>';
    });
    h += '</tbody></table></div>';
    return h;
  }

  function renderSimilares(lista) {
    if (!lista || !lista.length) {
      return '<p class="text-sm text-slate-500">Nenhum similar vinculado.</p>';
    }
    var h =
      '<div class="overflow-x-auto rounded-xl border border-slate-200 bg-white">' +
      '<table class="w-full text-sm min-w-[640px]"><thead><tr class="bg-slate-900 text-white text-[10px] font-black uppercase">' +
      '<th class="text-left px-3 py-2">Código</th><th class="text-left px-3 py-2">Nome</th>' +
      '<th class="text-left px-3 py-2">Modelo</th><th class="text-left px-3 py-2">Marca</th><th class="text-left px-3 py-2">Fabricante</th>' +
      '</tr></thead><tbody>';
    lista.forEach(function (s) {
      h +=
        '<tr class="border-t border-slate-100">' +
        '<td class="px-3 py-2 font-mono text-xs font-bold">' + escapeHtml(s.codigo || '—') + '</td>' +
        '<td class="px-3 py-2 font-semibold">' + escapeHtml(s.nome || '—') + '</td>' +
        '<td class="px-3 py-2 text-slate-700">' + escapeHtml(s.modelo || '') + '</td>' +
        '<td class="px-3 py-2 text-slate-700">' + escapeHtml(s.marca || '') + '</td>' +
        '<td class="px-3 py-2 text-slate-700">' + escapeHtml(s.fabricante || '') + '</td></tr>';
    });
    h += '</tbody></table></div>';
    return h;
  }

  function pickFieldHtml(label, id, val, required, maisId, resId) {
    return (
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">' +
      label +
      (required ? ' <span class="text-red-600 font-black">*</span>' : '') +
      '</span>' +
      '<div class="flex gap-1 relative">' +
      '<input type="text" id="' +
      id +
      '" class="' +
      icPick +
      '" maxlength="200" value="' +
      escapeHtml(val || '') +
      '" autocomplete="off" placeholder="Buscar..." />' +
      '<button type="button" id="' +
      maisId +
      '" class="w-11 h-11 shrink-0 rounded-xl border-2 border-emerald-400 bg-white text-lg font-black text-slate-700" title="Cadastrar novo">+</button>' +
      '<div id="' +
      resId +
      '" class="hidden absolute top-full left-0 right-12 z-30 max-h-40 overflow-y-auto rounded-b-xl border border-slate-200 bg-white shadow-xl [scrollbar-width:thin]"></div>' +
      '</div></label>'
    );
  }

  var icPick = 'flex-1 min-h-[44px] px-3 rounded-xl border-2 border-emerald-400 text-base font-bold text-slate-900 bg-white';

  function buildOverlayFormHtml(p) {
    var pv = (p.preco_venda != null && isFinite(Number(p.preco_venda))) ? String(Number(p.preco_venda)).replace('.', ',') : '';
    var pc = (p.preco_custo != null && isFinite(Number(p.preco_custo))) ? String(Number(p.preco_custo)).replace('.', ',') : '';
    var av = '';
    if (p.ativo_exibicao === true) av = '1';
    else if (p.ativo_exibicao === false) av = '0';
    var ic = 'w-full min-h-[44px] px-3 rounded-xl border-2 border-emerald-400 text-base font-bold text-slate-900 bg-white';
    return (
      '<div class="mt-6 rounded-2xl border-2 border-emerald-600 bg-emerald-50/90 p-4 sm:p-5 shadow-sm">' +
      '<h4 class="text-sm font-black uppercase text-emerald-950 tracking-wide mb-1">Editar cadastro · Agro</h4>' +
      '<p class="text-xs font-bold text-slate-800 mt-1 mb-3"><span class="text-red-600 font-black">*</span> Somente os campos com asterisco são obrigatórios para salvar.</p>' +
      '<p class="text-xs text-slate-700 mb-4 leading-snug"><strong>Salvar no Agro</strong> grava no SisVale (PDV e buscas).' +
      (ERP_SYNC_HABILITADO
        ? ' <strong>Enviar ao ERP</strong> replica no ERP legado quando você quiser.'
        : ' Sincronização com a API do ERP está desligada neste ambiente.') +
      ' Marca/categoria/etc.: escolha da lista ou + com PIN.</p>' +
      '<div class="grid gap-3 sm:grid-cols-2">' +
      '<label class="block sm:col-span-2"><span class="text-[10px] font-black uppercase text-slate-600">Nome <span class="text-red-600 font-black">*</span></span>' +
      '<input type="text" id="cad-ov-nome" class="' + ic + '" maxlength="300" value="' + escapeHtml(p.nome || '') + '" autocomplete="off" /></label>' +
      pickFieldHtml('Marca', 'cad-ov-marca', p.marca, true, 'cad-ov-marca-mais', 'cad-ov-marca-res') +
      pickFieldHtml('Categoria', 'cad-ov-cat', p.categoria, true, 'cad-ov-cat-mais', 'cad-ov-cat-res') +
      pickFieldHtml('Fornecedor', 'cad-ov-forn', p.fornecedor, false, 'cad-ov-forn-mais', 'cad-ov-forn-res').replace(
        'class="block"',
        'class="block sm:col-span-2"'
      ) +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Código NFe / GM</span>' +
      '<input type="text" id="cad-ov-codnfe" class="' + ic + ' font-mono text-sm" maxlength="64" value="' + escapeHtml(String(p.codigo_nfe || p.codigo || '')) + '" autocomplete="off" /></label>' +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Código de barras <span class="text-red-600 font-black">*</span></span>' +
      '<input type="text" id="cad-ov-cb" class="' + ic + ' font-mono text-sm" maxlength="80" value="' + escapeHtml(String(p.codigo_barras || '')) + '" inputmode="numeric" autocomplete="off" /></label>' +
      pickFieldHtml('Subcategoria', 'cad-ov-sub', p.subcategoria, false, 'cad-ov-sub-mais', 'cad-ov-sub-res') +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Subcategoria 2</span>' +
      '<input type="text" id="cad-ov-sub2" class="' + ic + '" maxlength="200" value="' + escapeHtml(p.subcategoria_2 || '') + '" autocomplete="off" /></label>' +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Subcategoria 3</span>' +
      '<input type="text" id="cad-ov-sub3" class="' + ic + '" maxlength="200" value="' + escapeHtml(p.subcategoria_3 || '') + '" autocomplete="off" /></label>' +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Subcategoria 4</span>' +
      '<input type="text" id="cad-ov-sub4" class="' + ic + '" maxlength="200" value="' + escapeHtml(p.subcategoria_4 || '') + '" autocomplete="off" /></label>' +
      pickFieldHtml('Unidade', 'cad-ov-un', p.unidade, false, 'cad-ov-un-mais', 'cad-ov-un-res') +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Peso (etiqueta)</span>' +
      '<input type="text" id="cad-ov-peso" class="' + ic + '" maxlength="40" value="' + escapeHtml(p.peso_etiqueta || '') + '" placeholder="Ex.: 5 KG" autocomplete="off" /></label>' +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Custo unit. (R$) <span class="text-red-600 font-black">*</span></span>' +
      '<input type="text" id="cad-ov-custo" inputmode="decimal" class="' + ic + '" value="' + escapeHtml(pc) + '" autocomplete="off" /></label>' +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Preço venda (R$) <span class="text-red-600 font-black">*</span></span>' +
      '<input type="text" id="cad-ov-preco" inputmode="decimal" class="' + ic + '" value="' + escapeHtml(pv) + '" autocomplete="off" /></label>' +
      '<label class="block"><span class="text-[10px] font-black uppercase text-slate-600">Exibir como</span>' +
      '<select id="cad-ov-ativo" class="' + ic + '">' +
      '<option value=""' + (av === '' ? ' selected' : '') + '>Seguir catálogo</option>' +
      '<option value="1"' + (av === '1' ? ' selected' : '') + '>Ativo</option>' +
      '<option value="0"' + (av === '0' ? ' selected' : '') + '>Inativo</option>' +
      '</select></label>' +
      '</div>' +
      '<label class="block mt-3"><span class="text-[10px] font-black uppercase text-slate-600">Descrição</span>' +
      '<textarea id="cad-ov-desc" rows="3" class="w-full rounded-xl border-2 border-emerald-400 px-3 py-2 text-sm font-semibold text-slate-900 bg-white">' + escapeHtml(p.descricao || '') + '</textarea></label>' +
      '<div class="mt-4 flex flex-wrap gap-2">' +
      '<button type="button" id="cadastro-overlay-salvar" class="min-h-[48px] px-5 rounded-xl bg-orange-500 text-white font-black uppercase text-sm border-2 border-orange-600 hover:bg-orange-600 shadow-sm">Salvar no Agro</button>' +
      (ERP_SYNC_HABILITADO
        ? '<button type="button" id="cadastro-overlay-sync-erp" class="min-h-[48px] px-5 rounded-xl bg-amber-600 text-white font-black uppercase text-sm border-2 border-amber-700 hover:bg-amber-700 shadow-sm" title="Produtos/Salvar no ERP legado">Enviar ao ERP</button>'
        : '') +
      '</div>' +
      '<p id="cadastro-overlay-msg" class="mt-2 text-sm font-bold hidden" role="status"></p>' +
      '</div>'
    );
  }

  function wireCadastroOverlayPicks() {
    if (!window.AgroPickList) return;
    var cfg = { urlNova: URL_FACETA_NOVA, csrf: csrfTokErp() };
    [
      ['cad-ov-marca', 'cad-ov-marca-res', 'cad-ov-marca-mais', 'marca', 'Nova marca'],
      ['cad-ov-cat', 'cad-ov-cat-res', 'cad-ov-cat-mais', 'categoria', 'Nova categoria'],
      ['cad-ov-forn', 'cad-ov-forn-res', 'cad-ov-forn-mais', 'fornecedor', 'Novo fornecedor'],
      ['cad-ov-sub', 'cad-ov-sub-res', 'cad-ov-sub-mais', 'subcategoria', 'Nova subcategoria'],
      ['cad-ov-un', 'cad-ov-un-res', 'cad-ov-un-mais', 'unidade', 'Nova unidade'],
    ].forEach(function (row) {
      var el = document.getElementById(row[0]);
      if (el) el._agroPickWired = false;
      window.AgroPickList.wire(
        Object.assign(
          {
            input: row[0],
            box: row[1],
            plusBtn: row[2],
            tipo: row[3],
            tituloNovo: row[4],
          },
          cfg
        )
      );
    });
  }

  function buildOverlayOuLoginHtml(p) {
    if (PODE_EDITAR_OVERLAY) {
      return buildOverlayFormHtml(p);
    }
    return (
      '<div class="mt-6 rounded-xl border-2 border-slate-200 bg-slate-100/80 p-4">' +
      '<p class="text-sm font-bold text-slate-800">Edição só no Agro (nome, preço, códigos…)</p>' +
      '<p class="text-xs text-slate-600 mt-2 leading-snug">Entre com seu usuário do sistema para ver o formulário aqui.</p>' +
      '<a href="' + String(LOGIN_OVERLAY_HREF || '').replace(/"/g, '&quot;') + '" class="mt-3 inline-flex min-h-[44px] items-center px-4 rounded-xl bg-emerald-600 text-white font-black uppercase text-xs border-2 border-emerald-800 hover:bg-emerald-700">Entrar para editar</a>' +
      '</div>'
    );
  }

  function bindCadastroOverlaySalvar(p) {
    if (!PODE_EDITAR_OVERLAY) return;
    var btn = document.getElementById('cadastro-overlay-salvar');
    var btnErp = document.getElementById('cadastro-overlay-sync-erp');
    if (!btn) return;

    function montarBody() {
      function gv(id) {
        var el = document.getElementById(id);
        return el ? el.value : '';
      }
      var body = {
        produto_id: String(p.id || ''),
        nome: gv('cad-ov-nome'),
        marca: gv('cad-ov-marca'),
        categoria: gv('cad-ov-cat'),
        fornecedor_texto: gv('cad-ov-forn'),
        unidade: gv('cad-ov-un'),
        peso_etiqueta: gv('cad-ov-peso'),
        codigo_nfe: gv('cad-ov-codnfe'),
        codigo_barras: gv('cad-ov-cb'),
        subcategoria: gv('cad-ov-sub'),
        subcategoria_2: gv('cad-ov-sub2'),
        subcategoria_3: gv('cad-ov-sub3'),
        subcategoria_4: gv('cad-ov-sub4'),
        descricao: gv('cad-ov-desc'),
        preco_custo: gv('cad-ov-custo'),
        preco_venda: gv('cad-ov-preco'),
        validar_cadastro_minimo: true
      };
      var av = gv('cad-ov-ativo');
      if (av === '') body.ativo_exibicao = null;
      else body.ativo_exibicao = av === '1';
      return body;
    }

    function enviar(syncErp) {
      syncErp = !!syncErp && ERP_SYNC_HABILITADO;
      if (btn.disabled || (btnErp && btnErp.disabled)) return;
      var msg = document.getElementById('cadastro-overlay-msg');
      function showMsg(t, ok) {
        if (!msg) return;
        msg.textContent = t || '';
        msg.classList.remove('hidden', 'text-red-700', 'text-emerald-800');
        if (t) {
          msg.classList.remove('hidden');
          msg.classList.add(ok ? 'text-emerald-800' : 'text-red-700');
        } else {
          msg.classList.add('hidden');
        }
      }
      function parseMoedaStrictLocal(s) {
        var t = String(s == null ? '' : s).trim();
        if (!t) return null;
        var t2 = t.replace(/\s/g, '').replace(/\./g, '').replace(',', '.');
        var n = parseFloat(t2);
        if (!isFinite(n) || n < 0) return null;
        return n;
      }
      function gvLoc(id) {
        var el = document.getElementById(id);
        return el ? String(el.value || '').trim() : '';
      }
      if (!gvLoc('cad-ov-nome')) {
        showMsg('Preencha o Nome (obrigatório).', false);
        return;
      }
      if (!gvLoc('cad-ov-marca')) {
        showMsg('Preencha a Marca (obrigatório).', false);
        return;
      }
      if (!gvLoc('cad-ov-cat')) {
        showMsg('Preencha a Categoria (obrigatório).', false);
        return;
      }
      if (window.AgroPickList) {
        var errPick =
          window.AgroPickList.assertField('cad-ov-marca', 'marcas', 'Marca', true) ||
          window.AgroPickList.assertField('cad-ov-cat', 'categorias', 'Categoria', true) ||
          window.AgroPickList.assertField('cad-ov-forn', 'fornecedores', 'Fornecedor', false) ||
          window.AgroPickList.assertField('cad-ov-sub', 'subcategorias', 'Subcategoria', false) ||
          window.AgroPickList.assertField('cad-ov-un', 'unidades', 'Unidade', false);
        if (errPick) {
          showMsg(errPick, false);
          return;
        }
      }
      if (!gvLoc('cad-ov-cb')) {
        showMsg('Preencha o Código de barras (obrigatório).', false);
        return;
      }
      if (parseMoedaStrictLocal(gvLoc('cad-ov-custo')) === null) {
        showMsg('Preencha o Custo unit. (R$) com número ≥ 0 (obrigatório).', false);
        return;
      }
      if (parseMoedaStrictLocal(gvLoc('cad-ov-preco')) === null) {
        showMsg('Preencha o Preço venda (R$) com número ≥ 0 (obrigatório).', false);
        return;
      }
      showMsg('');
      var origS = btn.textContent;
      var origE = btnErp ? btnErp.textContent : '';
      btn.disabled = true;
      if (btnErp) btnErp.disabled = true;
      if (syncErp) {
        if (btnErp) btnErp.textContent = 'Enviando…';
      } else {
        btn.textContent = 'Salvando…';
      }

      var body = montarBody();
      if (syncErp) body.sincronizar_erp = true;

      var tok = U.csrf();
      fetch(URL_OVERLAY_SALVAR, {
        method: 'POST',
        credentials: 'same-origin',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': tok },
        body: JSON.stringify(body)
      }).then(function (r) {
        if (r.status === 403 || r.status === 401) {
          throw new Error('Sem sessão ou permissão. Use «Entrar para editar» ou abra de novo após login.');
        }
        return jsonOuErroHumano(r);
      }).then(function (j) {
        if (!j.ok) throw new Error(j.erro || 'Falha ao salvar');
        if (syncErp) showMsg('Salvo no Agro e replicado no ERP legado.', true);
        else if (j.somente_agro) {
          showMsg(
            ERP_SYNC_HABILITADO
              ? 'Salvo no Agro. Use «Enviar ao ERP» quando quiser replicar.'
              : 'Salvo no SisVale.',
            true
          );
        } else showMsg('Salvo no Agro.', true);
        if (j.produto) {
          if (typeof window.agroPdvPatchCatalogoCache === 'function') {
            window.agroPdvPatchCatalogoCache(j.produto);
          }
          agroCadastroMergeProdutoCacheLocal(j.produto);
          renderDetalheCompleto(j.produto);
        } else {
          carregarDetalheProduto(String(p.id || ''));
        }
      }).catch(function (e) {
        showMsg(e.message || 'Erro ao salvar', false);
      }).finally(function () {
        btn.disabled = false;
        btn.textContent = origS;
        if (btnErp) {
          btnErp.disabled = false;
          btnErp.textContent = origE;
        }
      });
    }

    btn.onclick = function () {
      enviar(false);
    };
    if (btnErp && ERP_SYNC_HABILITADO) {
      btnErp.onclick = function () {
        enviar(true);
      };
    }
  }

  function renderDetalheCompleto(p) {
    if (!detalheEl) return;
    var img = p.imagem
      ? '<div class="mb-4 flex justify-center"><img src="' + String(p.imagem).replace(/"/g, '&quot;') + '" alt="" class="max-h-48 rounded-xl border border-slate-200 object-contain bg-slate-50" loading="lazy" /></div>'
      : '';
    var inativo = p.cadastro_inativo || p.inativo
      ? '<span class="inline-block mb-2 mr-2 px-2 py-1 rounded-lg bg-amber-100 text-amber-900 text-xs font-black uppercase">Cadastro inativo</span>'
      : '';
    var oculto = p.ocultar_nas_vendas
      ? '<span class="inline-block mb-2 px-2 py-1 rounded-lg bg-orange-100 text-orange-900 text-xs font-black uppercase">Ocultar nas vendas</span>'
      : '';
    var desc = p.descricao
      ? '<p class="text-sm text-slate-600 mt-3 leading-relaxed whitespace-pre-wrap">' + escapeHtml(p.descricao) + '</p>'
      : '';
    var ncm = p.ncm
      ? '<div class="mt-2 text-sm"><span class="font-bold text-slate-500">NCM</span> · ' + escapeHtml(p.ncm) + '</div>'
      : '';
    var pv = Number(p.preco_venda);
    var pc = p.preco_custo != null ? Number(p.preco_custo) : null;
    var pca = p.preco_custo_com_acrescimos != null ? Number(p.preco_custo_com_acrescimos) : null;
    var mvaRs = p.mva_lucro_reais != null ? Number(p.mva_lucro_reais) : null;
    var mvaPct = p.mva_lucro_percentual != null ? Number(p.mva_lucro_percentual) : null;
    var prev =
      '<div class="mt-4 rounded-2xl border-2 border-slate-200 bg-slate-50/80 p-3 sm:p-4">' +
      '<h4 class="text-xs font-black uppercase tracking-widest text-slate-500 mb-3">Pré-visualização · custos e precificação</h4>' +
      '<div class="grid grid-cols-2 lg:grid-cols-4 gap-3">' +
      '<div class="rounded-xl bg-white border border-slate-200 p-3"><div class="text-[10px] font-black uppercase text-slate-400">Preço de custo (R$)</div>' +
      '<div class="text-lg font-black text-slate-900 mt-1">' + (pc != null && isFinite(pc) ? fmtMoney(pc) : '—') + '</div></div>' +
      '<div class="rounded-xl bg-white border border-slate-200 p-3"><div class="text-[10px] font-black uppercase text-slate-400">(MVA) Lucro R$</div>' +
      '<div class="text-lg font-black text-emerald-800 mt-1">' + (mvaRs != null && isFinite(mvaRs) ? fmtMoney(mvaRs) : '—') + '</div></div>' +
      '<div class="rounded-xl bg-white border border-slate-200 p-3"><div class="text-[10px] font-black uppercase text-slate-400">(MVA) Lucro %</div>' +
      '<div class="text-lg font-black text-emerald-800 mt-1">' + (mvaPct != null && isFinite(mvaPct) ? fmtNumPt(mvaPct, 2) + ' %' : '—') + '</div></div>' +
      '<div class="rounded-xl border border-orange-200 p-3 bg-orange-50/70"><div class="text-[10px] font-black uppercase text-orange-700">Preço de venda (R$)</div>' +
      '<div class="text-lg font-black text-orange-700 mt-1">' + (isFinite(pv) ? fmtMoney(pv) : '—') + '</div></div>' +
      '</div>' +
      '<div class="mt-2 text-xs text-slate-500 font-semibold">Preço de custo com acréscimos: <span class="text-slate-800">' +
      (pca != null && isFinite(pca) ? fmtMoney(pca) : '—') + '</span></div></div>';

    var flags =
      '<div class="mt-4 flex flex-wrap gap-2 items-center">' +
      '<span class="text-[10px] font-black uppercase text-slate-500">Opções</span>' +
      '<span class="inline-flex items-center gap-1 rounded-xl border border-slate-200 bg-white px-2 py-1 text-xs font-bold text-slate-700">KIT ' + badgeSim(!!p.eh_kit) + '</span>' +
      '<span class="inline-flex items-center gap-1 rounded-xl border border-slate-200 bg-white px-2 py-1 text-xs font-bold text-slate-700">Custo auto ' + badgeSim(!!p.calcular_custo_automaticamente) + '</span>' +
      '<span class="inline-flex items-center gap-1 rounded-xl border border-slate-200 bg-white px-2 py-1 text-xs font-bold text-slate-700">Venda c/ estoque negativo ' + badgeSim(!!p.permite_venda_estoque_negativo) + '</span>' +
      '<span class="inline-flex items-center gap-1 rounded-xl border border-slate-200 bg-white px-2 py-1 text-xs font-bold text-slate-700">Não alertar estoque ' + badgeSim(!!p.nao_emitir_alertas_estoque) + '</span>' +
      '</div>';

    var comissaoLinha = '';
    if (p.comissao_vendedor_reais != null && isFinite(Number(p.comissao_vendedor_reais))) {
      comissaoLinha += dlRow('Comissão vendedor (R$)', fmtMoney(Number(p.comissao_vendedor_reais)));
    }
    if (p.comissao_vendedor_percentual != null && String(p.comissao_vendedor_percentual).trim() !== '') {
      comissaoLinha += dlRow('Comissão vendedor (%)', fmtNumPt(p.comissao_vendedor_percentual, 2) + ' %');
    }

    detalheEl.innerHTML =
      '<div class="max-w-3xl">' +
      inativo + oculto +
      img +
      '<h3 class="text-xl sm:text-2xl font-black text-slate-900 leading-tight">' + escapeHtml(p.nome || '—') + '</h3>' +
      prev +
      flags +
      '<dl class="mt-4 grid gap-2 text-sm">' +
      dlRow('Modelo', p.modelo) +
      dlRow('Fornecedor padrão (nome)', p.fornecedor) +
      dlRow('Fornecedor padrão (ID)', p.fornecedor_padrao_id) +
      dlRow('ID ERP', p.id) +
      dlRow('Marca', p.marca) +
      dlRow('Código', p.codigo) +
      dlRow('Código NFe', p.codigo_nfe) +
      dlRow('Código barras', p.codigo_barras) +
      dlRow('Unidade', p.unidade) +
      dlRow('Unidade de estoque', p.unidade_estoque) +
      dlRow('Categoria', p.categoria) +
      dlRow('Subcategoria 1', p.subcategoria) +
      dlRow('Subcategoria 2', p.subcategoria_2) +
      dlRow('Subcategoria 3', p.subcategoria_3) +
      dlRow('Subcategoria 4', p.subcategoria_4) +
      dlRow('Subcategoria', p.categoria_listagem) +
      dlRow('Prateleira / local', p.prateleira) +
      dlRow('Estoque mínimo', p.estoque_minimo != null ? fmtNumPt(p.estoque_minimo, 4) : '') +
      dlRow('Estoque máximo', p.estoque_maximo != null ? fmtNumPt(p.estoque_maximo, 4) : '') +
      dlRowHtml('Cadastro inativo', badgeSim(!!(p.cadastro_inativo || p.inativo))) +
      dlRowHtml('Ocultar nas vendas', badgeSim(!!p.ocultar_nas_vendas)) +
      comissaoLinha +
      '</dl>' +
      ncm +
      desc +
      '<details class="mt-6 rounded-2xl border border-slate-200 bg-white p-3 open:shadow-sm" open>' +
      '<summary class="cursor-pointer text-sm font-black uppercase text-slate-700 min-h-[44px] flex items-center">Composição (kit / insumos)</summary>' +
      '<div class="mt-3">' + renderTabelaComposicao(p.composicao) + '</div></details>' +
      '<details class="mt-3 rounded-2xl border border-slate-200 bg-white p-3">' +
      '<summary class="cursor-pointer text-sm font-black uppercase text-slate-700 min-h-[44px] flex items-center">Similares</summary>' +
      '<div class="mt-3">' + renderSimilares(p.similares) + '</div></details>' +
      buildOverlayOuLoginHtml(p) +
      '<p class="mt-4 text-xs text-slate-500 leading-relaxed">' +
      (PODE_EDITAR_OVERLAY
        ? 'Bloco verde: edição só no Agro. Blocos acima (custos, kit, composição): leitura do espelho Mongo/ERP.'
        : 'Conteúdo acima: leitura do espelho Mongo/ERP. Alterações definitivas continuam no ERP.') +
      '</p>' +
      '</div>';
    bindCadastroOverlaySalvar(p);
    if (PODE_EDITAR_OVERLAY && window.AgroPickList) {
      if (URL_FACETAS) {
        window.AgroPickList.loadFacetas(URL_FACETAS).then(function () {
          wireCadastroOverlayPicks();
        });
      } else {
        wireCadastroOverlayPicks();
      }
    }
  }

  function renderDetalheResumido(p) {
    if (!detalheEl) return;
    if (!p) {
      detalheEl.innerHTML = '<p class="text-base font-semibold text-slate-500">Selecione um item na lista.</p>';
      return;
    }
    var img = p.imagem
      ? '<div class="mb-4 flex justify-center"><img src="' + String(p.imagem).replace(/"/g, '&quot;') + '" alt="" class="max-h-48 rounded-xl border border-slate-200 object-contain bg-slate-50" loading="lazy" /></div>'
      : '';
    var inativo = p.inativo
      ? '<span class="inline-block mb-3 px-2 py-1 rounded-lg bg-amber-100 text-amber-900 text-xs font-black uppercase">Inativo no ERP</span>'
      : '';
    detalheEl.innerHTML =
      '<div class="max-w-xl">' + inativo + img +
      '<h3 class="text-xl font-black text-slate-900">' + escapeHtml(p.nome || '—') + '</h3>' +
      '<p class="text-lg font-bold text-emerald-700 mt-2">' + fmtMoney(p.preco_venda) + '</p>' +
      '<dl class="mt-4 grid gap-2 text-sm">' +
      dlRow('ID ERP', p.id) + dlRow('Marca', p.marca) + dlRow('Código NFe', p.codigo_nfe) +
      dlRow('Código barras', p.codigo_barras) + dlRow('Fornecedor', p.fornecedor) +
      '</dl><p class="mt-3 text-sm text-slate-500">Detalhe completo indisponível.</p></div>';
  }

  function carregarDetalheProduto(id) {
    if (!detalheEl) return;
    var seq = ++detalheReqSeq;
    detalheEl.innerHTML = '<p class="text-base font-semibold text-slate-500 py-8">Carregando cadastro completo…</p>';
    fetch(urlDetalheProduto(id), { credentials: 'same-origin' })
      .then(function (r) {
        return r.json().then(function (j) { return { ok: r.ok, j: j }; }).catch(function () { return { ok: r.ok, j: {} }; });
      })
      .then(function (x) {
        if (seq !== detalheReqSeq) return;
        if (!x.ok || !x.j || !x.j.ok) {
          var row = ultimos.find(function (u) { return String(u.id) === String(id); });
          detalheEl.innerHTML = '<p class="text-red-700 font-bold">' + escapeHtml((x.j && x.j.erro) || 'Falha ao carregar detalhe') + '</p>';
          if (row) renderDetalheResumido(row);
          return;
        }
        renderDetalheCompleto(x.j.produto);
      })
      .catch(function () {
        if (seq !== detalheReqSeq) return;
        var row = ultimos.find(function (u) { return String(u.id) === String(id); });
        detalheEl.innerHTML = '<p class="text-red-700 font-bold">Erro de rede ao carregar detalhe.</p>';
        if (row) renderDetalheResumido(row);
      });
  }

  function renderDetalhe(p) {
    if (!detalheEl) return;
    if (!p) {
      detalheEl.innerHTML = '<p class="text-base font-semibold text-slate-500">Selecione um item na lista.</p>';
      return;
    }
    carregarDetalheProduto(p.id);
  }

  function ordenar(campo) {
    if (!listaEl) return;
    if (ordenacaoAtual.campo === campo) {
      ordenacaoAtual.direcao = ordenacaoAtual.direcao === 'asc' ? 'desc' : 'asc';
    } else {
      ordenacaoAtual.campo = campo;
      ordenacaoAtual.direcao = 'asc';
    }
    pagina = 1;
    carregar();
  }

  function mergeSaldoGestaoNaLinha(row, prod) {
    if (!row || !prod) return row;
    if (prod.saldo_centro != null) row.saldo_centro = prod.saldo_centro;
    if (prod.saldo_vila != null) row.saldo_vila = prod.saldo_vila;
    if (prod.saldo_total != null) row.saldo_total = prod.saldo_total;
    if (prod.estoque_min_centro != null) row.estoque_min_centro = prod.estoque_min_centro;
    if (prod.estoque_max_centro != null) row.estoque_max_centro = prod.estoque_max_centro;
    if (prod.estoque_min_vila != null) row.estoque_min_vila = prod.estoque_min_vila;
    if (prod.estoque_max_vila != null) row.estoque_max_vila = prod.estoque_max_vila;
    return row;
  }

  function aplicarLinhaEstoqueAtualizada(prod) {
    if (!prod) {
      carregar();
      return;
    }
    for (var i = 0; i < ultimos.length; i++) {
      if (String(ultimos[i].id) === String(prod.id)) {
        mergeSaldoGestaoNaLinha(ultimos[i], prod);
        break;
      }
    }
    renderLista(ultimos);
  }

  function bindCadastroEstoqueRow(mainTr, p) {
    var pid = String(p.id);
    function findExp(kind) {
      var tbody = listaEl || document.getElementById('cadastro-lista');
      if (!tbody) return null;
      return Array.prototype.find.call(tbody.querySelectorAll('tr[data-expand="' + kind + '"]'), function (r) {
        return r.getAttribute('data-pid') === pid;
      });
    }
    var btnAj = mainTr.querySelector('[data-act="ajuste"]');
    var btnMm = mainTr.querySelector('[data-act="mm"]');
    if (btnAj) {
      btnAj.addEventListener('click', function (e) {
        e.preventDefault();
        e.stopPropagation();
        expandMm = null;
        expandAj = expandAj === p.id ? null : p.id;
        renderLista(ultimos);
      });
    }
    if (btnMm) {
      btnMm.addEventListener('click', function (e) {
        e.preventDefault();
        e.stopPropagation();
        expandAj = null;
        expandMm = expandMm === p.id ? null : p.id;
        renderLista(ultimos);
      });
    }
    var ajR = findExp('aj');
    var mmR = findExp('mm');
    if (ajR) {
      ajR.querySelector('[data-can="aj"]').addEventListener('click', function (e) {
        e.preventDefault();
        e.stopPropagation();
        expandAj = null;
        renderLista(ultimos);
      });
      ajR.querySelector('[data-save="aj"]').addEventListener('click', function (e) {
        e.preventDefault();
        e.stopPropagation();
        if (!URL_AJUSTE_ESTOQUE) return;
        var c = ajR.querySelector('[data-inp="c"]').value;
        var v = ajR.querySelector('[data-inp="v"]').value;
        fetch(URL_AJUSTE_ESTOQUE, {
          method: 'POST',
          credentials: 'same-origin',
          headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrfTokErp() },
          body: JSON.stringify({ produto_id: p.id, saldo_centro: c, saldo_vila: v })
        }).then(function (r) { return jsonOuErroHumano(r); }).then(function (j) {
          if (!j.ok) throw new Error(j.erro || 'erro');
          expandAj = null;
          aplicarLinhaEstoqueAtualizada(j.produto);
        }).catch(function (err) {
          mostrarErro(err.message || 'Falha ao salvar ajuste de estoque');
        });
      });
    }
    if (mmR) {
      mmR.querySelector('[data-can="mm"]').addEventListener('click', function (e) {
        e.preventDefault();
        e.stopPropagation();
        expandMm = null;
        renderLista(ultimos);
      });
      mmR.querySelector('[data-save="mm"]').addEventListener('click', function (e) {
        e.preventDefault();
        e.stopPropagation();
        if (!URL_OVERLAY_SALVAR) return;
        var body = {
          produto_id: p.id,
          estoque_min_centro: mmR.querySelector('[data-mm="minc"]').value || null,
          estoque_max_centro: mmR.querySelector('[data-mm="maxc"]').value || null,
          estoque_min_vila: mmR.querySelector('[data-mm="minv"]').value || null,
          estoque_max_vila: mmR.querySelector('[data-mm="maxv"]').value || null
        };
        fetch(URL_OVERLAY_SALVAR, {
          method: 'POST',
          credentials: 'same-origin',
          headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrfTokErp() },
          body: JSON.stringify(body)
        }).then(function (r) { return jsonOuErroHumano(r); }).then(function (j) {
          if (!j.ok) throw new Error(j.erro || 'erro');
          expandMm = expandAj = null;
          aplicarLinhaEstoqueAtualizada(j.produto);
        }).catch(function (err) {
          mostrarErro(err.message || 'Falha ao salvar mín/máx');
        });
      });
    }
  }

  function formatVendaListaHtml(p) {
    var modo = String((p && p.precos_modo) || '').toLowerCase();
    var g = p && p.precos_grupos;
    if (modo === 'grupos' && g && typeof g === 'object') {
      var a = Number(g.preco_a);
      var b = Number(g.preco_b);
      var chips = [];
      if (isFinite(a) && a > 0) {
        chips.push(
          '<span class="inline-flex items-center gap-1 rounded-lg border-2 border-emerald-300 bg-emerald-50 px-1.5 py-0.5 text-emerald-800" title="Grupo A">' +
            '<span class="inline-flex h-4 min-w-[1rem] items-center justify-center rounded bg-emerald-700 text-[10px] font-black text-white">A</span>' +
            escapeHtml(fmtMoney(a)) +
            '</span>'
        );
      }
      if (isFinite(b) && b > 0) {
        chips.push(
          '<span class="inline-flex items-center gap-1 rounded-lg border-2 border-sky-300 bg-sky-50 px-1.5 py-0.5 text-sky-800" title="Grupo B">' +
            '<span class="inline-flex h-4 min-w-[1rem] items-center justify-center rounded bg-sky-700 text-[10px] font-black text-white">B</span>' +
            escapeHtml(fmtMoney(b)) +
            '</span>'
        );
      }
      if (chips.length) {
        return '<div class="inline-flex flex-col items-end gap-1">' + chips.join('') + '</div>';
      }
    }
    return escapeHtml(fmtMoney(p && p.preco_venda));
  }

  function urlFotoThumbLista(url) {
    var s = String(url || '').trim();
    if (!s) return '';
    if (s.indexOf('data:') === 0) return s;
    if (/[?&]w=/.test(s)) return s;
    return s + (s.indexOf('?') >= 0 ? '&' : '?') + 'w=128';
  }

  function htmlFotoLista(p) {
    var src = urlFotoThumbLista(p && (p.imagem_thumb || p.imagem));
    var logo = PLACEHOLDER_PRODUTO;
    if (!src && logo) {
      return '<td data-coluna="foto" class="cadastro-col-foto" aria-hidden="true"><span class="cadastro-foto-slot">' +
        '<img class="cadastro-foto-thumb is-logo-loja" src="' + escapeHtml(logo) + '" alt="" loading="lazy" decoding="async" />' +
        '</span></td>';
    }
    if (!src) {
      return '<td data-coluna="foto" class="cadastro-col-foto" aria-hidden="true"><span class="cadastro-foto-slot"><span class="cadastro-foto-ph"></span></span></td>';
    }
    var onErr = logo
      ? "this.onerror=null;this.src='" + escapeHtml(logo).replace(/'/g, '') + "';this.classList.add('is-logo-loja')"
      : 'this.removeAttribute(\'src\');this.className=\'cadastro-foto-ph\'';
    return '<td data-coluna="foto" class="cadastro-col-foto">' +
      '<span class="cadastro-foto-slot">' +
      '<img class="cadastro-foto-thumb" src="' + escapeHtml(src) + '" alt="" loading="lazy" decoding="async" onerror="' + onErr + '" />' +
      '</span></td>';
  }

  function renderLista(produtos) {
    var tbody = listaEl || document.getElementById('cadastro-lista');
    if (!tbody) return;
    ultimos = produtos || [];
    if (!ultimos.length) {
      tbody.innerHTML = '';
      var trEmpty = document.createElement('tr');
      trEmpty.innerHTML = '<td colspan="' + CADASTRO_LISTA_COLSPAN + '" class="p-8 text-center text-slate-500 font-semibold">Nenhum produto encontrado.</td>';
      tbody.appendChild(trEmpty);
      return;
    }
    var antigas = {};
    Array.prototype.forEach.call(tbody.querySelectorAll('tr[data-main="1"]'), function (r) {
      if (r._agroLinhas) antigas[r.getAttribute('data-prod-id')] = r._agroLinhas;
    });
    var foco = focoDaLista(tbody);
    var grupos = [];
    var novas = [];
    ultimos.forEach(function (p) {
      var ajOpen = expandAj === p.id;
      var mmOpen = expandMm === p.id;
      var rowHi = (ajOpen || mmOpen) ? ' bg-emerald-50/60' : ' hover:bg-slate-50';
      var cod = p.codigo_nfe || p.codigo || '';
      var custoListaNum =
        (p.preco_custo != null && isFinite(Number(p.preco_custo)))
          ? Number(p.preco_custo)
          : ((p.preco_custo_com_acrescimos != null && isFinite(Number(p.preco_custo_com_acrescimos)))
            ? Number(p.preco_custo_com_acrescimos)
            : null);
      var custoTxt = p._precoAguardando
        ? '…'
        : (custoListaNum != null ? fmtMoney(custoListaNum) : '—');
      var vendaTxt = p._precoAguardando ? '…' : formatVendaListaHtml(p);
      var tr = document.createElement('tr');
      tr.setAttribute('data-main', '1');
      tr.setAttribute('data-prod-id', String(p.id));
      tr._agroProduto = p;
      var linhas = [tr];
      tr.className = 'border-b border-slate-100 cursor-pointer transition-colors' + rowHi;
      tr.innerHTML =
        htmlFotoLista(p) +
        '<td class="px-4 py-3">' +
        '<div class="font-semibold text-slate-900">' + escapeHtml(p.nome || '—') +
        (p.nome_quebrado
          ? ' <span class="ml-1 inline-block rounded bg-amber-100 px-1.5 py-0.5 text-[10px] font-black uppercase tracking-wide text-amber-900" title="Nome no banco está quebrado — abra o lápis e corrija">Consertar nome</span>'
          : '') +
        '</div>' +
        (String(cod).trim() !== '' ? '<div class="text-xs text-slate-400"> ' + escapeHtml(String(cod)) + '</div>' : '') +
        '</td>' +
        '<td data-coluna="marca" class="px-4 py-3 text-slate-700">' + escapeHtml(p.marca || '-') + '</td>' +
        '<td data-coluna="unidade" class="px-4 py-3 text-slate-700">' + escapeHtml(p.unidade || '-') + '</td>' +
        '<td data-coluna="categoria" class="px-4 py-3 text-slate-700">' + escapeHtml(p.categoria || '-') + '</td>' +
        '<td data-coluna="subcategoria" class="px-4 py-3 text-slate-600">' +
        escapeHtml(String(p.subcategoria || p.categoria_listagem || '').trim() || '-') +
        '</td>' +
        '<td data-coluna="preco_custo" class="px-4 py-3 text-slate-600 whitespace-nowrap">' + custoTxt + '</td>' +
        '<td class="px-4 py-3 font-semibold text-emerald-600 whitespace-nowrap">' + vendaTxt + '</td>' +
        '<td data-coluna="estoque" class="px-3 py-2 text-right whitespace-nowrap align-middle">' +
        htmlCelulaSaldoLista(p) +
        '</td>' +
        '<td class="px-4 py-3 text-right cadastro-acoes">' +
        '<span class="inline-flex items-center justify-end gap-1 text-lg">' +
        '<button type="button" class="cadastro-btn-edit-modal inline-flex h-9 min-w-[2.25rem] items-center justify-center rounded-lg border border-slate-200 bg-white hover:bg-slate-50 cursor-pointer" title="Editar (modal)">✏️</button>' +
        '<button type="button" class="cadastro-btn-etiqueta inline-flex h-9 min-w-[2.25rem] items-center justify-center rounded-lg border border-emerald-200 bg-emerald-50 hover:bg-emerald-100 cursor-pointer" title="Imprimir etiqueta">🖨️</button>' +
        '<button type="button" data-act="ajuste" class="inline-flex h-9 min-w-[2.25rem] items-center justify-center rounded-lg border border-blue-200 bg-blue-50 hover:bg-blue-100 cursor-pointer" title="Ajustar estoque">🔧</button>' +
        '<button type="button" data-act="mm" class="inline-flex h-9 min-w-[2.25rem] items-center justify-center rounded-lg border border-slate-200 bg-white hover:bg-slate-50 cursor-pointer" title="Mín / máx estoque">⚙️</button>' +
        '</span></td>';

      if (ajOpen) {
        var trAj = document.createElement('tr');
        trAj.setAttribute('data-expand', 'aj');
        trAj.setAttribute('data-pid', String(p.id));
        trAj.className = 'bg-blue-50/40 border-b border-slate-100';
        trAj.innerHTML =
          '<td colspan="' + CADASTRO_LISTA_COLSPAN + '" class="px-4 py-3">' +
          '<div class="flex flex-wrap gap-4 items-end max-w-xl">' +
          '<label class="flex flex-col gap-1 min-w-[8rem]"><span class="text-[10px] font-black uppercase text-slate-500">Novo Centro</span>' +
          '<input type="number" step="0.001" data-inp="c" class="min-h-[44px] w-full rounded-xl border-2 border-slate-200 px-3 font-bold" value="' + escapeHtml(String(p.saldo_centro != null ? p.saldo_centro : '')) + '" /></label>' +
          '<label class="flex flex-col gap-1 min-w-[8rem]"><span class="text-[10px] font-black uppercase text-slate-500">Novo Vila</span>' +
          '<input type="number" step="0.001" data-inp="v" class="min-h-[44px] w-full rounded-xl border-2 border-slate-200 px-3 font-bold" value="' + escapeHtml(String(p.saldo_vila != null ? p.saldo_vila : '')) + '" /></label>' +
          '<button type="button" data-save="aj" class="min-h-[44px] px-4 rounded-lg bg-blue-600 text-white font-bold uppercase text-xs border border-blue-700 hover:bg-blue-700">Salvar</button>' +
          '<button type="button" data-can="aj" class="min-h-[44px] px-4 rounded-lg border border-slate-300 bg-white font-bold uppercase text-xs">Cancelar</button>' +
          '</div></td>';
        linhas.push(trAj);
      }
      if (mmOpen) {
        var trMm = document.createElement('tr');
        trMm.setAttribute('data-expand', 'mm');
        trMm.setAttribute('data-pid', String(p.id));
        trMm.className = 'bg-slate-50 border-b border-slate-100';
        trMm.innerHTML =
          '<td colspan="' + CADASTRO_LISTA_COLSPAN + '" class="px-4 py-3">' +
          '<div class="grid grid-cols-2 sm:grid-cols-4 gap-3 max-w-3xl">' +
          '<label class="flex flex-col gap-1"><span class="text-[10px] font-black uppercase text-slate-500">Mín Centro</span><input type="number" step="0.001" data-mm="minc" class="min-h-[40px] rounded-xl border-2 border-slate-200 px-2 font-bold" value="' +
          (p.estoque_min_centro != null ? escapeHtml(String(p.estoque_min_centro)) : '') + '" /></label>' +
          '<label class="flex flex-col gap-1"><span class="text-[10px] font-black uppercase text-slate-500">Máx Centro</span><input type="number" step="0.001" data-mm="maxc" class="min-h-[40px] rounded-xl border-2 border-slate-200 px-2 font-bold" value="' +
          (p.estoque_max_centro != null ? escapeHtml(String(p.estoque_max_centro)) : '') + '" /></label>' +
          '<label class="flex flex-col gap-1"><span class="text-[10px] font-black uppercase text-slate-500">Mín Vila</span><input type="number" step="0.001" data-mm="minv" class="min-h-[40px] rounded-xl border-2 border-slate-200 px-2 font-bold" value="' +
          (p.estoque_min_vila != null ? escapeHtml(String(p.estoque_min_vila)) : '') + '" /></label>' +
          '<label class="flex flex-col gap-1"><span class="text-[10px] font-black uppercase text-slate-500">Máx Vila</span><input type="number" step="0.001" data-mm="maxv" class="min-h-[40px] rounded-xl border-2 border-slate-200 px-2 font-bold" value="' +
          (p.estoque_max_vila != null ? escapeHtml(String(p.estoque_max_vila)) : '') + '" /></label>' +
          '</div><div class="flex gap-2 mt-3">' +
          '<button type="button" data-save="mm" class="min-h-[44px] px-4 rounded-lg bg-blue-600 text-white font-bold uppercase text-xs border border-blue-700 hover:bg-blue-700">Salvar</button>' +
          '<button type="button" data-can="mm" class="min-h-[44px] px-4 rounded-lg border border-slate-300 bg-white font-bold uppercase text-xs">Cancelar</button>' +
          '</div></td>';
        linhas.push(trMm);
      }

      tr._agroAssinatura = linhas.map(function (r) { return r.className + r.innerHTML; }).join('');
      tr._agroLinhas = linhas;
      var antiga = antigas[String(p.id)];
      if (antiga && antiga[0]._agroAssinatura === tr._agroAssinatura) {
        antiga[0]._agroProduto = p;
        grupos.push(antiga);
        delete antigas[String(p.id)];
        return;
      }
      grupos.push(linhas);
      novas.push(tr);

      var btnEditModal = tr.querySelector('.cadastro-btn-edit-modal');
      if (btnEditModal) {
        btnEditModal.addEventListener('click', function (e) {
          e.preventDefault();
          e.stopPropagation();
          if (typeof window.abrirModalProduto === 'function') {
            window.abrirModalProduto(tr._agroProduto);
          }
        });
      }
      var btnEtq = tr.querySelector('.cadastro-btn-etiqueta');
      if (btnEtq) {
        btnEtq.addEventListener('click', function (e) {
          e.preventDefault();
          e.stopPropagation();
          abrirModalEtiquetaCadastro(tr._agroProduto);
        });
      }
      tr.addEventListener('click', function (e) {
        if (e.target.closest('a')) return;
        if (e.target.closest('.cadastro-acoes')) return;
        if (e.target.closest('[data-expand]')) return;
        if (typeof window.abrirModalProduto === 'function') {
          window.abrirModalProduto(tr._agroProduto);
        } else {
          window.location.href = urlCadastroErpProduto(p.id);
        }
      });
    });
    encaixarLinhasNaLista(tbody, grupos, antigas);
    novas.forEach(function (tr) { bindCadastroEstoqueRow(tr, tr._agroProduto); });
    aplicarVisibilidadeColunas();
    devolverFocoDaLista(tbody, foco);
  }

  /** Só entra e sai da tabela a linha que mudou; as outras ficam com foto, rolagem e seleção. */
  function encaixarLinhasNaLista(tbody, grupos, antigas) {
    grupos.forEach(function (linhas) {
      var velha = antigas[linhas[0].getAttribute('data-prod-id')];
      if (!velha || velha === linhas || velha[0].parentNode !== tbody) return;
      var fotoVelha = velha[0].querySelector('img');
      var fotoNova = linhas[0].querySelector('img');
      if (fotoVelha && fotoNova && fotoVelha.getAttribute('src') === fotoNova.getAttribute('src')) {
        fotoNova.parentNode.replaceChild(fotoVelha, fotoNova);
      }
      linhas.forEach(function (r) { tbody.insertBefore(r, velha[0]); });
    });
    var ficam = [];
    grupos.forEach(function (linhas) { ficam.push.apply(ficam, linhas); });
    var manter = new Set(ficam);
    Array.prototype.slice.call(tbody.children).forEach(function (r) {
      if (!manter.has(r)) tbody.removeChild(r);
    });
    var atual = tbody.firstChild;
    ficam.forEach(function (r) {
      if (r === atual) atual = atual.nextSibling;
      else tbody.insertBefore(r, atual);
    });
  }

  function focoDaLista(tbody) {
    var el = document.activeElement;
    var tr = el && tbody.contains(el) ? el.closest('tr') : null;
    if (!tr) return null;
    return {
      el: el,
      pid: tr.getAttribute('data-prod-id') || tr.getAttribute('data-pid'),
      expand: tr.getAttribute('data-expand') || '',
      pos: Array.prototype.indexOf.call(tr.querySelectorAll('button, input'), el)
    };
  }

  function devolverFocoDaLista(tbody, foco) {
    if (!foco || document.activeElement === foco.el) return;
    var tr = Array.prototype.find.call(tbody.children, function (r) {
      return (r.getAttribute('data-prod-id') || r.getAttribute('data-pid')) === foco.pid
        && (r.getAttribute('data-expand') || '') === foco.expand;
    });
    var alvo = tr && tr.querySelectorAll('button, input')[foco.pos];
    if (alvo) alvo.focus({ preventScroll: true });
  }

  function aplicarVisibilidadeColunas() {
    var tbl = document.getElementById('cadastro-tabela-produtos');
    var menu = document.getElementById('menu-colunas');
    if (!tbl || !menu) return;
    Array.prototype.forEach.call(menu.querySelectorAll('input[type="checkbox"][data-col]'), function (input) {
      var col = input.getAttribute('data-col');
      var show = input.checked;
      Array.prototype.forEach.call(tbl.querySelectorAll('[data-coluna="' + col + '"]'), function (el) {
        el.style.display = show ? '' : 'none';
      });
    });
  }

  var btnCol = document.getElementById('btn-colunas');
  var menuCol = document.getElementById('menu-colunas');
  if (btnCol && menuCol) {
    btnCol.addEventListener('click', function (e) {
      e.stopPropagation();
      menuCol.classList.toggle('hidden');
    });
    menuCol.addEventListener('click', function (e) {
      e.stopPropagation();
    });
    document.addEventListener('click', function () {
      menuCol.classList.add('hidden');
    });
    Array.prototype.forEach.call(menuCol.querySelectorAll('input[type="checkbox"][data-col]'), function (input) {
      input.addEventListener('change', function () {
        aplicarVisibilidadeColunas();
      });
    });
  }

  /** Mesma conjunção de palavras que o PDV (AND), aplicada na lista já retornada pela API. */
  function cadastroErpFiltrarBuscaMultiPalavra(produtos, qRaw) {
    var q0 = String(qRaw || '').trim();
    if (!q0 || q0.indexOf(' ') === -1) return produtos || [];
    if (typeof filtrarProdutosBuscaInteligente !== 'function' || typeof normalizarBuscaLocal !== 'function') {
      return produtos || [];
    }
    var termoNorm = normalizarBuscaLocal(q0);
    if (!termoNorm || String(termoNorm).trim().length < 2) return produtos || [];
    var modo = /^\d{8,}$/.test(q0.replace(/\s/g, '')) ? 'scanner' : 'normal';
    var pool = (produtos || []).map(function (r) {
      return {
        id: r.id,
        nome: r.nome,
        marca: r.marca,
        codigo: r.codigo,
        codigo_nfe: r.codigo_nfe,
        codigo_barras: r.codigo_barras,
        prateleira: r.prateleira,
        busca_texto: r.busca_texto,
        index_codigos: r.index_codigos
      };
    });
    var fil = filtrarProdutosBuscaInteligente(pool, termoNorm, modo);
    if (!fil || !fil.length) return produtos || [];
    var keep = {};
    fil.forEach(function (r) { keep[String(r.id)] = true; });
    return (produtos || []).filter(function (r) { return keep[String(r.id)]; });
  }

  function cadastroFiltroDimensaoAtivo() {
    return {
      marcas: cadastroMultiVals('marca'),
      categorias: cadastroMultiVals('categoria'),
      fornecedores: cadastroMultiVals('fornecedor'),
      subs: cadastroMultiVals('subcategoria'),
      subs2: cadastroMultiVals('subcategoria_2'),
      subs3: cadastroMultiVals('subcategoria_3'),
      subs4: cadastroMultiVals('subcategoria_4'),
      unidades: cadastroMultiVals('unidade'),
      modelos: cadastroMultiVals('modelo'),
      estoqueLoja: fEstoqueLojaEl ? fEstoqueLojaEl.value : 'total',
      estoqueSinal: fEstoqueSinalEl ? fEstoqueSinalEl.value : '',
      semMarca: !!(fSemMarcaEl && fSemMarcaEl.checked),
      semCat: !!(fSemCatEl && fSemCatEl.checked),
      somenteAgro: !!(fSomenteAgroEl && fSomenteAgroEl.checked),
      ncm: fNcmEl ? fNcmEl.value : ''
    };
  }

  function _cadastroValInList(val, lista) {
    if (!lista || !lista.length) return true;
    var v = String(val || '').trim().toLowerCase();
    return lista.some(function (x) { return String(x).trim().toLowerCase() === v; });
  }

  function cadastroFiltrarDimensoesLista(rows) {
    var dim = cadastroFiltroDimensaoAtivo();
    var tem =
      dim.marcas.length || dim.categorias.length || dim.fornecedores.length ||
      dim.subs.length || dim.subs2.length || dim.subs3.length || dim.subs4.length ||
      dim.unidades.length || dim.modelos.length || dim.estoqueSinal ||
      dim.semMarca || dim.semCat || dim.somenteAgro || dim.ncm;
    if (!tem) return rows || [];
    return (rows || []).filter(function (r) {
      if (!_cadastroValInList(r.marca, dim.marcas)) return false;
      if (dim.semMarca && String(r.marca || '').trim()) return false;
      if (!_cadastroValInList(r.categoria, dim.categorias)) return false;
      if (dim.semCat && String(r.categoria || '').trim()) return false;
      if (!_cadastroValInList(r.subcategoria, dim.subs)) return false;
      if (!_cadastroValInList(r.subcategoria_2, dim.subs2)) return false;
      if (!_cadastroValInList(r.subcategoria_3, dim.subs3)) return false;
      if (!_cadastroValInList(r.subcategoria_4, dim.subs4)) return false;
      if (!_cadastroValInList(r.unidade, dim.unidades)) return false;
      if (!_cadastroValInList(r.modelo, dim.modelos)) return false;
      if (dim.fornecedores.length) {
        var fn = String(r.fornecedor || '').trim().toLowerCase();
        if (!dim.fornecedores.some(function (f) { return fn.indexOf(String(f).trim().toLowerCase()) !== -1; })) return false;
      }
      if (dim.somenteAgro && !(r.cadastro_somente_agro || r.somente_agro)) return false;
      if (dim.ncm === 'com' && !String(r.ncm || '').trim()) return false;
      if (dim.ncm === 'sem' && String(r.ncm || '').trim()) return false;
      if (dim.estoqueSinal) {
        var sc = Number(r.saldo_centro || 0);
        var sv = Number(r.saldo_vila || 0);
        var saldo = dim.estoqueLoja === 'centro' ? sc : (dim.estoqueLoja === 'vila' ? sv : (sc + sv));
        if (dim.estoqueSinal === 'positivo' && !(saldo > 0)) return false;
        if (dim.estoqueSinal === 'negativo' && !(saldo < 0)) return false;
        if (dim.estoqueSinal === 'zero' && Math.abs(saldo) >= 1e-9) return false;
      }
      return true;
    });
  }

  /** Busca unificada — `/api/buscar/?contexto=cadastro` (mesmo motor do PDV). */
  function cadastroMostrarProvaUnificada(prova) {
    if (!prova || !prova.ok || !metaEl) return;
    metaEl.textContent = 'Prova OK · ' + (prova.mensagem || (prova.api + ' · ' + prova.catalogo_banco));
    metaEl.classList.add('text-emerald-800');
  }

  function fetchBuscaCadastroApi(qRaw, sig) {
    var params = cadastroQueryParamsBusca({ q: qRaw, limit: cadastroLimiteBuscaPdv() });
    /* Cadastro: SEMPRE servidor — lista local incompleta oscilava (2 vs 7). PDV mantém pacote. */
    var fetchFn = typeof fetchAgroBuscaCatalogo === 'function'
      ? fetchAgroBuscaCatalogo(qRaw, {
          limit: cadastroLimiteBuscaPdv(),
          contexto: 'cadastro',
          skipLocal: true,
          preferServer: true,
          compras: true,
          incluir_saldo: true,
          ativo: params.get('ativo') ? true : undefined,
          inativos: params.get('inativos') ? true : undefined,
          extra: {
            sort: params.get('sort') || '',
            dir: params.get('dir') || '',
            marca: params.getAll('marca'),
            categoria: params.getAll('categoria'),
            fornecedor: params.getAll('fornecedor'),
            subcategoria: params.getAll('subcategoria'),
            subcategoria_2: params.getAll('subcategoria_2'),
            subcategoria_3: params.getAll('subcategoria_3'),
            subcategoria_4: params.getAll('subcategoria_4'),
            unidade: params.getAll('unidade'),
            modelo: params.getAll('modelo'),
            estoque_loja: params.get('estoque_loja') || '',
            estoque_sinal: params.get('estoque_sinal') || '',
            data_tipo: params.get('data_tipo') || '',
            data_de: params.get('data_de') || '',
            data_ate: params.get('data_ate') || '',
            custo_min: params.get('custo_min') || '',
            custo_max: params.get('custo_max') || '',
            venda_min: params.get('venda_min') || '',
            venda_max: params.get('venda_max') || '',
            ncm: params.get('ncm') || '',
            sem_marca: params.get('sem_marca') || '',
            sem_categoria: params.get('sem_categoria') || '',
            somente_agro: params.get('somente_agro') || ''
          },
          signal: sig,
        })
      : fetch(URL_BUSCAR_PDV + '?' + params.toString(), { credentials: 'same-origin', signal: sig }).then(function (r) { return jsonOuErroHumano(r); });
    return Promise.resolve(fetchFn)
      .then(function (j) {
        if (j && j.prova_unificada) cadastroMostrarProvaUnificada(j.prova_unificada);
        if (!j || j.ok === false) throw new Error((j && j.erro) || 'Falha na busca');
        var rows = Array.isArray(j.produtos) ? j.produtos : [];
        rows._pacote_fallback = false;
        rows._pacote_level = (j && j.pacote_level) || '';
        /* Ainda assim mescla no pacote p/ PDV, mas a grade do cadastro é a do servidor. */
        return rows;
      });
  }

  function finalizarBuscaPdvRows(apiRows, gen) {
    if (gen !== carregarGen) return;
    var linhas = (apiRows || []).map(apiProdutoParaLinhaCadastro);
    linhas = cadastroFiltrarDimensoesLista(linhas);
    linhas = cadastroFiltrarAtivosLocal(linhas);
    if (ordenacaoAtual.campo) {
      linhas = cadastroAplicarOrdenacaoCliente(linhas);
    }
    atualizarMeta({
      modo: 'busca',
      motor: 'pdv',
      pacote_fallback: !!(apiRows && apiRows._pacote_fallback),
      pacote_level: (apiRows && apiRows._pacote_level) || '',
    }, linhas);
    renderLista(linhas);
  }

  function carregarBuscaPdv(qRaw, gen, sig) {
    return fetchBuscaCadastroApi(qRaw, sig).then(function (apiRows) {
      finalizarBuscaPdvRows(apiRows, gen);
    });
  }

  function cadastroModoBuscaPdv(/* qRaw */) {
    /* Digitação na lista — modo normal (scanner só no PDV/leitor). */
    return 'normal';
  }

  function cadastroLimiteBuscaPdv() {
    return (typeof window.BUSCA_PDV_LIM_MAX === 'number' && window.BUSCA_PDV_LIM_MAX > 0)
      ? window.BUSCA_PDV_LIM_MAX
      : 60;
  }

  function atualizarMeta(data, produtos) {
    if (!metaEl || !pagWrap || !prevEl || !nextEl || !buscaEl) return;
    var q = (buscaEl.value || '').trim();
    if (data.modo === 'busca') {
      modoLista = false;
      var base = (window.AGRO_BUSCA_CATALOGO && AGRO_BUSCA_CATALOGO.sigla ? AGRO_BUSCA_CATALOGO.sigla + ' · ' : 'BCA · ') + (produtos.length) + ' resultado(s)';
      if (data.pacote_fallback) base += ' · lista local';
      else if (data.motor === 'pdv' || data.modo === 'busca') base += ' · servidor';
      else if (data.pacote_level === 'yellow') base += ' · lista antiga';
      else if (data.pacote_level === 'green') base += ' · lista hoje';
      metaEl.textContent = base;
      pagWrap.classList.add('hidden');
    } else {
      modoLista = true;
      metaEl.textContent = 'Lista A–Z · página ' + data.pagina + (data.has_more ? ' (há próxima)' : ' (fim)');
      pagWrap.classList.remove('hidden');
      prevEl.disabled = data.pagina <= 1;
      nextEl.disabled = !data.has_more;
    }
  }

  function patchCadastroLinhaProduto(produto) {
    if (!produto || produto.id == null) return null;
    var patch = {
      id: String(produto.id),
      nome: produto.nome,
      marca: produto.marca,
      codigo_nfe: produto.codigo_gm || produto.codigo_nfe || produto.codigo,
      codigo_barras: produto.codigo_barras,
      preco_venda: produto.preco_venda,
      preco_custo: produto.preco_custo,
      preco_custo_com_acrescimos: produto.preco_custo_com_acrescimos,
      precos_modo: produto.precos_modo,
      precos_grupos: produto.precos_grupos,
      precos_por_forma: produto.precos_por_forma,
      categoria: produto.categoria,
      subcategoria: produto.subcategoria,
      subcategoria_2: produto.subcategoria_2,
      subcategoria_3: produto.subcategoria_3,
      subcategoria_4: produto.subcategoria_4,
      fornecedor: produto.fornecedor,
      unidade: produto.unidade,
      descricao: produto.descricao,
      inativo: !!produto.inativo
    };
    if (Object.prototype.hasOwnProperty.call(produto, 'modelo')) {
      patch.modelo = String(produto.modelo || '').trim();
    }
    return patch;
  }

  /** Catálogo local do PDV (mesmo cache da Consulta) — busca instantânea antes do Mongo. */
  function agroCadastroMergeProdutoCacheLocal(produto) {
    var patch = patchCadastroLinhaProduto(produto);
    if (!patch) return;
    cadastroCatalogoPdvCacheArray();
    if (!Array.isArray(_cadastroCatLocal)) return;
    var pid = String(produto.id);
    var row = _cadastroCatById ? _cadastroCatById.get(pid) : null;
    if (row) {
      Object.assign(row, patch);
      return;
    }
    for (var i = 0; i < _cadastroCatLocal.length; i++) {
      if (String(_cadastroCatLocal[i].id) === pid) {
        Object.assign(_cadastroCatLocal[i], patch);
        if (_cadastroCatById) _cadastroCatById.set(pid, _cadastroCatLocal[i]);
        return;
      }
    }
  }

  /** Atualiza a linha visível na lista após «Salvar no Agro» (evita reabrir com dados velhos). */
  function agroCadastroMergeLinhaLista(produto) {
    var patch = patchCadastroLinhaProduto(produto);
    if (!patch) return;
    var pid = String(produto.id);
    for (var i = 0; i < ultimos.length; i++) {
      if (String(ultimos[i].id) === pid || String(ultimos[i].id_gravado || '') === pid) {
        Object.assign(ultimos[i], patch, { id: ultimos[i].id });
        try { renderLista(ultimos); } catch (eR) { /* ignore */ }
        return;
      }
    }
    /* Produto novo: aparece no topo da lista atual (antes sumia na paginação A–Z). */
    ultimos.unshift(Object.assign({ id: produto.id }, patch));
    try { renderLista(ultimos); } catch (eR2) { /* ignore */ }
  }
  window.agroCadastroMergeProdutoCacheLocal = agroCadastroMergeProdutoCacheLocal;
  window.agroCadastroMergeLinhaLista = agroCadastroMergeLinhaLista;

  function cadastroCatalogoPdvCacheArray() {
    if (_cadastroCatInited) return _cadastroCatLocal || [];
    _cadastroCatInited = true;
    _cadastroCatLocal = [];
    _cadastroCatById = new Map();
    try {
      var raw = localStorage.getItem(PDV_CACHE_KEY);
      if (!raw) return [];
      var p = JSON.parse(raw);
      if (p && Array.isArray(p.produtos) && p.produtos.length) {
        _cadastroCatLocal = p.produtos;
        _cadastroCatLocal.forEach(function (prod) {
          if (prod && prod.id != null) _cadastroCatById.set(String(prod.id), prod);
        });
      }
    } catch (e1) {
      _cadastroCatLocal = [];
      _cadastroCatById = new Map();
    }
    return _cadastroCatLocal;
  }

  function cadastroCatalogoPdvById() {
    cadastroCatalogoPdvCacheArray();
    return _cadastroCatById || new Map();
  }

  function cadastroPdvParaLinhaLista(p, catalogById) {
    /* Lista cadastro = dados do servidor; cache PDV (espelho) só atrapalha preço/colunas. */
    var src = p || {};
    var sub = String(src.subcategoria || '').trim();
    var catList = String(src.categoria_listagem || '').trim();
    var row = {
      id: src.id,
      nome: src.nome,
      marca: src.marca,
      codigo: src.codigo,
      codigo_nfe: src.codigo_nfe || src.codigo,
      codigo_barras: src.codigo_barras,
      preco_venda: src.preco_venda,
      preco_custo: src.preco_custo,
      preco_custo_com_acrescimos: src.preco_custo_com_acrescimos,
      precos_modo: src.precos_modo,
      precos_grupos: src.precos_grupos,
      precos_por_forma: src.precos_por_forma,
      categoria: src.categoria,
      subcategoria: sub || catList || '',
      categoria_listagem: catList || sub || '',
      prateleira: src.prateleira,
      modelo: src.modelo,
      fornecedor: src.fornecedor,
      imagem: src.imagem,
      inativo: !!src.inativo,
      unidade: src.unidade,
      descricao: src.descricao,
      busca_texto: src.busca_texto,
      index_codigos: src.index_codigos
    };
    if (typeof window.agroAplicarPatchPdvNoProduto === 'function') {
      row = window.agroAplicarPatchPdvNoProduto(row);
    }
    return row;
  }

  var buscaCodigoDebounceTimer = null;
  var BUSCA_CODIGO_DEBOUNCE_MS = 420;

  function pareceEtiquetaGm(q) {
    q = String(q || '').trim();
    if (!q || q.indexOf(' ') !== -1) return false;
    if (/^gm[\d-]+/i.test(q)) return true;
    if (/^\d{2,}-\d+$/i.test(q)) return true;
    return false;
  }

  function pareceCodigoBusca(q) {
    q = String(q || '').trim();
    if (pareceEtiquetaGm(q)) return true;
    var lim = q.replace(/\W/g, '');
    if (!lim) return false;
    if (/^\d+$/.test(lim)) return lim.length >= 4;
    if (/^gm/i.test(lim)) return lim.length >= 5;
    var temL = /[a-z]/i.test(lim);
    var temN = /\d/.test(lim);
    return temL && temN && lim.length >= 4 && q.indexOf(' ') === -1;
  }

  function buscaProntaParaCatalogo(q) {
    q = String(q || '').trim();
    if (!q) return false;
    if (pareceEtiquetaGm(q)) return q.replace(/\W/g, '').length >= 4;
    var lim = q.replace(/\W/g, '');
    if (/^gm/i.test(lim) && lim.length < 5) return false;
    if (/^\d+$/.test(lim) && lim.length < 4) return false;
    if (pareceCodigoBusca(q)) return true;
    return q.length >= 2;
  }

  function cadastroFiltrarAtivosLocal(arr) {
    if (!Array.isArray(arr)) return [];
    if (ativosEl && !ativosEl.checked) return arr;
    return arr.filter(function (p) { return !p.inativo; });
  }

  function cadastroAplicarPatchLista(produtos) {
    if (!Array.isArray(produtos) || typeof window.agroAplicarPatchPdvNoProduto !== 'function') {
      return produtos || [];
    }
    return produtos.map(function (p) { return window.agroAplicarPatchPdvNoProduto(p); });
  }

  /** Pipeline idêntico ao PDV: filtrar → ordenar por relevância (catálogo local). */
  function cadastroBuscarLocalComoPdv(qRaw) {
    var q = String(qRaw || '').trim();
    if (!q) return [];
    if (!buscaProntaParaCatalogo(q)) return [];
    var catalog = cadastroCatalogoPdvCacheArray();
    var catalogById = cadastroCatalogoPdvById();
    if (!catalog.length || typeof filtrarProdutosBuscaInteligente !== 'function' || typeof normalizarBuscaLocal !== 'function') {
      return [];
    }
    var termoNorm = normalizarBuscaLocal(q);
    if (!termoNorm) return [];
    var modo = cadastroModoBuscaPdv(q);
    var fil = filtrarProdutosBuscaInteligente(catalog, termoNorm, modo);
    fil = cadastroFiltrarAtivosLocal(fil);
    if (typeof ordenarSugestoesPdv === 'function') {
      fil = ordenarSugestoesPdv(fil, termoNorm, catalogById);
    }
    return fil.slice(0, cadastroLimiteBuscaPdv());
  }

  function cadastroFinalizarLinhasBusca(pdvRows, catalog) {
    return (pdvRows || []).map(function (p) { return cadastroPdvParaLinhaLista(p, catalog); });
  }

  /** Preview local na busca: nomes/códigos já; preço só após o servidor (evita piscadinha). */
  function cadastroLinhasPreviewBuscaLocal(locaisPdv, catalog) {
    return cadastroFinalizarLinhasBusca(locaisPdv, catalog).map(function (row) {
      row._precoAguardando = true;
      return row;
    });
  }

  function cadastroAplicarOrdenacaoCliente(rows) {
    if (!ordenacaoAtual.campo || !rows || !rows.length) return rows || [];
    var copia = (rows || []).slice();
    var campo = ordenacaoAtual.campo;
    var desc = ordenacaoAtual.direcao === 'desc';
    if (campo === 'preco_custo' || campo === 'preco_venda') {
      copia.sort(function (a, b) {
        var va = Number(a[campo]);
        var vb = Number(b[campo]);
        if (!isFinite(va)) va = -Infinity;
        if (!isFinite(vb)) vb = -Infinity;
        if (va !== vb) return desc ? vb - va : va - vb;
        return String(a.id || '').localeCompare(String(b.id || ''));
      });
      return copia;
    }
    copia.sort(function (a, b) {
      var ta = String(a[campo] || '').toLowerCase();
      var tb = String(b[campo] || '').toLowerCase();
      var c = ta.localeCompare(tb, 'pt-BR');
      if (c !== 0) return desc ? -c : c;
      return String(a.id || '').localeCompare(String(b.id || ''));
    });
    return copia;
  }

  function carregarListaPaginada(gen, sig) {
    var qBusca = (buscaEl && buscaEl.value) ? buscaEl.value.trim() : '';
    var prefetch = null;
    if (!qBusca && pagina === 1 && !ordenacaoAtual.campo && window.__agroCadastroListaPrefetch) {
      prefetch = window.__agroCadastroListaPrefetch;
      window.__agroCadastroListaPrefetch = null;
    }
    var pLista = prefetch
      ? prefetch
      : fetch(urlFetch(), { credentials: 'same-origin', signal: sig })
          .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, j: j }; }); });
    fetchPendentesBadgePromise(sig ? { signal: sig } : undefined);
    fetchPendentesPdvPromise(sig ? { signal: sig } : undefined);
    return pLista
      .then(function (x) {
        if (gen !== carregarGen) return;
        if (!x || !x.j || !x.j.ok) {
          throw new Error((x && x.j && x.j.erro) || 'Falha ao carregar');
        }
        var produtos = x.j.produtos || [];
        produtos = cadastroAplicarPatchLista(produtos);
        produtos = cadastroAplicarOrdenacaoCliente(produtos);
        atualizarMeta(x.j, produtos);
        renderLista(produtos);
      });
  }

  function apiProdutoParaLinhaCadastro(p) {
    if (!p || p.id == null) return p;
    var sc = p.saldo_centro != null && isFinite(Number(p.saldo_centro)) ? Number(p.saldo_centro) : null;
    var sv = p.saldo_vila != null && isFinite(Number(p.saldo_vila)) ? Number(p.saldo_vila) : null;
    var st = p.saldo_total != null && isFinite(Number(p.saldo_total))
      ? Number(p.saldo_total)
      : (sc != null && sv != null ? sc + sv : null);
    return {
      id: p.id,
      id_gravado: p.id_gravado || '',
      nome: p.nome,
      marca: p.marca,
      codigo: p.codigo,
      codigo_nfe: p.codigo_nfe || p.codigo_gm || p.codigo,
      codigo_barras: p.codigo_barras,
      preco_venda: p.preco_venda,
      preco_custo: p.preco_custo,
      preco_custo_com_acrescimos: p.preco_custo_com_acrescimos,
      categoria: p.categoria,
      subcategoria: p.subcategoria,
      categoria_listagem: p.categoria_listagem || p.subcategoria,
      prateleira: p.prateleira,
      modelo: p.modelo,
      fornecedor: p.fornecedor,
      imagem: p.imagem,
      inativo: !!p.inativo,
      unidade: p.unidade,
      descricao: p.descricao,
      busca_texto: p.busca_texto,
      index_codigos: p.index_codigos,
      saldo_centro: sc,
      saldo_vila: sv,
      saldo_total: st,
      estoque_min_centro: p.estoque_min_centro,
      estoque_max_centro: p.estoque_max_centro,
      estoque_min_vila: p.estoque_min_vila,
      estoque_max_vila: p.estoque_max_vila
    };
  }

  /** GM / barras / texto — só `/api/buscar/` (igual PDV). */
  function carregarBuscaCodigoDireto(qRaw, gen, sig) {
    return carregarBuscaPdv(qRaw, gen, sig);
  }

  function carregarBuscaApi(qRaw, gen, sig) {
    return carregarBuscaPdv(qRaw, gen, sig);
  }

  function carregarBuscaComErro(qBusca, g, sig) {
    setLoading(true);
    /* Com produtos na tela, eles ficam até a resposta chegar: limpar aqui era a piscada. */
    if (listaEl && !listaEl.querySelector('tr[data-main="1"]')) {
      listaEl.innerHTML = '<tr><td colspan="' + CADASTRO_LISTA_COLSPAN + '" class="p-6 text-center text-slate-500 font-semibold">Buscando…</td></tr>';
    }
    if (metaEl) metaEl.textContent = 'Buscando…';
    return carregarBuscaPdv(qBusca, g, sig)
      .catch(function (err) {
        if (err && err.name === 'AbortError') return;
        if (g !== carregarGen) return;
        mostrarErro(err.message || 'Erro de rede');
        if (listaEl) {
          listaEl.innerHTML = '<tr><td colspan="' + CADASTRO_LISTA_COLSPAN + '" class="p-8 text-center text-slate-500 font-semibold">Nenhum produto encontrado.</td></tr>';
        }
        if (metaEl) metaEl.textContent = '—';
      })
      .finally(function () { setLoading(false); });
  }

  function carregar() {
    if (!listaEl) return;
    if (typeof resetLoading === 'function') resetLoading();
    var g = ++carregarGen;
    if (carregarAbort) {
      try {
        carregarAbort.abort();
      } catch (e) { /* ignore */ }
    }
    carregarAbort = typeof AbortController !== 'undefined' ? new AbortController() : null;
    mostrarErro('');
    var sig = carregarAbort ? carregarAbort.signal : undefined;
    var qBusca = (buscaEl && buscaEl.value) ? buscaEl.value.trim() : '';

    if (qBusca && !buscaProntaParaCatalogo(qBusca)) {
      if (metaEl) metaEl.textContent = 'Mín. 2 letras, código do fornecedor com 4+ dígitos, GM com 5+ ou barras 8+.';
      if (listaEl) {
        listaEl.innerHTML = '<tr><td colspan="' + CADASTRO_LISTA_COLSPAN + '" class="p-6 text-center text-slate-500 font-semibold">Continue digitando para buscar no catálogo.</td></tr>';
      }
      return;
    }

    if (qBusca) {
      clearTimeout(buscaMergeTimer);
      clearTimeout(buscaCodigoDebounceTimer);
      carregarBuscaComErro(qBusca, g, sig);
      return;
    }

    setLoading(true);
    carregarListaPaginada(g, sig)
      .catch(function (err) {
        if (err && err.name === 'AbortError') return;
        if (g !== carregarGen) return;
        mostrarErro(err.message || 'Erro de rede');
        if (listaEl) listaEl.innerHTML = '';
        if (metaEl) metaEl.textContent = '—';
      })
      .finally(function () {
        setLoading(false);
      });
  }

  function agendar(forcar) {
    if (!buscaEl) return;
    clearTimeout(debounceTimer);
    clearTimeout(buscaCodigoDebounceTimer);
    var q = (buscaEl.value || '').trim();
    if (!q) {
      pagina = 1;
      carregar();
      return;
    }
    if (!buscaProntaParaCatalogo(q)) {
      if (carregarAbort) {
        try { carregarAbort.abort(); } catch (e1) { /* ignore */ }
        carregarAbort = null;
      }
      carregarGen++;
      setLoading(false);
      mostrarErro('');
      if (metaEl) metaEl.textContent = 'Mín. 2 letras, código do fornecedor com 4+ dígitos, GM com 5+ ou barras 8+.';
      if (listaEl) {
        listaEl.innerHTML = '<tr><td colspan="' + CADASTRO_LISTA_COLSPAN + '" class="p-6 text-center text-slate-500 font-semibold">Continue digitando para buscar no catálogo.</td></tr>';
      }
      return;
    }
    mostrarErro('');
    if (pareceCodigoBusca(q)) {
      if (metaEl) metaEl.textContent = 'Buscando…';
      var limCod = q.replace(/\W/g, '');
      var msCod = forcar ? 0 : (/^\d{8,}$/.test(limCod) ? 100 : BUSCA_CODIGO_DEBOUNCE_MS);
      buscaCodigoDebounceTimer = setTimeout(function () {
        var q2 = (buscaEl.value || '').trim();
        if (!q2 || !pareceCodigoBusca(q2)) return;
        pagina = 1;
        carregar();
      }, msCod);
      return;
    }
    if (metaEl) metaEl.textContent = 'Buscando…';
    var ms = forcar ? 0 : (pareceCodigoBusca(q) ? 100 : 450);
    debounceTimer = setTimeout(function () {
      var q2 = (buscaEl.value || '').trim();
      if (!q2) {
        pagina = 1;
        carregar();
        return;
      }
      if (!buscaProntaParaCatalogo(q2)) return;
      pagina = 1;
      carregar();
    }, ms);
  }

  if (buscaEl) {
    buscaEl.addEventListener('input', function () { agendar(false); });
    buscaEl.addEventListener('keydown', function (e) {
      if (e.key === 'Enter') {
        e.preventDefault();
        clearTimeout(debounceTimer);
        pagina = 1;
        agendar(true);
      }
    });
  }
  if (ativosEl) {
    ativosEl.addEventListener('change', function () {
      pagina = 1;
      carregar();
    });
  }
  if (filtrarEl) {
    filtrarEl.addEventListener('click', function () {
      pagina = 1;
      carregar();
    });
  }

  function fillCadastroFacetSelects() {
    if (facetasCarregadas || !URL_FACETAS) return;
    facetasCarregadas = true;
    fetch(URL_FACETAS + (URL_FACETAS.indexOf('?') >= 0 ? '&' : '?') + '_=' + Date.now(), { credentials: 'same-origin' })
      .then(function (r) { return jsonOuErroHumano(r); })
      .then(function (j) {
        if (!j.ok) {
          facetasCarregadas = false;
          return;
        }
        cadMsFacetas.marca = j.marcas || [];
        cadMsFacetas.categoria = j.categorias || [];
        cadMsFacetas.fornecedor = j.fornecedores || [];
        cadMsFacetas.subcategoria = j.subcategorias || [];
        cadMsFacetas.subcategoria_2 = j.subcategorias_2 || [];
        cadMsFacetas.subcategoria_3 = j.subcategorias_3 || [];
        cadMsFacetas.subcategoria_4 = j.subcategorias_4 || [];
        cadMsFacetas.unidade = j.unidades || [];
        cadMsFacetas.modelo = j.modelos || [];
        Object.keys(cadMsFacetas).forEach(function (k) { cadastroMsRenderBtn(k); });
        try {
          if (!window._agroFacetas) window._agroFacetas = {};
          var facKeys = [
            ['marcas', j.marcas],
            ['categorias', j.categorias],
            ['fornecedores', j.fornecedores],
            ['subcategorias', j.subcategorias],
            ['subcategorias_2', j.subcategorias_2],
            ['subcategorias_3', j.subcategorias_3],
            ['subcategorias_4', j.subcategorias_4],
            ['unidades', j.unidades],
            ['modelos', j.modelos]
          ];
          function _normFac(s) {
            return String(s || '')
              .normalize('NFD')
              .replace(/[\u0300-\u036f]/g, '')
              .toLowerCase()
              .replace(/\s+/g, ' ')
              .trim();
          }
          facKeys.forEach(function (pair) {
            var k = pair[0];
            var incoming = Array.isArray(pair[1]) ? pair[1] : [];
            var prev = Array.isArray(window._agroFacetas[k]) ? window._agroFacetas[k] : [];
            var merged = incoming.slice();
            var seen = {};
            merged.forEach(function (x) { seen[_normFac(x)] = true; });
            prev.forEach(function (x) {
              var s = String(x || '').trim();
              if (!s || seen[_normFac(s)]) return;
              seen[_normFac(s)] = true;
              merged.push(s);
            });
            window._agroFacetas[k] = merged;
          });
          if (window.AgroPickList && window.AgroPickList.mergeFacetas) {
            window.AgroPickList.mergeFacetas(j);
          }
        } catch (eFac) { /* ignore */ }
        cadastroAtualizarResumoFiltros();
      })
      .catch(function () { facetasCarregadas = false; });
  }

  function cadastroLimparFiltrosAvancados() {
    Object.keys(cadMsSelected).forEach(function (k) {
      cadMsSelected[k] = [];
      cadastroMsRenderBtn(k);
    });
    cadastroMsRenderChips();
    if (fEstoqueLojaEl) fEstoqueLojaEl.value = 'total';
    if (fEstoqueSinalEl) fEstoqueSinalEl.value = '';
    if (fDataTipoEl) fDataTipoEl.value = 'cadastro';
    if (fDataDeEl) fDataDeEl.value = '';
    if (fDataAteEl) fDataAteEl.value = '';
    if (fCustoMinEl) fCustoMinEl.value = '';
    if (fCustoMaxEl) fCustoMaxEl.value = '';
    if (fVendaMinEl) fVendaMinEl.value = '';
    if (fVendaMaxEl) fVendaMaxEl.value = '';
    if (fNcmEl) fNcmEl.value = '';
    if (fSemMarcaEl) fSemMarcaEl.checked = false;
    if (fSemCatEl) fSemCatEl.checked = false;
    if (fSomenteAgroEl) fSomenteAgroEl.checked = false;
    cadastroAtualizarResumoFiltros();
  }

  cadastroMsWire();

  if (fAplicarEl) {
    fAplicarEl.addEventListener('click', function () {
      pagina = 1;
      cadastroAtualizarResumoFiltros();
      carregar();
    });
  }
  if (fLimparEl) {
    fLimparEl.addEventListener('click', function () {
      cadastroLimparFiltrosAvancados();
      pagina = 1;
      carregar();
    });
  }

  document.querySelectorAll('.cadastro-adv-filtros').forEach(function (det) {
    det.addEventListener('toggle', function () {
      if (det.open) fillCadastroFacetSelects();
      var btnAdv = document.getElementById('cadastro-btn-filtros-adv');
      if (btnAdv) btnAdv.setAttribute('aria-expanded', det.open ? 'true' : 'false');
    });
  });
  (function () {
    var btnAdv = document.getElementById('cadastro-btn-filtros-adv');
    var detAdv = document.getElementById('cadastro-adv-filtros');
    if (!btnAdv || !detAdv) return;
    btnAdv.addEventListener('click', function () {
      detAdv.open = !detAdv.open;
    });
  })();
  fillCadastroFacetSelects();

  if (prevEl && nextEl) {
    prevEl.addEventListener('click', function () {
      if (pagina > 1) {
        pagina--;
        carregar();
      }
    });
    nextEl.addEventListener('click', function () {
      pagina++;
      carregar();
    });
  }

  var tblSort = document.getElementById('cadastro-tabela-produtos');
  if (tblSort) {
    var theadSort = tblSort.querySelector('thead');
    if (theadSort) {
      theadSort.addEventListener('click', function (e) {
        var th = e.target.closest('th[data-sort]');
        if (!th) return;
        e.preventDefault();
        ordenar(th.getAttribute('data-sort'));
      });
    }
  }

  document.addEventListener('keydown', function (e) {
    if (e.key === 'F2' && buscaEl) {
      e.preventDefault();
      buscaEl.focus();
      buscaEl.select();
    }
  });

  function erpSyncUmaRodada(limite) {
    return fetch(URL_ERP_SYNC_PENDENTES, {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrfTokErp() },
      body: JSON.stringify({ limite: limite != null ? limite : 80 })
    }).then(function (r) { return jsonOuErroHumano(r); }).then(function (j) {
      if (!j.ok) throw new Error(j.erro || 'Falha ao sincronizar');
      return j;
    });
  }

  function erpMontarMsgResumo(j, titulo) {
    var okc = j.ok_count != null ? j.ok_count : 0;
    var f = j.falhas != null ? j.falhas : 0;
    var rest = j.pendentes_restantes != null ? j.pendentes_restantes : '?';
    var msg = (titulo || 'ERP') + ': ' + okc + ' ok, ' + f + ' falha(s). Pendentes restantes: ' + rest;
    var res = j.resultados;
    if (f > 0 && res && res.length) {
      for (var ri = 0; ri < res.length; ri++) {
        var rr = res[ri];
        if (rr && rr.ok === false && rr.erp_resposta != null) {
          try {
            var det = typeof rr.erp_resposta === 'string' ? rr.erp_resposta : JSON.stringify(rr.erp_resposta);
            if (det && String(det).trim()) {
              if (det.length > 1400) det = det.slice(0, 1400) + '…';
              msg += '\n\n— Primeira falha (produto ' + String(rr.produto_id || '') + ') —\n' + det;
            }
          } catch (eDet) { /* ignore */ }
          break;
        }
      }
    }
    return msg;
  }

  if (btnErpPend && URL_ERP_SYNC_PENDENTES && PODE_EDITAR_OVERLAY && ERP_SYNC_HABILITADO) {
    btnErpPend.addEventListener('click', function () {
      if (!window.confirm('Enviar ao ERP legado um lote de até 80 produtos pendentes desta sessão?')) return;
      btnErpPend.disabled = true;
      if (btnErpForcarTodos) btnErpForcarTodos.disabled = true;
      erpSyncUmaRodada(80)
        .then(function (j) {
          window.alert(erpMontarMsgResumo(j, 'Lote ERP'));
          refreshPendentesBadge();
          carregar();
        })
        .catch(function (e) { window.alert(e.message || 'Erro ao sincronizar'); })
        .finally(function () {
          btnErpPend.disabled = false;
          if (btnErpForcarTodos) btnErpForcarTodos.disabled = false;
        });
    });
  }

  if (btnPendentesPdv) {
    btnPendentesPdv.addEventListener('click', function () {
      filtroPendentePdvAtivo = !filtroPendentePdvAtivo;
      if (buscaEl && filtroPendentePdvAtivo) buscaEl.value = '';
      pagina = 1;
      cadastroAtualizarResumoFiltros();
      refreshPendentesPdv();
      carregar();
    });
  }
  refreshPendentesPdv();

  if (btnErpForcarTodos && URL_ERP_SYNC_PENDENTES && PODE_EDITAR_OVERLAY && ERP_SYNC_HABILITADO) {
    btnErpForcarTodos.addEventListener('click', function () {
      if (!window.confirm(
        'Enviar ao ERP legado todos os produtos pendentes desta sessão, em várias rodadas (até ~3200 por clique), até a fila esvaziar ou ocorrer falha. Continuar?'
      )) return;
      btnErpPend.disabled = true;
      btnErpForcarTodos.disabled = true;
      var totOk = 0;
      var totFal = 0;
      var rodadas = 0;
      var maxRodadas = 40;
      function passo() {
        return erpSyncUmaRodada(80).then(function (j) {
          rodadas += 1;
          totOk += j.ok_count != null ? j.ok_count : 0;
          totFal += j.falhas != null ? j.falhas : 0;
          var rest = j.pendentes_restantes != null ? j.pendentes_restantes : 0;
          btnErpForcarTodos.textContent = 'Enviando… ' + rodadas + 'ª rodada (' + rest + ' rest.)';
          if (totFal > 0) {
            window.alert(
              'Parado após ' + rodadas + ' rodada(s). Acumulado: ' + totOk + ' ok, ' + totFal + ' falha(s).\n\n' +
              erpMontarMsgResumo(j, 'Última rodada')
            );
            refreshPendentesBadge();
            carregar();
            return;
          }
          if (rest > 0 && rodadas < maxRodadas) return passo();
          if (rest > 0) {
            window.alert(
              'Limite de ' + maxRodadas + ' rodadas atingido. Ainda há ' + rest +
                ' pendente(s). Clique de novo em «Enviar todos ao ERP» ou use «Enviar lote».\n\nAcumulado nesta série: ' +
                totOk + ' ok, ' + totFal + ' falha(s).'
            );
          } else {
            window.alert(
              'Concluído em ' + rodadas + ' rodada(s). Total enviado com sucesso: ' + totOk + '. Fila desta sessão vazia.'
            );
          }
          refreshPendentesBadge();
          carregar();
        });
      }
      passo()
        .catch(function (e) { window.alert(e.message || 'Erro ao sincronizar'); })
        .finally(function () {
          btnErpPend.disabled = false;
          btnErpForcarTodos.disabled = false;
          btnErpForcarTodos.textContent = 'Enviar todos ao ERP (filas)';
        });
    });
  }

  if (CADASTRO_ERP_MODO === 'detalhe' && CADASTRO_ERP_PID) {
    carregarDetalheProduto(CADASTRO_ERP_PID);
  } else {
    carregar();
  }

  window.agroCadastroErpRecarregarLista = function () {
    try {
      if (CADASTRO_ERP_MODO !== 'detalhe') carregar();
    } catch (eRec) { /* ignore */ }
  };

  var btnNovoProd = document.getElementById('cadastro-btn-novo-produto');
  if (btnNovoProd) {
    btnNovoProd.addEventListener('click', function () {
      if (typeof window.abrirModalProduto === 'function') {
        window.abrirModalProduto({ id: '__novo__' });
      }
    });
  }

  var cadEtqProd = null;
  var cadEtqUiReady = false;

  function cadEtqEl(id) {
    return document.getElementById(id);
  }

  function ensureCadEtqModalOnBody() {
    var back = cadEtqEl('cad-etq-back');
    var modal = cadEtqEl('cad-etq-modal');
    if (back && back.parentElement !== document.body) document.body.appendChild(back);
    if (modal && modal.parentElement !== document.body) document.body.appendChild(modal);
  }

  function fecharModalEtiquetaCadastro() {
    cadEtqProd = null;
    var cadEtqBack = cadEtqEl('cad-etq-back');
    var cadEtqModal = cadEtqEl('cad-etq-modal');
    var cadEtqStatus = cadEtqEl('cad-etq-status');
    if (cadEtqBack) {
      cadEtqBack.classList.add('hidden');
      cadEtqBack.setAttribute('aria-hidden', 'true');
    }
    if (cadEtqModal) {
      cadEtqModal.classList.add('hidden');
      cadEtqModal.setAttribute('aria-hidden', 'true');
    }
    if (cadEtqStatus) cadEtqStatus.textContent = '';
    document.body.classList.remove('modal-open');
  }

  function abrirModalEtiquetaCadastro(p) {
    ensureCadEtqModalOnBody();
    var Core = window.AgroEtiquetasCore;
    if (!Core) {
      mostrarErro('Módulo de etiquetas indisponível.');
      return;
    }
    var cadEtqModal = cadEtqEl('cad-etq-modal');
    if (!cadEtqModal) {
      mostrarErro('Modal de etiqueta não encontrado. Recarregue a página (F5).');
      return;
    }
    cadEtqProd = p;
    var nomeEl = cadEtqEl('cad-etq-nome');
    var gmEl = cadEtqEl('cad-etq-gm');
    var cadEtqPreset = cadEtqEl('cad-etq-preset');
    var cadEtqQtd = cadEtqEl('cad-etq-qtd');
    var cadEtqBack = cadEtqEl('cad-etq-back');
    if (nomeEl) nomeEl.textContent = p.nome || '—';
    if (gmEl) {
      var gm = String(p.codigo_nfe || p.codigo_gm || p.codigo || '—');
      var pv = p.preco_venda != null && isFinite(Number(p.preco_venda))
        ? Number(p.preco_venda).toFixed(2).replace('.', ',')
        : '0,00';
      gmEl.textContent = gm + ' · R$ ' + pv;
    }
    var barrasEl = cadEtqEl('cad-etq-barras');
    if (barrasEl && Core.valorBarcodeProduto) {
      var bc = Core.valorBarcodeProduto(Core.produtoParaItem(p, 1));
      barrasEl.classList.remove('hidden', 'text-emerald-700', 'text-amber-900', 'bg-amber-50');
      if (bc.formato === 'EAN13' || bc.formato === 'EAN8') {
        var msg =
          'Barras na etiqueta: ' +
          bc.valor +
          ' (' +
          bc.formato +
          ') — leitor bipa o número, não o GM.';
        if (bc.ean_corrigido) {
          msg +=
            ' Aviso: dígito verificador ajustado automaticamente' +
            (bc.valor_original ? ' (cadastro tinha ' + bc.valor_original + ')' : '') +
            '. Confira o EAN real do produto.';
          barrasEl.classList.add('text-amber-900', 'bg-amber-50', 'rounded-lg', 'px-2', 'py-1.5');
        } else {
          barrasEl.classList.add('text-emerald-700');
        }
        barrasEl.textContent = msg;
      } else if (bc.codigo_loja || (Core.ehCodigoBarrasLojaInterno && Core.ehCodigoBarrasLojaInterno(bc.valor))) {
        var msgLoja =
          'Barras interno loja: ' +
          bc.valor +
          ' (EAN-13) — leitor bipa esse número. Faixa 230… da loja.';
        if (bc.ean_corrigido && bc.valor_original) {
          msgLoja +=
            ' Cadastro: ' +
            bc.valor_original +
            ' (DV ajustado na etiqueta para o laser ler).';
          barrasEl.classList.add('text-amber-900', 'bg-amber-50', 'rounded-lg', 'px-2', 'py-1.5');
        } else {
          barrasEl.classList.add('text-emerald-700');
        }
        barrasEl.textContent = msgLoja;
      } else {
        barrasEl.textContent =
          'Sem EAN no cadastro: a etiqueta sairá com código GM (' +
          bc.valor +
          '). Preencha «Código de barras» (aba Fiscal) e reimprima.';
        barrasEl.classList.add('text-amber-900', 'bg-amber-50', 'rounded-lg', 'px-2', 'py-1.5');
      }
    }
    if (cadEtqPreset) {
      Core.fillPresetSelect(cadEtqPreset);
      if (typeof Core.refreshPresetsFromServer === 'function') {
        Core.refreshPresetsFromServer().then(function (list) {
          Core.fillPresetSelect(cadEtqPreset, null, list);
        });
      }
    }
    if (cadEtqQtd) {
      cadEtqQtd.value = '1';
      setTimeout(function () {
        cadEtqQtd.focus();
        cadEtqQtd.select();
      }, 40);
    }
    if (cadEtqBack) {
      cadEtqBack.classList.remove('hidden');
      cadEtqBack.setAttribute('aria-hidden', 'false');
    }
    cadEtqModal.classList.remove('hidden');
    cadEtqModal.setAttribute('aria-hidden', 'false');
    document.body.classList.add('modal-open');
  }

  function imprimirEtiquetaCadastro() {
    var Core = window.AgroEtiquetasCore;
    var cadEtqQtd = cadEtqEl('cad-etq-qtd');
    var cadEtqPreset = cadEtqEl('cad-etq-preset');
    var cadEtqStatus = cadEtqEl('cad-etq-status');
    if (!cadEtqProd || !Core) return;
    var qtd = parseInt(cadEtqQtd && cadEtqQtd.value, 10) || 1;
    var presetId = cadEtqPreset && cadEtqPreset.value;
    var st = Core.loadStorage();
    if (presetId) {
      st.preset_ativo = presetId;
      Core.saveStorage(st);
    }
    var item = Core.produtoParaItem(cadEtqProd, qtd);
    if (cadEtqStatus) cadEtqStatus.textContent = 'Enviando…';
    Core.imprimirItens([item], {
      presetId: presetId || st.preset_ativo,
      textoRodape: st.texto_rodape_global || Core.getPresetAtivo(st).texto_rodape || '',
      origem: 'cadastro',
    }).then(function (res) {
      if (res && res.ok) {
        fecharModalEtiquetaCadastro();
        return;
      }
      if (cadEtqStatus) {
        cadEtqStatus.textContent = 'Falha: ' + (res && res.reason ? res.reason : 'erro');
      }
    });
  }

  function initCadEtqModalUi() {
    if (cadEtqUiReady) return;
    ensureCadEtqModalOnBody();
    var cadEtqBtnImp = cadEtqEl('cad-etq-imprimir');
    var cadEtqBtnCan = cadEtqEl('cad-etq-cancelar');
    var cadEtqBack = cadEtqEl('cad-etq-back');
    var cadEtqQtd = cadEtqEl('cad-etq-qtd');
    if (!cadEtqBtnImp && !cadEtqBack) return;
    cadEtqUiReady = true;
    if (cadEtqBtnImp) cadEtqBtnImp.addEventListener('click', imprimirEtiquetaCadastro);
    if (cadEtqBtnCan) cadEtqBtnCan.addEventListener('click', fecharModalEtiquetaCadastro);
    if (cadEtqBack) cadEtqBack.addEventListener('click', function () {
      /* Fundo nao fecha — so X / FECHAR / Esc */
    });
    if (cadEtqQtd) {
      cadEtqQtd.addEventListener('keydown', function (e) {
        if (e.key === 'Enter') {
          e.preventDefault();
          imprimirEtiquetaCadastro();
        }
      });
    }
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initCadEtqModalUi);
  } else {
    initCadEtqModalUi();
  }

  /** Excel export / import (fase 1) — só na lista. */
  (function initCadastroPlanilha() {
    if (CADASTRO_ERP_MODO === 'detalhe') return;
    var btnExp = document.getElementById('cadastro-btn-export-xlsx');
    var btnImp = document.getElementById('cadastro-btn-import-xlsx');
    var modal = document.getElementById('cadastro-import-modal');
    var back = document.getElementById('cadastro-import-back');
    if (!btnExp && !btnImp) return;

    function csrfTok() {
      return (U && U.csrf) ? U.csrf() : '';
    }

    function abrirImport() {
      if (!modal || !back) return;
      modal.classList.remove('hidden');
      back.classList.remove('hidden');
    }
    function fecharImport() {
      if (!modal || !back) return;
      modal.classList.add('hidden');
      back.classList.add('hidden');
    }

    if (btnExp && C.URL_EXPORT_XLSX) {
      var modalExp = document.getElementById('cadastro-export-modal');
      var backExp = document.getElementById('cadastro-export-back');
      var elCols = document.getElementById('cadastro-export-colunas');
      var elCats = document.getElementById('cadastro-export-categorias');
      var inpCatBusca = document.getElementById('cadastro-export-cat-busca');
      var elCatStatus = document.getElementById('cadastro-export-cat-status');
      var btnExpBaixar = document.getElementById('cadastro-export-baixar');
      var btnExpFec = document.getElementById('cadastro-export-fechar');
      var exportCatsCache = null;
      var exportColsDef = [
        { key: 'id', label: 'ID', fixa: true, bloqueada: true, oculta: true },
        { key: 'codigo_gm', label: 'Código GM' },
        { key: 'nome', label: 'Nome' },
        { key: 'marca', label: 'Marca' },
        { key: 'modelo', label: 'Modelo' },
        { key: 'categoria', label: 'Categoria' },
        { key: 'subcategoria', label: 'Subcategoria' },
        { key: 'subcategoria_2', label: 'Subcategoria 2' },
        { key: 'subcategoria_3', label: 'Subcategoria 3' },
        { key: 'subcategoria_4', label: 'Subcategoria 4' },
        { key: 'unidade', label: 'Unidade' },
        { key: 'peso_etiqueta', label: 'Peso' },
        { key: 'codigo_barras', label: 'Código barras' },
        { key: 'codigo_fornecedor_manual', label: 'Cód. fornecedor manual' },
        { key: 'preco_custo', label: 'Preço custo' },
        { key: 'preco_venda', label: 'Preço venda' },
        { key: 'palavras_chave', label: 'Med palavras-chave' },
        { key: 'classes_vet', label: 'Med classes (slugs)' },
        { key: 'especies_vet', label: 'Med espécies (slugs)' },
        { key: 'delivery_ativo', label: 'Delivery ativo' },
        { key: 'delivery_titulo', label: 'Delivery título' },
        { key: 'delivery_descricao', label: 'Delivery descrição' },
        { key: 'delivery_ordem', label: 'Delivery ordem' },
        { key: 'delivery_destaque', label: 'Delivery destaque' },
        { key: 'delivery_estoque_negativo', label: 'Delivery estoque neg.' },
        { key: 'delivery_peso', label: 'Delivery peso' },
        { key: 'delivery_categoria', label: 'Delivery categoria' },
        { key: 'delivery_sub1', label: 'Delivery sub 1' },
        { key: 'delivery_sub2', label: 'Delivery sub 2' },
        { key: 'delivery_sub3', label: 'Delivery sub 3' },
        { key: 'delivery_sub4', label: 'Delivery sub 4' },
        { key: 'delivery_embalagens', label: 'Delivery embalagens' },
        { key: 'fornecedor_compra_1', label: 'Últ. fornecedor' },
        { key: 'fornecedor_compra_2', label: '2º fornecedor' },
        { key: 'fornecedor_compra_3', label: '3º fornecedor' }
      ];

      function abrirExport() {
        if (!modalExp || !backExp) return;
        montarColunasExport();
        carregarCategoriasExport();
        modalExp.classList.remove('hidden');
        backExp.classList.remove('hidden');
      }
      function fecharExport() {
        if (!modalExp || !backExp) return;
        modalExp.classList.add('hidden');
        backExp.classList.add('hidden');
      }

      function montarColunasExport() {
        if (!elCols) return;
        elCols.innerHTML = exportColsDef.map(function (c) {
          var chk = c.fixa ? ' checked disabled' : ' checked';
          var hint = c.oculta
            ? ' <span class="text-[10px] font-black uppercase text-slate-400">(oculta no Excel)</span>'
            : (c.bloqueada ? ' <span class="text-[10px] font-black uppercase text-slate-400">(bloqueada no Excel)</span>' : '');
          return '<label class="flex items-center gap-2 min-h-[40px] px-2 rounded-lg hover:bg-slate-50">' +
            '<input type="checkbox" class="cadastro-export-col-cb w-5 h-5" data-key="' + escapeHtml(c.key) + '"' + chk + ' />' +
            '<span>' + escapeHtml(c.label) + hint + '</span></label>';
        }).join('');
      }

      function renderCategoriasExport(lista) {
        if (!elCats) return;
        var q = (inpCatBusca && inpCatBusca.value || '').trim().toLowerCase();
        var filtrada = (lista || []).filter(function (c) {
          return !q || String(c).toLowerCase().indexOf(q) >= 0;
        });
        if (!filtrada.length) {
          elCats.innerHTML = '<p class="text-slate-500 p-2">Nenhuma categoria' + (q ? ' com esse filtro' : '') + '.</p>';
        } else {
          elCats.innerHTML = filtrada.map(function (cat) {
            return '<label class="flex items-center gap-2 min-h-[40px] px-2 rounded-lg hover:bg-emerald-50/80">' +
              '<input type="checkbox" class="cadastro-export-cat-cb w-5 h-5" value="' + escapeHtml(String(cat)) + '" />' +
              '<span>' + escapeHtml(String(cat)) + '</span></label>';
          }).join('');
        }
        if (elCatStatus) {
          elCatStatus.textContent = filtrada.length + ' categoria(s) listada(s). Nenhuma marcada = todas.';
        }
      }

      function carregarCategoriasExport() {
        if (exportCatsCache) {
          renderCategoriasExport(exportCatsCache);
          return;
        }
        if (!C.URL_FACETAS) return;
        if (elCatStatus) elCatStatus.textContent = 'Carregando categorias…';
        fetch(C.URL_FACETAS, { credentials: 'same-origin', headers: { 'Accept': 'application/json' } })
          .then(function (r) { return r.json(); })
          .then(function (j) {
            exportCatsCache = (j && j.ok && j.categorias) ? j.categorias : [];
            renderCategoriasExport(exportCatsCache);
          })
          .catch(function () {
            if (elCatStatus) elCatStatus.textContent = 'Não foi possível carregar categorias — exportará todas.';
          });
      }

      if (inpCatBusca) {
        inpCatBusca.addEventListener('input', function () {
          renderCategoriasExport(exportCatsCache || []);
        });
      }

      btnExp.addEventListener('click', abrirExport);
      if (btnExpFec) btnExpFec.addEventListener('click', fecharExport);
      if (backExp) backExp.addEventListener('click', function () {
        /* Fundo nao fecha — so X / FECHAR / Esc */
      });

      if (btnExpBaixar) {
        btnExpBaixar.addEventListener('click', function () {
          var cols = [];
          elCols.querySelectorAll('.cadastro-export-col-cb').forEach(function (cb) {
            if (cb.checked || cb.disabled) cols.push(cb.getAttribute('data-key'));
          });
          if (!cols.length) cols.push('id');
          var cats = [];
          if (elCats) {
            elCats.querySelectorAll('.cadastro-export-cat-cb:checked').forEach(function (cb) {
              if (cb.value) cats.push(cb.value);
            });
          }
          var params = new URLSearchParams();
          if (ativosEl && !ativosEl.checked) params.set('inativos', '1');
          params.set('cols', cols.join(','));
          if (cats.length) params.set('categorias', cats.join('|'));
          fecharExport();
          window.location.href = C.URL_EXPORT_XLSX + '?' + params.toString();
        });
      }
    }

    var inpArq = document.getElementById('cadastro-import-arquivo');
    var elResumo = document.getElementById('cadastro-import-resumo');
    var elErros = document.getElementById('cadastro-import-erros');
    var elPrev = document.getElementById('cadastro-import-preview');
    var elNovos = document.getElementById('cadastro-import-novos');
    var chkPermitirNovos = document.getElementById('cadastro-import-permitir-novos');
    var btnPrev = document.getElementById('cadastro-import-previa');
    var btnApl = document.getElementById('cadastro-import-aplicar');
    var btnFec = document.getElementById('cadastro-import-fechar');
    var elProgWrap = document.getElementById('cadastro-import-progress-wrap');
    var elProgBar = document.getElementById('cadastro-import-progress-bar');
    var elProgPct = document.getElementById('cadastro-import-progress-pct');
    var elProgLabel = document.getElementById('cadastro-import-progress-label');
    var elProgDetail = document.getElementById('cadastro-import-progress-detail');
    var elProgTrack = elProgWrap ? elProgWrap.querySelector('[role="progressbar"]') : null;
    var pollTimer = null;
    var ultimaPreviaOk = false;
    var ultimaPreviaDados = null;

    function cancelPoll() {
      if (pollTimer) {
        clearTimeout(pollTimer);
        pollTimer = null;
      }
    }

    function setProgress(pct, label, detail) {
      var n = Math.max(0, Math.min(100, Math.round(pct || 0)));
      if (elProgWrap) elProgWrap.classList.remove('hidden');
      if (elProgBar) elProgBar.style.width = n + '%';
      if (elProgPct) elProgPct.textContent = n + '%';
      if (elProgLabel && label) elProgLabel.textContent = label;
      if (elProgDetail) elProgDetail.textContent = detail || '';
      if (elProgTrack) elProgTrack.setAttribute('aria-valuenow', String(n));
    }

    function hideProgress() {
      cancelPoll();
      if (elProgWrap) elProgWrap.classList.add('hidden');
      if (elProgBar) elProgBar.style.width = '0%';
      if (elProgPct) elProgPct.textContent = '0%';
      if (elProgDetail) elProgDetail.textContent = '';
      if (elProgTrack) elProgTrack.setAttribute('aria-valuenow', '0');
    }

    function permitirNovosMarcado() {
      return !!(chkPermitirNovos && chkPermitirNovos.checked);
    }

    function podeConfirmarImportacao(j) {
      if (!j || !j.n_alteracoes) return false;
      var bloqueadas = Number(j.n_bloqueadas_valor_novo || 0);
      var okSemNovos = Number(j.n_alteracoes_ok != null ? j.n_alteracoes_ok : j.n_alteracoes) || 0;
      if (okSemNovos > 0) return true;
      return bloqueadas > 0 && permitirNovosMarcado();
    }

    function atualizarBtnAplicarImport(j) {
      if (!btnApl) return;
      btnApl.disabled = !podeConfirmarImportacao(j);
    }

    function limparImportUi() {
      cancelPoll();
      hideProgress();
      ultimaPreviaOk = false;
      ultimaPreviaDados = null;
      if (btnApl) btnApl.disabled = true;
      if (chkPermitirNovos) chkPermitirNovos.checked = false;
      if (elNovos) { elNovos.classList.add('hidden'); elNovos.innerHTML = ''; }
      if (elResumo) { elResumo.classList.add('hidden'); elResumo.textContent = ''; }
      if (elErros) { elErros.classList.add('hidden'); elErros.innerHTML = ''; }
      if (elPrev) { elPrev.classList.add('hidden'); elPrev.innerHTML = ''; }
    }

    function renderPrevia(j) {
      if (elResumo) {
        elResumo.className = 'text-sm font-semibold ' + (j.n_alteracoes > 0 ? 'text-emerald-800' : 'text-amber-800');
        if (j.n_alteracoes > 0) {
          var bloqueadas = Number(j.n_bloqueadas_valor_novo || 0);
          var okSemNovos = Number(j.n_alteracoes_ok != null ? j.n_alteracoes_ok : j.n_alteracoes) || 0;
          elResumo.textContent = j.n_alteracoes + ' alteração(ões) · ' + j.n_ignoradas + ' ignorada(s) · ' + j.n_erros + ' erro(s)';
          if (bloqueadas > 0) {
            elResumo.textContent += ' · ' + bloqueadas + ' com valor novo (marque «Permitir criar novos» para gravar).';
          } else if (okSemNovos > 0) {
            elResumo.textContent += ' — pode confirmar abaixo.';
          }
        } else {
          elResumo.textContent = 'Nenhuma alteração detectada (' + j.n_ignoradas + ' ignorada(s), ' + j.n_erros + ' erro(s)). Edite alguma célula (vazio não altera) ou clique «Ver prévia» de novo após corrigir.';
        }
        elResumo.classList.remove('hidden');
      }
      if (elNovos) {
        if (j.valores_novos && j.valores_novos.length) {
          elNovos.innerHTML = '<div class="font-black uppercase text-xs mb-1">Valores novos na planilha</div>' +
            j.valores_novos.slice(0, 20).map(function (v) {
              var linhas = (v.linhas || []).join(', ');
              return '<div>' + escapeHtml(String(v.rotulo || v.campo || '')) + ': «' + escapeHtml(String(v.valor || '')) + '»' +
                (linhas ? ' (linhas ' + linhas + ')' : '') + '</div>';
            }).join('');
          elNovos.classList.remove('hidden');
        } else {
          elNovos.classList.add('hidden');
          elNovos.innerHTML = '';
        }
      }
      if (elErros && j.erros && j.erros.length) {
        elErros.innerHTML = j.erros.slice(0, 40).map(function (e) {
          return '<div>L' + (e.linha || '?') + ' · ' + escapeHtml(String(e.id || '')) + ': ' + escapeHtml(String(e.erro || '')) + '</div>';
        }).join('');
        elErros.classList.remove('hidden');
      }
      if (elPrev && j.alteracoes && j.alteracoes.length) {
        var html = '<table class="w-full text-left"><thead class="bg-slate-50"><tr><th class="p-2">Linha</th><th class="p-2">Nome</th><th class="p-2">Campos</th></tr></thead><tbody>';
        j.alteracoes.slice(0, 80).forEach(function (a) {
          var campos = (a.campos || []).map(function (c) {
            return escapeHtml(String(c.campo || '')) + ': ' + escapeHtml(String(c.de)) + ' → ' + escapeHtml(String(c.para));
          }).join('; ');
          html += '<tr class="border-t border-slate-100"><td class="p-2 font-mono">' + a.linha + '</td><td class="p-2">' + escapeHtml(String(a.nome || '')) + '</td><td class="p-2 text-slate-600">' + campos + '</td></tr>';
        });
        html += '</tbody></table>';
        elPrev.innerHTML = html;
        elPrev.classList.remove('hidden');
      }
      ultimaPreviaDados = j;
      ultimaPreviaOk = podeConfirmarImportacao(j);
      atualizarBtnAplicarImport(j);
    }

    function parseHttpJson(r) {
      return r.text().then(function (text) {
        var j = null;
        try {
          j = text ? JSON.parse(text) : null;
        } catch (e) {
          var msg = 'Resposta inválida do servidor';
          if (r.status === 502 || r.status === 504) {
            msg = 'Servidor demorou demais — aguarde ou tente de novo em instantes.';
          } else if (r.status === 404) {
            msg = 'Rota de prévia não encontrada — atualize a página (Ctrl+F5).';
          } else if (r.status === 403 || r.status === 401) {
            msg = 'Sessão expirada — faça login de novo.';
          } else if (text && text.indexOf('<html') >= 0) {
            msg = 'Erro no servidor (HTTP ' + r.status + '). Tente F5 ou login de novo.';
          }
          throw new Error(msg);
        }
        return { ok: r.ok, j: j };
      });
    }

    function parseXhrJson(xhr) {
      var text = xhr.responseText || '';
      try {
        return text ? JSON.parse(text) : null;
      } catch (e) {
        if (xhr.status === 502 || xhr.status === 504) {
          throw new Error('Servidor demorou demais — a planilha grande leva mais tempo. Aguarde o deploy ou edite só as linhas alteradas.');
        }
        if (xhr.status === 403 || xhr.status === 401) {
          throw new Error('Sessão expirada — faça login de novo.');
        }
        throw new Error('Resposta inválida do servidor (HTTP ' + xhr.status + '). Atualize a página (Ctrl+F5).');
      }
    }

    function pollImportJob(jobId, onOk, onFail) {
      if (!C.URL_IMPORT_PREVIEW_STATUS) {
        if (typeof onFail === 'function') onFail(new Error('Importação indisponível — atualize a página (Ctrl+F5).'));
        return;
      }
      fetch(C.URL_IMPORT_PREVIEW_STATUS + '?job=' + encodeURIComponent(jobId), {
        credentials: 'same-origin',
        headers: { 'Accept': 'application/json' }
      }).then(parseHttpJson).then(function (x) {
        var j = x.j || {};
        if (!x.ok || !j.ok) throw new Error((j && j.erro) || 'Falha na importação');
        if (j.done) {
          setProgress(100, 'Concluído', '');
          setTimeout(hideProgress, 400);
          if (typeof onOk === 'function') onOk(j.result || j);
          return;
        }
        var srvPct = j.pct || 0;
        var uiPct = 15 + Math.round(srvPct * 0.82);
        var det = '';
        if (j.total_linhas) det = j.total_linhas + ' linha(s) na planilha';
        if (j.phase) det = j.phase;
        setProgress(uiPct, j.phase || 'Gravando alterações…', det);
        pollTimer = setTimeout(function () {
          pollImportJob(jobId, onOk, onFail);
        }, 400);
      }).catch(function (e) {
        hideProgress();
        if (typeof onFail === 'function') onFail(e);
      });
    }

    function pollPreviaStatus(jobId, totalLinhas, onOk, onFail) {
      if (!C.URL_IMPORT_PREVIEW_STATUS) {
        if (typeof onFail === 'function') onFail(new Error('Prévia indisponível — atualize a página (Ctrl+F5).'));
        return;
      }
      fetch(C.URL_IMPORT_PREVIEW_STATUS + '?job=' + encodeURIComponent(jobId), {
        credentials: 'same-origin',
        headers: { 'Accept': 'application/json' }
      }).then(parseHttpJson).then(function (x) {
        var j = x.j || {};
        if (!x.ok || !j.ok) throw new Error((j && j.erro) || 'Falha na prévia');
        if (j.done) {
          setProgress(100, 'Concluído', '');
          setTimeout(hideProgress, 400);
          if (typeof onOk === 'function') onOk(j);
          return;
        }
        var srvPct = j.pct || 0;
        var uiPct = 30 + Math.round(srvPct * 0.68);
        var det = '';
        if (j.total_linhas) det = j.total_linhas + ' linha(s) na planilha';
        if (j.phase && j.phase.indexOf('linha') >= 0) det = j.phase;
        setProgress(uiPct, j.phase || 'Analisando planilha…', det);
        pollTimer = setTimeout(function () {
          pollPreviaStatus(jobId, totalLinhas, onOk, onFail);
        }, 350);
      }).catch(function (e) {
        hideProgress();
        if (typeof onFail === 'function') onFail(e);
      });
    }

    function enviarPlanilhaPreview(onOk, onFail) {
      if (!inpArq || !inpArq.files || !inpArq.files[0]) {
        var msg = 'Selecione um arquivo .xlsx ou .csv.';
        if (typeof alert !== 'undefined') alert(msg);
        if (typeof onFail === 'function') onFail(new Error(msg));
        return;
      }
      if (!C.URL_IMPORT_PREVIEW) {
        if (typeof onFail === 'function') onFail(new Error('Prévia indisponível.'));
        return;
      }
      cancelPoll();
      var fd = new FormData();
      var file = inpArq.files[0];
      fd.append('arquivo', file);
      if (btnPrev) btnPrev.disabled = true;
      if (btnApl) btnApl.disabled = true;
      setLoading(true);
      setProgress(0, 'Enviando arquivo…', file.name || '');

      var xhr = new XMLHttpRequest();
      xhr.open('POST', C.URL_IMPORT_PREVIEW, true);
      xhr.setRequestHeader('X-CSRFToken', csrfTok());
      xhr.setRequestHeader('Accept', 'application/json');

      xhr.upload.onprogress = function (ev) {
        if (!ev.lengthComputable) return;
        var upPct = Math.round((ev.loaded / ev.total) * 28);
        var mb = (ev.loaded / 1048576).toFixed(1);
        var mbTot = (ev.total / 1048576).toFixed(1);
        setProgress(upPct, 'Enviando arquivo…', mb + ' / ' + mbTot + ' MB');
      };

      xhr.onload = function () {
        var j = null;
        try {
          j = parseXhrJson(xhr);
        } catch (e) {
          hideProgress();
          setLoading(false);
          if (btnPrev) btnPrev.disabled = false;
          if (typeof onFail === 'function') onFail(e);
          else if (typeof alert !== 'undefined') alert(e.message);
          return;
        }
        if (xhr.status < 200 || xhr.status >= 300 || !j || !j.ok) {
          var err = (j && j.erro) || 'Falha ao enviar planilha';
          hideProgress();
          setLoading(false);
          if (btnPrev) btnPrev.disabled = false;
          if (typeof onFail === 'function') onFail(new Error(err));
          else if (typeof alert !== 'undefined') alert(err);
          return;
        }
        if (j.job_id) {
          setProgress(30, 'Analisando planilha…', 'Aguarde…');
          pollPreviaStatus(j.job_id, 0, function (result) {
            setLoading(false);
            if (btnPrev) btnPrev.disabled = false;
            if (typeof onOk === 'function') onOk(result);
          }, function (e) {
            setLoading(false);
            if (btnPrev) btnPrev.disabled = false;
            if (typeof alert !== 'undefined') alert(e.message || 'Erro');
            if (typeof onFail === 'function') onFail(e);
          });
          return;
        }
        setProgress(100, 'Concluído', '');
        setTimeout(hideProgress, 400);
        setLoading(false);
        if (btnPrev) btnPrev.disabled = false;
        if (typeof onOk === 'function') onOk(j);
      };

      xhr.onerror = function () {
        hideProgress();
        setLoading(false);
        if (btnPrev) btnPrev.disabled = false;
        var err = new Error('Falha de rede ao enviar planilha.');
        if (typeof onFail === 'function') onFail(err);
        else if (typeof alert !== 'undefined') alert(err.message);
      };

      xhr.send(fd);
    }

    function enviarPlanilhaAplicar(onOk, onFail) {
      if (!inpArq || !inpArq.files || !inpArq.files[0]) {
        var msg = 'Selecione um arquivo .xlsx ou .csv.';
        if (typeof alert !== 'undefined') alert(msg);
        if (typeof onFail === 'function') onFail(new Error(msg));
        return;
      }
      if (!C.URL_IMPORT_APLICAR) {
        if (typeof onFail === 'function') onFail(new Error('Gravação indisponível.'));
        return;
      }
      cancelPoll();
      var fd = new FormData();
      var file = inpArq.files[0];
      fd.append('arquivo', file);
      fd.append('nome_arquivo', file.name || '');
      if (permitirNovosMarcado()) fd.append('permitir_novos', '1');
      if (btnPrev) btnPrev.disabled = true;
      if (btnApl) btnApl.disabled = true;
      setLoading(true);
      setProgress(0, 'Enviando planilha…', file.name || '');

      var xhr = new XMLHttpRequest();
      xhr.open('POST', C.URL_IMPORT_APLICAR, true);
      xhr.setRequestHeader('X-CSRFToken', csrfTok());
      xhr.setRequestHeader('Accept', 'application/json');

      xhr.upload.onprogress = function (ev) {
        if (!ev.lengthComputable) return;
        var upPct = Math.round((ev.loaded / ev.total) * 12);
        setProgress(upPct, 'Enviando planilha…', file.name || '');
      };

      xhr.onload = function () {
        var j = null;
        try {
          j = parseXhrJson(xhr);
        } catch (e) {
          hideProgress();
          setLoading(false);
          if (btnPrev) btnPrev.disabled = false;
          if (btnApl) btnApl.disabled = !ultimaPreviaOk;
          if (typeof onFail === 'function') onFail(e);
          return;
        }
        if (xhr.status < 200 || xhr.status >= 300 || !j || !j.ok) {
          hideProgress();
          setLoading(false);
          if (btnPrev) btnPrev.disabled = false;
          if (btnApl) btnApl.disabled = !ultimaPreviaOk;
          if (typeof onFail === 'function') onFail(new Error((j && j.erro) || 'Falha ao gravar'));
          return;
        }
        if (j.job_id) {
          setProgress(15, 'Gravando alterações…', 'Aguarde…');
          pollImportJob(j.job_id, function (result) {
            setLoading(false);
            if (btnPrev) btnPrev.disabled = false;
            if (typeof onOk === 'function') onOk(result);
          }, function (e) {
            setLoading(false);
            if (btnPrev) btnPrev.disabled = false;
            if (btnApl) btnApl.disabled = !ultimaPreviaOk;
            if (typeof onFail === 'function') onFail(e);
          });
          return;
        }
        setProgress(100, 'Concluído', '');
        setTimeout(hideProgress, 400);
        setLoading(false);
        if (btnPrev) btnPrev.disabled = false;
        if (typeof onOk === 'function') onOk(j);
      };

      xhr.onerror = function () {
        hideProgress();
        setLoading(false);
        if (btnPrev) btnPrev.disabled = false;
        if (btnApl) btnApl.disabled = !ultimaPreviaOk;
        if (typeof onFail === 'function') {
          onFail(new Error('Conexão caiu ao gravar — apague linhas não editadas e tente de novo.'));
        }
      };

      xhr.send(fd);
    }

    function enviarPlanilha(url, onOk) {
      if (!inpArq || !inpArq.files || !inpArq.files[0]) {
        if (typeof alert !== 'undefined') alert('Selecione um arquivo .xlsx ou .csv.');
        return;
      }
      if (url === C.URL_IMPORT_PREVIEW) {
        enviarPlanilhaPreview(onOk, function (e) {
          if (typeof alert !== 'undefined') alert(e.message || 'Erro');
        });
        return;
      }
      if (url === C.URL_IMPORT_APLICAR) {
        enviarPlanilhaAplicar(onOk, function (e) {
          var msg = e.message || 'Erro';
          if (msg === 'Failed to fetch') {
            msg = 'Servidor demorou demais — apague linhas não editadas ou aguarde a barra de progresso.';
          }
          if (typeof alert !== 'undefined') alert(msg);
        });
        return;
      }
    }

    if (chkPermitirNovos) {
      chkPermitirNovos.addEventListener('change', function () {
        if (ultimaPreviaDados) atualizarBtnAplicarImport(ultimaPreviaDados);
      });
    }

    if (btnImp) btnImp.addEventListener('click', function () {
      limparImportUi();
      abrirImport();
    });
    if (btnFec) btnFec.addEventListener('click', fecharImport);
    if (back) back.addEventListener('click', function () {
      /* Fundo nao fecha — so X / FECHAR / Esc */
    });
    function rodarPrevia() {
      if (!inpArq || !inpArq.files || !inpArq.files[0]) {
        if (typeof alert !== 'undefined') alert('Selecione um arquivo .xlsx ou .csv.');
        return;
      }
      enviarPlanilha(C.URL_IMPORT_PREVIEW, renderPrevia);
    }

    if (inpArq) {
      inpArq.addEventListener('change', function () {
        limparImportUi();
        if (inpArq.files && inpArq.files[0]) rodarPrevia();
      });
    }
    if (btnPrev && C.URL_IMPORT_PREVIEW) {
      btnPrev.addEventListener('click', function () {
        limparImportUi();
        rodarPrevia();
      });
    }
    if (btnApl && C.URL_IMPORT_APLICAR) {
      btnApl.addEventListener('click', function () {
        function confirmarGravacao() {
          if (!window.confirm('Gravar alterações da planilha no SisVale?')) return;
          enviarPlanilha(C.URL_IMPORT_APLICAR, function (j) {
            fecharImport();
            if (typeof alert !== 'undefined') {
              var msg = 'Importação concluída: ' + (j.gravados || 0) + ' produto(s) atualizado(s).';
              if (j.historico_id) msg += ' Backup salvo — use «Histórico» para desfazer se precisar.';
              alert(msg);
            }
            if (typeof carregar === 'function') carregar();
          });
        }
        if (ultimaPreviaOk) {
          confirmarGravacao();
          return;
        }
        enviarPlanilha(C.URL_IMPORT_PREVIEW, function (j) {
          renderPrevia(j);
          if (j.n_alteracoes > 0) confirmarGravacao();
        });
      });
    }

    var btnHist = document.getElementById('cadastro-btn-import-historico');
    var modalHist = document.getElementById('cadastro-hist-modal');
    var backHist = document.getElementById('cadastro-hist-back');
    var elHistLista = document.getElementById('cadastro-hist-lista');
    var btnHistFec = document.getElementById('cadastro-hist-fechar');
    var rotuloCampoImport = {
      nome: 'Nome',
      marca: 'Marca',
      modelo: 'Modelo',
      unidade: 'Unidade',
      peso_etiqueta: 'Peso',
      categoria: 'Categoria',
      subcategoria: 'Subcategoria',
      subcategoria_2: 'Subcategoria 2',
      subcategoria_3: 'Subcategoria 3',
      subcategoria_4: 'Subcategoria 4',
      codigo_barras: 'Código barras',
      codigo_fornecedor_manual: 'Cód. fornecedor manual',
      preco_custo: 'Preço custo',
      preco_venda: 'Preço venda',
      palavras_chave: 'Med palavras-chave',
      classes_vet: 'Med classes (slugs)',
      especies_vet: 'Med espécies (slugs)',
      delivery_ativo: 'Delivery ativo',
      delivery_titulo: 'Delivery título',
      delivery_descricao: 'Delivery descrição',
      delivery_ordem: 'Delivery ordem',
      delivery_destaque: 'Delivery destaque',
      delivery_estoque_negativo: 'Delivery estoque neg.',
      delivery_peso: 'Delivery peso',
      delivery_categoria: 'Delivery categoria',
      delivery_sub1: 'Delivery sub 1',
      delivery_sub2: 'Delivery sub 2',
      delivery_sub3: 'Delivery sub 3',
      delivery_sub4: 'Delivery sub 4',
      delivery_embalagens: 'Delivery embalagens',
      fornecedor_compra_1: 'Últ. fornecedor',
      fornecedor_compra_2: '2º fornecedor',
      fornecedor_compra_3: '3º fornecedor'
    };

    function fmtDataIso(iso) {
      if (!iso) return '—';
      try {
        var d = new Date(iso);
        if (isNaN(d.getTime())) return iso;
        return d.toLocaleString('pt-BR', { day: '2-digit', month: '2-digit', year: 'numeric', hour: '2-digit', minute: '2-digit' });
      } catch (e) { return iso; }
    }

    function abrirHistorico() {
      if (!modalHist || !backHist) return;
      modalHist.classList.remove('hidden');
      backHist.classList.remove('hidden');
      carregarHistoricoImport();
    }
    function fecharHistorico() {
      if (!modalHist || !backHist) return;
      modalHist.classList.add('hidden');
      backHist.classList.add('hidden');
    }

    function carregarHistoricoImport() {
      if (!elHistLista || !C.URL_IMPORT_HISTORICO) return;
      elHistLista.innerHTML = '<p class="text-slate-500 font-semibold">Carregando…</p>';
      fetch(C.URL_IMPORT_HISTORICO, { credentials: 'same-origin', headers: { 'Accept': 'application/json' } })
        .then(parseHttpJson)
        .then(function (x) {
          var lista = (x.j && x.j.historico) ? x.j.historico : [];
          renderHistoricoImport(lista);
        })
        .catch(function () {
          elHistLista.innerHTML = '<p class="text-red-700 font-semibold">Não foi possível carregar o histórico.</p>';
        });
    }

    function renderHistoricoImport(lista) {
      if (!elHistLista) return;
      if (!lista || !lista.length) {
        elHistLista.innerHTML = '<p class="text-slate-600 font-semibold">Nenhuma importação registrada ainda.</p>';
        return;
      }
      elHistLista.innerHTML = lista.map(function (h) {
        var statusCls = h.status === 'revertido' ? 'text-slate-500' : 'text-emerald-800';
        var statusTxt = h.status === 'revertido' ? 'Desfeita' : 'Aplicada';
        var arq = h.nome_arquivo ? (' · ' + escapeHtml(h.nome_arquivo)) : '';
        var resumoHtml = '';
        (h.resumo || []).slice(0, 5).forEach(function (r) {
          var linhas = (r.detalhes || []).map(function (d) {
            var rot = rotuloCampoImport[d.campo] || d.campo;
            return escapeHtml(rot) + ': ' + escapeHtml(String(d.de)) + ' → ' + escapeHtml(String(d.para));
          }).join('; ');
          resumoHtml += '<div class="text-xs text-slate-600 mt-1 pl-2 border-l-2 border-slate-200">' +
            escapeHtml(String(r.nome || r.id || '')) + (linhas ? ' — ' + linhas : '') + '</div>';
        });
        var btnRev = h.pode_reverter
          ? '<button type="button" class="cadastro-hist-reverter min-h-[44px] px-4 rounded-xl bg-amber-600 text-white font-black uppercase text-xs border-2 border-amber-800" data-id="' + h.id + '">Desfazer</button>'
          : '<span class="text-xs font-semibold text-slate-400">Desfeita em ' + escapeHtml(fmtDataIso(h.revertido_em)) + '</span>';
        return '<article class="rounded-xl border-2 border-slate-200 p-4 bg-white">' +
          '<div class="flex flex-wrap items-start justify-between gap-2">' +
          '<div><p class="font-black text-slate-900">' + escapeHtml(fmtDataIso(h.criado_em)) + arq + '</p>' +
          '<p class="text-xs font-semibold ' + statusCls + '">' + statusTxt + ' · ' + (h.n_produtos || 0) + ' produto(s) · ' + (h.usuario || '—') + '</p></div>' +
          btnRev + '</div>' + resumoHtml + '</article>';
      }).join('');

      elHistLista.querySelectorAll('.cadastro-hist-reverter').forEach(function (btn) {
        btn.addEventListener('click', function () {
          var hid = btn.getAttribute('data-id');
          if (!hid || !C.URL_IMPORT_REVERTER) return;
          if (!window.confirm('Desfazer esta importação? Os produtos voltam aos valores anteriores.')) return;
          btn.disabled = true;
          fetch(C.URL_IMPORT_REVERTER, {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrfTok(), 'Accept': 'application/json' },
            body: JSON.stringify({ historico_id: parseInt(hid, 10) })
          }).then(parseHttpJson).then(function (x) {
            if (!x.j || !x.j.ok) throw new Error((x.j && x.j.erro) || 'Falha ao desfazer');
            if (typeof alert !== 'undefined') {
              alert('Importação desfeita: ' + (x.j.revertidos || 0) + ' produto(s) restaurado(s).');
            }
            if (typeof carregar === 'function') carregar();
            carregarHistoricoImport();
          }).catch(function (e) {
            btn.disabled = false;
            if (typeof alert !== 'undefined') alert(e.message || 'Erro ao desfazer');
          });
        });
      });
    }

    if (btnHist) btnHist.addEventListener('click', abrirHistorico);
    if (btnHistFec) btnHistFec.addEventListener('click', fecharHistorico);
    if (backHist) backHist.addEventListener('click', function () {
      /* Fundo nao fecha — so X / FECHAR / Esc */
    });
  })();

  /** Excel estoque — botões Estoque ↓ / ↑ / Hist. estoque */
  (function initCadastroEstoquePlanilha() {
    if (CADASTRO_ERP_MODO === 'detalhe') return;
    var btnExp = document.getElementById('cadastro-btn-estoque-export');
    var btnImp = document.getElementById('cadastro-btn-estoque-import');
    var btnHist = document.getElementById('cadastro-btn-estoque-historico');
    if (!btnExp && !btnImp && !btnHist) return;

    function csrfTok() {
      return (U && U.csrf) ? U.csrf() : '';
    }

    function parseHttpJson(r) {
      return r.text().then(function (text) {
        var j = null;
        try {
          j = text ? JSON.parse(text) : null;
        } catch (e) {
          var msg = 'Resposta inválida do servidor';
          if (r.status === 502 || r.status === 504) {
            msg = 'Servidor demorou demais — aguarde ou tente de novo em instantes.';
          } else if (r.status === 404) {
            msg = 'Rota não encontrada — atualize a página (Ctrl+F5).';
          } else if (r.status === 403 || r.status === 401) {
            msg = 'Sessão expirada — faça login de novo.';
          } else if (text && text.indexOf('<html') >= 0) {
            msg = 'Erro no servidor (HTTP ' + r.status + '). Tente F5 ou login de novo.';
          }
          throw new Error(msg);
        }
        return { ok: r.ok, j: j };
      });
    }

    function resumoFiltrosAtivos() {
      var bits = [];
      var loja = fEstoqueLojaEl && fEstoqueLojaEl.value;
      var sinal = fEstoqueSinalEl && fEstoqueSinalEl.value;
      if (loja && loja !== 'total') bits.push('Loja: ' + (loja === 'centro' ? 'Centro' : 'Vila'));
      if (sinal === 'positivo') bits.push('Estoque: positivo');
      else if (sinal === 'negativo') bits.push('Estoque: negativo');
      else if (sinal === 'zero') bits.push('Estoque: zerado');
      ['marca', 'categoria', 'subcategoria', 'fornecedor', 'unidade', 'modelo'].forEach(function (k) {
        var vals = typeof cadastroMultiVals === 'function' ? cadastroMultiVals(k) : [];
        if (vals && vals.length) bits.push(k + ': ' + vals.slice(0, 3).join(', ') + (vals.length > 3 ? '…' : ''));
      });
      var q = (buscaEl && buscaEl.value) ? buscaEl.value.trim() : '';
      if (q) bits.push('Busca: «' + q + '»');
      if (ativosEl && !ativosEl.checked) bits.push('Inclui inativos');
      return bits;
    }

    // --- Export ---
    var modalExp = document.getElementById('cadastro-estoque-export-modal');
    var backExp = document.getElementById('cadastro-estoque-export-back');
    var elFiltros = document.getElementById('cadastro-estoque-export-filtros');
    var btnBaixar = document.getElementById('cadastro-estoque-export-baixar');
    var btnExpFec = document.getElementById('cadastro-estoque-export-fechar');

    function abrirExportEstoque() {
      if (!modalExp || !backExp) return;
      var bits = resumoFiltrosAtivos();
      if (elFiltros) {
        if (!bits.length) {
          elFiltros.innerHTML = '<p class="text-amber-800">Nenhum filtro ativo — vai baixar <strong>muitos</strong> produtos. Melhor filtrar na tela (ex.: estoque negativo) e Aplicar.</p>';
        } else {
          elFiltros.innerHTML = '<p class="font-black text-slate-900 mb-1">Filtros que vão na planilha:</p><ul class="list-disc pl-5 space-y-0.5">' +
            bits.map(function (b) { return '<li>' + escapeHtml(b) + '</li>'; }).join('') + '</ul>';
        }
      }
      modalExp.classList.remove('hidden');
      backExp.classList.remove('hidden');
    }
    function fecharExportEstoque() {
      if (!modalExp || !backExp) return;
      modalExp.classList.add('hidden');
      backExp.classList.add('hidden');
    }

    if (btnExp) btnExp.addEventListener('click', abrirExportEstoque);
    if (btnExpFec) btnExpFec.addEventListener('click', fecharExportEstoque);
    if (backExp) backExp.addEventListener('click', function () {
      /* Fundo nao fecha — so X / FECHAR / Esc */
    });
    if (btnBaixar && C.URL_ESTOQUE_EXPORT_XLSX) {
      btnBaixar.addEventListener('click', function () {
        var params = typeof cadastroQueryParams === 'function'
          ? cadastroQueryParams({ pagina: 1, porPagina: 1 })
          : new URLSearchParams();
        params.delete('pagina');
        params.delete('por_pagina');
        params.delete('limit');
        params.set('incluir_saldo', '1');
        var url = C.URL_ESTOQUE_EXPORT_XLSX + '?' + params.toString();
        btnBaixar.disabled = true;
        btnBaixar.textContent = 'Gerando…';
        fetch(url, { credentials: 'same-origin' })
          .then(function (r) {
            if (!r.ok) {
              return r.json().then(function (j) {
                throw new Error((j && j.erro) || ('Erro ' + r.status));
              }).catch(function (e) {
                if (e && e.message && e.message.indexOf('Erro') === 0) throw e;
                throw new Error('Falha ao gerar planilha (' + r.status + ').');
              });
            }
            var trunc = r.headers.get('X-Agro-Export-Truncado') === '1';
            var nRows = r.headers.get('X-Agro-Export-Rows') || '';
            return r.blob().then(function (blob) {
              return { blob: blob, trunc: trunc, nRows: nRows };
            });
          })
          .then(function (x) {
            var a = document.createElement('a');
            a.href = URL.createObjectURL(x.blob);
            a.download = 'Estoque_Produtos.xlsx';
            document.body.appendChild(a);
            a.click();
            setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 2000);
            fecharExportEstoque();
            var msg = 'Planilha baixada';
            if (x.nRows) msg += ' (' + x.nRows + ' produto(s))';
            if (x.trunc) msg += '. Atenção: lista truncada no limite do servidor.';
            if (typeof alert !== 'undefined') alert(msg + '.');
          })
          .catch(function (e) {
            if (typeof alert !== 'undefined') alert(e.message || 'Falha no download');
          })
          .finally(function () {
            btnBaixar.disabled = false;
            btnBaixar.textContent = 'Baixar Estoque';
          });
      });
    }

    // --- Import ---
    var modalImp = document.getElementById('cadastro-estoque-import-modal');
    var backImp = document.getElementById('cadastro-estoque-import-back');
    var inpArq = document.getElementById('cadastro-estoque-import-arquivo');
    var elResumo = document.getElementById('cadastro-estoque-import-resumo');
    var elErros = document.getElementById('cadastro-estoque-import-erros');
    var elPrev = document.getElementById('cadastro-estoque-import-preview');
    var btnPrev = document.getElementById('cadastro-estoque-import-previa');
    var btnApl = document.getElementById('cadastro-estoque-import-aplicar');
    var btnImpFec = document.getElementById('cadastro-estoque-import-fechar');
    var elProgWrap = document.getElementById('cadastro-estoque-import-progress-wrap');
    var elProgBar = document.getElementById('cadastro-estoque-import-progress-bar');
    var elProgPct = document.getElementById('cadastro-estoque-import-progress-pct');
    var elProgLabel = document.getElementById('cadastro-estoque-import-progress-label');
    var elProgDetail = document.getElementById('cadastro-estoque-import-progress-detail');
    var ultimaPreviaOk = false;
    var arquivoAtual = null;

    function abrirImportEstoque() {
      if (!modalImp || !backImp) return;
      modalImp.classList.remove('hidden');
      backImp.classList.remove('hidden');
    }
    function fecharImportEstoque() {
      if (!modalImp || !backImp) return;
      modalImp.classList.add('hidden');
      backImp.classList.add('hidden');
    }

    function limparImportUi() {
      ultimaPreviaOk = false;
      if (btnApl) btnApl.disabled = true;
      if (elResumo) { elResumo.classList.add('hidden'); elResumo.innerHTML = ''; }
      if (elErros) { elErros.classList.add('hidden'); elErros.innerHTML = ''; }
      if (elPrev) { elPrev.classList.add('hidden'); elPrev.innerHTML = ''; }
      if (elProgWrap) elProgWrap.classList.add('hidden');
    }

    function setProgress(pct, label, detail) {
      if (elProgWrap) elProgWrap.classList.remove('hidden');
      if (elProgBar) elProgBar.style.width = Math.max(0, Math.min(100, pct)) + '%';
      if (elProgPct) elProgPct.textContent = Math.round(pct) + '%';
      if (elProgLabel) elProgLabel.textContent = label || '';
      if (elProgDetail) elProgDetail.textContent = detail || '';
    }

    function renderPrevia(j) {
      ultimaPreviaOk = !!(j && j.n_alteracoes > 0);
      if (btnApl) btnApl.disabled = !ultimaPreviaOk;
      if (elResumo) {
        elResumo.classList.remove('hidden');
        elResumo.innerHTML =
          '<strong>' + (j.n_alteracoes || 0) + '</strong> produto(s) com ajuste · ' +
          '<strong>' + (j.n_ignoradas || 0) + '</strong> ignorado(s) · ' +
          '<strong class="' + ((j.n_erros || 0) ? 'text-red-700' : '') + '">' + (j.n_erros || 0) + '</strong> erro(s)';
      }
      if (elErros) {
        var errs = j.erros || [];
        if (errs.length) {
          elErros.classList.remove('hidden');
          elErros.innerHTML = errs.slice(0, 40).map(function (e) {
            return 'Linha ' + (e.linha || '?') + (e.id ? ' (' + escapeHtml(String(e.id)) + ')' : '') +
              ': ' + escapeHtml(String(e.erro || ''));
          }).join('<br>');
        } else {
          elErros.classList.add('hidden');
          elErros.innerHTML = '';
        }
      }
      if (elPrev) {
        var alts = j.alteracoes || [];
        if (alts.length) {
          elPrev.classList.remove('hidden');
          elPrev.innerHTML = '<table class="w-full text-left"><thead class="bg-slate-100 sticky top-0"><tr>' +
            '<th class="p-2">Produto</th><th class="p-2">Depósito</th><th class="p-2">De</th><th class="p-2">Para</th><th class="p-2">Δ</th></tr></thead><tbody>' +
            alts.slice(0, 80).map(function (a) {
              return (a.campos || []).map(function (c) {
                return '<tr class="border-t border-slate-100">' +
                  '<td class="p-2 font-semibold">' + escapeHtml(String(a.nome || a.id || '')) + '</td>' +
                  '<td class="p-2 uppercase">' + escapeHtml(String(c.campo || '')) + '</td>' +
                  '<td class="p-2 tabular-nums">' + escapeHtml(String(c.de)) + '</td>' +
                  '<td class="p-2 tabular-nums font-black">' + escapeHtml(String(c.para)) + '</td>' +
                  '<td class="p-2 tabular-nums">' + escapeHtml(String(c.delta)) + '</td></tr>';
              }).join('');
            }).join('') + '</tbody></table>';
        } else {
          elPrev.classList.add('hidden');
          elPrev.innerHTML = '';
        }
      }
    }

    function pollJob(jobId, onDone) {
      var url = C.URL_IMPORT_PREVIEW_STATUS + '?job=' + encodeURIComponent(jobId);
      var tries = 0;
      function tick() {
        tries += 1;
        fetch(url, { credentials: 'same-origin', headers: { 'Accept': 'application/json' } })
          .then(parseHttpJson)
          .then(function (x) {
            var j = x.j || {};
            if (!j.done) {
              var pct = Number(j.pct || 0);
              setProgress(30 + pct * 0.65, j.phase || 'Analisando…', j.total_linhas ? (j.total_linhas + ' linha(s)') : '');
              if (tries > 400) throw new Error('Demorou demais — tente de novo.');
              setTimeout(tick, 600);
              return;
            }
            if (!j.ok) throw new Error(j.erro || 'Falha na prévia');
            setProgress(100, 'Concluído', '');
            onDone(j);
          })
          .catch(function (e) {
            if (typeof alert !== 'undefined') alert(e.message || 'Erro');
            limparImportUi();
          });
      }
      tick();
    }

    function enviarPlanilha(url, onOk) {
      if (!inpArq || !inpArq.files || !inpArq.files[0]) {
        if (typeof alert !== 'undefined') alert('Escolha o arquivo da planilha.');
        return;
      }
      arquivoAtual = inpArq.files[0];
      var fd = new FormData();
      fd.append('arquivo', arquivoAtual);
      fd.append('nome_arquivo', arquivoAtual.name || '');
      setProgress(5, 'Enviando planilha…', arquivoAtual.name || '');
      fetch(url, {
        method: 'POST',
        credentials: 'same-origin',
        headers: { 'X-CSRFToken': csrfTok() },
        body: fd
      }).then(parseHttpJson).then(function (x) {
        var j = x.j || {};
        if (!x.ok || !j.ok) throw new Error((j && j.erro) || 'Falha');
        if (j.async && j.job_id) {
          setProgress(25, 'Processando no servidor…', '');
          pollJob(j.job_id, onOk);
          return;
        }
        setProgress(100, 'Concluído', '');
        onOk(j);
      }).catch(function (e) {
        if (typeof alert !== 'undefined') alert(e.message || 'Erro');
        limparImportUi();
      });
    }

    function rodarPrevia() {
      if (!C.URL_ESTOQUE_IMPORT_PREVIEW) return;
      limparImportUi();
      enviarPlanilha(C.URL_ESTOQUE_IMPORT_PREVIEW, renderPrevia);
    }

    if (btnImp) btnImp.addEventListener('click', function () {
      limparImportUi();
      abrirImportEstoque();
    });
    if (btnImpFec) btnImpFec.addEventListener('click', fecharImportEstoque);
    if (backImp) backImp.addEventListener('click', function () {
      /* Fundo nao fecha — so X / FECHAR / Esc */
    });
    if (inpArq) {
      inpArq.addEventListener('change', function () {
        limparImportUi();
        if (inpArq.files && inpArq.files[0]) rodarPrevia();
      });
    }
    if (btnPrev) btnPrev.addEventListener('click', function () {
      limparImportUi();
      rodarPrevia();
    });
    if (btnApl && C.URL_ESTOQUE_IMPORT_APLICAR) {
      btnApl.addEventListener('click', function () {
        function confirmar() {
          if (!window.confirm('Gravar ajustes de estoque da planilha no SisVale?')) return;
          enviarPlanilha(C.URL_ESTOQUE_IMPORT_APLICAR, function (j) {
            fecharImportEstoque();
            if (typeof alert !== 'undefined') {
              var msg = 'Ajustes gravados: ' + (j.gravados || 0) + ' produto(s).';
              if (j.historico_id) msg += ' Use «Hist. estoque» para desfazer se precisar.';
              alert(msg);
            }
            if (typeof carregar === 'function') carregar();
          });
        }
        if (ultimaPreviaOk) {
          confirmar();
          return;
        }
        enviarPlanilha(C.URL_ESTOQUE_IMPORT_PREVIEW, function (j) {
          renderPrevia(j);
          if (j.n_alteracoes > 0) confirmar();
        });
      });
    }

    // --- Histórico estoque ---
    var modalHist = document.getElementById('cadastro-estoque-hist-modal');
    var backHist = document.getElementById('cadastro-estoque-hist-back');
    var elHistLista = document.getElementById('cadastro-estoque-hist-lista');
    var btnHistFec = document.getElementById('cadastro-estoque-hist-fechar');

    function fmtDataIso(iso) {
      if (!iso) return '—';
      try {
        var d = new Date(iso);
        if (isNaN(d.getTime())) return iso;
        return d.toLocaleString('pt-BR', { day: '2-digit', month: '2-digit', year: 'numeric', hour: '2-digit', minute: '2-digit' });
      } catch (e) { return iso; }
    }

    function abrirHist() {
      if (!modalHist || !backHist) return;
      modalHist.classList.remove('hidden');
      backHist.classList.remove('hidden');
      carregarHist();
    }
    function fecharHist() {
      if (!modalHist || !backHist) return;
      modalHist.classList.add('hidden');
      backHist.classList.add('hidden');
    }

    function carregarHist() {
      if (!elHistLista || !C.URL_ESTOQUE_IMPORT_HISTORICO) return;
      elHistLista.innerHTML = '<p class="text-slate-500 font-semibold">Carregando…</p>';
      fetch(C.URL_ESTOQUE_IMPORT_HISTORICO, { credentials: 'same-origin', headers: { 'Accept': 'application/json' } })
        .then(parseHttpJson)
        .then(function (x) {
          renderHist((x.j && x.j.historico) ? x.j.historico : []);
        })
        .catch(function () {
          elHistLista.innerHTML = '<p class="text-red-700 font-semibold">Não foi possível carregar o histórico.</p>';
        });
    }

    function renderHist(lista) {
      if (!elHistLista) return;
      if (!lista || !lista.length) {
        elHistLista.innerHTML = '<p class="text-slate-600 font-semibold">Nenhuma importação de estoque ainda.</p>';
        return;
      }
      elHistLista.innerHTML = lista.map(function (h) {
        var statusCls = h.status === 'revertido' ? 'text-slate-500' : 'text-blue-800';
        var statusTxt = h.status === 'revertido' ? 'Desfeita' : 'Aplicada';
        var arq = h.nome_arquivo ? (' · ' + escapeHtml(h.nome_arquivo)) : '';
        var resumoHtml = '';
        (h.resumo || []).slice(0, 5).forEach(function (r) {
          var linhas = (r.detalhes || []).map(function (d) {
            return escapeHtml(String(d.campo || '')) + ': ' + escapeHtml(String(d.de)) + ' → ' + escapeHtml(String(d.para));
          }).join('; ');
          resumoHtml += '<div class="text-xs text-slate-600 mt-1 pl-2 border-l-2 border-slate-200">' +
            escapeHtml(String(r.nome || r.id || '')) + (linhas ? ' — ' + linhas : '') + '</div>';
        });
        var btnRev = h.pode_reverter
          ? '<button type="button" class="cadastro-estoque-hist-reverter min-h-[44px] px-4 rounded-xl bg-amber-600 text-white font-black uppercase text-xs border-2 border-amber-800" data-id="' + h.id + '">Desfazer</button>'
          : '<span class="text-xs font-semibold text-slate-400">Desfeita em ' + escapeHtml(fmtDataIso(h.revertido_em)) + '</span>';
        return '<article class="rounded-xl border-2 border-slate-200 p-4 bg-white">' +
          '<div class="flex flex-wrap items-start justify-between gap-2">' +
          '<div><p class="font-black text-slate-900">' + escapeHtml(fmtDataIso(h.criado_em)) + arq + '</p>' +
          '<p class="text-xs font-semibold ' + statusCls + '">' + statusTxt + ' · ' + (h.n_produtos || 0) + ' produto(s) · ' + (h.usuario || '—') + '</p></div>' +
          btnRev + '</div>' + resumoHtml + '</article>';
      }).join('');

      elHistLista.querySelectorAll('.cadastro-estoque-hist-reverter').forEach(function (btn) {
        btn.addEventListener('click', function () {
          var hid = btn.getAttribute('data-id');
          if (!hid || !C.URL_ESTOQUE_IMPORT_REVERTER) return;
          if (!window.confirm('Desfazer estes ajustes de estoque? O saldo volta ao valor anterior.')) return;
          btn.disabled = true;
          fetch(C.URL_ESTOQUE_IMPORT_REVERTER, {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrfTok(), 'Accept': 'application/json' },
            body: JSON.stringify({ historico_id: parseInt(hid, 10) })
          }).then(parseHttpJson).then(function (x) {
            if (!x.j || !x.j.ok) throw new Error((x.j && x.j.erro) || 'Falha ao desfazer');
            if (typeof alert !== 'undefined') {
              alert('Ajustes desfeitos: ' + (x.j.revertidos || 0) + ' produto(s).');
            }
            if (typeof carregar === 'function') carregar();
            carregarHist();
          }).catch(function (e) {
            btn.disabled = false;
            if (typeof alert !== 'undefined') alert(e.message || 'Erro ao desfazer');
          });
        });
      });
    }

    if (btnHist) btnHist.addEventListener('click', abrirHist);
    if (btnHistFec) btnHistFec.addEventListener('click', fecharHist);
    if (backHist) backHist.addEventListener('click', function () {
      /* Fundo nao fecha — so X / FECHAR / Esc */
    });
  })();
})();
