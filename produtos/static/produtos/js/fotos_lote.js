(function () {
  var modal = document.getElementById('fotos-lote-modal');
  var abrirBtn = document.getElementById('cadastro-btn-fotos-lote');
  if (!modal || !abrirBtn) return;

  var categoriaEl = document.getElementById('fotos-lote-categoria');
  var contagemEl = document.getElementById('fotos-lote-contagem');
  var avisoEl = document.getElementById('fotos-lote-aviso');
  var resultadoEl = document.getElementById('fotos-lote-resultado');
  var gravarBtn = document.getElementById('fotos-lote-gravar');
  var conferirBtn = document.getElementById('fotos-lote-conferir');
  var listaEl = document.getElementById('fotos-lote-lista');
  var histEl = document.getElementById('fotos-lote-hist');
  var produtos = [];
  var loteId = null;
  var chaveGravar = '';
  var planilhaArquivo = null;
  var ocupado = false;
  var pedido = 0;
  var buscaTimers = Object.create(null);
  var modoSimplificado = true;

  function aplicarModoSimplificado(ativo) {
    modoSimplificado = !!ativo;
    document.querySelectorAll('.fotos-lote-fase-seguinte').forEach(function (el) {
      el.classList.toggle('hidden', modoSimplificado);
    });
    var ajudaPlanilha = document.getElementById('fotos-lote-ajuda-planilha');
    var ajudaManual = document.getElementById('fotos-lote-ajuda-manual');
    if (ajudaPlanilha) ajudaPlanilha.classList.toggle('hidden', modoSimplificado);
    if (ajudaManual) ajudaManual.classList.toggle('hidden', !modoSimplificado);
    if (modoSimplificado) {
      planilhaArquivo = null;
      var inpPlan = document.getElementById('fotos-lote-planilha');
      if (inpPlan) inpPlan.value = '';
      histEl.classList.add('hidden');
      histEl.innerHTML = '';
    }
  }

  function csrf() {
    var meta = document.querySelector('meta[name="csrfmiddlewaretoken"]');
    if (meta && meta.content) return meta.content;
    if (window.AgroCadastroErpLista && window.AgroCadastroErpLista.CSRF_TOKEN) {
      return window.AgroCadastroErpLista.CSRF_TOKEN;
    }
    return '';
  }

  function aviso(texto, tipo) {
    if (!texto) return;
    mostrarResultado(tipo || 'erro', '<p>' + escapar(texto) + '</p>');
  }

  function avisoBanner(texto) {
    if (!avisoEl) return;
    if (!texto) {
      avisoEl.textContent = '';
      avisoEl.classList.add('hidden');
      return;
    }
    avisoEl.textContent = texto;
    avisoEl.className = 'rounded-xl border-2 border-orange-600 bg-orange-50 px-3 py-2 text-sm font-bold text-slate-900';
    avisoEl.classList.remove('hidden');
  }

  function garantirPinGestao(fn) {
    if (typeof fn !== 'function') return;
    if (window.gmSspinGarantirOperador) {
      window.gmSspinGarantirOperador(fn, { titulo: 'PIN da Gestão' });
      return;
    }
    fn();
  }

  function nomeArquivo(f) {
    var bruto = (f && (f.webkitRelativePath || f.name)) || '';
    var partes = String(bruto).split(/[/\\]/);
    return partes[partes.length - 1] || (f && f.name) || 'foto';
  }

  function resumoConferencia(data) {
    var itens = data.itens || [];
    var prontas = 0;
    var ja = 0;
    var nao = 0;
    var mao = 0;
    var bloqueado = 0;
    itens.forEach(function (item) {
      if (item.motivo === 'Arquivo não veio') nao += 1;
      else if (item.status === 'ja_tem') ja += 1;
      else if (item.status === 'bloqueado') bloqueado += 1;
      else if (item.status === 'sugerido' && item.produto_id) prontas += 1;
      else mao += 1;
    });
    var partes = ['<p>Conferi ' + itens.length + (itens.length === 1 ? ' item.' : ' itens.') + '</p><ul>'];
    if (prontas) partes.push('<li>' + prontas + (prontas === 1 ? ' pronta' : ' prontas') + ' para gravar.</li>');
    if (ja) partes.push('<li>' + ja + (ja === 1 ? ' já tem foto e fica de fora.' : ' já têm foto e ficam de fora.') + '</li>');
    if (nao) partes.push('<li>' + nao + ' da planilha não acharam o arquivo.</li>');
    if (mao) partes.push('<li>' + mao + ' para conferir na mão.</li>');
    if (bloqueado) partes.push('<li>' + bloqueado + ' não deu para ler.</li>');
    if (data.ignorados) partes.push('<li>' + data.ignorados + ' arquivos não são JPG, PNG ou WEBP.</li>');
    partes.push('</ul>');
    return {
      tipo: (ja || nao || mao || bloqueado || data.ignorados) ? 'parcial' : 'ok',
      html: partes.join('')
    };
  }

  function mostrarResultado(tipo, html) {
    var estilo = {
      espera: 'rounded-xl border-2 border-slate-400 bg-slate-100 px-3 py-2 text-sm font-bold text-slate-900',
      ok: 'rounded-xl border-2 border-emerald-700 bg-emerald-50 px-3 py-2 text-sm font-bold text-slate-900',
      parcial: 'rounded-xl border-2 border-orange-600 bg-orange-50 px-3 py-2 text-sm font-bold text-slate-900',
      erro: 'rounded-xl border-2 border-orange-700 bg-orange-100 px-3 py-2 text-sm font-bold text-slate-900'
    };
    resultadoEl.className = estilo[tipo] || estilo.erro;
    resultadoEl.innerHTML = html;
    resultadoEl.classList.remove('hidden');
  }

  function nomeDoProduto(pid, vindo) {
    if (vindo) return String(vindo);
    var achou = produtos.filter(function (p) { return String(p.id) === String(pid || ''); })[0];
    return achou ? achou.nome : '';
  }

  function textoGravacao(data) {
    var gravados = data.itens_gravados || [];
    var pulados = data.itens_pulados || [];
    var partes = [];
    if (data.repetido) partes.push('<p>Já estava gravado.</p>');
    if (gravados.length) {
      partes.push('<p>Gravou ' + gravados.length + (gravados.length === 1 ? ' foto.' : ' fotos.') + '</p><ul>');
      gravados.forEach(function (item) {
        var nome = nomeDoProduto(item.produto_id, item.produto);
        var texto = nome ? (nome + ' — ' + (item.arquivo || '')) : (item.arquivo || 'Foto');
        partes.push('<li>' + escapar(texto) + '</li>');
      });
      partes.push('</ul>');
    } else if (!data.repetido) {
      partes.push('<p>Não gravei nenhuma foto.</p>');
    }
    if (pulados.length) {
      partes.push('<p>Ficou de fora:</p><ul>');
      pulados.forEach(function (item) {
        var texto = item.arquivo || nomeDoProduto(item.produto_id, item.produto) || 'Foto';
        if (item.motivo) texto += ' — ' + item.motivo;
        partes.push('<li>' + escapar(texto) + '</li>');
      });
      partes.push('</ul>');
    }
    return partes.join('');
  }

  function marcarLinhas(lista, texto) {
    (lista || []).forEach(function (item) {
      var linha = listaEl.querySelector('.fotos-lote-item[data-id="' + String(item.id) + '"]');
      if (!linha) return;
      var mot = linha.querySelector('.fotos-lote-motivo');
      if (mot) mot.textContent = texto || item.motivo || '';
      var chk = linha.querySelector('input');
      if (chk) { chk.checked = false; chk.disabled = true; }
    });
  }

  function painelModalAberto() {
    return modal && !modal.classList.contains('hidden');
  }

  function limparGestaoLocalSeExistir() {
    if (typeof window.gmSspinLimparGestaoLocal === 'function') {
      try { window.gmSspinLimparGestaoLocal(); } catch (eClr) {}
    }
  }

  function mostrarModalPainel() {
    modal.classList.remove('hidden');
    modal.classList.add('flex');
    categoriaEl.focus();
  }

  function abrir() {
    resultadoEl.classList.add('hidden');
    avisoBanner('');
    mostrarModalPainel();
    carregarPainel(categoriaEl.value || '');
  }

  function fechar() {
    modal.classList.add('hidden');
    modal.classList.remove('flex');
    abrirBtn.focus();
  }

  function aplicarPainel(data, categoria) {
    var atual = categoria;
    var cats = data.categorias || [];
    categoriaEl.innerHTML = '<option value="">Escolha a categoria</option>' + cats.map(function (c) {
      return '<option value="' + escapar(c) + '">' + escapar(c) + '</option>';
    }).join('');
    categoriaEl.value = data.categoria || atual || '';
    produtos = data.produtos || [];
    contagemEl.textContent = 'Com foto: ' + (data.com_foto || 0) + ' · Sem foto: ' + (data.sem_foto || 0);
    aplicarModoSimplificado(data.modo_simplificado !== false);
    avisoBanner('');
    if (!cats.length) {
      avisoBanner('Nenhuma categoria no cadastro. Confira produtos ativos com categoria preenchida.');
    } else if (data.catalogo_grava_postgres === false || data.ligado === false) {
      avisoBanner('Lista ok neste PC. Gravar fotos no lote precisa do catálogo Agro (agro_pg) na configuração.');
    }
  }

  function carregarPainel(categoria) {
    var url = '/api/produtos/cadastro/fotos-lote/painel/' + (categoria ? ('?categoria=' + encodeURIComponent(categoria)) : '');
    fetch(url, { credentials: 'same-origin' })
      .then(function (r) {
        return r.json().then(function (data) {
          return { status: r.status, data: data };
        }).catch(function () {
          return { status: r.status, data: { ok: false, erro: 'Resposta inválida do servidor.' } };
        });
      })
      .then(function (res) {
        var data = res.data || {};
        if (!data.ok) {
          var msg = data.erro || (res.status === 403 ? 'Sem permissão. Entre de novo ou peça ao administrador.' : 'Não consegui carregar as categorias.');
          mostrarResultado('erro', '<p>' + escapar(msg) + '</p>');
          return;
        }
        aplicarPainel(data, categoria);
      })
      .catch(function () {
        mostrarResultado('erro', '<p>Não consegui abrir as categorias. Veja se está logado e atualize a página (Ctrl+F5).</p>');
      });
  }

  function escapar(texto) {
    return String(texto || '').replace(/[&<>"']/g, function (ch) {
      return ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[ch];
    });
  }

  function opcoes(selecionado) {
    var html = '<option value="">Conferir na mão</option>';
    produtos.forEach(function (p) {
      if (p.tem_foto && String(p.id) !== String(selecionado || '')) return;
      html += '<option value="' + escapar(p.id) + '"' + (String(p.id) === String(selecionado || '') ? ' selected' : '') + '>' + escapar(p.nome) + (p.marca ? ' · ' + escapar(p.marca) : '') + (p.codigo ? ' · GM ' + escapar(p.codigo) : '') + (p.codigo_barras ? ' · EAN ' + escapar(p.codigo_barras) : '') + '</option>';
    });
    return html;
  }

  function produtoDaCategoria(id) {
    return produtos.filter(function (p) { return String(p.id) === String(id || ''); })[0] || null;
  }

  function rotuloProduto(p) {
    if (!p) return '';
    var codigoGm = p.codigo_nfe || p.codigo_gm || p.codigo;
    return [p.nome, p.marca, codigoGm ? 'GM ' + codigoGm : '', p.codigo_barras ? 'EAN ' + p.codigo_barras : '', p.categoria ? 'Categoria ' + p.categoria : '']
      .filter(Boolean).join(' · ');
  }

  function normalizarBuscaCompacta(texto) {
    return String(texto || '')
      .normalize('NFD')
      .replace(/[\u0300-\u036f]/g, '')
      .toLowerCase()
      .replace(/[^a-z0-9]/g, '');
  }

  function variantesBuscaCompacta(query) {
    var compacto = normalizarBuscaCompacta(query);
    if (!/^[a-z]{5,}$/.test(compacto)) return [];
    var cortes = [Math.round(compacto.length * 0.6), Math.round(compacto.length * 0.4)];
    var vistos = Object.create(null);
    return cortes.map(function (corte) {
      return compacto.slice(0, corte) + ' ' + compacto.slice(corte);
    }).filter(function (variante, index) {
      var corte = cortes[index];
      if (corte < 3 || compacto.length - corte < 2 || vistos[variante]) return false;
      vistos[variante] = true;
      return true;
    });
  }

  function produtoBateBuscaCompacta(row, query) {
    var campos = [
      row && row.nome, row && row.marca, row && row.codigo,
      row && row.codigo_nfe, row && row.codigo_barras, row && row.busca_texto
    ];
    if (row && Array.isArray(row.index_codigos)) campos = campos.concat(row.index_codigos);
    return normalizarBuscaCompacta(campos.join(' ')).indexOf(normalizarBuscaCompacta(query)) >= 0;
  }

  function buscarNoMotor(query, controller) {
    return fetch(
      '/api/produtos/cadastro/fotos-lote/buscar/?q=' + encodeURIComponent(query) + '&limit=300',
      {
        credentials: 'same-origin',
        signal: controller ? controller.signal : undefined
      }
    ).then(function (r) {
      return r.json().then(function (data) {
        if (!r.ok || (data && data.erro) || data.ok === false) {
          throw new Error((data && data.erro) || 'Falha na busca.');
        }
        return data;
      });
    });
  }

  function refinarResultadosBusca(rows, query) {
    if (!rows || !rows.length || /\s/.test(query) || query.length < 4) return rows || [];
    var filtrado = rows.filter(function (row) {
      return produtoBateBuscaCompacta(row, query);
    });
    return filtrado.length ? filtrado : rows;
  }

  function buscarNoMotorComPalavrasCompactadas(query, controller) {
    return buscarNoMotor(query, controller).then(function (data) {
      return refinarResultadosBusca(data.produtos || [], query);
    });
  }

  function produtoTemFotoNaCategoria(id) {
    var p = produtoDaCategoria(id);
    return p ? !!p.tem_foto : false;
  }

  function mostrarResultadosBusca(linha, rows) {
    var seletor = linha.querySelector('.fotos-lote-resultados');
    var status = linha.querySelector('.fotos-lote-busca-status');
    var atual = String(linha.dataset.produtoId || '');
    var ids = Object.create(null);
    var produtosBusca = Object.create(null);
    var html = '<option value="">Escolha um resultado</option>';
    var total = 0;
    (rows || []).forEach(function (row) {
      var id = String(row && (row.id || row.Id || row._id) || '').trim();
      var p = produtoDaCategoria(id);
      if (!id || (produtoTemFotoNaCategoria(id) && id !== atual) || ids[id]) return;
      ids[id] = true;
      produtosBusca[id] = row;
      html += '<option value="' + escapar(id) + '">' + escapar(rotuloProduto(row)) + '</option>';
      total += 1;
    });
    seletor._fotosLoteProdutos = produtosBusca;
    seletor.innerHTML = html;
    seletor.value = '';
    seletor.hidden = total === 0;
    status.textContent = total
      ? total + (total === 1 ? ' produto encontrado no catálogo.' : ' produtos encontrados no catálogo.') + ' A categoria do lote não limita a busca. Use Tab e as setas para escolher.'
      : 'Nenhum produto encontrado no catálogo. A categoria do lote não limita a busca.';
  }

  function buscarProdutosDaLinha(linha) {
    var campo = linha.querySelector('.fotos-lote-busca');
    var status = linha.querySelector('.fotos-lote-busca-status');
    var seletor = linha.querySelector('.fotos-lote-resultados');
    var query = String(campo.value || '').trim();
    var id = String(linha.dataset.id || '');
    linha.dataset.buscaSeq = String((Number(linha.dataset.buscaSeq) || 0) + 1);
    var seq = linha.dataset.buscaSeq;
    clearTimeout(buscaTimers[id]);
    if (linha._fotosBuscaController) linha._fotosBuscaController.abort();
    seletor.hidden = true;
    if (!query || query.length < 2 || (/^\d+$/.test(query) && query.length < 4)) {
      status.textContent = query ? 'Digite 2 letras ou 4 números para buscar.' : 'Busque por nome, GM, EAN ou código.';
      return;
    }
    status.textContent = 'Buscando no catálogo…';
    buscaTimers[id] = setTimeout(function () {
      var controller = typeof AbortController !== 'undefined' ? new AbortController() : null;
      linha._fotosBuscaController = controller;
      buscarNoMotorComPalavrasCompactadas(query, controller).then(function (rows) {
        if (linha.dataset.buscaSeq !== seq) return;
        mostrarResultadosBusca(linha, rows);
      }).catch(function (err) {
        if (err && err.name === 'AbortError') return;
        if (linha.dataset.buscaSeq !== seq) return;
        seletor.hidden = true;
        status.textContent = 'Busca indisponível. Use a lista manual logo abaixo.';
        var listaManual = linha.querySelector('.fotos-lote-manual');
        if (listaManual) listaManual.open = true;
      });
    }, 220);
  }

  function vincularProduto(linha, produtoId, seletor, produtoBusca) {
    if (!produtoId || !loteId) return;
    var chk = linha.querySelector('input[type="checkbox"]');
    var detalhe = linha.querySelector('.fotos-lote-detalhe');
    var vinculado = linha.querySelector('.fotos-lote-vinculado');
    var anterior = String(linha.dataset.produtoId || '');
    chk.checked = false;
    chk.disabled = true;
    seletor.disabled = true;
    chaveGravar = '';
    gravarBtn.disabled = true;
    var confirma = document.getElementById('fotos-lote-confirma');
    if (confirma) confirma.checked = false;
    fetch('/api/produtos/cadastro/fotos-lote/' + loteId + '/escolher/', {
      method: 'POST', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ item_id: Number(linha.dataset.id), produto_id: produtoId })
    }).then(function (r) { return r.json(); }).then(function (data) {
      if (!data || data.ok === false) throw new Error((data && data.erro) || 'Não consegui escolher esse produto.');
      var item = data.item || {};
      linha.dataset.produtoId = String(item.produto_id || produtoId);
      chk.disabled = false;
      if (detalhe) detalhe.textContent = detalheItem(item);
      if (vinculado) vinculado.textContent = 'Vinculado: ' + (item.produto_nome || rotuloProduto(produtoBusca) || rotuloProduto(produtoDaCategoria(produtoId)));
      var buscaStatus = linha.querySelector('.fotos-lote-busca-status');
      if (buscaStatus) buscaStatus.textContent = 'Produto vinculado a esta foto.';
      seletor.value = String(item.produto_id || produtoId);
      var manual = linha.querySelector('.fotos-lote-manual-selecao');
      if (manual && manual.dataset.carregada) manual.value = String(item.produto_id || produtoId);
    }).catch(function (err) {
      if (seletor) seletor.value = (seletor.classList.contains('fotos-lote-manual-selecao') && anterior) ? anterior : '';
      chk.disabled = !anterior;
      aviso((err && err.message) || 'Não consegui escolher esse produto.');
    }).then(function () {
      seletor.disabled = false;
    });
  }

  function limparPrevia() {
    pedido += 1;
    loteId = null;
    chaveGravar = '';
    listaEl.innerHTML = '';
    gravarBtn.disabled = true;
    var confirma = document.getElementById('fotos-lote-confirma');
    if (confirma) confirma.checked = false;
  }

  function detalheItem(item) {
    var partes = [];
    if (item.produto_nome) partes.push(item.produto_nome);
    if (item.marca) partes.push(item.marca);
    if (item.codigo) partes.push('GM ' + item.codigo);
    if (item.ean) partes.push('EAN ' + item.ean);
    if (item.peso) partes.push(item.peso);
    if (item.unidade) partes.push(item.unidade);
    if (item.categoria) partes.push(item.categoria);
    if (item.situacao_galeria) partes.push(item.situacao_galeria);
    return partes.join(' · ');
  }

  function mostrarItens(itens) {
    listaEl.innerHTML = '';
    (itens || []).forEach(function (item) {
      var linha = document.createElement('div');
      linha.className = 'fotos-lote-item';
      linha.dataset.id = String(item.id);
      linha.dataset.status = item.status || '';
      linha.dataset.produtoId = String(item.produto_id || '');
      var buscaId = 'fotos-lote-busca-' + String(item.id);
      var resultadosId = 'fotos-lote-resultados-' + String(item.id);
      var manualId = 'fotos-lote-manual-' + String(item.id);
      linha.innerHTML =
        '<label><input type="checkbox"' + (item.produto_id ? '' : ' disabled') + '> Vai gravar</label>' +
        (item.miniatura
          ? '<img alt="Miniatura" src="' + item.miniatura + '">'
          : '<span class="fotos-lote-sem-previa" role="img" aria-label="Sem prévia">—</span>') +
        '<div><strong>' + escapar(item.arquivo) + '</strong><div class="fotos-lote-motivo">' + escapar(item.motivo || '') + '</div>' +
        '<div class="fotos-lote-detalhe">' + escapar(detalheItem(item)) + '</div>' +
        '<div class="fotos-lote-vinculado" aria-live="polite">' + (item.produto_id ? 'Vinculado: ' + escapar(nomeDoProduto(item.produto_id, item.produto_nome)) : 'Sem produto vinculado.') + '</div>' +
        '<label class="sr-only" for="' + escapar(buscaId) + '">Buscar produto para ' + escapar(item.arquivo) + '</label>' +
        '<input id="' + escapar(buscaId) + '" class="fotos-lote-busca" type="search" autocomplete="off" placeholder="Nome, GM, EAN ou código" aria-controls="' + escapar(resultadosId) + '">' +
        '<p class="fotos-lote-busca-status" aria-live="polite">Busque por nome, GM, EAN ou código.</p>' +
        '<label class="sr-only" for="' + escapar(resultadosId) + '">Resultados da busca para ' + escapar(item.arquivo) + '</label>' +
        '<select id="' + escapar(resultadosId) + '" class="fotos-lote-resultados" hidden><option value="">Escolha um resultado</option></select>' +
        '<details class="fotos-lote-manual"><summary>Lista manual desta categoria</summary>' +
        '<label class="sr-only" for="' + escapar(manualId) + '">Escolher manualmente para ' + escapar(item.arquivo) + '</label>' +
        '<select id="' + escapar(manualId) + '" class="fotos-lote-manual-selecao"></select></details></div>';
      var chk = linha.querySelector('input');
      var img = linha.querySelector('img');
      var campoBusca = linha.querySelector('.fotos-lote-busca');
      var resultados = linha.querySelector('.fotos-lote-resultados');
      var manual = linha.querySelector('.fotos-lote-manual-selecao');
      var detalhesManual = linha.querySelector('.fotos-lote-manual');
      function carregarListaManual() {
        if (manual.dataset.carregada) return;
        manual.innerHTML = opcoes(linha.dataset.produtoId);
        manual.dataset.carregada = '1';
      }
      detalhesManual.addEventListener('toggle', function () {
        if (detalhesManual.open) carregarListaManual();
      });
      campoBusca.addEventListener('input', function () {
        buscarProdutosDaLinha(linha);
      });
      resultados.addEventListener('change', function () {
        var id = String(resultados.value || '');
        var produtoBusca = resultados._fotosLoteProdutos && resultados._fotosLoteProdutos[id];
        vincularProduto(linha, id, resultados, produtoBusca);
      });
      manual.addEventListener('change', function () { vincularProduto(linha, manual.value, manual); });
      chk.addEventListener('change', function () {
        chaveGravar = '';
        gravarBtn.disabled = true;
      });
      if (img && img.tagName === 'IMG' && img.src) {
        img.addEventListener('click', function () {
          var aberto = document.getElementById('fotos-lote-zoom');
          if (!aberto) return;
          aberto.querySelector('img').src = img.src;
          aberto.classList.remove('hidden');
        });
      }
      listaEl.appendChild(linha);
    });
    gravarBtn.disabled = true;
  }

  function arquivosEscolhidos() {
    var fotos = [];
    Array.prototype.forEach.call(document.getElementById('fotos-lote-pasta').files || [], function (f) { fotos.push(f); });
    Array.prototype.forEach.call(document.getElementById('fotos-lote-fotos').files || [], function (f) { fotos.push(f); });
    return fotos;
  }

  function conferirAgora() {
    if (ocupado) return;
    if (!categoriaEl.value) { aviso('Escolha a categoria.'); return; }
    var fotos = arquivosEscolhidos();
    var zip = (document.getElementById('fotos-lote-zip').files || [])[0];
    if (!fotos.length && !zip) { aviso('Mande a pasta, as fotos ou o ZIP.'); return; }
    ocupado = true;
    var rotulo = conferirBtn.textContent;
    conferirBtn.disabled = true;
    conferirBtn.textContent = 'Conferindo…';
    gravarBtn.disabled = true;
    aviso('Conferindo…', 'espera');
    var fd = new FormData();
    fd.append('categoria', categoriaEl.value);
    fotos.forEach(function (f) { fd.append('fotos', f, nomeArquivo(f)); });
    if (zip) fd.append('zip', zip, zip.name);
    if (!modoSimplificado && planilhaArquivo) fd.append('planilha', planilhaArquivo, planilhaArquivo.name);
    var este = ++pedido;
    fetch('/api/produtos/cadastro/fotos-lote/receber/', {
      method: 'POST', credentials: 'same-origin', headers: { 'X-CSRFToken': csrf() }, body: fd
    }).then(function (r) { return r.text(); }).then(function (txt) {
      if (este !== pedido) return;
      var data = null;
      try { data = JSON.parse(txt); } catch (e) { data = null; }
      if (!data || data.ok === false) {
        aviso((data && data.erro) || 'Não conferi.');
        return;
      }
      loteId = data.lote_id;
      chaveGravar = '';
      mostrarItens(data.itens || []);
      var resumo = resumoConferencia(data);
      mostrarResultado(resumo.tipo, resumo.html);
    }).catch(function () { aviso('Não conferi. A ligação falhou.'); })
      .then(function () {
        ocupado = false;
        conferirBtn.disabled = false;
        conferirBtn.textContent = rotulo;
        gravarBtn.disabled = true;
      });
  }

  function conferir() {
    garantirPinGestao(conferirAgora);
  }

  function gravarAgora() {
    if (ocupado || gravarBtn.disabled) return;
    var confirma = document.getElementById('fotos-lote-confirma');
    if (!confirma || !confirma.checked) {
      mostrarResultado('erro', '<p>Confira a lista e marque a confirmação final.</p>');
      return;
    }
    if (!loteId) { mostrarResultado('erro', '<p>Confira as fotos antes de gravar.</p>'); return; }
    var itens = [];
    listaEl.querySelectorAll('.fotos-lote-item').forEach(function (linha) {
      var chk = linha.querySelector('input');
      var produtoId = String(linha.dataset.produtoId || '');
      if (!chk || !chk.checked || !produtoId) return;
      itens.push({ id: Number(linha.dataset.id), produto_id: produtoId });
    });
    if (!itens.length) { mostrarResultado('erro', '<p>Marque quem vai receber a foto.</p>'); return; }
    if (!chaveGravar) chaveGravar = String(Date.now()) + '-' + Math.random().toString(16).slice(2);
    ocupado = true;
    var rotulo = gravarBtn.textContent;
    conferirBtn.disabled = true;
    gravarBtn.disabled = true;
    gravarBtn.setAttribute('aria-busy', 'true');
    gravarBtn.textContent = 'Gravando…';
    mostrarResultado('espera', '<p>Gravando…</p>');
    fetch('/api/produtos/cadastro/fotos-lote/' + loteId + '/gravar/', {
      method: 'POST', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ chave: chaveGravar, itens: itens })
    }).then(function (r) { return r.text(); }).then(function (txt) {
      var data = null;
      try { data = JSON.parse(txt); } catch (e) { data = null; }
      if (!data || data.ok === false) {
        mostrarResultado('erro', '<p>Não gravei. ' + escapar((data && data.erro) || 'Tente de novo.') + '</p>');
        return;
      }
      var pulados = data.itens_pulados || [];
      mostrarResultado((data.gravados && !pulados.length) ? 'ok' : 'parcial', textoGravacao(data));
      marcarLinhas(data.itens_gravados, 'Gravou');
      marcarLinhas(pulados, '');
      carregarPainel(categoriaEl.value);
    }).catch(function () {
      mostrarResultado('erro', '<p>Não gravei. A ligação falhou. Atualize a página antes de gravar de novo.</p>');
    }).then(function () {
      ocupado = false;
      conferirBtn.disabled = false;
      gravarBtn.disabled = false;
      gravarBtn.removeAttribute('aria-busy');
      gravarBtn.textContent = rotulo;
    });
  }

  function gravar() {
    garantirPinGestao(gravarAgora);
  }

  function historico(silencioso) {
    if (!silencioso) aviso('Abrindo o histórico…', 'espera');
    fetch('/api/produtos/cadastro/fotos-lote/historico/', { credentials: 'same-origin' })
      .then(function (r) { return r.json(); })
      .then(function (data) {
        if (!data.ok) { aviso(data.erro || 'Não abri o histórico.'); return; }
        histEl.classList.remove('hidden');
        histEl.innerHTML = '';
        var rotuloStatus = { gravado: 'Gravado', parcial: 'Gravou uma parte', desfeito: 'Desfeito', recebeu: 'Conferido' };
        (data.lotes || []).forEach(function (lote) {
          var linha = document.createElement('div');
          linha.innerHTML = '<strong>' + escapar(lote.categoria) + '</strong> · ' + escapar(rotuloStatus[lote.status] || lote.status) + ' · ' + (lote.gravados || 0);
          if (lote.status === 'gravado' || lote.status === 'parcial') {
            var sim = document.createElement('button');
            sim.type = 'button';
            sim.className = 'min-h-[2.75rem] px-4 rounded-xl bg-slate-700 text-white text-xs font-black uppercase';
            sim.textContent = 'Desfazer só a inclusão';
            var nao = document.createElement('button');
            nao.type = 'button';
            nao.className = 'min-h-[2.75rem] px-4 rounded-xl border-2 border-slate-300 bg-white text-xs font-black uppercase text-slate-800';
            nao.textContent = 'Não';
            nao.hidden = true;
            sim.addEventListener('click', function () {
              if (nao.hidden) {
                nao.hidden = false;
                sim.textContent = 'Sim, desfazer';
                sim.className = 'min-h-[2.75rem] px-4 rounded-xl bg-emerald-600 text-white text-xs font-black uppercase border-2 border-emerald-800';
                return;
              }
              if (ocupado) return;
              ocupado = true;
              sim.disabled = true;
              fetch('/api/produtos/cadastro/fotos-lote/' + lote.id + '/desfazer/', {
                method: 'POST', credentials: 'same-origin', headers: { 'X-CSRFToken': csrf() }
              }).then(function (r) { return r.json(); }).then(function (res) {
                if (!res.ok) aviso(res.erro || 'Não desfez.');
                else if (res.repetido) aviso('Já estava desfeito.', 'ok');
                else aviso('Desfez ' + (res.desfeitos || 0) + '. Manteve ' + (res.mantidos || 0) + '.', res.mantidos ? 'parcial' : 'ok');
                historico(true);
              }).catch(function () { aviso('Não desfez. A ligação falhou.'); })
                .then(function () { ocupado = false; sim.disabled = false; });
            });
            linha.appendChild(sim);
            linha.appendChild(nao);
            nao.addEventListener('click', function () { nao.hidden = true; sim.textContent = 'Desfazer só a inclusão'; });
          }
          histEl.appendChild(linha);
        });
        if (!(data.lotes || []).length) {
          histEl.textContent = 'Nenhum lote ainda.';
          if (!silencioso) aviso('Nenhum lote ainda.', 'ok');
        } else if (!silencioso) {
          aviso('Histórico aberto.', 'ok');
        }
      }).catch(function () { aviso('Não abri o histórico.'); });
  }

  window.addEventListener('gm-sspin-operador', function () {
    if (!painelModalAberto()) return;
    carregarPainel(categoriaEl.value || '');
  });

  abrirBtn.addEventListener('click', abrir);
  document.getElementById('fotos-lote-fechar').addEventListener('click', fechar);
  document.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape' && !modal.classList.contains('hidden')) fechar();
  });
  categoriaEl.addEventListener('change', function () { limparPrevia(); carregarPainel(categoriaEl.value); });
  var btnBaixar = document.getElementById('fotos-lote-baixar');
  if (btnBaixar) {
    btnBaixar.addEventListener('click', function () {
      if (modoSimplificado) return;
      if (!categoriaEl.value) { aviso('Escolha a categoria.'); return; }
      window.location.href = '/api/produtos/cadastro/fotos-lote/planilha/?categoria=' + encodeURIComponent(categoriaEl.value);
    });
  }
  var inpPlanilha = document.getElementById('fotos-lote-planilha');
  if (inpPlanilha) {
    inpPlanilha.addEventListener('change', function () {
      if (modoSimplificado) {
        this.value = '';
        return;
      }
      planilhaArquivo = (this.files || [])[0] || null;
      limparPrevia();
      aviso(planilhaArquivo ? 'Planilha pronta. Agora confira.' : 'Planilha retirada.', 'ok');
    });
  }
  ['fotos-lote-pasta', 'fotos-lote-fotos', 'fotos-lote-zip'].forEach(function (id) {
    var el = document.getElementById(id);
    if (!el) return;
    el.addEventListener('change', function () { limparPrevia(); });
  });
  var confirmaEl = document.getElementById('fotos-lote-confirma');
  if (confirmaEl) {
    confirmaEl.addEventListener('change', function () {
      gravarBtn.disabled = !confirmaEl.checked || !loteId;
    });
  }
  document.getElementById('fotos-lote-conferir').addEventListener('click', conferir);
  document.getElementById('fotos-lote-gravar').addEventListener('click', gravar);
  var btnHist = document.getElementById('fotos-lote-historico');
  if (btnHist) {
    btnHist.addEventListener('click', function () {
      if (modoSimplificado) return;
      historico(false);
    });
  }
  aplicarModoSimplificado(true);
})();
