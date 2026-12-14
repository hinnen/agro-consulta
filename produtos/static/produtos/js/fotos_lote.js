(function () {
  var modal = document.getElementById('fotos-lote-modal');
  var abrirBtn = document.getElementById('cadastro-btn-fotos-lote');
  if (!modal || !abrirBtn) return;

  var categoriaEl = document.getElementById('fotos-lote-categoria');
  var contagemEl = document.getElementById('fotos-lote-contagem');
  var avisoEl = document.getElementById('fotos-lote-aviso');
  var listaEl = document.getElementById('fotos-lote-lista');
  var histEl = document.getElementById('fotos-lote-hist');
  var produtos = [];
  var loteId = null;
  var chaveGravar = '';
  var planilhaArquivo = null;

  function csrf() {
    var meta = document.querySelector('meta[name="csrfmiddlewaretoken"]');
    if (meta && meta.content) return meta.content;
    if (window.AgroCadastroErpLista && window.AgroCadastroErpLista.CSRF_TOKEN) {
      return window.AgroCadastroErpLista.CSRF_TOKEN;
    }
    return '';
  }

  function aviso(texto) {
    avisoEl.textContent = texto || '';
    avisoEl.classList.toggle('hidden', !texto);
  }

  function abrir() {
    modal.classList.remove('hidden');
    modal.classList.add('flex');
    categoriaEl.focus();
    carregarPainel(categoriaEl.value || '');
  }

  function fechar() {
    modal.classList.add('hidden');
    modal.classList.remove('flex');
    abrirBtn.focus();
  }

  function carregarPainel(categoria) {
    var url = '/api/produtos/cadastro/fotos-lote/painel/' + (categoria ? ('?categoria=' + encodeURIComponent(categoria)) : '');
    fetch(url, { credentials: 'same-origin' }).then(function (r) { return r.json(); }).then(function (data) {
      if (!data.ok) {
        aviso(data.erro || 'Fotos em lote está desligado.');
        return;
      }
      aviso('');
      var atual = categoriaEl.value;
      categoriaEl.innerHTML = '<option value="">Escolha a categoria</option>' + (data.categorias || []).map(function (c) {
        return '<option value="' + escapar(c) + '">' + escapar(c) + '</option>';
      }).join('');
      categoriaEl.value = data.categoria || atual || '';
      produtos = data.produtos || [];
      contagemEl.textContent = 'Com foto: ' + (data.com_foto || 0) + ' · Sem foto: ' + (data.sem_foto || 0);
    }).catch(function () { aviso('Não consegui abrir as categorias.'); });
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
      html += '<option value="' + escapar(p.id) + '"' + (String(p.id) === String(selecionado || '') ? ' selected' : '') + '>' + escapar(p.nome) + (p.marca ? ' · ' + escapar(p.marca) : '') + '</option>';
    });
    return html;
  }

  function mostrarItens(itens) {
    listaEl.innerHTML = '';
    (itens || []).forEach(function (item) {
      var linha = document.createElement('div');
      linha.className = 'fotos-lote-item';
      linha.dataset.id = String(item.id);
      var marcado = item.status === 'sugerido' && item.produto_id;
      linha.innerHTML =
        '<label><input type="checkbox" ' + (marcado ? 'checked' : '') + (item.produto_id ? '' : ' disabled') + '> Vai gravar</label>' +
        (item.miniatura ? '<img alt="" src="' + item.miniatura + '">' : '<img alt="" src="">') +
        '<div><strong>' + escapar(item.arquivo) + '</strong><div class="fotos-lote-motivo">' + escapar(item.motivo || '') + '</div>' +
        '<select>' + opcoes(item.produto_id) + '</select></div>';
      var sel = linha.querySelector('select');
      var chk = linha.querySelector('input');
      sel.addEventListener('change', function () {
        chk.disabled = !sel.value;
        chk.checked = !!sel.value && item.status === 'sugerido';
      });
      listaEl.appendChild(linha);
    });
  }

  function arquivosEscolhidos() {
    var fotos = [];
    Array.prototype.forEach.call(document.getElementById('fotos-lote-pasta').files || [], function (f) { fotos.push(f); });
    Array.prototype.forEach.call(document.getElementById('fotos-lote-fotos').files || [], function (f) { fotos.push(f); });
    return fotos;
  }

  function conferir() {
    if (!categoriaEl.value) { aviso('Escolha a categoria.'); return; }
    var fotos = arquivosEscolhidos();
    var zip = (document.getElementById('fotos-lote-zip').files || [])[0];
    if (!fotos.length && !zip) { aviso('Mande a pasta, as fotos ou o ZIP.'); return; }
    var fd = new FormData();
    fd.append('categoria', categoriaEl.value);
    fotos.forEach(function (f) { fd.append('fotos', f, f.name); });
    if (zip) fd.append('zip', zip, zip.name);
    if (planilhaArquivo) fd.append('planilha', planilhaArquivo, planilhaArquivo.name);
    aviso('Conferindo…');
    fetch('/api/produtos/cadastro/fotos-lote/receber/', {
      method: 'POST', credentials: 'same-origin', headers: { 'X-CSRFToken': csrf() }, body: fd
    }).then(function (r) { return r.json(); }).then(function (data) {
      if (!data.ok) { aviso(data.erro || 'Não conferi.'); return; }
      loteId = data.lote_id;
      chaveGravar = '';
      aviso('');
      mostrarItens(data.itens || []);
    }).catch(function () { aviso('Não conferi.'); });
  }

  function gravar() {
    if (!loteId) { aviso('Confira as fotos antes de gravar.'); return; }
    var itens = [];
    listaEl.querySelectorAll('.fotos-lote-item').forEach(function (linha) {
      var chk = linha.querySelector('input');
      var sel = linha.querySelector('select');
      if (!chk || !chk.checked || !sel || !sel.value) return;
      itens.push({ id: Number(linha.dataset.id), produto_id: sel.value });
    });
    if (!itens.length) { aviso('Marque quem vai receber a foto.'); return; }
    if (!chaveGravar) chaveGravar = String(Date.now()) + '-' + Math.random().toString(16).slice(2);
    aviso('Gravando…');
    fetch('/api/produtos/cadastro/fotos-lote/' + loteId + '/gravar/', {
      method: 'POST', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ chave: chaveGravar, itens: itens })
    }).then(function (r) { return r.json(); }).then(function (data) {
      if (!data.ok) { aviso(data.erro || 'Não gravei.'); return; }
      aviso('Gravou ' + (data.gravados || 0) + '. Ficou de fora: ' + (data.pulados || 0) + '.');
      carregarPainel(categoriaEl.value);
    }).catch(function () { aviso('Não gravei.'); });
  }

  function historico() {
    fetch('/api/produtos/cadastro/fotos-lote/historico/', { credentials: 'same-origin' })
      .then(function (r) { return r.json(); })
      .then(function (data) {
        histEl.classList.remove('hidden');
        histEl.innerHTML = '';
        (data.lotes || []).forEach(function (lote) {
          var linha = document.createElement('div');
          linha.innerHTML = '<strong>' + escapar(lote.categoria) + '</strong> · ' + escapar(lote.status) + ' · ' + (lote.gravados || 0);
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
              fetch('/api/produtos/cadastro/fotos-lote/' + lote.id + '/desfazer/', {
                method: 'POST', credentials: 'same-origin', headers: { 'X-CSRFToken': csrf() }
              }).then(function (r) { return r.json(); }).then(function (res) {
                aviso(res.ok ? ('Desfez ' + (res.desfeitos || 0) + '.') : (res.erro || 'Não desfez.'));
                historico();
              });
            });
            linha.appendChild(sim);
            linha.appendChild(nao);
            nao.addEventListener('click', function () { nao.hidden = true; sim.textContent = 'Desfazer só a inclusão'; });
          }
          histEl.appendChild(linha);
        });
        if (!(data.lotes || []).length) histEl.textContent = 'Nenhum lote ainda.';
      });
  }

  abrirBtn.addEventListener('click', abrir);
  document.getElementById('fotos-lote-fechar').addEventListener('click', fechar);
  document.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape' && !modal.classList.contains('hidden')) fechar();
  });
  categoriaEl.addEventListener('change', function () { carregarPainel(categoriaEl.value); });
  document.getElementById('fotos-lote-baixar').addEventListener('click', function () {
    if (!categoriaEl.value) { aviso('Escolha a categoria.'); return; }
    window.location.href = '/api/produtos/cadastro/fotos-lote/planilha/?categoria=' + encodeURIComponent(categoriaEl.value);
  });
  document.getElementById('fotos-lote-planilha').addEventListener('change', function () {
    planilhaArquivo = (this.files || [])[0] || null;
    aviso(planilhaArquivo ? 'Planilha pronta. Agora confira.' : '');
  });
  document.getElementById('fotos-lote-conferir').addEventListener('click', conferir);
  document.getElementById('fotos-lote-gravar').addEventListener('click', gravar);
  document.getElementById('fotos-lote-historico').addEventListener('click', historico);
})();
