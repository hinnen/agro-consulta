/**
 * Atendimento WhatsApp — filas Centro / Vila / espera.
 */
(function () {
  'use strict';

  var pintarFigsSalvas = function () {};
  var TAB_KEY = 'agro_wa_loja_tab';
  var loja = 'todas';
  var separarLojas = false;
  try {
    var tabSalva = localStorage.getItem(TAB_KEY);
    if (tabSalva === 'arquivadas' || tabSalva === 'todas') loja = tabSalva;
  } catch (e) {}
  var convId = 0;
  var convNota = '';
  var convNotaEm = '';
  var convVip = false;
  var convLoja = '';
  var afterId = 0;
  var lastSeenIn = 0;
  var lastUnread = -1;
  var notifyOk = false;
  var fecharGavetaFig = function () {};
  var vistoNaoLidasCel = null;
  var ultimaTrocaCel = {};
  var AVISO_FOLGA_MS = 50 * 60 * 1000;
  var AVISO_KEY = 'agro_wa_cel_aviso_v1';
  /** Loja do PC só para o som. A fila visível é sempre compartilhada. */
  var AREA_PC_KEY = 'agro_wa_pc_area_v1';
  var ESPERA_AVISO_KEY = 'agro_wa_pc_espera_aviso_v1';
  /**
   * Intervalo do som Esperando:
   * - Ensaio (prova): 15 s via window.__WA_ENSAIO_ESPERA_BIP_MS.
   * - Loja / merge: 5 min (padrão). Nunca deixar 15 s na loja.
   */
  var ESPERA_BIP_MS =
    (function () {
      try {
        /* Só honra flag de ensaio (template com zap_ensaio_pc). Loja = 5 min. */
        var ensaioMs = Number(window.__WA_ENSAIO_ESPERA_BIP_MS || 0);
        if (ensaioMs >= 5000 && ensaioMs <= 120000) return ensaioMs;
      } catch (e) {}
      return 5 * 60 * 1000;
    })();
  var lastEsperando = -1;
  var esperandoVisual = 0;
  var modoHorario = '';
  var servidorFila = false;
  var atencaoMin = 5, apoioMin = 10;
  var esperaBipTimer = 0;
  var esperaPiscaTimer = 0;
  var tituloBaseWa = '';
  var faviconBaseHref = '';
  var ehCel = !!(document.body && document.body.classList.contains('wa-cel'));
  /** hora | espera | nova — sempre começa em horário ao abrir a tela. */
  var filtroLista = 'hora';
  var selModo = false;
  var selMap = {};
  var statusCache = [];
  var stAutorIdx = 0;
  var stItemIdx = 0;
  var convTel = '';
  var convNome = '';
  var convFoto = '';
  var convArquivada = false;
  var ST_VISTOS_KEY = 'agro_wa_status_vistos_v1';
  var listaCache = [];
  var recursosWa = {};
  var audioTextoId = 0;
  var girosAudio = {};
  var pedidosAudioSeq = {};
  var pedidosAudioVivos = {};
  var FALHA_AUDIO = 'Não deu pra transcrever. Tenta de novo mais tarde.';
  var respostasProntas = '';
  var xferAvisarCliente = true;
  var dlgResolve = null;
  var replyToId = 0;
  var replyToTxt = '';
  var convMsgRev = 0;
  /* Array literal — .split('') parte emoji em surrogates e vira � na tela. */
  var EMOJIS_WA = [
    '😀', '😁', '😂', '🤣', '😊', '😍', '😘', '🥰', '😎', '😢', '😭', '😡',
    '👍', '👎', '❤️', '🔥', '🙏', '👏', '✅', '🎉', '🇧🇷', '🤍', '😮', '🤔',
  ];
  var reactMsgId = 0;

  function telaCel(chat) {
    if (!ehCel) return;
    document.body.classList.toggle('is-chat', !!chat);
  }

  function csrf() {
    var inp = document.querySelector('[name=csrfmiddlewaretoken]');
    if (inp && inp.value) return inp.value;
    var m = document.cookie.match(/csrftoken=([^;]+)/);
    return m ? decodeURIComponent(m[1]) : '';
  }

  function $(id) {
    return document.getElementById(id);
  }

  function marcarAtalho(qual) {
    var bConv = $('wa-btn-conversas');
    var bBot = $('wa-btn-bot');
    var bRep = $('wa-btn-reportar');
    if (bConv) bConv.classList.toggle('is-on', qual === 'conversas');
    if (bBot) bBot.classList.toggle('is-on', qual === 'ajustes');
    if (bRep) bRep.classList.toggle('is-on', qual === 'reportar');
  }
  function mostrarPainelBot(on) {
    var app = $('wa-app');
    var painel = $('wa-painel-bot');
    if (!app || !painel) return;
    app.classList.toggle('hidden', !!on);
    painel.classList.toggle('hidden', !on);
    marcarAtalho(on ? 'ajustes' : 'conversas');
    window.requestAnimationFrame(function () {
      if (typeof ajustarModoResumo === 'function') ajustarModoResumo();
    });
  }
  var botJsPedido = false;
  function garantirBotJs() {
    if (botJsPedido || document.getElementById('wa-bot-js')) return;
    var b = $('wa-btn-bot');
    var src = b && b.getAttribute('data-bot-js');
    if (!src) return;
    botJsPedido = true;
    var s = document.createElement('script');
    s.id = 'wa-bot-js';
    s.src = src;
    document.body.appendChild(s);
  }
  var btnAbrirBot = $('wa-btn-bot');
  if (btnAbrirBot && $('wa-painel-bot')) {
    btnAbrirBot.addEventListener('click', function (ev) {
      ev.preventDefault();
      garantirBotJs();
      mostrarPainelBot(true);
    });
  }
  var btnConversas = $('wa-btn-conversas');
  if (btnConversas) {
    btnConversas.addEventListener('click', function () {
      mostrarPainelBot(false);
    });
  }
  var btnVoltarLista = document.getElementById('wa-voltar-conversas');
  if (btnVoltarLista && $('wa-painel-bot')) {
    btnVoltarLista.addEventListener('click', function (ev) {
      ev.preventDefault();
      mostrarPainelBot(false);
    });
  }
  var btnReportar = $('wa-btn-reportar');
  if (btnReportar) {
    btnReportar.addEventListener('click', function () {
      marcarAtalho('reportar');
      try {
        if (window.AgroBugReport && typeof window.AgroBugReport.open === 'function') {
          window.AgroBugReport.open();
          return;
        }
      } catch (_) {}
      try {
        window.postMessage({ type: 'agro-bug-report-open' }, window.location.origin);
      } catch (_) {}
    });
  }
  if (document.body && window.MutationObserver) {
    try {
      new MutationObserver(function () {
        var aberto = !!document.getElementById('agro-bug-report-root');
        var rep = $('wa-btn-reportar');
        if (!rep) return;
        if (aberto) {
          marcarAtalho('reportar');
          return;
        }
        if (!rep.classList.contains('is-on')) return;
        var painel = $('wa-painel-bot');
        marcarAtalho(painel && !painel.classList.contains('hidden') ? 'ajustes' : 'conversas');
      }).observe(document.body, { childList: true });
    } catch (_) {}
  }

  function lerAvisoCel() {
    var pad = { ligado: true, som: 'curto', soPrimeira: true, mudos: {} };
    try {
      var j = JSON.parse(localStorage.getItem(AVISO_KEY) || '');
      if (!j || typeof j !== 'object') return pad;
      pad.ligado = j.ligado !== false;
      pad.som = j.som === 'longo' || j.som === 'mudo' ? j.som : 'curto';
      pad.soPrimeira = j.soPrimeira !== false;
      pad.mudos = j.mudos && typeof j.mudos === 'object' ? j.mudos : {};
    } catch (e) {}
    return pad;
  }

  function gravarAvisoCel(p) {
    try {
      localStorage.setItem(AVISO_KEY, JSON.stringify(p));
    } catch (e) {}
  }

  function tocarTom(freq, ms, quando) {
    try {
      var ctx = new (window.AudioContext || window.webkitAudioContext)();
      var o = ctx.createOscillator();
      var g = ctx.createGain();
      o.type = 'sine';
      o.frequency.value = freq;
      g.gain.value = 0.06;
      o.connect(g);
      g.connect(ctx.destination);
      var t0 = ctx.currentTime + (quando || 0);
      o.start(t0);
      o.stop(t0 + ms / 1000);
      setTimeout(function () {
        try { ctx.close(); } catch (e2) {}
      }, (quando || 0) * 1000 + ms + 40);
    } catch (e) {}
  }

  function beep() {
    tocarTom(880, 140, 0);
  }

  function tocarSomAviso(tipo) {
    if (tipo === 'mudo') return;
    if (tipo === 'longo') {
      tocarTom(660, 160, 0);
      tocarTom(880, 180, 0.2);
      return;
    }
    beep();
  }

  /**
   * Lembrete Esperando = MP3 do Renan (window.__WA_ESPERA_SOM_URL).
   * Sem sine 350 Hz. Chrome exige 1º clique (pointerdown) antes do play.
   * Cada toque usa um Audio() novo + blob pré-carregado (evita elemento travado).
   */
  var esperaSomBlobUrl = '';
  var esperaSomPreloadOk = false;
  var esperaAudioLiberado = false;
  var esperaSomUnlockBound = false;
  var esperaAudioAtual = null;
  var ESPERA_SOM_VOL_PADRAO = 0.22;

  function urlEsperaSom() {
    try {
      var u = String(window.__WA_ESPERA_SOM_URL || '').trim();
      if (u) return u;
    } catch (e) {}
    return '/static/produtos/sounds/espera-lembrete.mp3';
  }

  function srcEsperaSom() {
    return esperaSomBlobUrl || urlEsperaSom();
  }

  function volEsperaSom() {
    var p = lerEsperaAviso();
    var v = typeof p.vol === 'number' ? p.vol : ESPERA_SOM_VOL_PADRAO;
    if (!(v >= 0) || !(v <= 1)) v = ESPERA_SOM_VOL_PADRAO;
    return v;
  }

  function pintarDicaSomEspera(mostrar) {
    if (ehCel) return;
    var el = $('wa-espera-som-dica');
    if (!el) return;
    el.classList.toggle('hidden', !mostrar);
  }

  /** Para o MP3 em andamento (mudo / fim da fila / evita sobrepor o próximo tick). */
  function pararMp3Espera() {
    var a = esperaAudioAtual;
    esperaAudioAtual = null;
    if (!a) return;
    try {
      a.pause();
    } catch (ePause) {}
    try {
      a.currentTime = 0;
    } catch (eSeek) {}
    try {
      a.removeAttribute('src');
      a.load();
    } catch (eSrc) {}
  }

  function prepararEsperaSom() {
    if (ehCel) return;
    var url = urlEsperaSom();
    try {
      fetch(url, { credentials: 'same-origin', cache: 'force-cache' })
        .then(function (r) {
          if (!r || !r.ok) throw new Error('http');
          return r.blob();
        })
        .then(function (blob) {
          if (!blob || !blob.size) throw new Error('empty');
          if (esperaSomBlobUrl) {
            try {
              URL.revokeObjectURL(esperaSomBlobUrl);
            } catch (eRev) {}
          }
          esperaSomBlobUrl = URL.createObjectURL(blob);
          esperaSomPreloadOk = true;
        })
        .catch(function () {
          /* Mantém URL estática; play() ainda pode funcionar. */
          esperaSomPreloadOk = false;
        });
    } catch (eFetch) {}
  }

  function tocarMp3Espera() {
    if (ehCel) return;
    if (lerEsperaAviso().mudo) {
      pararMp3Espera();
      return;
    }
    if (!esperaAudioLiberado) {
      pintarDicaSomEspera(true);
      amarrarUnlockSomEspera();
      return;
    }
    /* Sempre para o anterior: Sans ~11 s vs tick 15 s não pode empilhar. */
    pararMp3Espera();
    try {
      var a = new Audio(srcEsperaSom());
      a.preload = 'auto';
      a.volume = volEsperaSom();
      try {
        a.playsInline = true;
      } catch (ePi) {}
      esperaAudioAtual = a;
      a.addEventListener('ended', function () {
        if (esperaAudioAtual === a) esperaAudioAtual = null;
      });
      var p = a.play();
      if (p && typeof p.catch === 'function') {
        p.catch(function (err) {
          if (esperaAudioAtual === a) esperaAudioAtual = null;
          var nome = err && err.name ? String(err.name) : '';
          if (nome === 'NotAllowedError') {
            esperaAudioLiberado = false;
            pintarDicaSomEspera(true);
            amarrarUnlockSomEspera();
            pintarCtrlEspera();
          }
          /* Sem fallback 350 Hz — se o MP3 falhar, silêncio + dica. */
        });
      }
    } catch (ePlay) {
      esperaAudioAtual = null;
    }
  }

  function reiniciarTimerBipEspera() {
    if (ehCel || lastEsperando <= 0) return;
    if (esperaBipTimer) {
      window.clearInterval(esperaBipTimer);
      esperaBipTimer = 0;
    }
    esperaBipTimer = window.setInterval(function () {
      if (lastEsperando <= 0) {
        pararBipEspera();
        return;
      }
      /* Não corta o Sans no meio: espera terminar (ou tick anterior já parou). */
      try {
        if (esperaAudioAtual && !esperaAudioAtual.paused && !esperaAudioAtual.ended) return;
      } catch (eBusy) {}
      bipEsperando();
    }, ESPERA_BIP_MS);
  }

  function liberarSomEsperaPorGesto() {
    if (ehCel) return;
    var ja = esperaAudioLiberado;
    esperaAudioLiberado = true;
    pintarDicaSomEspera(false);
    pintarCtrlEspera();
    if (ja) return;
    if (!lerEsperaAviso().mudo && lastEsperando > 0) {
      tocarMp3Espera();
      /* Timer pode ter armado enquanto o som estava bloqueado — realinha a partir deste toque. */
      reiniciarTimerBipEspera();
    }
  }

  /** Reativa fila: toca agora (gesto do clique) e realinha o tick. */
  function reativarSomEsperaAgora() {
    if (ehCel) return;
    esperaAudioLiberado = true;
    pintarDicaSomEspera(false);
    pintarCtrlEspera();
    if (lastEsperando > 0) {
      tocarMp3Espera();
      reiniciarTimerBipEspera();
    }
  }

  function amarrarUnlockSomEspera() {
    if (ehCel || esperaSomUnlockBound) return;
    esperaSomUnlockBound = true;
    var once = function () {
      liberarSomEsperaPorGesto();
      document.removeEventListener('pointerdown', once, true);
      document.removeEventListener('keydown', once, true);
      document.removeEventListener('touchstart', once, true);
      esperaSomUnlockBound = false;
    };
    document.addEventListener('pointerdown', once, true);
    document.addEventListener('keydown', once, true);
    document.addEventListener('touchstart', once, true);
  }

  function bipEsperando() {
    tocarMp3Espera();
  }

  function lerAreaPc() {
    /* Celular não tem seletor Loja: mostra Todas (Centro+Vila). PC: padrão Centro. */
    if (ehCel) return 'todas';
    try {
      var raw = localStorage.getItem(AREA_PC_KEY);
      if (raw == null || raw === '') return 'centro';
      var a = String(raw).toLowerCase();
      if (a === 'centro' || a === 'vila' || a === 'todas') return a;
    } catch (e) {}
    return 'centro';
  }

  function gravarAreaPc(a) {
    if (ehCel) return 'todas';
    var v = a === 'vila' || a === 'todas' ? a : 'centro';
    try {
      localStorage.setItem(AREA_PC_KEY, v);
    } catch (e) {}
    return v;
  }

  function lerEsperaAviso() {
    var p = { mudo: false, vol: ESPERA_SOM_VOL_PADRAO };
    try {
      var j = JSON.parse(localStorage.getItem(ESPERA_AVISO_KEY) || '');
      if (j && typeof j === 'object') {
        p.mudo = !!j.mudo;
        if (typeof j.vol === 'number' && j.vol >= 0 && j.vol <= 1) p.vol = j.vol;
      }
    } catch (e) {}
    return p;
  }

  function gravarEsperaAviso(p) {
    var vol = ESPERA_SOM_VOL_PADRAO;
    if (p && typeof p.vol === 'number' && p.vol >= 0 && p.vol <= 1) vol = p.vol;
    try {
      localStorage.setItem(
        ESPERA_AVISO_KEY,
        JSON.stringify({ mudo: !!(p && p.mudo), vol: vol })
      );
    } catch (e) {}
  }

  function totEsperandoArea(esp) {
    esp = esp || {};
    var area = separarLojas ? lerAreaPc() : 'todas';
    if (area === 'centro') return Number(esp.alerta_centro ?? esp.centro) || 0;
    if (area === 'vila') return Number(esp.alerta_vila ?? esp.vila) || 0;
    return parseInt(esp.todas || 0, 10) || 0;
  }

  function aplicarBadgeIcone(nEsp) {
    try {
      if (navigator.setAppBadge) {
        if (nEsp > 0) navigator.setAppBadge(nEsp);
        else if (navigator.clearAppBadge) navigator.clearAppBadge();
      }
    } catch (eBadge) {}
  }

  function garantirTituloBase() {
    if (!tituloBaseWa) {
      try {
        tituloBaseWa = String(document.title || 'Zap loja').replace(/^\(\d+\)\s*/, '').replace(/^⚠\s*\d+\s*·\s*/, '');
      } catch (e) {
        tituloBaseWa = 'Zap loja';
      }
    }
    return tituloBaseWa;
  }

  function faviconLinks() {
    return Array.prototype.slice.call(
      document.querySelectorAll('link[rel="icon"], link[rel="shortcut icon"]')
    );
  }

  function garantirFaviconBase() {
    if (faviconBaseHref) return faviconBaseHref;
    var links = faviconLinks();
    if (links.length) faviconBaseHref = links[0].getAttribute('href') || '';
    return faviconBaseHref;
  }

  function faviconAlertaDataUrl() {
    try {
      var c = document.createElement('canvas');
      c.width = 32;
      c.height = 32;
      var g = c.getContext('2d');
      if (!g) return '';
      g.fillStyle = '#ea580c';
      g.beginPath();
      g.arc(16, 16, 14, 0, Math.PI * 2);
      g.fill();
      g.fillStyle = '#fff';
      g.font = 'bold 18px sans-serif';
      g.textAlign = 'center';
      g.textBaseline = 'middle';
      g.fillText('!', 16, 17);
      return c.toDataURL('image/png');
    } catch (e) {
      return '';
    }
  }

  function setFaviconHref(href) {
    if (!href) return;
    faviconLinks().forEach(function (el) {
      el.setAttribute('href', href);
    });
  }

  function pararPiscaEspera() {
    if (esperaPiscaTimer) {
      window.clearInterval(esperaPiscaTimer);
      esperaPiscaTimer = 0;
    }
    try {
      document.title = garantirTituloBase();
    } catch (e) {}
    var base = garantirFaviconBase();
    if (base) setFaviconHref(base);
    document.querySelectorAll('[data-badge="espera"]').forEach(function (el) {
      el.classList.remove('wa-badge-pisca');
    });
  }

  function syncPiscaEspera(nEsp) {
    if (ehCel) return;
    if (nEsp <= 0) {
      pararPiscaEspera();
      return;
    }
    garantirTituloBase();
    garantirFaviconBase();
    /* Classe no contador da aba Esperando — CSS .wa-badge-pisca (pílula laranja). */
    document.querySelectorAll('[data-badge="espera"]').forEach(function (el) {
      el.classList.add('wa-badge-pisca');
      el.classList.remove('is-zero');
    });
    if (esperaPiscaTimer) return;
    var liga = true;
    var alertaIco = faviconAlertaDataUrl();
    esperaPiscaTimer = window.setInterval(function () {
      var n = esperandoVisual;
      if (n <= 0) {
        pararPiscaEspera();
        return;
      }
      liga = !liga;
      try {
        document.title = liga ? '⚠ ' + n + ' · ' + garantirTituloBase() : garantirTituloBase();
      } catch (eT) {}
      if (alertaIco && faviconBaseHref) {
        setFaviconHref(liga ? alertaIco : faviconBaseHref);
      }
    }, 1200);
  }

  function pararBipEspera() {
    if (esperaBipTimer) {
      window.clearInterval(esperaBipTimer);
      esperaBipTimer = 0;
    }
    pararMp3Espera();
  }

  function syncBipEspera(nEsp) {
    if (ehCel) {
      pararBipEspera();
      return;
    }
    if (nEsp <= 0) {
      pararBipEspera();
      return;
    }
    if (esperaBipTimer) return;
    /* Não toca no boot (autoplay bloqueia). Espera 1º clique; timer já arma. */
    if (esperaAudioLiberado) bipEsperando();
    else {
      pintarDicaSomEspera(true);
      amarrarUnlockSomEspera();
    }
    reiniciarTimerBipEspera();
  }

  function pintarCtrlEspera() {
    if (ehCel) return;
    var areaEl = $('wa-area-pc');
    if (areaEl) {
      areaEl.value = separarLojas ? lerAreaPc() : 'todas';
      areaEl.disabled = !separarLojas;
    }
    var prefs = lerEsperaAviso();
    var mudo = !!prefs.mudo;
    var vol = typeof prefs.vol === 'number' ? prefs.vol : ESPERA_SOM_VOL_PADRAO;
    var pct = Math.round(vol * 100);
    var intervaloTxt =
      ESPERA_BIP_MS < 60 * 1000
        ? Math.round(ESPERA_BIP_MS / 1000) + ' s (ensaio)'
        : '5 min';
    var precisaLiberar = !esperaAudioLiberado && !mudo && !(esperandoVisual > 0 && lastEsperando === 0);
    var card = $('wa-espera-som-card');
    if (card) {
      card.classList.toggle('is-mudo', mudo);
      card.classList.toggle('is-ok', !mudo && esperaAudioLiberado);
      card.classList.toggle('is-bloqueado', precisaLiberar);
    }
    var btn = $('wa-espera-mudo');
    if (btn) {
      btn.textContent = mudo ? 'Ativar som' : 'Silenciar';
      btn.title = mudo
        ? 'Ativar som de A responder (a cada ' + intervaloTxt + ')'
        : 'Silenciar som de A responder (a cada ' + intervaloTxt + ')';
      if (!mudo && esperandoVisual > 0 && lastEsperando === 0) {
        btn.title = 'Lembrete pausado fora do expediente. Clique para silenciar também no expediente.';
      }
      btn.setAttribute('aria-pressed', mudo ? 'true' : 'false');
      btn.classList.toggle('is-mudo', mudo);
    }
    var btnLib = $('wa-espera-liberar');
    if (btnLib) {
      btnLib.classList.toggle('hidden', !precisaLiberar);
      btnLib.disabled = mudo;
    }
    var range = $('wa-espera-vol');
    if (range && String(range.value) !== String(pct)) {
      range.value = String(pct);
      range.setAttribute('aria-valuenow', String(pct));
    }
    var pctEl = $('wa-espera-vol-pct');
    if (pctEl) pctEl.textContent = pct + '%';
    if (precisaLiberar && lastEsperando > 0) {
      pintarDicaSomEspera(true);
      amarrarUnlockSomEspera();
    } else if (esperaAudioLiberado || mudo || lastEsperando <= 0) {
      pintarDicaSomEspera(false);
    }
  }

  function aplicarEsperandoUi(esp) {
    servidorFila = Number.isFinite(esp.alerta_centro);
    var nEsp = totEsperandoArea(esp);
    esperandoVisual = nEsp;
    var areaSom = separarLojas ? lerAreaPc() : 'todas';
    var comSom = esp['som_' + areaSom];
    lastEsperando = Number.isFinite(comSom) ? comSom : nEsp;
    /* Badge PWA também no celular; bip/pisca/mudo ficam só no computador. */
    aplicarBadgeIcone(Number(esp.todas) || 0);
    if (ehCel) return;
    syncBipEspera(lastEsperando);
    syncPiscaEspera(nEsp);
    pintarCtrlEspera();
  }

  function grupoFila(c, area) {
    if (c.espera_seg >= apoioMin * 60) return 0;
    if (area === 'todas') return 1;
    // O Centro continua responsável por quem ainda não escolheu loja.
    return (c.loja === 'vila' ? 'vila' : 'centro') === area ? 1 : 2;
  }

  function tempoFila(seg) {
    var min = Math.floor(seg / 60);
    if (min < 1) return '< 1 min';
    if (min < 60) return min + ' min';
    var h = Math.floor(min / 60);
    if (h >= 24) return Math.floor(h / 24) + ' d ' + (h % 24) + ' h';
    return h + ' h' + (min % 60 ? ' ' + min % 60 + ' min' : '');
  }

  function tituloFila(grupo, area) {
    if (!grupo) return 'Precisa de apoio · ' + apoioMin + ' min ou mais';
    if (area === 'todas') return 'Centro e Vila';
    if (grupo === 1) return area === 'vila' ? 'Minha loja · Vila' : 'Minha loja · Centro';
    return area === 'vila' ? 'Outra loja · Centro' : 'Outra loja · Vila';
  }

  var abaEquipe = Date.now().toString(36) + Math.random().toString(36).slice(2);
  var ultimoAvisoEquipe = 0, ultimoCidEquipe = 0;
  function avisarDigitacao() {
    if (!servidorFila || !convId || convArquivada || !this.value.trim()) return;
    if (ultimoCidEquipe === convId && Date.now() - ultimoAvisoEquipe < 4000) return;
    ultimoCidEquipe = convId;
    ultimoAvisoEquipe = Date.now();
    fetchJson('/api/atendimento-whatsapp/digitacao/', {
      method: 'POST', timeoutMs: 3000,
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ conversa_id: convId, aba: abaEquipe }),
    }).catch(function () {});
  }

  function outroAtendente(sinal) {
    if (!sinal || sinal.aba === abaEquipe || sinal.ate * 1000 <= Date.now()) return '';
    return nomeCurtoOperador(sinal.nome) + ' digitando…';
  }

  var timerEquipe;
  function mostrarEquipe(sinal) {
    var aviso = $('wa-equipe');
    if (!aviso) return;
    clearTimeout(timerEquipe);
    aviso.textContent = outroAtendente(sinal);
    aviso.hidden = !aviso.textContent;
    if (!aviso.hidden) timerEquipe = setTimeout(function () { mostrarEquipe(null); }, sinal.ate * 1000 - Date.now());
  }

  function pedirAviso() {
    try {
      if (!window.Notification || Notification.permission !== 'default') return;
      Notification.requestPermission().then(function (p) {
        notifyOk = p === 'granted';
      });
    } catch (e) {}
  }

  function mostrarAvisoSistema(titulo, corpo, conv) {
    var payload = {
      tipo: 'aviso',
      title: titulo || 'Zap loja',
      body: corpo || 'Mensagem nova',
      conv: conv || '',
    };
    try {
      if (navigator.serviceWorker && navigator.serviceWorker.controller) {
        navigator.serviceWorker.controller.postMessage(payload);
        return;
      }
    } catch (e) {}
    if (window.Notification && Notification.permission === 'granted') {
      try {
        new Notification(payload.title, { body: payload.body, silent: true });
      } catch (e2) {}
    }
  }

  function avisarNova(qtd, titulo) {
    beep();
    if (document.hidden && window.Notification && Notification.permission === 'granted') {
      mostrarAvisoSistema(titulo || 'WhatsApp loja', qtd > 1 ? qtd + ' mensagens novas' : 'Mensagem nova', '');
    }
  }

  function conversaMuda(id) {
    return !!lerAvisoCel().mudos[String(id)];
  }

  function alternarMudoConversa(id) {
    if (!id) return;
    var p = lerAvisoCel();
    var k = String(id);
    if (p.mudos[k]) delete p.mudos[k];
    else p.mudos[k] = 1;
    gravarAvisoCel(p);
    pintarBotaoMudo();
  }

  function pintarBotaoMudo() {
    var b = $('wa-cel-mudo');
    if (!b) return;
    if (!convId) {
      b.classList.add('hidden');
      return;
    }
    b.classList.remove('hidden');
    var mudo = conversaMuda(convId);
    b.textContent = mudo ? 'Som' : 'Silenciar';
    b.title = mudo ? 'Voltar a avisar esta conversa' : 'Não avisar esta conversa';
  }

  function avisarPelasConversas(rows) {
    if (!ehCel) return;
    var mapa = {};
    (rows || []).forEach(function (c) {
      if (!c || !c.id) return;
      mapa[String(c.id)] = parseInt(c.nao_lidas || 0, 10) || 0;
    });
    if (!vistoNaoLidasCel) {
      vistoNaoLidasCel = mapa;
      var semente = Date.now();
      Object.keys(mapa).forEach(function (id) {
        if (mapa[id] > 0) ultimaTrocaCel[id] = semente;
      });
      return;
    }
    var prefs = lerAvisoCel();
    var avisos = [];
    var agoraMs = Date.now();
    if (prefs.ligado) {
      Object.keys(mapa).forEach(function (id) {
        var antes = vistoNaoLidasCel[id] || 0;
        var agora = mapa[id];
        if (agora <= antes) return;
        var ultimo = ultimaTrocaCel[id] || 0;
        ultimaTrocaCel[id] = agoraMs;
        if (prefs.mudos[id]) return;
        if (Number(id) === Number(convId)) {
          try {
            if (!document.hidden && document.visibilityState === 'visible') return;
          } catch (eVis) {}
        }
        var folga = !ultimo || agoraMs - ultimo >= AVISO_FOLGA_MS;
        if (prefs.soPrimeira && antes > 0 && !folga) return;
        var nome = 'Conversa';
        (rows || []).forEach(function (c) {
          if (String(c.id) === id) nome = nomeExibicao(c);
        });
        avisos.push({ id: id, nome: nome, qtd: agora - antes });
      });
    }
    vistoNaoLidasCel = mapa;
    if (!avisos.length) return;
    tocarSomAviso(prefs.som);
    var titulo = avisos.length === 1 ? avisos[0].nome : 'Zap loja';
    var corpo =
      avisos.length === 1
        ? avisos[0].qtd > 1
          ? avisos[0].qtd + ' mensagens novas'
          : 'Mensagem nova'
        : avisos.length + ' conversas com mensagem nova';
    var escondido = false;
    try {
      escondido = !!document.hidden || (document.visibilityState && document.visibilityState !== 'visible');
    } catch (eH) {}
    if (escondido) mostrarAvisoSistema(titulo, corpo, avisos.length === 1 ? avisos[0].id : '');
  }

  function nomeExibicao(c) {
    var nome = String((c && c.nome) || '').trim();
    var tel = String((c && (c.telefone || c.jid)) || '').trim();
    if (!nome) return tel || 'Sem nome';
    var nd = nome.replace(/\D/g, '');
    var td = tel.replace(/\D/g, '');
    if (nd.length >= 10 && td && (nd === td || nd.endsWith(td) || td.endsWith(nd))) {
      return tel || nome;
    }
    return nome;
  }

  function rotuloTel(c) {
    return nomeExibicao(c);
  }

  function fetchJson(url, opt) {
    var o = opt || {};
    if (!o.credentials) o.credentials = 'same-origin';
    var ctrl = o.signal ? null : new AbortController();
    if (ctrl && !o.signal) {
      o.signal = ctrl.signal;
      o._agroAbort = ctrl;
    }
    var ms = typeof o.timeoutMs === 'number' ? o.timeoutMs : 0;
    var timer = null;
    if (ms > 0 && ctrl) {
      timer = window.setTimeout(function () {
        try {
          ctrl.abort();
        } catch (_) {}
      }, ms);
    }
    delete o.timeoutMs;
    return fetch(url, o)
      .then(function (r) {
        return r
          .json()
          .catch(function () {
            return {
              ok: false,
              erro:
                r.status === 401
                  ? 'Faça login em /entrar/.'
                  : r.status === 403
                    ? 'Sessão/CSRF — dê F5 e entre de novo.'
                    : 'Falha de rede (' + r.status + ')',
              precisa_login: r.status === 401,
            };
          })
          .then(function (j) {
            if (r.status === 401) {
              return {
                ok: false,
                erro: (j && j.erro) || 'Faça login em /entrar/.',
                precisa_login: !!(j && j.precisa_login) || true,
              };
            }
            if (r.status === 403 && (!j || !j.ok)) {
              return {
                ok: false,
                erro: (j && j.erro) || 'Sessão/CSRF — dê F5 e entre de novo.',
                precisa_pin: !!(j && j.precisa_pin),
              };
            }
            if (r.status >= 400 && j && j.ok == null) {
              return { ok: false, erro: (j && j.erro) || 'Erro ' + r.status };
            }
            return j;
          });
      })
      .catch(function (err) {
        var nome = err && err.name;
        if (nome === 'AbortError') {
          return { ok: false, erro: 'Demorou demais — tente de novo.' };
        }
        return { ok: false, erro: 'Falha de rede ao enviar.' };
      })
      .finally(function () {
        if (timer) window.clearTimeout(timer);
      });
  }

  function waToast(msg, ok) {
    var el = $('wa-float-toast');
    if (!el) {
      window.alert(msg);
      return;
    }
    el.textContent = String(msg || '');
    el.classList.toggle('ok', !!ok);
    el.classList.toggle('bad', !ok);
    el.classList.add('show');
    window.clearTimeout(el._t);
    el._t = window.setTimeout(function () {
      el.classList.remove('show');
    }, 3200);
  }

  function fecharDlg(val) {
    var root = $('wa-dlg');
    if (root) {
      root.classList.remove('is-on');
      root.setAttribute('aria-hidden', 'true');
    }
    var fn = dlgResolve;
    dlgResolve = null;
    if (fn) fn(val);
  }

  function waDlg(opts) {
    opts = opts || {};
    var root = $('wa-dlg');
    var tit = $('wa-dlg-tit');
    var txt = $('wa-dlg-txt');
    var inp = $('wa-dlg-inp');
    var btnOk = $('wa-dlg-ok');
    var btnCancel = $('wa-dlg-cancel');
    var btnVila = $('wa-dlg-vila');
    var escolherLoja = opts.mode === 'loja';
    if (escolherLoja && !btnVila) {
      avisarEnvio('Atualize a página para escolher a loja.');
      return Promise.resolve(false);
    }
    if (!root || !tit || !txt || !btnOk || !btnCancel) {
      if (opts.mode === 'prompt') return Promise.resolve(window.prompt(opts.text || '', opts.value || '') || '');
      if (opts.mode === 'confirm') return Promise.resolve(window.confirm(opts.text || ''));
      window.alert(opts.text || '');
      return Promise.resolve(true);
    }
    if (dlgResolve) fecharDlg(opts.mode === 'prompt' ? null : false);
    return new Promise(function (resolve) {
      dlgResolve = resolve;
      tit.textContent = opts.title || 'Atenção';
      txt.textContent = opts.text || '';
      var isPrompt = opts.mode === 'prompt';
      var isAlert = opts.mode === 'alert';
      if (inp) {
        inp.classList.toggle('hidden', !isPrompt);
        inp.value = isPrompt ? String(opts.value || '') : '';
        if (isPrompt) {
          window.setTimeout(function () {
            try {
              inp.focus();
              inp.select();
            } catch (e) {}
          }, 30);
        }
      }
      btnCancel.classList.toggle('hidden', !!isAlert);
      if (btnVila) {
        btnVila.classList.toggle('hidden', !escolherLoja);
        btnVila.onclick = escolherLoja ? function () { fecharDlg('vila'); } : null;
      }
      btnOk.textContent = escolherLoja ? 'Centro' : opts.okLabel || 'OK';
      btnCancel.textContent = opts.cancelLabel || 'Cancelar';
      root.classList.add('is-on');
      root.setAttribute('aria-hidden', 'false');
      btnOk.onclick = function () {
        if (isPrompt) fecharDlg(inp ? String(inp.value || '') : '');
        else fecharDlg(escolherLoja ? 'centro' : true);
      };
      btnCancel.onclick = function () {
        fecharDlg(isPrompt ? null : false);
      };
      root.onclick = function (ev) {
        if (ev.target === root && !isAlert) fecharDlg(isPrompt ? null : false);
      };
    });
  }

  function waAlert(msg, title) {
    return waDlg({ mode: 'alert', title: title || 'Atenção', text: msg });
  }

  function waConfirm(msg, title) {
    return waDlg({ mode: 'confirm', title: title || 'Confirmar', text: msg });
  }

  function waPrompt(msg, def, title) {
    return waDlg({ mode: 'prompt', title: title || 'Nota', text: msg, value: def || '' });
  }

  document.addEventListener('keydown', function (ev) {
    var root = $('wa-dlg');
    if (!root || !root.classList.contains('is-on')) return;
    if (ev.key === 'Escape') {
      ev.preventDefault();
      var inp = $('wa-dlg-inp');
      var isPrompt = inp && !inp.classList.contains('hidden');
      fecharDlg(isPrompt ? null : false);
    } else if (ev.key === 'Enter') {
      var vila = $('wa-dlg-vila');
      if (vila && !vila.classList.contains('hidden')) {
        if (!root.contains(ev.target)) ev.preventDefault();
        return;
      }
      var ok = $('wa-dlg-ok');
      if (ok) {
        ev.preventDefault();
        ok.click();
      }
    }
  });

  function pintarBadges(n, esp) {
    n = n || {};
    esp = esp || {};
    var nPendente = parseInt(n.pendente || 0, 10) || 0;
    var nCentro = parseInt(n.centro || 0, 10) || 0;
    var nVila = parseInt(n.vila || 0, 10) || 0;
    var somaAtivas = nPendente + nCentro + nVila;
    var nEspera = Number(esp && esp.todas) || 0;
    totalFila = nEspera;
    var mostrar = {
      espera: nEspera,
      todas: somaAtivas,
      pendente: nPendente,
      centro: nCentro + nPendente,
      vila: nVila,
      arquivadas: parseInt(n.arquivadas || 0, 10) || 0,
    };
    ['espera', 'pendente', 'centro', 'vila', 'arquivadas', 'todas'].forEach(function (k) {
      var el = document.querySelector('[data-badge="' + k + '"]');
      if (!el) return;
      var v = parseInt(mostrar[k] || 0, 10) || 0;
      el.textContent = String(v);
      el.classList.toggle('is-zero', v === 0);
    });
  }

  function pintarAcoesArquivo() {
    var ok = $('wa-ok');
    var reb = $('wa-reabrir');
    if (ok) ok.classList.toggle('hidden', !!convArquivada);
    if (reb) reb.classList.toggle('hidden', !convArquivada);
  }

  var ehOverlay =
    /(?:\?|&)agro_pdv_overlay=1(?:&|$)/.test(String(window.location.search || '')) ||
    !!(window.frameElement && window.parent && window.parent !== window);

  var ultimaStatusTxt = '';

  function syncOverlayChrome(meta) {
    if (!ehOverlay) return;
    try {
      if (!window.parent || window.parent === window) return;
      var payload = { type: 'agro-pdv-overlay-meta', title: 'WhatsApp' };
      Object.keys(meta || {}).forEach(function (k) {
        payload[k] = meta[k];
      });
      window.parent.postMessage(payload, window.location.origin);
    } catch (_) {}
  }

  function pintarStatus(p) {
    var box = $('wa-status');
    var dot = $('wa-dot');
    var qrBox = $('wa-qr-box');
    var img = $('wa-qr-img');
    if (!box && !ehOverlay) return;
    p = p || {};
    var kind = '';
    var txt = '…';
    var title = '';
    var showTrocar = false;
    function pill(k, t, tit) {
      kind = k || '';
      txt = t || '…';
      title = tit || '';
      if (box) {
        box.textContent = txt;
        box.className = 'wa-pill' + (kind ? ' ' + kind : '');
        if (title) box.title = title;
      }
      if (dot) {
        dot.className = 'wa-dot ' + (kind === 'ok' ? 'on' : kind === 'warn' ? 'wait' : 'off');
      }
    }
    if (!p.ponte_viva) {
      pill('bad', 'Off', 'Rode whatsapp_atendimento\\iniciar.bat e deixe a janela aberta');
      if (qrBox) qrBox.classList.add('hidden');
      var qrOff = $('wa-qr-grande');
      if (qrOff) qrOff.classList.add('hidden');
      var btnTrocarOff = $('wa-trocar');
      if (btnTrocarOff) btnTrocarOff.classList.add('hidden');
      showTrocar = false;
    } else {
      var btnTrocar = $('wa-trocar');
      showTrocar = !!p.conectada;
      if (btnTrocar) btnTrocar.classList.toggle('hidden', !showTrocar);
      var qrGrande = $('wa-qr-grande');
      var qrGrandeImg = $('wa-qr-grande-img');
      if (p.conectada && !(p.aviso && String(p.aviso).indexOf('Não está recebendo') >= 0)) {
        pill('ok', p.numero ? p.numero : 'Online');
        if (qrBox) qrBox.classList.add('hidden');
        if (qrGrande) qrGrande.classList.add('hidden');
      } else {
        var noCelular = document.body && document.body.classList.contains('wa-cel');
        var titQr = $('wa-qr-titulo');
        if (titQr) titQr.textContent = 'Desconectado';
        var codeEl = $('wa-pair-code');
        if (codeEl) codeEl.classList.add('hidden');
        pill('bad', 'Desconectado');
        if (p.qr && img) {
          img.src = p.qr;
          img.classList.remove('hidden');
        } else if (img) {
          img.classList.add('hidden');
        }
        if (noCelular) {
          if (qrBox) qrBox.classList.remove('hidden');
          if (qrGrande) qrGrande.classList.add('hidden');
        } else {
          if (qrBox) qrBox.classList.add('hidden');
          if (qrGrande) qrGrande.classList.remove('hidden');
          if (qrGrandeImg) {
            if (p.qr) {
              qrGrandeImg.src = p.qr;
              qrGrandeImg.classList.remove('hidden');
            } else {
              qrGrandeImg.classList.add('hidden');
            }
          }
        }
      }
    }
    syncOverlayChrome({
      showWaChrome: true,
      showWaBot: true,
      showWaTrocar: showTrocar,
      waStatus: txt,
      waStatusKind: kind,
      waDot: kind === 'ok' ? 'on' : kind === 'warn' ? 'wait' : 'off',
      botHref: '/atendimento-whatsapp/bot/',
      subtitle: '',
    });
    ultimaStatusTxt = txt;
  }

  function escapeHtml(s) {
    return String(s || '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;');
  }

  function icoPreview(kind) {
    var common = ' class="wa-p-ico" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"';
    if (kind === 'audio') {
      return '<svg' + common + '><path d="M12 3a3 3 0 0 0-3 3v6a3 3 0 0 0 6 0V6a3 3 0 0 0-3-3z"/><path d="M19 10v1a7 7 0 0 1-14 0v-1"/><path d="M12 18v3"/></svg>';
    }
    if (kind === 'sticker') {
      return '<svg' + common + '><path d="M15.5 3H5a2 2 0 0 0-2 2v14l4-2h10.5a2 2 0 0 0 2-2V5a2 2 0 0 0-2-2z"/><path d="M8 10h.01"/><path d="M12 10h.01"/><path d="M9.5 14c.7.7 1.6 1 2.5 1s1.8-.3 2.5-1"/></svg>';
    }
    if (kind === 'image') {
      return '<svg' + common + '><rect x="3" y="5" width="18" height="14" rx="2"/><circle cx="9" cy="10" r="1.5"/><path d="m21 15-4.5-4.5L8 19"/></svg>';
    }
    if (kind === 'video') {
      return '<svg' + common + '><rect x="3" y="6" width="13" height="12" rx="2"/><path d="m16 10 5-3v10l-5-3z"/></svg>';
    }
    if (kind === 'document') {
      return '<svg' + common + '><path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5"/></svg>';
    }
    return '';
  }

  function htmlPreviewLista(preview, conversa) {
    var raw = String(preview || '').replace(/\s+/g, ' ').trim();
    var low = raw.toLowerCase();
    var kind = '';
    var label = raw;
    if (low === '[áudio]' || low === '[audio]' || low.indexOf('[áudio]') === 0 || low.indexOf('[audio]') === 0) {
      kind = 'audio';
      label = 'Áudio';
    } else if (low === '[figurinha]' || low.indexOf('[figurinha]') === 0) {
      kind = 'sticker';
      label = 'Figurinha';
    } else if (low === '[imagem]' || low.indexOf('[imagem]') === 0) {
      kind = 'image';
      label = 'Foto';
    } else if (low === '[vídeo]' || low === '[video]' || low.indexOf('[vídeo]') === 0 || low.indexOf('[video]') === 0) {
      kind = 'video';
      label = 'Vídeo';
    } else if (low === '[arquivo]' || low.indexOf('[arquivo]') === 0) {
      kind = 'document';
      label = 'Arquivo';
    }
    var checks = '';
    var dir = conversa ? String(conversa.ultima_direcao || '') : '';
    if (dir === 'out' || dir === 'bot') {
      checks = ackHtml({ direcao: 'out', ack: Number(conversa.ultima_ack || 0) || 1 });
    }
    return checks + icoPreview(kind) + '<span class="wa-p-txt">' + escapeHtml(label || ' ') + '</span>';
  }

  function statsLista(rows) {
    var out = { nova: 0, espera: 0 };
    (rows || []).forEach(function (c) {
      var qNao = parseInt(c.nao_lidas || 0, 10) || 0;
      var st = String(c.status || '');
      if (!st) st = qNao ? 'nova' : c.aguardando_loja ? 'espera' : 'ok';
      if (st === 'nova') out.nova += 1;
      else if (st === 'espera') out.espera += 1;
    });
    return out;
  }

  function pintarContadoresFiltro(rows) {
    var s = statsLista(rows);
    ['espera', 'nova'].forEach(function (k) {
      var el = document.querySelector('[data-filtro-n="' + k + '"]');
      if (!el) return;
      var v = parseInt(s[k] || 0, 10) || 0;
      el.textContent = String(v);
      el.classList.toggle('is-zero', v === 0);
    });
  }

  function aplicarFiltroLista(rows) {
    listaCache = Array.isArray(rows) ? rows.slice() : [];
    pintarContadoresFiltro(listaCache);
    if (filtroLista === 'hora') return listaCache;
    var ordem = filtroLista === 'nova' ? ['nova', 'espera', 'ok'] : ['espera', 'nova', 'ok'];
    return listaCache
      .map(function (c, idx) {
        var qNao = parseInt(c.nao_lidas || 0, 10) || 0;
        var st = String(c.status || '');
        if (!st) st = qNao ? 'nova' : c.aguardando_loja ? 'espera' : 'ok';
        return { c: c, idx: idx, ord: ordem.indexOf(st), st: st };
      })
      .sort(function (a, b) {
        if (a.ord !== b.ord) return a.ord - b.ord;
        return a.idx - b.idx;
      })
      .map(function (x) {
        return x.c;
      });
  }

  function pintarEstadoFiltro() {
    document.querySelectorAll('[data-filtro]').forEach(function (b) {
      var on = (b.getAttribute('data-filtro') || 'hora') === filtroLista;
      b.classList.toggle('is-on', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
  }

  function avatarInicialHtml(titulo) {
    return (
      '<span class="wa-av-ini">' +
      escapeHtml((titulo || '?').charAt(0).toUpperCase()) +
      '</span>'
    );
  }

  function fotoLocal(url) {
    var foto = String(url || '').trim();
    if (foto.indexOf('/api/atendimento-whatsapp/foto/') === 0) return foto;
    return '';
  }

  function garantirAvatar(av, fotoUrl, titulo) {
    if (!av) return;
    var foto = fotoLocal(fotoUrl);
    var img = av.querySelector('img');
    var falhou = av.getAttribute('data-foto-fail') || '';
    var falhouEm = Number(av.getAttribute('data-foto-fail-em') || 0);
    if (!foto || (falhou === foto && Date.now() - falhouEm < 20000)) {
      if (fotoObs && av.hasAttribute('data-foto-quer')) {
        fotoObs.unobserve(av);
        av.removeAttribute('data-foto-quer');
        av.removeAttribute('data-foto-titulo');
      }
      if (img || !av.querySelector('.wa-av-ini')) {
        av.innerHTML = avatarInicialHtml(titulo);
      } else {
        var ini = av.querySelector('.wa-av-ini');
        var letra = (titulo || '?').charAt(0).toUpperCase();
        if (ini && ini.textContent !== letra) ini.textContent = letra;
      }
      return;
    }
    av.removeAttribute('data-foto-fail');
    if (img) {
      // Não troca src se já é a mesma — evita piscada a cada poll.
      if (img.getAttribute('src') !== foto) img.setAttribute('src', foto);
      return;
    }
    // Cada foto é uma requisição no único processo do Zap. Pedir as ~80 da lista
    // de uma vez enfileira o GET de mensagens do clique atrás delas.
    if (fotoObs) {
      av.setAttribute('data-foto-quer', foto);
      av.setAttribute('data-foto-titulo', titulo || '');
      if (!av.querySelector('.wa-av-ini')) av.innerHTML = avatarInicialHtml(titulo);
      fotoObs.observe(av);
      return;
    }
    pintarFotoAvatar(av, foto, titulo);
  }

  var fotoObs =
    typeof window.IntersectionObserver === 'function'
      ? new IntersectionObserver(
          function (entries) {
            entries.forEach(function (en) {
              if (!en.isIntersecting) return;
              var av = en.target;
              fotoObs.unobserve(av);
              var foto = av.getAttribute('data-foto-quer') || '';
              var titulo = av.getAttribute('data-foto-titulo') || '';
              av.removeAttribute('data-foto-quer');
              av.removeAttribute('data-foto-titulo');
              if (foto && !av.querySelector('img')) pintarFotoAvatar(av, foto, titulo);
            });
          },
          { rootMargin: '120px 0px' }
        )
      : null;

  function pintarFotoAvatar(av, foto, titulo) {
    av.innerHTML = '<img alt="" loading="lazy" decoding="async" src="' + escapeHtml(foto) + '" />';
    var img = av.querySelector('img');
    if (img) {
      img.addEventListener('error', function () {
        av.setAttribute('data-foto-fail', foto);
        av.setAttribute('data-foto-fail-em', String(Date.now()));
        av.innerHTML = avatarInicialHtml(titulo);
      });
    }
  }

  function pintarLista(rows) {
    var el = $('wa-lista');
    if (!el) return;
    var fila = loja === 'espera';
    rows = aplicarFiltroLista(rows);
    if (fila) {
      // Durante uma atualização o servidor anterior pode ainda fornecer
      // só a última atividade. Sinalizar estimativa e nunca alterar o cache.
      rows = rows.map(function (c) {
        if (Number.isFinite(c.espera_seg)) return c;
        var data = Date.parse(c.ultima_em);
        if (!Number.isFinite(data)) return c;
        return Object.assign({}, c, {
          estimativa: true, espera_seg: Math.max(0, Math.floor((Date.now() - data) / 1000)),
        });
      }).sort(function (a, b) {
        return b.espera_seg - a.espera_seg || a.id - b.id;
      });
    }
    if (!rows || !rows.length) {
      var dica =
        loja === 'arquivadas'
          ? 'Nenhuma conversa resolvida. O ✓ no chat arquiva para cá.'
          : loja === 'espera'
            ? 'Ninguém esperando. Conversa já respondida fica em Centro ou Vila.'
            : 'Nenhuma conversa nesta aba.';
      el.innerHTML = '<p class="p-4 text-sm font-semibold text-slate-400">' + dica + '</p>';
      selMap = {};
      pintarSelBar();
      return;
    }
    // Atualiza item a item (não recria HTML todo) — senão a foto pisca a cada 2,5s.
    // appendChild em nó existente só move o botão: a <img> não recarrega.
    var keep = {};
    var ordered = [];
    rows.forEach(function (c) {
      var id = String(c.id || '');
      if (!id) return;
      keep[id] = true;
      var qNao = parseInt(c.nao_lidas || 0, 10) || 0;
      var st = String(c.status || '');
      if (!st) st = qNao ? 'nova' : c.aguardando_loja ? 'espera' : 'ok';
      var on = Number(c.id) === convId;
      var clsExtra = st === 'nova' ? ' has-new' : st === 'espera' ? ' has-wait' : '';
      if (selMap[id]) clsExtra += ' is-sel';
      var titulo = nomeExibicao(c);
      if (c.vip) titulo = '★ ' + titulo;
      var preview = c.ultima_preview || '';
      var foto = fotoLocal(c.foto_url);
      var btn = el.querySelector('.wa-item[data-id="' + id + '"]');
      if (!btn) {
        btn = document.createElement('div');
        btn.setAttribute('role', 'button');
        btn.tabIndex = 0;
        btn.setAttribute('data-id', id);
        btn.innerHTML =
          '<span class="wa-av"></span><div class="wa-item-body"><div class="wa-row1"><div class="wa-n"></div><div class="wa-t"></div></div><div class="wa-row2"><div class="wa-p"></div></div></div>';
      }
      btn.className = 'wa-item' + (on ? ' is-on' : '') + clsExtra;
      btn.setAttribute('data-loja', c.loja || '');
      btn.setAttribute('data-arquivada', c.arquivada ? '1' : '0');
      btn.setAttribute('data-status', st);
      btn.setAttribute('data-nome', titulo);
      btn.setAttribute('data-tel', c.telefone || '');
      btn.setAttribute('data-foto', foto);
      btn.setAttribute('data-msg-rev', String(c.msg_rev || 0));
      btn.setAttribute('data-digitando', c.digitando ? '1' : '0');
      btn.setAttribute('data-vip', c.vip ? '1' : '0');
      btn.setAttribute('data-nota', c.nota || '');
      btn.setAttribute('data-nota-em', c.nota_em || '');
      if (Number(c.id) === convId) {
        convNota = String(c.nota || '');
        convNotaEm = String(c.nota_em || '');
      }
      garantirAvatar(btn.querySelector('.wa-av'), foto, titulo);
      var nEl = btn.querySelector('.wa-n');
      var tEl = btn.querySelector('.wa-t');
      var pEl = btn.querySelector('.wa-p');
      if (nEl) nEl.textContent = titulo;
      var row1 = btn.querySelector('.wa-row1');
      var chip = btn.querySelector('.wa-loja-chip');
      if (separarLojas && row1) {
        if (!chip) {
          chip = document.createElement('span');
          chip.className = 'wa-loja-chip';
          var horaEl = row1.querySelector('.wa-t');
          if (horaEl) row1.insertBefore(chip, horaEl);
          else row1.appendChild(chip);
        }
        var rl = rotuloLoja(c.loja);
        chip.className = 'wa-loja-chip' + (rl.c ? ' ' + rl.c : '');
        chip.textContent = rl.t;
      } else if (chip) {
        chip.remove();
      }
      if (tEl) {
        var crono = fila && Number.isFinite(c.espera_seg);
        tEl.textContent = crono ? (c.estimativa ? '≈ ' : '') + tempoFila(c.espera_seg) : c.hora || '';
        tEl.title = crono ? 'Tempo sem resposta · Última atividade ' + (c.hora || '') : '';
        if (crono && c.tempo_comercial) {
          tEl.title = (c.tempo_pausado ? 'Pausado fora do expediente' : 'Tempo em expediente') +
            ' · Última atividade ' + (c.hora || '');
          if (c.tempo_pausado) tEl.textContent = '⏸︎ ' + (c.espera_seg ? tempoFila(c.espera_seg) : '0 min');
        }
        if (crono && c.estimativa) tEl.title = 'Estimativa pela última atividade · ' + (c.hora || '');
        if (crono) tEl.dataset.fila = c.espera_seg >= apoioMin * 60 ? 'apoio' : c.espera_seg >= atencaoMin * 60 ? 'atencao' : 'nova';
        else delete tEl.dataset.fila;
      }
      if (pEl) {
        var equipe = outroAtendente(c.equipe);
        pEl.classList.toggle('wa-equipe-ativa', !!equipe);
        if (equipe) pEl.textContent = equipe;
        else pEl.innerHTML = htmlPreviewLista(preview, c);
      }
      var row2 = btn.querySelector('.wa-row2');
      var unreadEl = btn.querySelector('.wa-unread');
      if (qNao) {
        if (!unreadEl && row2) {
          unreadEl = document.createElement('span');
          unreadEl.className = 'wa-unread';
          row2.appendChild(unreadEl);
        }
        if (unreadEl) {
          unreadEl.title = qNao + ' não lida' + (qNao > 1 ? 's' : '');
          unreadEl.textContent = String(qNao);
        }
      } else if (unreadEl) {
        unreadEl.remove();
      }
      ordered.push(btn);
    });
    Array.prototype.slice.call(el.querySelectorAll('.wa-item')).forEach(function (old) {
      var oid = old.getAttribute('data-id') || '';
      if (!keep[oid]) old.remove();
    });
    // Tira texto de “fila vazia” se ainda estiver.
    Array.prototype.slice.call(el.children).forEach(function (ch) {
      if (!ch.classList || !ch.classList.contains('wa-item')) ch.remove();
    });
    ordered.forEach(function (btn) {
      el.appendChild(btn);
    });
    if (fila && servidorFila && rows.length >= 80 && rows.length % 80 === 0 && rows.length < totalFila) {
      var mais = document.createElement('button');
      mais.type = 'button';
      mais.className = 'wa-fila-mais';
      mais.textContent = 'Ver mais · ' + rows.length + ' de ' + totalFila;
      mais.onclick = function () { paginasFila++; carregarLista(); };
      el.appendChild(mais);
    }
    Object.keys(selMap).forEach(function (id) {
      if (!keep[id]) delete selMap[id];
    });
    pintarSelBar();
    if (convId) {
      var aberta = null;
      for (var i = 0; i < rows.length; i++) {
        if (Number(rows[i].id) === Number(convId)) {
          aberta = rows[i];
          break;
        }
      }
      if (aberta) {
        setDigitando(!!aberta.digitando);
        var rev = Number(aberta.msg_rev || 0);
        if (rev && convMsgRev && rev !== convMsgRev) {
          convMsgRev = rev;
          recarregarMsgsAbertas();
        } else if (rev) {
          convMsgRev = rev;
        }
      } else {
        setDigitando(false);
      }
    }
  }

  function ackHtml(m) {
    if (m.direcao !== 'out' && m.direcao !== 'bot') return '';
    if (m.apagada) return '';
    if (m.erro) {
      return '<span class="wa-ack is-fail" title="' + escapeHtml(m.erro) + '">não saiu</span>';
    }
    var n = Number(m.ack || 0);
    if (m.pendente && String(m.id || '').indexOf('tmp-') === 0) n = 0;
    var cls = 'wa-ack';
    var txt = '✓';
    if (n >= 3) {
      cls += ' is-read';
      txt = '✓✓';
    } else if (n >= 2) {
      cls += ' is-deliv';
      txt = '✓✓';
    } else if (n >= 1) {
      cls += ' is-sent';
    } else {
      cls += ' is-wait';
      txt = '⏱';
    }
    return '<span class="' + cls + '" aria-hidden="true">' + txt + '</span>';
  }

  function reacoesHtml(m) {
    var rs = m.reacoes || [];
    if (!rs.length) return '';
    return (
      '<div class="wa-reacoes">' +
      rs
        .map(function (r) {
          return (
            '<span class="wa-reacao' +
            (r.from_me ? ' is-me' : '') +
            '">' +
            escapeHtml(r.emoji || '') +
            '</span>'
          );
        })
        .join('') +
      '</div>'
    );
  }

  function pintarMsgs(rows, append) {
    var el = $('wa-msgs');
    if (!el) return;
    var ja = {};
    var lastDia = '';
    if (append) {
      el.querySelectorAll('[data-msg-id]').forEach(function (n) {
        ja[n.getAttribute('data-msg-id') || ''] = true;
      });
      var seps = el.querySelectorAll('.wa-day-sep');
      if (seps.length) lastDia = seps[seps.length - 1].getAttribute('data-dia') || '';
      else {
        var lastB = el.querySelector('.wa-b:last-of-type');
        if (lastB) lastDia = lastB.getAttribute('data-dia') || '';
      }
    }
    var html = (rows || [])
      .filter(function (m) {
        if (!append) return true;
        var id = String((m && m.id) || '');
        if (!id || ja[id]) return false;
        ja[id] = true;
        return true;
      })
      .map(function (m) {
        if (m.tipo_midia === 'recado' && !m.apagada) {
          var acao = m.reply_texto
            ? '<span class="wa-recado-ok">Ok · ' + escapeHtml(m.reply_texto) + '</span>'
            : '<button type="button" data-ciente="' + escapeHtml(String(m.id)) + '">Ok</button>';
          return (
            '<div class="wa-recado-faixa" data-msg-id="' +
            escapeHtml(String(m.id)) +
            '" data-criado="' +
            escapeHtml(String(m.criado_em || '')) +
            '"><div class="wa-recado-faixa-top"><b>' +
            escapeHtml(m.autor || 'Equipe') +
            '</b>' +
            acao +
            '</div><p>' +
            escapeHtml(m.texto || '') +
            '</p></div>'
          );
        }
        var cls = m.direcao === 'out' ? 'out' : m.direcao === 'bot' ? 'bot' : 'in';
        if (m.apagada) cls += ' is-apagada';
        if (m.pendente && !m.apagada && String(m.id || '').indexOf('tmp-') === 0) cls += ' is-enviando';
        var diaKey = m.data_label || m.data || '';
        var sep = '';
        if (diaKey && diaKey !== lastDia) {
          lastDia = diaKey;
          sep =
            '<div class="wa-day-sep" data-dia="' +
            escapeHtml(diaKey) +
            '"><span>' +
            escapeHtml(diaKey) +
            '</span></div>';
        }
        var quote = '';
        if (!m.apagada && (m.reply_texto || m.reply_wa_id)) {
          var prev = '';
          if (m.reply_midia_url) {
            var figPrev = String(m.reply_texto || '').indexOf('figurinha') >= 0;
            prev =
              '<img class="wa-quote-prev' +
              (figPrev ? ' is-fig' : '') +
              '" alt="" src="' +
              escapeHtml(m.reply_midia_url) +
              '" />';
          }
          quote =
            '<div class="wa-quote" data-reply-wa-id="' +
            escapeHtml(String(m.reply_wa_id || '')) +
            '" role="button" title="Ir para a mensagem citada"><span class="wa-quote-bar"></span>' +
            prev +
            '<span class="wa-quote-txt">' +
            escapeHtml(m.reply_texto || 'Mensagem') +
            '</span></div>';
        }
        var metaHtml = '';
        var horaAck =
          (m.hora ? escapeHtml(m.hora) : '') +
          (m.direcao === 'out' || m.direcao === 'bot' ? ' ' + ackHtml(m) : '');
        if (m.direcao === 'out') {
          metaHtml =
            '<div class="wa-meta">' +
            escapeHtml(m.autor || 'Loja') +
            (horaAck ? ' · ' + horaAck : '') +
            '</div>';
        } else if (m.direcao === 'bot') {
          metaHtml = '<div class="wa-meta">Bot' + (horaAck ? ' · ' + horaAck : '') + '</div>';
        } else if (m.hora) {
          metaHtml = '<div class="wa-meta is-hora-so">' + escapeHtml(m.hora) + '</div>';
        }
        var textoCorpo = m.texto || '';
        if (
          !m.apagada &&
          (textoCorpo === '[imagem]' ||
            textoCorpo === '[áudio]' ||
            textoCorpo === '[figurinha]' ||
            textoCorpo === '[vídeo]' ||
            textoCorpo === '[video]')
        ) {
          textoCorpo = '';
        }
        if (
          !m.apagada &&
          m.midia_url &&
          m.tipo_midia === 'document' &&
          textoEhRotuloArquivo(textoCorpo)
        ) {
          textoCorpo = '';
        }
        var corpo = htmlCorpoMsg(textoCorpo, !!m.apagada);
        var idOk =
          !m.apagada &&
          String(m.id || '').indexOf('tmp-') !== 0 &&
          String(m.id || '').indexOf('previa-') !== 0;
        var midia = '';
        if (!m.apagada && m.midia_url && m.tipo_midia === 'sticker' && idOk) {
          midia =
            '<span class="wa-sticker">' +
            '<img class="wa-pic" alt="" src="' +
            escapeHtml(m.midia_url) +
            '" data-wa-pic-full="' +
            escapeHtml(m.midia_url) +
            '" />' +
            '<button type="button" class="wa-chevron" data-wa-act="menu" data-msg-id="' +
            escapeHtml(String(m.id)) +
            '" title="Menu" aria-label="Menu da figurinha"><svg viewBox="0 0 20 20" aria-hidden="true"><path d="M5.5 7.5 L10 12.2 L14.5 7.5" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg></button></span>';
        } else if (!m.apagada && m.midia_url && (m.tipo_midia === 'image' || m.tipo_midia === 'sticker')) {
          midia =
            '<img class="wa-pic" alt="" src="' +
            escapeHtml(m.midia_url) +
            '" data-wa-pic-full="' +
            escapeHtml(m.midia_url) +
            '" />';
        } else if (!m.apagada && m.midia_url && m.tipo_midia === 'audio') {
          midia = '<audio class="wa-aud" controls src="' + escapeHtml(m.midia_url) + '"></audio>';
        } else if (!m.apagada && m.midia_url && m.tipo_midia === 'video') {
          midia =
            '<div class="wa-vid">' +
            '<video class="wa-vid-ver" controls playsinline preload="metadata" src="' +
            escapeHtml(m.midia_url) +
            '"></video>' +
            '<a class="wa-vid-abre" href="' +
            escapeHtml(m.midia_url) +
            '" target="_blank" rel="noopener">Abrir</a>' +
            '</div>';
        } else if (!m.apagada && m.midia_url && m.tipo_midia === 'document') {
          var nomeDoc = String(m.texto || '').trim();
          if (!nomeDoc || nomeDoc.toLowerCase() === '[arquivo]') nomeDoc = 'PDF';
          midia =
            '<div class="wa-doc">' +
            '<iframe class="wa-doc-ver" title="' +
            escapeHtml(nomeDoc) +
            '" src="' +
            escapeHtml(m.midia_url) +
            '"></iframe>' +
            '<a class="wa-doc-abre" href="' +
            escapeHtml(m.midia_url) +
            '" target="_blank" rel="noopener">Abrir</a>' +
            '</div>';
        } else if (!m.apagada && m.midia_perdida && (m.tipo_midia === 'image' || m.tipo_midia === 'sticker')) {
          midia = '<span class="text-xs text-slate-500">Foto</span>';
        } else if (!m.apagada && m.midia_perdida && m.tipo_midia === 'audio') {
          midia = '<span class="text-xs text-slate-500">Áudio</span>';
        } else if (!m.apagada && m.midia_perdida && m.tipo_midia === 'video') {
          midia = '<span class="text-xs text-slate-500">Vídeo</span>';
        } else if (!m.apagada && (m.tipo_midia === 'image' || m.tipo_midia === 'sticker')) {
          midia = '<span class="text-xs text-slate-500">Foto (ainda baixando)</span>';
        } else if (!m.apagada && m.tipo_midia === 'audio') {
          midia = '<span class="text-xs text-slate-500">Áudio (ainda baixando)</span>';
        } else if (!m.apagada && m.tipo_midia === 'video') {
          midia = '<span class="text-xs text-slate-500">Vídeo (ainda baixando)</span>';
        }
        var acts = '';
        if (idOk) {
          acts =
            '<div class="wa-msg-acts">' +
            '<button type="button" class="wa-msg-act" data-wa-act="reply" data-msg-id="' +
            escapeHtml(String(m.id)) +
            '" title="Responder">↩</button>' +
            (m.direcao === 'in'
              ? '<button type="button" class="wa-msg-act" data-wa-act="react" data-msg-id="' +
                escapeHtml(String(m.id)) +
                '" title="Reagir com emoji">😀</button>'
              : '') +
            '</div>';
        }
        if (m.pode_apagar) {
          acts +=
            '<button type="button" class="wa-msg-del" data-apagar-msg="' +
            escapeHtml(String(m.id)) +
            '" title="Apagar no Zap do cliente">×</button>';
        }
        return (
          sep +
          '<div class="wa-b ' +
          cls +
          '" data-msg-id="' +
          escapeHtml(String(m.id)) +
          '" data-criado="' +
          escapeHtml(String(m.criado_em || '')) +
          '" data-dia="' +
          escapeHtml(diaKey) +
          '" data-wa-id="' +
          escapeHtml(String(m.wa_id || '')) +
          '" data-tipo="' +
          escapeHtml(String(m.tipo_midia || '')) +
          '">' +
          quote +
          metaHtml +
          midia +
          (m.apagada ? '<em class="wa-apagada-txt">' + corpo + '</em>' : corpo) +
          reacoesHtml(m) +
          acts +
          '</div>'
        );
      })
      .join('');
    var nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 80;
    if (append) {
      if (html) el.insertAdjacentHTML('beforeend', html);
    } else el.innerHTML = html || '<p class="text-sm text-slate-500">Sem mensagens.</p>';
    pintarNotaPassagem();
    if (!append || nearBottom) el.scrollTop = el.scrollHeight;
    atualizarScrollFim();
    revisarAudios(!!append);
  }

  function notaDaConversa(id) {
    var alvo = Number(id) || 0;
    if (!alvo) return '';
    if (alvo === convId && convNota) return convNota;
    var item = document.querySelector('#wa-lista .wa-item[data-id="' + alvo + '"]');
    if (item && item.getAttribute('data-nota')) return String(item.getAttribute('data-nota') || '');
    for (var i = 0; i < listaCache.length; i++) {
      if (Number(listaCache[i].id) === alvo) return String(listaCache[i].nota || '');
    }
    return alvo === convId ? convNota : '';
  }

  function pintarNotaPassagem() {
    var el = $('wa-msgs');
    if (!el) return;
    var antiga = el.querySelector('.wa-nota-passagem');
    if (antiga) antiga.remove();
    if (!convId) return;
    var nota = String(notaDaConversa(convId) || '').trim();
    convNota = nota;
    if (!nota) return;
    var faixa = document.createElement('div');
    faixa.className = 'wa-recado-faixa wa-nota-passagem';
    faixa.setAttribute('role', 'note');
    faixa.innerHTML =
      '<div class="wa-recado-faixa-top"><b>Nota interna</b><span>Não é mensagem do cliente</span></div><p>' +
      escapeHtml(nota) +
      '</p>';
    var quando = Date.parse(convNotaEm || '');
    var alvo = null;
    if (Number.isFinite(quando)) {
      var nos = el.querySelectorAll('[data-criado]');
      for (var i = 0; i < nos.length; i++) {
        var t = Date.parse(nos[i].getAttribute('data-criado') || '');
        if (Number.isFinite(t) && t > quando) {
          alvo = nos[i];
          break;
        }
      }
    }
    if (alvo) {
      var antes = alvo.previousElementSibling;
      if (antes && antes.classList && antes.classList.contains('wa-day-sep')) el.insertBefore(faixa, antes);
      else el.insertBefore(faixa, alvo);
    } else el.appendChild(faixa);
  }

  function atualizarScrollFim() {
    var el = $('wa-msgs');
    var btn = $('wa-scroll-fim');
    if (!el || !btn) return;
    var dist = el.scrollHeight - el.scrollTop - el.clientHeight;
    btn.classList.toggle('hidden', dist < 120);
  }

  function setDigitando(on) {
    var el = $('wa-topo-digitando');
    if (el) el.classList.toggle('hidden', !on);
  }

  function textoBolha(bubble) {
    if (!bubble) return 'Mensagem';
    var clone = bubble.cloneNode(true);
    clone.querySelectorAll('.wa-meta,.wa-msg-acts,.wa-msg-del,.wa-reacoes,.wa-quote,.wa-pic,.wa-aud,.wa-doc,.wa-vid,.wa-transcrever,.wa-transcrevendo,.wa-giro').forEach(function (n) {
      n.remove();
    });
    var txt = String(clone.textContent || '').replace(/\s+/g, ' ').trim().slice(0, 120);
    if (txt) return txt;
    if (bubble.querySelector('.wa-pic')) return 'Foto';
    if (bubble.querySelector('.wa-aud')) return 'Áudio';
    if (bubble.querySelector('.wa-vid')) return 'Vídeo';
    if (bubble.querySelector('.wa-doc')) return 'PDF';
    var q = bubble.querySelector('.wa-quote-txt');
    if (q) return String(q.textContent || '').trim().slice(0, 120) || 'Mensagem';
    return 'Mensagem';
  }

  function setReplyBar(id, txt) {
    replyToId = Number(id) || 0;
    replyToTxt = String(txt || '').slice(0, 120);
    var bar = $('wa-reply-bar');
    var t = $('wa-reply-bar-txt');
    if (t) t.textContent = replyToTxt || 'Mensagem';
    if (bar) bar.classList.toggle('hidden', !replyToId);
    if (replyToId && $('wa-input')) $('wa-input').focus();
  }

  function limparReply() {
    setReplyBar(0, '');
  }

  function recarregarMsgsAbertas() {
    if (!convId) return;
    var idSnap = convId;
    var seqSnap = convAbreSeq;
    fetchJson('/api/atendimento-whatsapp/mensagens/?conversa_id=' + idSnap + '&limit=80', {
      timeoutMs: 15000,
    }).then(function (j) {
      if (idSnap !== convId || seqSnap !== convAbreSeq) return;
      var rows = (j && j.mensagens) || [];
      if (j && j.audio_texto_id != null) audioTextoId = Number(j.audio_texto_id || 0);
      pintarMsgs(rows, false);
      guardarMsgs(idSnap, rows, false);
      if (rows.length) afterId = rows[rows.length - 1].id;
      atualizarTextosAudio();
    });
  }

  function rotuloLoja(lj) {
    if (lj === 'vila') return { t: 'Vila', c: 'is-vila' };
    if (lj === 'centro') return { t: 'Centro', c: '' };
    return { t: 'sem loja', c: 'is-sem' };
  }

  function pintarLojaTag() {
    var wrap = $('wa-loja-wrap');
    var tag = $('wa-loja-tag');
    var pop = $('wa-loja-pop');
    if (!wrap || !tag) return;
    var mostrar = !!(separarLojas && convId);
    wrap.classList.toggle('hidden', !mostrar);
    if (!mostrar) {
      if (pop) pop.classList.add('hidden');
      return;
    }
    var rl = rotuloLoja(convLoja);
    tag.textContent = rl.t;
    tag.className = 'wa-loja-tag' + (rl.c ? ' ' + rl.c : '');
    if (pop) {
      pop.querySelectorAll('[data-loja-op]').forEach(function (b) {
        var op = b.getAttribute('data-loja-op') || '';
        b.disabled = op !== 'reset' && op === (convLoja || '');
      });
    }
  }

  function setTab() {
    document.querySelectorAll('.wa-tab').forEach(function (b) {
      b.classList.toggle('is-on', b.getAttribute('data-loja') === loja);
    });
  }

  function aplicarSeparacao(on) {
    separarLojas = on !== false;
    document.querySelectorAll('.wa-tabs').forEach(function (el) {
      el.classList.remove('hidden', 'is-off');
      el.setAttribute('aria-hidden', 'false');
    });
    document.querySelectorAll('.wa-tab').forEach(function (b) {
      var l = b.getAttribute('data-loja') || '';
      if (l === 'espera' && b.querySelector('.wa-tab-nome')) b.querySelector('.wa-tab-nome').textContent = 'A responder';
      if (l === 'arquivadas') {
        b.classList.remove('hidden');
        return;
      }
      if (l === 'todas' || l === 'pendente') {
        b.classList.toggle('hidden', separarLojas);
        return;
      }
      b.classList.toggle('hidden', !separarLojas);
    });
    if (!separarLojas) {
      if (loja !== 'arquivadas') loja = 'todas';
      try {
        localStorage.setItem(TAB_KEY, loja);
      } catch (e) {}
      var mv = $('wa-move');
      if (mv && !convId) mv.classList.add('hidden');
    } else if (loja === 'todas' || loja === 'pendente') {
      loja = 'espera';
    }
    pintarLojaTag();
    pintarXfer();
    setTab();
  }

  function carregarEstado(atualizarLista) {
    return fetchJson('/api/atendimento-whatsapp/estado/').then(function (j) {
      if (!j || !j.ok) return;
      pintarStatus(j.ponte);
      pintarBadges(j.nao_lidas, j.esperando);
      recursosWa = j.recursos || {};
      audioTextoId = recursosWa.feat_audio_texto ? Number(j.audio_texto_id || 0) : 0;
      if (!recursosWa.feat_audio_texto) limparGirosAudio();
      else revisarAudios(false);
      respostasProntas = String(j.respostas_prontas || '');
      if (j.bot && typeof j.bot.xfer_avisar_cliente === 'boolean') {
        xferAvisarCliente = j.bot.xfer_avisar_cliente;
      }
      pintarQuick();
      pintarAcoesRecurso();
      if (j.bot && typeof j.bot.separar_lojas === 'boolean') {
        var novaAtencao = j.bot.fila_atencao_min || 5;
        var novoApoio = j.bot.fila_apoio_min || 10;
        var horario = [!!j.bot.contar_so_expediente, !!j.bot.expediente_compartilhado].join('/');
        var mudou = (modoHorario && horario !== modoHorario) || j.bot.separar_lojas !== separarLojas ||
          (loja === 'espera' && (novaAtencao !== atencaoMin || novoApoio !== apoioMin));
        modoHorario = horario;
        atencaoMin = novaAtencao;
        apoioMin = novoApoio;
        servidorFila = !!j.esperando && Number.isFinite(j.esperando.alerta_centro);
        aplicarSeparacao(j.bot.separar_lojas);
        if (mudou || atualizarLista === true) carregarLista();
      }
      var tot = 0;
      var n = j.nao_lidas || {};
      tot += parseInt(n.pendente || 0, 10) || 0;
      tot += parseInt(n.centro || 0, 10) || 0;
      tot += parseInt(n.vila || 0, 10) || 0;
      if (!ehCel && lastUnread >= 0 && tot > lastUnread) {
        avisarNova(tot - lastUnread, 'WhatsApp loja');
      }
      lastUnread = tot;
      /* Total compartilhado no ícone. Som e pisca seguem a área e os pedidos de apoio. */
      aplicarEsperandoUi(j.esperando || {});
    });
  }

  window.addEventListener('wa-ajustes-salvos', function () {
    // Refazer também se só a grade ou os feriados mudaram.
    carregarEstado(true);
  });

  function corpoRecursoWa(body) {
    var b = Object.assign({}, body || {});
    try {
      var pinWa = sessionStorage.getItem('gm_sspin_pin_wa') || '';
      if (pinWa && !b.pin && !b.pin_operador) b.pin = pinWa;
    } catch (ePinWa) {}
    var opEnvio = nomeOperadorPin();
    if (opEnvio && !b.operador_nome) b.operador_nome = opEnvio;
    return b;
  }

  function postRecurso(body, opt) {
    var o = opt || {};
    var tok = csrf();
    if (!tok) {
      var msgSemTok = 'Sessão sem token — Ctrl+F5 e entre de novo.';
      if (!o.silent) window.alert(msgSemTok);
      return Promise.resolve({ ok: false, erro: msgSemTok, precisa_csrf: true });
    }
    var payload = corpoRecursoWa(body);
    return fetchJson('/api/atendimento-whatsapp/recurso-acao/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': tok },
      body: JSON.stringify(payload),
      timeoutMs: typeof o.timeoutMs === 'number' ? o.timeoutMs : 15000,
    }).then(function (j) {
      if ((!j || !j.ok) && !o.silent) window.alert((j && j.erro) || 'Não fez.');
      return j;
    });
  }

  function pintarAcoesRecurso() {
    try { pintarAcoesRecursoAgora(); } catch (eAcoes) {}
  }

  function pintarAcoesRecursoAgora() {
    var box = $('wa-recurso-acoes');
    if (!box) return;
    var algum = recursosWa.feat_vip_tag || recursosWa.feat_lembrete_fiado || recursosWa.feat_lista_espera || recursosWa.feat_entrega_status || recursosWa.feat_comprovante_venda;
    if (!convId || !algum) {
      if (!box.classList.contains('hidden') || box.childNodes.length) {
        box.classList.add('hidden');
        box.innerHTML = '';
        box.removeAttribute('data-sig');
      }
      return;
    }
    var sig = [
      convId,
      convVip ? 1 : 0,
      recursosWa.feat_vip_tag ? 1 : 0,
      recursosWa.feat_lembrete_fiado ? 1 : 0,
      recursosWa.feat_lista_espera ? 1 : 0,
      recursosWa.feat_entrega_status ? 1 : 0,
      recursosWa.feat_comprovante_venda ? 1 : 0,
    ].join('|');
    if (box.getAttribute('data-sig') === sig) return;
    box.setAttribute('data-sig', sig);
    var itens = [];
    function add(rotulo, fn) {
      itens.push({ rotulo: rotulo, fn: fn });
    }
    if (recursosWa.feat_vip_tag) {
      add(convVip ? 'Tirar VIP' : 'VIP', function () {
        postRecurso({ acao: 'vip', conversa_id: convId, vip: !convVip }).then(function (j) {
          if (j && j.ok) {
            convVip = !convVip;
            pintarAcoesRecurso();
            carregarLista();
          }
        });
      });
    }
    if (recursosWa.feat_lembrete_fiado) {
      add('Lembrete fiado', function () {
        postRecurso({ acao: 'lembrete_fiado', conversa_id: convId });
      });
    }
    if (recursosWa.feat_lista_espera) {
      add('Anotar espera', function () {
        var prod = window.prompt('Qual produto ficou em espera?', '');
        if (!prod) return;
        postRecurso({ acao: 'espera_marcar', conversa_id: convId, produto: prod });
      });
      add('Avisar que chegou', function () {
        var prod = window.prompt('Qual produto chegou?', '');
        if (!prod) return;
        postRecurso({ acao: 'espera_avisar', conversa_id: convId, produto: prod });
      });
    }
    if (recursosWa.feat_entrega_status) {
      add('Saiu', function () {
        postRecurso({ acao: 'entrega', conversa_id: convId, status: 'saiu', nome: convNome });
      });
      add('A caminho', function () {
        postRecurso({ acao: 'entrega', conversa_id: convId, status: 'caminho', nome: convNome });
      });
      add('Chegou', function () {
        postRecurso({ acao: 'entrega', conversa_id: convId, status: 'chegou', nome: convNome });
      });
    }
    if (recursosWa.feat_comprovante_venda) {
      add('Comprovante', function () {
        var venda = window.prompt('Número da venda', '');
        if (!venda) return;
        var total = window.prompt('Total', '') || '';
        postRecurso({
          acao: 'comprovante',
          conversa_id: convId,
          venda: venda,
          total: total,
          nome: convNome,
        });
      });
    }
    if (!itens.length) {
      box.classList.add('hidden');
      box.innerHTML = '';
      return;
    }
    box.classList.remove('hidden');
    box.innerHTML = '';
    itens.forEach(function (it) {
      var b = document.createElement('button');
      b.type = 'button';
      b.className = 'wa-act';
      b.textContent = it.rotulo;
      b.addEventListener('click', it.fn);
      box.appendChild(b);
    });
  }

  function pintarQuick() {
    var box = $('wa-quick');
    if (!box) return;
    if (!recursosWa.feat_respostas_prontas || !convId) {
      box.classList.add('hidden');
      box.innerHTML = '';
      return;
    }
    var parts = String(respostasProntas || '')
      .split('|')
      .map(function (s) {
        return s.trim();
      })
      .filter(Boolean)
      .slice(0, 8);
    if (!parts.length) {
      box.classList.add('hidden');
      return;
    }
    box.classList.remove('hidden');
    box.innerHTML = parts
      .map(function (t) {
        return (
          '<button type="button" class="wa-ico normal-case tracking-normal text-xs" data-wa-quick="' +
          escapeHtml(t) +
          '">' +
          escapeHtml(t.length > 28 ? t.slice(0, 27) + '…' : t) +
          '</button>'
        );
      })
      .join('');
  }

  var LISTA_CACHE_KEY = 'agro_wa_lista_cel_v1';
  var MSGS_CACHE_KEY = 'agro_wa_msgs_cel_v1';

  function ehTelaCelular() {
    return !!(document.body && document.body.classList.contains('wa-cel'));
  }

  function lerListaGuardada(qLoja) {
    try {
      var raw = localStorage.getItem(LISTA_CACHE_KEY);
      var o = raw ? JSON.parse(raw) : {};
      var rows = o && o[qLoja];
      return Array.isArray(rows) ? rows : null;
    } catch (e) {
      return null;
    }
  }

  function gravarListaGuardada(qLoja, rows) {
    if (!ehTelaCelular()) return;
    try {
      var raw = localStorage.getItem(LISTA_CACHE_KEY);
      var o = raw ? JSON.parse(raw) : {};
      if (!o || typeof o !== 'object') o = {};
      o[qLoja] = rows || [];
      localStorage.setItem(LISTA_CACHE_KEY, JSON.stringify(o));
    } catch (e) {}
  }

  function lerMsgsGuardadas() {
    try {
      var raw = localStorage.getItem(MSGS_CACHE_KEY);
      var o = raw ? JSON.parse(raw) : {};
      return o && typeof o === 'object' ? o : {};
    } catch (e) {
      return {};
    }
  }

  function gravarMsgsGuardadas(id, rows) {
    if (!ehTelaCelular()) return;
    try {
      var o = lerMsgsGuardadas();
      var chave = String(id || '');
      if (!chave) return;
      o[chave] = (rows || []).slice(-40);
      var keys = Object.keys(o);
      while (keys.length > 4) {
        delete o[keys.shift()];
      }
      localStorage.setItem(MSGS_CACHE_KEY, JSON.stringify(o));
    } catch (e) {}
  }

  function semearCacheCelular() {
    if (!ehTelaCelular()) return;
    var q = chaveLista();
    var rows = lerListaGuardada(q);
    if (rows && rows.length) {
      cacheListas[q] = rows;
      pintarLista(rows);
    }
    var msgs = lerMsgsGuardadas();
    Object.keys(msgs).forEach(function (id) {
      if (Array.isArray(msgs[id]) && msgs[id].length && !cacheMsgs[id]) cacheMsgs[id] = msgs[id];
    });
  }

  var periodoResumo = 'hoje';
  function fecharDicasResumo() {
    document.querySelectorAll('.wa-resumo-tip').forEach(function (el) {
      el.hidden = true;
      el.style.top = '';
      el.style.left = '';
      el.style.width = '';
      if (el._waHome) {
        el._waHome.insertBefore(el, el._waNext || null);
        el._waHome = null;
        el._waNext = null;
      }
    });
  }
  function abrirDicaResumo(b) {
    var tip = b.parentNode && b.parentNode.nextElementSibling;
    if (!tip || !tip.classList.contains('wa-resumo-tip')) return;
    var abrir = tip.hidden;
    fecharDicasResumo();
    if (!abrir) return;
    tip._waHome = tip.parentNode;
    tip._waNext = tip.nextSibling;
    document.body.appendChild(tip);
    tip.hidden = false;
    var r = b.getBoundingClientRect();
    var largura = Math.max(160, Math.min(240, r.width + 120));
    tip.style.width = largura + 'px';
    var h = tip.offsetHeight || 72;
    var top = r.top - h - 6;
    if (top < 8) top = Math.min(r.bottom + 6, window.innerHeight - h - 8);
    var left = Math.max(8, Math.min(r.left, window.innerWidth - largura - 8));
    tip.style.position = 'fixed';
    tip.style.left = left + 'px';
    tip.style.top = top + 'px';
  }
  function textoVendas(v) {
    if (v === null || v === undefined) return '—';
    return String(v);
  }
  function pintarResumo(j) {
    var box = $('wa-resumo-cards');
    if (!box || !j || !j.ok) return;
    box.innerHTML = '';
    var modo = j.tempo_comercial
      ? (j.expediente_compartilhado ? 'Conta quando pelo menos uma loja está aberta.' : 'Conta o expediente da loja da conversa.')
      : 'Conta inclusive fora do expediente.';
    if (j.tempo_comercial) {
      var legenda = document.createElement('p');
      legenda.className = 'wa-resumo-horario';
      legenda.textContent = j.expediente_compartilhado ? 'Expediente conjunto' : 'Expediente da loja';
      legenda.title = modo;
      box.appendChild(legenda);
    }
    (j.lojas || []).forEach(function (c) {
      var card = document.createElement('article');
      card.className = 'wa-resumo-card';
      card.setAttribute('data-loja', c.loja || '');
      var alerta = '';
      if (c.alerta_30) {
        alerta =
          '<p class="wa-resumo-alerta"><strong>' +
          c.alerta_30 +
          '</strong><span>sem 1ª resposta há 30 min ou mais</span></p>';
      }
      var esperaCurta = c.maior_espera_curta || '—';
      var filaCurta =
        (c.sem_resposta || 0) > 0
          ? '<span aria-hidden="true">' +
            c.sem_resposta +
            ' · ' +
            esperaCurta +
            '</span><span class="sr-only">' +
            c.sem_resposta +
            ', maior espera de ' +
            (c.maior_espera || '—') +
            '</span>'
          : '0';
      card.innerHTML =
        '<h3>' +
        (c.nome || '') +
        '</h3>' +
        '<p class="wa-resumo-resp"><span>Respondidos</span><strong>' +
        c.respondidos +
        '</strong></p>' +
        '<p class="wa-resumo-linha wa-resumo-detalhe"><span>Resolvidos</span><b>' +
        c.resolvidos +
        '</b></p>' +
        '<p class="wa-resumo-linha wa-resumo-detalhe"><button type="button" class="wa-resumo-q">1ª resposta</button><b' +
        (c.tem_amostra ? '' : ' class="is-vazio" title="Hoje não teve caso. Não está carregando."') +
        '>' +
        (c.primeira || '—') +
        '</b></p>' +
        '<p class="wa-resumo-tip" hidden>Tempo médio até a primeira resposta da equipe. Mensagens automáticas ficam fora. ' + modo +
        (c.tem_amostra ? '' : ' Hoje não teve caso. O traço não é carregando.') +
        '</p>' +
        '<p class="wa-resumo-linha"><span>Vendas Fechadas</span><b>' +
        textoVendas(c.vendas_com_conversa) +
        '</b></p>' +
        '<div class="wa-resumo-corte wa-resumo-detalhe"></div>' +
        '<p class="wa-resumo-linha wa-resumo-fila-cheia"><span>Sem resposta agora</span><b>' +
        c.sem_resposta +
        '</b></p>' +
        '<p class="wa-resumo-linha wa-resumo-fila-cheia"><span>Maior espera</span><b>' +
        (c.maior_espera || '—') +
        '</b></p>' +
        '<p class="wa-resumo-linha wa-resumo-fila-curta"><span>Sem resposta</span><b>' +
        filaCurta +
        '</b></p>' +
        alerta;
      box.appendChild(card);
    });
    ajustarModoResumo();
  }
  function sincronizarBotaoResumo() {
    var resumo = $('wa-resumo');
    var btn = $('wa-resumo-ver');
    if (!resumo || !btn) return;
    var aberto = resumo.getAttribute('data-aberto') === 'sim';
    btn.setAttribute('aria-expanded', String(aberto));
    btn.textContent = aberto ? 'Ocultar detalhes ⌃' : 'Ver detalhes ⌄';
  }
  function encaixarCardsResumo() {
    var slot = $('wa-conteudo-lateral');
    var resumo = $('wa-resumo');
    if (!slot || !resumo) return;
    resumo.style.zoom = '';
    if (resumo.getAttribute('data-aberto') !== 'sim') return;
    var z = 1;
    for (var i = 0; i < 3; i++) {
      var cabe = slot.clientHeight;
      var precisa = slot.scrollHeight;
      if (!(cabe > 0) || precisa <= cabe + 1) break;
      z = Math.max(0.5, z * (cabe / precisa));
      resumo.style.zoom = String(Math.round(z * 1000) / 1000);
    }
  }
  function ajustarModoResumo() {
    var slot = $('wa-conteudo-lateral');
    var resumo = $('wa-resumo');
    if (!slot || !resumo) return;
    var aberto = resumo.getAttribute('data-aberto') === 'sim';
    // Aberto: mantém compacto para o botão «Ocultar» continuar visível e sticky.
    if (aberto) {
      resumo.setAttribute('data-modo', 'compacto');
      sincronizarBotaoResumo();
      encaixarCardsResumo();
      return;
    }
    resumo.style.zoom = '';
    resumo.setAttribute('data-modo', 'completo');
    if (slot.scrollHeight > slot.clientHeight + 1) {
      resumo.setAttribute('data-modo', 'compacto');
    }
    sincronizarBotaoResumo();
  }
  function carregarResumo() {
    fetchJson(
      '/api/atendimento-whatsapp/resumo-lojas/?periodo=' + encodeURIComponent(periodoResumo)
    ).then(pintarResumo);
  }
  function puxarFila() {
    fetchJson('/api/atendimento-whatsapp/fila-puxar/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: '{}',
    }).catch(function () {});
  }
  var selResumo = $('wa-resumo-periodo');
  if (selResumo) {
    selResumo.addEventListener('change', function () {
      periodoResumo = selResumo.value || 'hoje';
      carregarResumo();
    });
  }
  var btnVerResumo = $('wa-resumo-ver');
  if (btnVerResumo) {
    btnVerResumo.addEventListener('click', function () {
      var resumo = $('wa-resumo');
      if (!resumo) return;
      var aberto = btnVerResumo.getAttribute('aria-expanded') === 'false';
      resumo.setAttribute('data-aberto', aberto ? 'sim' : 'nao');
      sincronizarBotaoResumo();
      ajustarModoResumo();
      if (!aberto && slotScrollResumo()) {
        try {
          $('wa-conteudo-lateral').scrollTop = 0;
        } catch (_) {}
      }
    });
  }
  function slotScrollResumo() {
    return !!$('wa-conteudo-lateral');
  }
  var boxResumo = $('wa-resumo');
  if (boxResumo) {
    boxResumo.addEventListener('click', function (ev) {
      var b = ev.target.closest('.wa-resumo-q');
      if (!b) return;
      ev.preventDefault();
      ev.stopPropagation();
      abrirDicaResumo(b);
    });
    boxResumo.addEventListener('mouseover', function (ev) {
      var b = ev.target.closest('.wa-resumo-q');
      if (!b) return;
      var tip = document.querySelector('.wa-resumo-tip:not([hidden])');
      if (tip && tip._waHome) return;
      abrirDicaResumo(b);
    });
    boxResumo.addEventListener('mouseout', function (ev) {
      var b = ev.target.closest('.wa-resumo-q');
      if (!b) return;
      if (document.activeElement === b) return;
      var para = ev.relatedTarget;
      if (para && para.closest && para.closest('.wa-resumo-tip')) return;
      fecharDicasResumo();
    });
    boxResumo.addEventListener('focusin', function (ev) {
      var b = ev.target.closest('.wa-resumo-q');
      if (!b) return;
      abrirDicaResumo(b);
    });
    boxResumo.addEventListener('focusout', function () {
      window.setTimeout(fecharDicasResumo, 80);
    });
  }
  document.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape') fecharDicasResumo();
  });
  if ($('wa-conteudo-lateral') && window.ResizeObserver) {
    try {
      new ResizeObserver(ajustarModoResumo).observe($('wa-conteudo-lateral'));
    } catch (_) {}
  }
  // Escala Agro (80/100/125/150%): reaplica compacto pra evitar scrollbar na lateral.
  try {
    if (window.MutationObserver) {
      new MutationObserver(function () {
        window.requestAnimationFrame(ajustarModoResumo);
      }).observe(document.documentElement, {
        attributes: true,
        attributeFilter: ['data-agro-scale', 'style'],
      });
    }
  } catch (_) {}
  window.addEventListener('resize', function () {
    window.requestAnimationFrame(ajustarModoResumo);
  });

  var paginasFila = 1, totalFila = 0, sequenciaLista = 0, ultimaListaFila = 0;
  function buscarPaginaLista(q, pagina, seq) {
    var url = '/api/atendimento-whatsapp/conversas/?loja=' + encodeURIComponent(q);
    if (q === 'espera' && !servidorFila) url += '&limit=200';
    if (pagina) url += '&offset=' + pagina * 80;
    return fetchJson(url).then(function (j) {
      if (!servidorFila || seq !== sequenciaLista || !j || !j.ok || q !== 'espera' || pagina + 1 >= paginasFila ||
          j.conversas.length < 80 || (pagina + 1) * 80 >= totalFila) return j;
      return buscarPaginaLista(q, pagina + 1, seq).then(function (mais) {
        if (mais && mais.ok) {
          var ids = new Set(j.conversas.map(function (c) { return c.id; }));
          j.conversas = j.conversas.concat(mais.conversas.filter(function (c) { return !ids.has(c.id); }));
        }
        return j;
      });
    });
  }

  function carregarLista() {
    puxarFila();
    carregarResumo();
    if ($('wa-busca') && ($('wa-busca').value || '').trim()) return Promise.resolve();
    var qLoja = chaveLista();
    if (ehTelaCelular() && !cacheListas[qLoja]) {
      var pronta = lerListaGuardada(qLoja);
      if (pronta && pronta.length) {
        cacheListas[qLoja] = pronta;
        pintarLista(pronta);
      }
    }
    if (qLoja === 'espera') ultimaListaFila = Date.now();
    var seq = ++sequenciaLista;
    return buscarPaginaLista(qLoja, 0, seq).then(
      function (j) {
        if (seq !== sequenciaLista || ($('wa-busca') && $('wa-busca').value.trim())) return;
        if (!j || !j.ok) {
          if (j && j.precisa_login) {
            avisarEnvio(j.erro || 'Sessão expirou — entre de novo em /entrar/.');
          }
          return;
        }
        var rowsLista = j.conversas || [];
        cacheListas[qLoja] = rowsLista;
        gravarListaGuardada(qLoja, rowsLista);
        if (qLoja === chaveLista()) {
          pintarLista(rowsLista);
          alinharChatComLista(rowsLista);
          adiantarMsgsVisiveis(rowsLista);
          avisarPelasConversas(rowsLista);
        }
        if (ehTelaCelular()) window.setTimeout(pedirListaOutra, 2000);
        else pedirListaOutra();
      }
    );
  }

  var listaVistoChat = '';

  var msgsAdiantadas = {};
  var adiantarRodando = false;

  function adiantarMsgsVisiveis(rows) {
    var fila = [];
    for (var i = 0; i < rows.length && fila.length < 4; i++) {
      var id = String((rows[i] && rows[i].id) || '');
      if (!id || cacheMsgs[id] || msgsAdiantadas[id]) continue;
      fila.push(id);
    }
    function passo() {
      if (adiantarRodando || abrindoConversa) return;
      var cid = fila.shift();
      if (!cid) return;
      if (cacheMsgs[cid]) {
        passo();
        return;
      }
      msgsAdiantadas[cid] = true;
      adiantarRodando = true;
      fetchJson('/api/atendimento-whatsapp/mensagens/?conversa_id=' + cid + '&limit=40', { timeoutMs: 20000 }).then(
        function (j) {
          if (j && j.ok && !cacheMsgs[cid]) guardarMsgs(cid, j.mensagens || [], false);
        }
      ).finally(function () {
        adiantarRodando = false;
        if (!abrindoConversa) passo();
      });
    }
    window.setTimeout(passo, 400);
  }

  function alinharChatComLista(rows) {
    if (!convId) return;
    var aberta = null;
    for (var i = 0; i < rows.length; i++) {
      if (Number(rows[i].id) === Number(convId)) {
        aberta = rows[i];
        break;
      }
    }
    if (!aberta) return;
    convNota = String(aberta.nota || '');
    convNotaEm = String(aberta.nota_em || '');
    pintarNotaPassagem();
    if (aberta.loja && aberta.loja !== convLoja) {
      convLoja = aberta.loja;
      pintarLojaTag();
      pintarXfer();
    }
    var fotoAberta = fotoLocal(aberta.foto_url);
    if (fotoAberta && fotoAberta !== convFoto) {
      convFoto = fotoAberta;
      pintarTopoAvatar(convNome, convFoto);
    }
    var chave = String(aberta.ultima_em || '') + '|' + String(aberta.ultima_preview || '');
    if (listaVistoChat && listaVistoChat !== chave) pollMsgs();
    listaVistoChat = chave;
  }

  function pedirListaOutra() {
    if (listaOutraPedida) return;
    listaOutraPedida = true;
    var outra = chaveLista() === 'arquivadas' ? (separarLojas ? 'espera' : 'todas') : 'arquivadas';
    fetchJson('/api/atendimento-whatsapp/conversas/?loja=' + encodeURIComponent(outra)).then(function (j) {
      if (!j || !j.ok || chaveLista() === outra) return;
      cacheListas[outra] = j.conversas || [];
    });
  }

  function lerStatusVistos() {
    try {
      var raw = localStorage.getItem(ST_VISTOS_KEY);
      var arr = raw ? JSON.parse(raw) : [];
      return Array.isArray(arr) ? arr.map(String) : [];
    } catch (e) {
      return [];
    }
  }

  function salvarStatusVisto(id) {
    if (!id) return;
    var vistos = lerStatusVistos();
    var sid = String(id);
    if (vistos.indexOf(sid) >= 0) return;
    vistos.push(sid);
    if (vistos.length > 800) vistos = vistos.slice(-800);
    try {
      localStorage.setItem(ST_VISTOS_KEY, JSON.stringify(vistos));
    } catch (e) {}
  }

  function nomeStatusAutor(a) {
    return (a && (a.nome || a.telefone)) || 'Contato';
  }

  function digitosTel(s) {
    return String(s || '').replace(/\D/g, '');
  }

  function acharStatusIdx(tel, nome) {
    var d = digitosTel(tel);
    var n = String(nome || '')
      .trim()
      .toLowerCase();
    var i;
    for (i = 0; i < statusCache.length; i++) {
      var ad = digitosTel(statusCache[i].telefone);
      if (d && ad && d.slice(-10) === ad.slice(-10)) return i;
    }
    for (i = 0; i < statusCache.length; i++) {
      var nm = String(statusCache[i].nome || '')
        .trim()
        .toLowerCase();
      if (n && nm && (nm === n || nm.indexOf(n) === 0 || n.indexOf(nm) === 0)) return i;
    }
    return -1;
  }

  function pintarStatusDoChat() {
    var btn = $('wa-topo-status');
    var ini = $('wa-topo-st-ini');
    if (!btn) return;
    if (!convId) {
      btn.classList.add('hidden');
      return;
    }
    var idx = acharStatusIdx(convTel, convNome);
    if (idx < 0) {
      btn.classList.add('hidden');
      return;
    }
    var autor = statusCache[idx];
    var vistos = lerStatusVistos();
    var temNovo = (autor.itens || []).some(function (it) {
      return vistos.indexOf(String(it.id)) < 0;
    });
    btn.classList.remove('hidden');
    btn.classList.toggle('is-new', temNovo);
    btn.setAttribute('data-st-idx', String(idx));
    if (ini) ini.textContent = nomeStatusAutor(autor).charAt(0).toUpperCase();
  }

  function pintarStatusStrip() {
    pintarStatusDoChat();
  }

  function pintarTopoAvatar(titulo, foto) {
    var av = $('wa-topo-av');
    if (!av) return;
    foto = fotoLocal(foto);
    if (foto) {
      av.innerHTML = '<img alt="" src="' + escapeHtml(foto) + '" />';
      return;
    }
    av.innerHTML =
      '<span id="wa-topo-ini">' + escapeHtml((titulo || '?').charAt(0).toUpperCase()) + '</span>';
  }

  function mostrarBotoesChat(on) {
    var head = $('wa-chat-head');
    if (head) head.classList.toggle('is-empty', !on);
    if (!on) {
      var st = $('wa-topo-status');
      if (st) st.classList.add('hidden');
    }
  }

  function pintarStatusViewer() {
    var autor = statusCache[stAutorIdx];
    if (!autor) return;
    var itens = autor.itens || [];
    var item = itens[stItemIdx];
    if (!item) return;
    var nome = nomeStatusAutor(autor);
    var av = $('wa-st-view-av');
    var nm = $('wa-st-view-nome');
    var hr = $('wa-st-view-hora');
    var cap = $('wa-st-caption');
    var media = $('wa-st-media');
    var bars = $('wa-st-bars');
    if (av) av.textContent = nome.charAt(0).toUpperCase();
    if (nm) nm.textContent = nome;
    if (hr) hr.textContent = item.hora || '';
    if (cap) cap.textContent = item.texto || '';
    if (bars) {
      bars.innerHTML = itens
        .map(function (_it, i) {
          var cls = 'wa-st-bar';
          if (i < stItemIdx) cls += ' is-done';
          else if (i === stItemIdx) cls += ' is-on';
          return '<div class="' + cls + '"><i></i></div>';
        })
        .join('');
    }
    if (media) {
      pararMidiaStatus();
      var html = '';
      if (item.midia_url && (item.tipo_midia === 'image' || item.tipo_midia === 'video' || !item.tipo_midia)) {
        if (item.tipo_midia === 'video') {
          html =
            '<video controls autoplay playsinline src="' + escapeHtml(item.midia_url) + '"></video>';
        } else {
          html = '<img alt="" src="' + escapeHtml(item.midia_url) + '" />';
        }
      } else if (item.texto) {
        html = '<div class="wa-st-txt">' + escapeHtml(item.texto) + '</div>';
        if (cap) cap.textContent = '';
      } else {
        html = '<div class="wa-st-txt">Status</div>';
      }
      media.innerHTML = html;
    }
    salvarStatusVisto(item.id);
    pintarStatusStrip();
  }

  function pararMidiaStatus() {
    var media = $('wa-st-media');
    if (!media) return;
    media.querySelectorAll('audio, video').forEach(function (el) {
      try {
        el.pause();
        el.removeAttribute('src');
        if (typeof el.load === 'function') el.load();
      } catch (e) {}
    });
    media.innerHTML = '';
  }

  function fecharStatusViewer() {
    pararMidiaStatus();
    var box = $('wa-st-view');
    if (box) box.classList.add('hidden');
    document.body.classList.remove('wa-st-open');
  }

  function abrirStatusViewer(idxAutor, idxItem) {
    stAutorIdx = parseInt(idxAutor, 10) || 0;
    stItemIdx = parseInt(idxItem, 10) || 0;
    var autor = statusCache[stAutorIdx];
    if (!autor || !(autor.itens || []).length) return;
    if (stItemIdx >= autor.itens.length) stItemIdx = 0;
    var box = $('wa-st-view');
    if (box) box.classList.remove('hidden');
    document.body.classList.add('wa-st-open');
    pintarStatusViewer();
  }

  function proximoStatusItem() {
    var autor = statusCache[stAutorIdx];
    if (!autor) return fecharStatusViewer();
    if (stItemIdx + 1 < (autor.itens || []).length) {
      stItemIdx += 1;
      pintarStatusViewer();
      return;
    }
    if (stAutorIdx + 1 < statusCache.length) {
      stAutorIdx += 1;
      stItemIdx = 0;
      pintarStatusViewer();
      return;
    }
    fecharStatusViewer();
  }

  function anteriorStatusItem() {
    if (stItemIdx > 0) {
      stItemIdx -= 1;
      pintarStatusViewer();
      return;
    }
    if (stAutorIdx > 0) {
      stAutorIdx -= 1;
      var prev = statusCache[stAutorIdx];
      stItemIdx = Math.max(0, ((prev && prev.itens) || []).length - 1);
      pintarStatusViewer();
    }
  }

  function carregarStatus() {
    return fetchJson('/api/atendimento-whatsapp/status/').then(function (j) {
      if (!j || !j.ok) return;
      statusCache = j.autores || [];
      pintarStatusStrip();
    });
  }

  function trocarFiltroLista(filtro) {
    filtroLista = filtro === 'espera' || filtro === 'nova' ? filtro : 'hora';
    pintarEstadoFiltro();
    pintarLista(listaCache);
  }

  function pintarXfer() {
    var lojaAtual = String(convLoja || '').toLowerCase();
    var n = 1;
    document.querySelectorAll('[data-xfer]').forEach(function (b) {
      var dest = b.getAttribute('data-xfer') || '';
      var esconde = !separarLojas || dest === lojaAtual;
      b.classList.toggle('hidden', esconde);
      if (!esconde) n += 1;
    });
    var mv = $('wa-move');
    if (mv) mv.classList.toggle('is-dois', n < 3);
  }
  function fecharRecado() {
    var box = $('wa-recado');
    var txt = $('wa-recado-txt');
    if (box) box.classList.add('hidden');
    if (txt) txt.value = '';
  }
  function pintarAcoesCompositor() {
    var box = $('wa-compose-actions');
    if (!box) return;
    var mostrar = !!convId && !convArquivada;
    box.classList.toggle('hidden', !mostrar);
    box.classList.toggle('flex', mostrar);
  }

  var convAbreSeq = 0;
  var abrindoConversa = false;
  var cacheListas = {};
  var cacheMsgs = {};
  var cacheMsgsOrdem = [];
  var listaOutraPedida = false;

  function chaveLista() {
    return loja === 'arquivadas' ? 'arquivadas' : separarLojas ? loja : 'todas';
  }

  function guardarMsgs(id, rows, append) {
    var chave = String(id || '');
    if (!chave) return;
    var prev = cacheMsgs[chave] || [];
    var next = append ? prev.concat(rows || []) : (rows || []).slice();
    if (next.length > 120) next = next.slice(next.length - 120);
    cacheMsgs[chave] = next;
    gravarMsgsGuardadas(chave, next);
    var ix = cacheMsgsOrdem.indexOf(chave);
    if (ix >= 0) cacheMsgsOrdem.splice(ix, 1);
    cacheMsgsOrdem.push(chave);
    while (cacheMsgsOrdem.length > 8) {
      var velha = cacheMsgsOrdem.shift();
      delete cacheMsgs[velha];
    }
  }

  function zerarBadgeItemLista(id) {
    var btn = document.querySelector('#wa-lista .wa-item[data-id="' + String(id) + '"]');
    if (!btn) return;
    var unread = btn.querySelector('.wa-unread');
    if (unread) unread.remove();
    btn.classList.remove('has-new');
  }

  function abrirConversa(id, lojaInicial) {
    fecharGavetaFig();
    var proximo = Number(id) || 0;
    if (proximo !== convId) limparGirosAudio();
    mostrarEquipe(null);
    var seq = ++convAbreSeq;
    convId = proximo;
    afterId = 0;
    var item = document.querySelector('#wa-lista .wa-item[data-id="' + convId + '"]');
    document.querySelectorAll('#wa-lista .wa-item.is-on').forEach(function (el) {
      if (el !== item) el.classList.remove('is-on');
    });
    if (item) item.classList.add('is-on');
    convLoja = lojaInicial || (item && item.getAttribute('data-loja')) || loja || '';
    pintarLojaTag();
    convArquivada = !!(item && item.getAttribute('data-arquivada') === '1') || loja === 'arquivadas';
    convNome = (item && item.getAttribute('data-nome')) || 'Conversa #' + convId;
    convTel = (item && item.getAttribute('data-tel')) || '';
    convFoto = (item && item.getAttribute('data-foto')) || '';
    convMsgRev = Number((item && item.getAttribute('data-msg-rev')) || 0) || 0;
    setDigitando(!!(item && item.getAttribute('data-digitando') === '1'));
    convVip = !!(item && item.getAttribute('data-vip') === '1');
    convNota = (item && item.getAttribute('data-nota')) || notaDaConversa(convId);
    convNotaEm = (item && item.getAttribute('data-nota-em')) || '';
    pintarAcoesRecurso();
    limparReply();
    var nomeEl = $('wa-topo-nome');
    if (nomeEl) nomeEl.textContent = convNome;
    pintarTopoAvatar(convNome, convFoto);
    mostrarBotoesChat(true);
    pintarAcoesArquivo();
    pintarStatusDoChat();
    if (!convArquivada && $('wa-move')) {
      $('wa-move').classList.remove('hidden');
      pintarXfer();
    } else if ($('wa-move')) {
      $('wa-move').classList.add('hidden');
    }
    pintarAcoesCompositor();
    fecharRecado();
    telaCel(true);
    pintarBotaoMudo();
    pintarQuick();
    var msgsEl = $('wa-msgs');
    var guardado = cacheMsgs[String(convId)];
    if (msgsEl && guardado && guardado.length) {
      pintarMsgs(guardado, false);
      afterId = guardado[guardado.length - 1].id || 0;
    } else if (msgsEl && item) {
      var prevTxt = '';
      var prevHora = '';
      var pTxt = item.querySelector('.wa-p-txt');
      var pHora = item.querySelector('.wa-t');
      prevTxt = pTxt ? String(pTxt.textContent || '').trim() : '';
      prevHora = pHora && !pHora.hasAttribute('data-fila') ? String(pHora.textContent || '').trim() : '';
      if (prevTxt) {
        pintarMsgs([{ id: 'previa-' + convId, direcao: 'in', texto: prevTxt, hora: prevHora, autor: '' }], false);
      } else {
        msgsEl.innerHTML = '';
      }
    } else if (msgsEl) {
      msgsEl.innerHTML = '';
    }
    zerarBadgeItemLista(convId);
    abrindoConversa = true;
    fetchJson('/api/atendimento-whatsapp/mensagens/?conversa_id=' + convId + '&limit=40', { timeoutMs: 20000 }).then(
      function (j) {
        if (seq !== convAbreSeq) return;
        if (!j || !j.ok) {
          if (msgsEl) {
            msgsEl.innerHTML =
              '<p class="text-sm font-semibold text-slate-500 px-1 py-2">Não carregou. Clique de novo.</p>';
          }
          return;
        }
        mostrarEquipe(j.equipe);
        var rows = j.mensagens || [];
        if (j.audio_texto_id != null) audioTextoId = Number(j.audio_texto_id || 0);
        pintarMsgs(rows, false);
        guardarMsgs(convId, rows, false);
        if (rows.length) afterId = rows[rows.length - 1].id;
        atualizarTextosAudio();
        rows.forEach(function (m) {
          if (m.direcao === 'in' && m.id > lastSeenIn) lastSeenIn = m.id;
        });
        fetch('/api/atendimento-whatsapp/marcar-lida/', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
          body: JSON.stringify({ conversa_id: convId }),
        }).catch(function () {});
        fetchJson('/api/atendimento-whatsapp/ficha/?conversa_id=' + convId).then(function (fj) {
          if (seq !== convAbreSeq) return;
          var f = fj && fj.ficha;
          if (!f) return;
          if (f.nome) {
            convNome = nomeExibicao(f);
            if (nomeEl) nomeEl.textContent = convNome;
            pintarTopoAvatar(convNome, convFoto || fotoLocal(f.foto_url));
          }
          if (f.telefone) convTel = f.telefone;
          if (f.loja) {
            convLoja = f.loja;
            pintarLojaTag();
            pintarXfer();
          }
        });
      }
    ).finally(function () {
      if (seq === convAbreSeq) abrindoConversa = false;
    });
  }

  function limparChatAberto() {
    if (typeof limparFotoPronta === 'function') limparFotoPronta();
    convId = 0;
    convLoja = '';
    convTel = '';
    convNome = '';
    convNota = '';
    convNotaEm = '';
    convFoto = '';
    convArquivada = false;
    afterId = 0;
    convMsgRev = 0;
    limparReply();
    setDigitando(false);
    mostrarEquipe(null);
    var nomeEl = $('wa-topo-nome');
    if (nomeEl) nomeEl.textContent = 'Conversa';
    pintarTopoAvatar('?', '');
    mostrarBotoesChat(false);
    pintarAcoesArquivo();
    if ($('wa-msgs')) $('wa-msgs').innerHTML = '';
    limparGirosAudio();
    if ($('wa-quick')) {
      $('wa-quick').classList.add('hidden');
      $('wa-quick').innerHTML = '';
    }
    if ($('wa-move')) $('wa-move').classList.add('hidden');
    pintarAcoesCompositor();
    fecharRecado();
    pintarLojaTag();
    pintarBotaoMudo();
    fecharGavetaFig();
    var ep = $('wa-emoji-panel');
    if (ep) ep.classList.add('hidden');
  }

  function textoEhRotuloArquivo(texto) {
    var t = String(texto || '').trim();
    if (!t || t.toLowerCase() === '[arquivo]') return true;
    return /\.pdf$/i.test(t) && t.indexOf('\n') < 0 && t.length < 180;
  }

  function htmlCorpoMsg(texto, apagada) {
    var bruto = String(texto || '');
    if (apagada) return '<span class="wa-txt">' + escapeHtml(bruto) + '</span>';
    if (
      bruto === '[imagem]' ||
      bruto === '[áudio]' ||
      bruto === '[figurinha]' ||
      bruto === '[vídeo]' ||
      bruto === '[video]'
    ) {
      bruto = '';
    }
    var resto = [];
    bruto.split('\n').forEach(function (ln) {
      if (ln.trim() === 'Transcrevendo...') return;
      resto.push(ln);
    });
    bruto = resto.join('\n').trim();
    if (!apagada && (bruto === '[áudio]' || bruto === '[audio]')) bruto = '';
    return '<span class="wa-txt">' + escapeHtml(bruto) + '</span>';
  }

  function textoTemFala(texto) {
    var marcas = {
      '[áudio]': 1,
      '[audio]': 1,
      '[mensagem sem texto]': 1,
      'transcrevendo...': 1,
      'não deu pra transcrever. tenta de novo mais tarde.': 1,
    };
    var linhas = String(texto || '')
      .split('\n')
      .map(function (s) { return s.trim(); })
      .filter(Boolean);
    for (var i = 0; i < linhas.length; i++) {
      if (!marcas[linhas[i].toLowerCase()]) return true;
    }
    return false;
  }

  function txtUtilBolha(bubble) {
    if (!bubble) return null;
    var achou = null;
    bubble.querySelectorAll('.wa-txt').forEach(function (n) {
      if (!achou && !n.classList.contains('wa-transcrevendo')) achou = n;
    });
    return achou;
  }

  function bolhaTemFala(bubble) {
    var el = txtUtilBolha(bubble);
    return textoTemFala(el ? el.textContent || '' : '');
  }

  function limparGiroBolha(bubble) {
    if (!bubble) return;
    var id = bubble.getAttribute('data-msg-id') || '';
    bubble.querySelectorAll('.wa-transcrevendo').forEach(function (n) { n.remove(); });
    if (id) delete girosAudio[id];
  }

  function limparGirosAudio() {
    girosAudio = {};
    document.querySelectorAll('#wa-msgs .wa-transcrevendo').forEach(function (n) { n.remove(); });
    document.querySelectorAll('#wa-msgs .wa-transcrever').forEach(function (n) { n.remove(); });
  }

  function mostrarGiro(bubble) {
    if (!bubble || !recursosWa.feat_audio_texto) return;
    var id = bubble.getAttribute('data-msg-id') || '';
    if (!id || id.indexOf('tmp-') === 0) return;
    if (!bubble.querySelector('.wa-transcrevendo')) {
      var span = document.createElement('span');
      span.className = 'wa-txt wa-transcrevendo';
      span.innerHTML = '<span class="wa-giro" aria-hidden="true"></span>Transcrevendo...';
      var btn = bubble.querySelector('.wa-transcrever');
      if (btn) bubble.insertBefore(span, btn);
      else bubble.appendChild(span);
    }
    var botao = bubble.querySelector('.wa-transcrever');
    if (botao) botao.hidden = true;
    if (!girosAudio[id]) girosAudio[id] = 1;
  }

  function garantirBotaoTranscrever(bubble) {
    if (!bubble) return;
    var btn = bubble.querySelector('.wa-transcrever');
    var quer = !!recursosWa.feat_audio_texto && !bolhaTemFala(bubble);
    var girando = !!bubble.querySelector('.wa-transcrevendo');
    if (!quer) {
      if (btn) btn.remove();
      return;
    }
    if (!btn) {
      btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'wa-transcrever';
      btn.setAttribute('data-wa-act', 'transcrever');
      btn.setAttribute('data-msg-id', bubble.getAttribute('data-msg-id') || '');
      btn.textContent = 'Transcrever';
      bubble.appendChild(btn);
    }
    btn.hidden = girando;
  }

  function escreverFalhaAudio(bubble) {
    if (!bubble || !recursosWa.feat_audio_texto) return;
    if (bolhaTemFala(bubble)) {
      limparGiroBolha(bubble);
      return;
    }
    limparGiroBolha(bubble);
    var el = txtUtilBolha(bubble);
    var linhas = String(el ? el.textContent || '' : '')
      .split('\n')
      .map(function (s) { return s.trim(); })
      .filter(Boolean)
      .filter(function (ln) {
        var low = ln.toLowerCase();
        return low !== '[áudio]' && low !== '[audio]' && low !== '[mensagem sem texto]' && low !== 'transcrevendo...';
      });
    if (linhas.indexOf(FALHA_AUDIO) < 0) linhas.push(FALHA_AUDIO);
    var html = '<span class="wa-txt">' + escapeHtml(linhas.join('\n')) + '</span>';
    if (el) el.outerHTML = html;
    else {
      var audio = bubble.querySelector('.wa-aud, .wa-doc, .wa-pic');
      if (audio) audio.insertAdjacentHTML('afterend', html);
      else bubble.insertAdjacentHTML('beforeend', html);
    }
    bubble.setAttribute('data-falha-local', '1');
    garantirBotaoTranscrever(bubble);
  }

  function aplicarTextoAudio(m) {
    var b = document.querySelector('#wa-msgs .wa-b[data-msg-id="' + String(m.id) + '"]');
    if (!b || (b.getAttribute('data-tipo') || '') !== 'audio') return;
    var servidor = String(m.texto || '');
    var falhaSrv = servidor.indexOf(FALHA_AUDIO) >= 0;
    var falaSrv = textoTemFala(servidor);
    if (b.getAttribute('data-falha-local') === '1' && !falhaSrv && !falaSrv) return;
    var el = txtUtilBolha(b);
    var html = htmlCorpoMsg(servidor, !!m.apagada);
    if (el) {
      if (el.outerHTML !== html) el.outerHTML = html;
    } else if (html.indexOf('></span>') < 0 || falaSrv || falhaSrv) {
      var audio = b.querySelector('.wa-aud');
      if (audio) audio.insertAdjacentHTML('afterend', html);
    }
    if (falaSrv) {
      b.removeAttribute('data-falha-local');
      limparGiroBolha(b);
      var btn = b.querySelector('.wa-transcrever');
      if (btn) btn.remove();
      return;
    }
    if (falhaSrv) {
      b.removeAttribute('data-falha-local');
      limparGiroBolha(b);
    }
    garantirBotaoTranscrever(b);
  }

  function revisarAudios(append) {
    var box = $('wa-msgs');
    if (!box) return;
    if (!recursosWa.feat_audio_texto) {
      limparGirosAudio();
      return;
    }
    box.querySelectorAll('.wa-b[data-tipo="audio"]').forEach(function (b) {
      var id = b.getAttribute('data-msg-id') || '';
      var novo = !!append && !b.getAttribute('data-audio-visto');
      b.setAttribute('data-audio-visto', '1');
      var cru = (txtUtilBolha(b) && txtUtilBolha(b).textContent) || '';
      if (cru.indexOf(FALHA_AUDIO) >= 0) {
        limparGiroBolha(b);
        garantirBotaoTranscrever(b);
        return;
      }
      if (bolhaTemFala(b)) {
        limparGiroBolha(b);
        var btn = b.querySelector('.wa-transcrever');
        if (btn) btn.remove();
        return;
      }
      if (novo || String(audioTextoId || '') === id || girosAudio[id]) mostrarGiro(b);
      garantirBotaoTranscrever(b);
    });
  }

  function bolhaAudioAtual(mid, antiga) {
    var atual = document.querySelector('#wa-msgs .wa-b[data-msg-id="' + String(mid || '') + '"]');
    if (atual) return atual;
    if (antiga && antiga.isConnected) return antiga;
    return null;
  }

  function soltarGiroAudio(mid, antiga) {
    var atual = bolhaAudioAtual(mid, antiga);
    if (atual) limparGiroBolha(atual);
    else {
      var id = String(mid || '');
      if (id) delete girosAudio[id];
    }
    return atual;
  }

  function pedirTranscricao(mid, bubble) {
    var id = String(mid || '');
    if (!recursosWa.feat_audio_texto) {
      soltarGiroAudio(mid, bubble);
      return;
    }
    if (id && pedidosAudioVivos[id]) {
      mostrarGiro(bolhaAudioAtual(mid, bubble) || bubble);
      return;
    }
    var seq = (pedidosAudioSeq[id] || 0) + 1;
    if (id) {
      pedidosAudioSeq[id] = seq;
      pedidosAudioVivos[id] = seq;
    }
    mostrarGiro(bubble);
    fetchJson('/api/atendimento-whatsapp/recurso-acao/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ acao: 'audio_texto', mensagem_id: Number(mid) || 0, conversa_id: convId }),
    }).then(function (j) {
      if (id && pedidosAudioSeq[id] !== seq) return;
      if (!recursosWa.feat_audio_texto) {
        soltarGiroAudio(mid, bubble);
        return;
      }
      var atual = bolhaAudioAtual(mid, bubble);
      if (atual && bolhaTemFala(atual)) {
        limparGiroBolha(atual);
        return;
      }
      if (!j || !j.ok) {
        atual = soltarGiroAudio(mid, bubble);
        if (atual) garantirBotaoTranscrever(atual);
        return;
      }
      if (j.estado === 'ocupado') {
        if (atual) escreverFalhaAudio(atual);
        else soltarGiroAudio(mid, bubble);
      }
    }).catch(function () {
      if (id && pedidosAudioSeq[id] !== seq) return;
      if (!recursosWa.feat_audio_texto) {
        soltarGiroAudio(mid, bubble);
        return;
      }
      var atual = bolhaAudioAtual(mid, bubble);
      if (atual) escreverFalhaAudio(atual);
      else soltarGiroAudio(mid, bubble);
    }).then(function () {
      if (id && pedidosAudioVivos[id] === seq) delete pedidosAudioVivos[id];
    });
  }

  function idsTextoAudioPendentes() {
    var vistos = {};
    var ids = [];
    function por(id) {
      id = String(id || '');
      if (!id || id.indexOf('tmp-') === 0 || id.indexOf('previa-') === 0 || vistos[id]) return;
      vistos[id] = 1;
      ids.push(id);
    }
    Object.keys(girosAudio).forEach(function (id) {
      var b = document.querySelector('#wa-msgs .wa-b[data-msg-id="' + String(id) + '"]');
      if (b) por(id);
      else delete girosAudio[id];
    });
    if (audioTextoId) por(audioTextoId);
    var box = $('wa-msgs');
    if (box) {
      var bolhas = box.querySelectorAll('.wa-b');
      var inicio = Math.max(0, bolhas.length - 12);
      for (var i = bolhas.length - 1; i >= inicio; i--) {
        var b = bolhas[i];
        if ((b.getAttribute('data-tipo') || '') !== 'audio') continue;
        if (bolhaTemFala(b)) continue;
        por(b.getAttribute('data-msg-id') || '');
      }
    }
    return ids.slice(0, 8);
  }

  function atualizarTextosAudio() {
    if (!convId || !recursosWa.feat_audio_texto) return Promise.resolve();
    var ids = idsTextoAudioPendentes();
    if (!ids.length) return Promise.resolve();
    var idSnap = convId;
    var seqSnap = convAbreSeq;
    return fetchJson(
      '/api/atendimento-whatsapp/mensagens/?conversa_id=' + idSnap + '&ids=' + ids.join(',')
    ).then(function (j) {
      if (idSnap !== convId || seqSnap !== convAbreSeq || !j || !j.ok) return;
      if (!recursosWa.feat_audio_texto) {
        limparGirosAudio();
        return;
      }
      audioTextoId = Number(j.audio_texto_id || 0);
      (j.mensagens || []).forEach(aplicarTextoAudio);
      (j.abandonados || []).forEach(function (id) {
        var b = document.querySelector('#wa-msgs .wa-b[data-msg-id="' + String(id) + '"]');
        if (b && !bolhaTemFala(b)) escreverFalhaAudio(b);
      });
      revisarAudios(false);
    });
  }

  window.waAudioTextoMudou = function (ligado) {
    recursosWa.feat_audio_texto = !!ligado;
    if (!ligado) {
      audioTextoId = 0;
      limparGirosAudio();
      return;
    }
    revisarAudios(false);
  };

  function pollMsgs() {
    if (!convId) return Promise.resolve();
    var idSnap = convId;
    var seqSnap = convAbreSeq;
    var afterSnap = afterId;
    var url = '/api/atendimento-whatsapp/mensagens/?conversa_id=' + idSnap + '&after_id=' + afterSnap;
    return fetchJson(url).then(function (j) {
      if (idSnap !== convId || seqSnap !== convAbreSeq) return;
      if (j && j.ok) mostrarEquipe(j.equipe);
      if (j && j.audio_texto_id != null) audioTextoId = Number(j.audio_texto_id || 0);
      var rows = (j && j.mensagens) || [];
      if (rows.length) {
        pintarMsgs(rows, true);
        guardarMsgs(idSnap, rows, true);
        rows.forEach(function (m) {
          afterId = Math.max(afterId, m.id);
          if (m.direcao === 'in' && m.id > lastSeenIn) {
            lastSeenIn = m.id;
          }
        });
      }
      return atualizarTextosAudio();
    });
  }

  document.querySelectorAll('.wa-tab').forEach(function (b) {
    b.addEventListener('click', function () {
      loja = b.getAttribute('data-loja') || 'espera';
      try {
        localStorage.setItem(TAB_KEY, loja);
      } catch (e) {}
      setTab();
      limparChatAberto();
      telaCel(false);
      sairSelecao();
      var qAba = chaveLista();
      if (cacheListas[qAba]) pintarLista(cacheListas[qAba]);
      carregarLista();
    });
  });

  document.querySelectorAll('[data-filtro]').forEach(function (b) {
    b.addEventListener('click', function () {
      trocarFiltroLista(b.getAttribute('data-filtro') || 'hora');
    });
  });

  var msgsBoxErro = $('wa-msgs');
  if (msgsBoxErro) {
    msgsBoxErro.addEventListener(
      'error',
      function (ev) {
        var t = ev.target;
        if (!t || !t.classList) return;
        var txt = '';
        if (t.classList.contains('wa-pic')) txt = 'Foto';
        else if (t.classList.contains('wa-aud')) txt = 'Áudio';
        if (!txt || !t.getAttribute('src')) return;
        if (t.getAttribute('data-wa-midia-visto')) return;
        t.setAttribute('data-wa-midia-visto', '1');
        var url = t.getAttribute('src');
        fetch(url, { credentials: 'same-origin' })
          .then(function (r) {
            if (r.body && r.body.cancel) r.body.cancel();
            if (r.status !== 404) return;
            var s = document.createElement('span');
            s.className = 'text-xs text-slate-500';
            s.textContent = txt;
            if (t.parentNode) t.parentNode.replaceChild(s, t);
          })
          .catch(function () {});
      },
      true
    );
  }

  function idsMarcados() {
    return Object.keys(selMap)
      .map(function (id) {
        return Number(id) || 0;
      })
      .filter(Boolean);
  }

  function pintarSelBar() {
    var bar = $('wa-selbar');
    var nEl = $('wa-sel-n');
    var btnModo = $('wa-marcar');
    var n = idsMarcados().length;
    if (bar) bar.hidden = !selModo;
    if (nEl) nEl.textContent = n + (n === 1 ? ' selecionada' : ' selecionadas');
    if (btnModo) {
      btnModo.classList.toggle('is-on', selModo);
      btnModo.setAttribute('aria-pressed', selModo ? 'true' : 'false');
    }
    var naFila = loja !== 'arquivadas';
    var arq = $('wa-sel-arq');
    var reab = $('wa-sel-reab');
    if (arq) arq.hidden = !naFila;
    if (reab) reab.hidden = naFila;
    ['wa-sel-arq', 'wa-sel-reab', 'wa-sel-lidas', 'wa-sel-del'].forEach(function (id) {
      var b = $(id);
      if (b) b.disabled = n < 1;
    });
  }

  function sairSelecao() {
    selModo = false;
    selMap = {};
    document.querySelectorAll('#wa-lista .wa-item.is-sel').forEach(function (el) {
      el.classList.remove('is-sel');
    });
    pintarSelBar();
  }

  function agirSelecao(acao) {
    var ids = idsMarcados();
    if (!ids.length) return;
    if (
      acao === 'apagar' &&
      !window.confirm(
        'Apagar ' +
          ids.length +
          ' conversa' +
          (ids.length > 1 ? 's' : '') +
          ' da lista? (Só no Agro — não apaga no celular.)'
      )
    ) {
      return;
    }
    fetchJson('/api/atendimento-whatsapp/lote/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ acao: acao, ids: ids }),
    }).then(function (j) {
      if (!j || !j.ok) {
        window.alert((j && j.erro) || 'Não fez.');
        return;
      }
      if (ids.indexOf(Number(convId)) >= 0) {
        limparChatAberto();
        telaCel(false);
      }
      sairSelecao();
      carregarEstado();
      carregarLista();
    });
  }

  var btnMarcar = $('wa-marcar');
  if (btnMarcar) {
    btnMarcar.addEventListener('click', function () {
      if (selModo) sairSelecao();
      else {
        selModo = true;
        pintarSelBar();
      }
    });
  }
  var btnSelTodas = $('wa-sel-todas');
  if (btnSelTodas) {
    btnSelTodas.addEventListener('click', function () {
      document.querySelectorAll('#wa-lista .wa-item[data-id]').forEach(function (el) {
        var id = el.getAttribute('data-id') || '';
        if (!id) return;
        selMap[id] = true;
        el.classList.add('is-sel');
      });
      pintarSelBar();
    });
  }
  var btnSelFim = $('wa-sel-fim');
  if (btnSelFim) btnSelFim.addEventListener('click', sairSelecao);
  var btnSelArq = $('wa-sel-arq');
  if (btnSelArq) btnSelArq.addEventListener('click', function () { agirSelecao('arquivar'); });
  var btnSelReab = $('wa-sel-reab');
  if (btnSelReab) btnSelReab.addEventListener('click', function () { agirSelecao('reabrir'); });
  var btnSelLidas = $('wa-sel-lidas');
  if (btnSelLidas) btnSelLidas.addEventListener('click', function () { agirSelecao('lidas'); });
  var btnSelDel = $('wa-sel-del');
  if (btnSelDel) btnSelDel.addEventListener('click', function () { agirSelecao('apagar'); });

  $('wa-lista').addEventListener('click', function (ev) {
    var btn = ev.target.closest('[data-id]');
    if (!btn) return;
    if (selModo) {
      var id = btn.getAttribute('data-id') || '';
      if (!id) return;
      if (selMap[id]) delete selMap[id];
      else selMap[id] = true;
      btn.classList.toggle('is-sel', !!selMap[id]);
      pintarSelBar();
      return;
    }
    abrirConversa(btn.getAttribute('data-id'));
  });

  var menuCtx = document.createElement('div');
  menuCtx.id = 'wa-ctx';
  menuCtx.className = 'wa-ctx';
  menuCtx.hidden = true;
  document.body.appendChild(menuCtx);

  function fecharCtx() {
    menuCtx.hidden = true;
    menuCtx.innerHTML = '';
  }

  function abrirCtx(x, y, itens) {
    menuCtx.innerHTML = itens
      .map(function (it) {
        return (
          '<button type="button" class="wa-ctx-btn" data-ctx="' +
          it.id +
          '">' +
          escapeHtml(it.label) +
          '</button>'
        );
      })
      .join('');
    menuCtx.hidden = false;
    var largura = 240;
    menuCtx.style.left = Math.max(8, Math.min(x, window.innerWidth - largura - 8)) + 'px';
    menuCtx.style.top = Math.max(8, Math.min(y, window.innerHeight - 120)) + 'px';
  }

  $('wa-lista').addEventListener('contextmenu', function (ev) {
    var btn = ev.target.closest('.wa-item[data-id]');
    if (!btn) return;
    ev.preventDefault();
    var arq = btn.getAttribute('data-arquivada') === '1';
    abrirCtx(ev.clientX, ev.clientY, [
      { id: 'selecionar', label: 'Selecionar' },
      { id: 'nao-lida', label: 'Marcar como não lida' },
      arq
        ? { id: 'reabrir', label: 'Reabrir conversa' }
        : { id: 'arquivar', label: 'Arquivar conversa' },
      { id: 'apagar', label: 'Apagar conversa' },
    ]);
    menuCtx.setAttribute('data-modo', 'conversa');
    menuCtx.setAttribute('data-cid', btn.getAttribute('data-id') || '');
  });

  menuCtx.addEventListener('click', function (ev) {
    var b = ev.target.closest('[data-ctx]');
    if (!b) return;
    ev.stopPropagation();
    var acao = b.getAttribute('data-ctx');
    if (menuCtx.getAttribute('data-modo') === 'msg') {
      var mid = menuCtx.getAttribute('data-mid') || '';
      var bubble = mid ? document.querySelector('#wa-msgs .wa-b[data-msg-id="' + mid + '"]') : null;
      fecharCtx();
      if (acao === 'responder' && mid) setReplyBar(mid, textoBolha(bubble));
      if (acao === 'salvar-fig' && mid) salvarFigurinha(mid);
      return;
    }
    var id = menuCtx.getAttribute('data-cid');
    fecharCtx();
    if (acao === 'selecionar') {
      selModo = true;
      if (id) {
        selMap[id] = true;
        var item = document.querySelector('#wa-lista .wa-item[data-id="' + id + '"]');
        if (item) item.classList.add('is-sel');
      }
      pintarSelBar();
      return;
    }
    if (acao === 'nao-lida') {
      fetchJson('/api/atendimento-whatsapp/marcar-nao-lida/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ conversa_id: Number(id) }),
      }).then(function (j) {
        if (!j || !j.ok) {
          window.alert((j && j.erro) || 'Não marcou.');
          return;
        }
        carregarEstado();
        carregarLista();
      });
      return;
    }
    if (acao === 'apagar') {
      if (!window.confirm('Apagar esta conversa da lista? (Só no Agro — não apaga no celular.)')) return;
    }
    var url =
      acao === 'reabrir'
        ? '/api/atendimento-whatsapp/reabrir/'
        : acao === 'apagar'
          ? '/api/atendimento-whatsapp/excluir/'
          : '/api/atendimento-whatsapp/concluir/';
    fetchJson(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ conversa_id: Number(id) }),
    }).then(function (j) {
      if (!j || !j.ok) {
        window.alert((j && j.erro) || 'Não fez.');
        return;
      }
      if (String(convId) === String(id)) {
        limparChatAberto();
        telaCel(false);
      }
      carregarEstado();
      carregarLista();
    });
  });

  document.addEventListener('click', fecharCtx);
  document.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape') fecharCtx();
  });

  var MIDIA_TETO = 3 * 1024 * 1024;
  var MIDIA_IMAGEM = 5 * 1024 * 1024;
  var recStream = null;
  var recChunks = [];
  var recObj = null;

  function horaAgoraWa() {
    var d = new Date();
    var h = d.getHours();
    var m = d.getMinutes();
    return (h < 10 ? '0' : '') + h + ':' + (m < 10 ? '0' : '') + m;
  }

  var enviandoMsg = false;
  var aguardandoPinEnvio = false;
  var enviandoTimer = 0;

  function liberarEnvioUi() {
    enviandoMsg = false;
    if (enviandoTimer) {
      window.clearTimeout(enviandoTimer);
      enviandoTimer = 0;
    }
    var btn = $('wa-send');
    if (btn) btn.disabled = false;
    atualizarBarra();
  }

  function avisarEnvio(msg) {
    if (typeof waToast === 'function') waToast(msg, false);
    else window.alert(msg);
  }

  function salvarFigurinha(mid) {
    return fetchJson('/api/atendimento-whatsapp/figurinhas/salvar/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ mensagem_id: Number(mid) || 0 }),
    }).then(function (j) {
      if (!j || !j.ok) {
        avisarEnvio((j && j.erro) || 'Não salvou a figurinha.');
        return j;
      }
      pintarFigsSalvas(j.figurinhas || []);
      avisarEnvio((j && j.aviso) || 'Figurinha salva.');
      return j;
    });
  }

  function payloadTemAnexo(p) {
    var tipo = String((p && p.tipo_midia) || '');
    return tipo === 'audio' || tipo === 'image' || tipo === 'sticker' || !!(p && (p.midia_b64 || p.figurinha_id));
  }

  function clonarPayload(p) {
    var c = {};
    if (!p) return c;
    Object.keys(p).forEach(function (k) { c[k] = p[k]; });
    return c;
  }

  function segurarAnexoAtePin(payload, textoVolta) {
    var guardado = clonarPayload(payload);
    return pedirPinERetomarEnvio(guardado, textoVolta || '', 'Digite o PIN para atender.');
  }

  /** Abre PIN e retoma envio; cancelar / timeout solta a trava `aguardandoPinEnvio`. */
  function pedirPinERetomarEnvio(payload, textoVolta, erroMsg) {
    var msg = erroMsg || 'Digite o PIN para atender.';
    var vivo = true;
    // Clone na hora: o texto/blob tem que viver no payload, não no Digite.
    var guardado = clonarPayload(payload);
    var ehAnexo = payloadTemAnexo(guardado);
    var textoGuardado = String(textoVolta || guardado.texto || '').trim();
    if (!ehAnexo && !textoGuardado && $('wa-input')) {
      textoGuardado = String($('wa-input').value || '').trim();
    }
    if (!ehAnexo && textoGuardado) {
      guardado.texto = textoGuardado;
    }
    aguardandoPinEnvio = true;
    var tSeg = 0;
    function restaurarDigite() {
      if (ehAnexo || !textoGuardado || !$('wa-input')) return;
      var atualDig = String($('wa-input').value || '').trim();
      // Só não mexe se a pessoa já escreveu OUTRA mensagem na espera.
      if (atualDig && atualDig !== textoGuardado) return;
      $('wa-input').value = textoGuardado;
      atualizarBarra();
    }
    // Digite fica visível durante o PIN (só mensagem de texto).
    restaurarDigite();
    function soltarPin(restaurar) {
      if (!vivo) return;
      vivo = false;
      window.clearTimeout(tSeg);
      aguardandoPinEnvio = false;
      if (restaurar) restaurarDigite();
    }
    function fecharPinTimeout() {
      if (!vivo) return;
      // PIN ainda validando no servidor: espera — não descarta envio concluído.
      if (typeof window.gmSspinEstaValidando === 'function' && window.gmSspinEstaValidando()) {
        tSeg = window.setTimeout(fecharPinTimeout, 4000);
        return;
      }
      soltarPin(true);
      try {
        if (typeof window.gmSspinCancelarPedido === 'function') {
          window.gmSspinCancelarPedido();
        }
      } catch (_) {}
      avisarEnvio('PIN demorou — tente de novo.');
    }
    tSeg = window.setTimeout(fecharPinTimeout, 20000);
    function retomarEnvio() {
      if (!vivo) return;
      vivo = false;
      window.clearTimeout(tSeg);
      aguardandoPinEnvio = false;
      var p = clonarPayload(guardado);
      // Áudio/anexo: mantém midia_b64/figurinha e reenvia sozinho após o PIN.
      if (payloadTemAnexo(p)) {
        if (!p.midia_b64 && !p.figurinha_id) {
          avisarEnvio('Áudio/anexo perdido — envie de novo.');
          return;
        }
        enviarPayload(p, '', { posPin: true });
        return;
      }
      // Fonte da verdade = texto carimbado no clone. Digite vazio NÃO apaga o envio.
      var atual = $('wa-input') ? String($('wa-input').value || '').trim() : '';
      var textoFinal = String(p.texto || textoGuardado || '').trim();
      if (atual && atual !== textoFinal) {
        textoFinal = atual;
      }
      if (!textoFinal) {
        avisarEnvio('Digite a mensagem e envie de novo.');
        restaurarDigite();
        return;
      }
      p.texto = textoFinal;
      enviarPayload(p, textoFinal, { posPin: true });
    }
    if (typeof window.gmSspinGarantirOperador === 'function') {
      window.gmSspinGarantirOperador(retomarEnvio, {
        titulo: 'Digite o PIN para atender',
        onCancel: function () {
          soltarPin(true);
        },
      });
      return true;
    }
    if (
      window.gmSspinAbrirSeErroPin &&
      window.gmSspinAbrirSeErroPin(msg, retomarEnvio, {
        titulo: 'Digite o PIN para atender',
        onCancel: function () {
          soltarPin(true);
        },
      })
    ) {
      return true;
    }
    soltarPin(true);
    return false;
  }

  function enviarPayload(payload, textoVolta, optsEnvio) {
    optsEnvio = optsEnvio || {};
    var btn = $('wa-send');
    if (!convId) {
      avisarEnvio('Abra uma conversa na lista antes de enviar.');
      return;
    }
    if (enviandoMsg || aguardandoPinEnvio) {
      avisarEnvio(aguardandoPinEnvio ? 'Digite o PIN para atender.' : 'Ainda enviando… aguarde 1 instante.');
      return;
    }
    var cid = convId;
    if (payload.conversa_id && Number(payload.conversa_id) !== cid) return;
    if (separarLojas && convLoja === 'pendente' && (loja === 'espera' || loja === 'arquivadas') && !payload.loja_painel) {
      waDlg({ mode: 'loja', title: 'Qual loja vai atender?',
        text: 'Este cliente ainda está sem loja. Escolha a loja para enviar sua resposta.'
      }).then(function (destino) {
        if (cid !== convId || (destino !== 'centro' && destino !== 'vila')) return;
        payload.loja_painel = destino;
        enviarPayload(payload, textoVolta, optsEnvio);
      });
      return;
    }
    // Ensaio: TTL curto no servidor — passa pelo garantir (se fresco, segue na hora).
    // posPin: evita loop depois que o PIN/garantir já liberou.
    var ensaioPinCurto =
      !optsEnvio.posPin && !!(window.__WA_ENSAIO_PIN_TTL_S && Number(window.__WA_ENSAIO_PIN_TTL_S) > 0);
    if (!nomeOperadorPin() || ensaioPinCurto) {
      if (payloadTemAnexo(payload) && segurarAnexoAtePin(payload, textoVolta)) return;
      if (pedirPinERetomarEnvio(payload, textoVolta, 'Digite o PIN para atender.')) return;
      if (!ensaioPinCurto) {
        avisarEnvio('Digite o PIN para atender.');
        trocarOperadorPin();
        return;
      }
    }
    var tok = csrf();
    if (!tok) {
      avisarEnvio('Sessão sem token — Ctrl+F5 e entre de novo.');
      return;
    }
    enviandoMsg = true;
    if (btn) btn.disabled = true;
    // Limpa o campo só com o envio travado (evita seta morta + texto sumido)
    if (textoVolta && $('wa-input')) {
      $('wa-input').value = '';
      atualizarBarra();
    }
    // Trava máxima: se a rede engasgar, a seta NÃO fica morta
    enviandoTimer = window.setTimeout(function () {
      if (!enviandoMsg) return;
      liberarEnvioUi();
      avisarEnvio('Envio travou — texto restaurado. Tente de novo.');
      if (textoVolta && $('wa-input') && !$('wa-input').value) {
        $('wa-input').value = textoVolta;
        atualizarBarra();
      }
    }, 15000);

    var aoEnviar = payload._aoEnviar;
    delete payload._aoEnviar;
    if (!payload.loja_painel && (loja === 'centro' || loja === 'vila')) payload.loja_painel = loja;
    if (replyToId && !payload.reply_to_id) payload.reply_to_id = replyToId;
    var opEnvio = nomeOperadorPin();
    if (opEnvio && !payload.operador_nome) payload.operador_nome = opEnvio;
    var replySnap = replyToTxt;
    var replyIdSnap = replyToId;
    limparReply();
    // Bolha na hora (sensação de enviado) — o Zap do cliente ainda passa pela ponte.
    var tempId = 'tmp-' + Date.now();
    var tipo = String(payload.tipo_midia || '');
    var textoPrev = String(payload.texto || '').trim();
    if (!textoPrev) {
      if (tipo === 'sticker') textoPrev = '[figurinha]';
      else if (tipo === 'image') textoPrev = '[imagem]';
      else if (tipo === 'audio') textoPrev = '[áudio]';
    }
    var midiaPrev = '';
    if (tipo === 'sticker' && payload.fig_url) midiaPrev = String(payload.fig_url);
    else if ((tipo === 'image' || tipo === 'sticker') && payload.midia_b64) {
      midiaPrev = 'data:' + (payload.mime || 'image/jpeg') + ';base64,' + payload.midia_b64;
    }
    pintarMsgs(
      [
        {
          id: tempId,
          direcao: 'out',
          texto: textoPrev,
          autor: nomeOperadorPin() || 'Você',
          hora: horaAgoraWa(),
          tipo_midia: tipo,
          midia_url: midiaPrev,
          pendente: true,
          ack: 0,
          reply_texto: replyIdSnap ? replySnap : '',
          reply_wa_id: replyIdSnap ? 'tmp' : '',
        },
      ],
      true
    );

    fetchJson('/api/atendimento-whatsapp/enviar/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': tok },
      body: JSON.stringify(payload),
      timeoutMs: 12000,
    })
      .then(function (j) {
        var tmp = document.querySelector('[data-msg-id="' + tempId + '"]');
        if (tmp) tmp.remove();
        if (!j || !j.ok) {
          var pedePin = !!(j && j.precisa_pin);
          if (!pedePin && window.gmSspinErroPedePin && window.gmSspinErroPedePin((j && j.erro) || '')) pedePin = true;
          if (pedePin) {
            try { localStorage.removeItem('gm_sspin_operador'); } catch (_) {}
            pintarOperadorPin();
            if (!aguardandoPinEnvio) {
              var alvoPin = clonarPayload(payload);
              if (aoEnviar) alvoPin._aoEnviar = aoEnviar;
              var voltaPin = String(textoVolta || (payload && payload.texto) || '').trim();
              // Clone + texto carimbado: Digite vazio após o clear do envio não mata o retomar.
              if (pedirPinERetomarEnvio(alvoPin, voltaPin, j.erro || 'Digite o PIN para atender.')) {
                return;
              }
            }
            if (textoVolta && $('wa-input')) {
              $('wa-input').value = textoVolta;
              atualizarBarra();
            }
            trocarOperadorPin();
          }
          avisarEnvio((j && j.erro) || 'Não enviou.');
          if (textoVolta && $('wa-input')) {
            $('wa-input').value = textoVolta;
            atualizarBarra();
          }
          return;
        }
        if (cid !== convId) {
          carregarEstado();
          carregarLista();
          return;
        }
        if (j.loja && convLoja !== j.loja) {
          convLoja = j.loja;
          pintarLojaTag();
          pintarXfer();
        }
        if (typeof aoEnviar === 'function') aoEnviar();
        if (loja === 'espera') carregarEstado();
        if (j.mensagem) {
          pintarMsgs([j.mensagem], true);
          afterId = Math.max(afterId, j.mensagem.id || 0);
        } else {
          pollMsgs();
        }
        carregarLista();
      })
      .catch(function () {
        var tmp = document.querySelector('[data-msg-id="' + tempId + '"]');
        if (tmp) tmp.remove();
        avisarEnvio('Falha de rede ao enviar.');
        if (textoVolta && $('wa-input')) {
          $('wa-input').value = textoVolta;
          atualizarBarra();
        }
      })
      .finally(function () {
        liberarEnvioUi();
      });
  }

  function arquivoParaB64(file, ok, teto) {
    if (!file) return;
    var limite = teto || MIDIA_TETO;
    if (file.size > limite) {
      var mb = Math.round(limite / (1024 * 1024));
      window.alert('Arquivo grande demais (máximo ' + mb + ' MB). Mande um arquivo menor.');
      return;
    }
    var r = new FileReader();
    r.onload = function () {
      var s = String(r.result || '');
      var b64 = s.indexOf(',') >= 0 ? s.split(',')[1] : s;
      ok(b64, file.type || '', file.name || '');
    };
    r.readAsDataURL(file);
  }

  var recTimer = 0;
  var recSecs = 0;

  function fmtRec(s) {
    var m = Math.floor(s / 60);
    var r = s % 60;
    return m + ':' + (r < 10 ? '0' : '') + r;
  }

  function ligarRecUi(on) {
    var mic = $('wa-mic');
    var bar = $('wa-rec-bar');
    var t = $('wa-rec-t');
    var form = $('wa-form');
    if (form) form.classList.toggle('is-rec', !!on);
    if (mic) mic.classList.toggle('is-rec', !!on);
    if (bar) bar.classList.toggle('hidden', !on);
    if (recTimer) {
      clearInterval(recTimer);
      recTimer = 0;
    }
    recSecs = 0;
    if (on) {
      if (t) t.textContent = '0:00';
      recTimer = setInterval(function () {
        recSecs += 1;
        if (t) t.textContent = fmtRec(recSecs);
      }, 1000);
    }
    atualizarBarra();
  }

  function atualizarBarra() {
    var inp = $('wa-input');
    var send = $('wa-send');
    var mic = $('wa-mic');
    var rec = !!recObj;
    var tem = !!(inp && String(inp.value || '').trim()) || !!fotoPronta;
    if (inp && inp.tagName === 'TEXTAREA') {
      inp.style.height = 'auto';
      var teto = 120;
      var precisa = inp.scrollHeight;
      inp.style.height = Math.min(Math.max(precisa, 40), teto) + 'px';
      inp.style.overflowY = precisa > teto ? 'auto' : 'hidden';
    }
    var temRec = typeof window.MediaRecorder === 'function' && navigator.mediaDevices && navigator.mediaDevices.getUserMedia;
    if (send) send.classList.toggle('hidden', rec || !tem);
    if (mic && temRec) mic.classList.toggle('hidden', rec ? false : tem);
  }

  function pararRec(enviar) {
    var cancel = $('wa-mic-x');
    ligarRecUi(false);
    if (cancel) cancel.classList.add('hidden');
    if (!recObj) {
      if (recStream) recStream.getTracks().forEach(function (t) { t.stop(); });
      recStream = null;
      return;
    }
    recObj.onstop = function () {
      if (recStream) recStream.getTracks().forEach(function (t) { t.stop(); });
      recStream = null;
      var mime = (recObj && recObj.mimeType) || 'audio/webm';
      recObj = null;
      if (!enviar) {
        recChunks = [];
        return;
      }
      var blob = new Blob(recChunks, { type: mime });
      recChunks = [];
      if (!blob.size) {
        window.alert('Não gravou áudio.');
        return;
      }
      if (blob.size > MIDIA_TETO) {
        window.alert('Áudio grande demais (máximo 3 MB). Grave mais curto.');
        return;
      }
      var fr = new FileReader();
      fr.onload = function () {
        var s = String(fr.result || '');
        var b64 = s.indexOf(',') >= 0 ? s.split(',')[1] : s;
        enviarPayload({
          conversa_id: convId,
          texto: '',
          tipo_midia: 'audio',
          midia_b64: b64,
          mime: mime,
          nome_arquivo: 'audio.webm',
        });
      };
      fr.readAsDataURL(blob);
    };
    try {
      recObj.stop();
    } catch (_) {
      recObj = null;
    }
  }

  function ligarMicUi() {
    var temRec = typeof window.MediaRecorder === 'function' && navigator.mediaDevices && navigator.mediaDevices.getUserMedia;
    var mic = $('wa-mic');
    var arq = $('wa-audio-arq');
    if (temRec) {
      if (mic) mic.classList.remove('hidden');
      if (arq) arq.classList.add('hidden');
    } else {
      if (mic) mic.classList.add('hidden');
      if (arq) arq.classList.remove('hidden');
    }
  }
  ligarMicUi();
  atualizarBarra();
  var inpBarra = $('wa-input');
  if (inpBarra) {
    inpBarra.addEventListener('input', atualizarBarra);
    inpBarra.addEventListener('input', avisarDigitacao);
  }

  var fotoBtn = $('wa-foto');
  var fotoInp = $('wa-foto-inp');
  if (fotoBtn && fotoInp) {
    fotoBtn.addEventListener('click', function () {
      if (!convId) {
        window.alert('Abra uma conversa primeiro.');
        return;
      }
      fotoInp.value = '';
      fotoInp.click();
    });
    fotoInp.addEventListener('change', function () {
      var f = fotoInp.files && fotoInp.files[0];
      fotoInp.value = '';
      if (!f) return;
      armarFoto(f);
    });
  }
  var fotoX = $('wa-foto-prev-x');
  if (fotoX) {
    fotoX.addEventListener('click', function () {
      limparFotoPronta();
      atualizarBarra();
    });
  }
  var fotoEnviar = $('wa-foto-enviar');
  if (fotoEnviar) {
    fotoEnviar.addEventListener('click', function (ev) {
      ev.preventDefault();
      dispararTextoComposer();
    });
  }
  var fotoLeg = $('wa-foto-legenda');
  if (fotoLeg) {
    fotoLeg.addEventListener('keydown', function (ev) {
      if (ev.key !== 'Enter' || ev.shiftKey || ev.isComposing || ev.keyCode === 229) return;
      ev.preventDefault();
      dispararTextoComposer();
    });
    fotoLeg.addEventListener('input', function () {
      fotoLeg.style.height = 'auto';
      fotoLeg.style.height = Math.min(fotoLeg.scrollHeight, 112) + 'px';
    });
  }

  var fotoPronta = null;
  function limparFotoPronta() {
    fotoPronta = null;
    var box = $('wa-foto-prev');
    var img = $('wa-foto-prev-img');
    var leg = $('wa-foto-legenda');
    if (box) box.classList.add('hidden');
    if (img) img.removeAttribute('src');
    if (leg) leg.value = '';
  }
  function passoReducaoFoto(qualidade, escala) {
    if (qualidade > 0.46) {
      return { qualidade: Math.max(0.46, Math.round((qualidade - 0.1) * 100) / 100), escala: escala };
    }
    if (escala > 0.05) {
      return { qualidade: 0.62, escala: Math.round(escala * 0.65 * 1000) / 1000 };
    }
    return null;
  }
  function reduzirFoto(file, teto, pronto) {
    if (!file || file.size <= teto) {
      pronto(file);
      return;
    }
    var url = URL.createObjectURL(file);
    var img = new Image();
    img.onload = function () {
      URL.revokeObjectURL(url);
      var w0 = img.naturalWidth || img.width || 1;
      var h0 = img.naturalHeight || img.height || 1;
      var qualidade = 0.86;
      var escala = 1;
      var giros = 0;
      function tentar() {
        giros += 1;
        var canvas = document.createElement('canvas');
        canvas.width = Math.max(1, Math.round(w0 * escala));
        canvas.height = Math.max(1, Math.round(h0 * escala));
        var ctx = canvas.getContext('2d');
        if (!ctx) {
          pronto(file);
          return;
        }
        ctx.drawImage(img, 0, 0, canvas.width, canvas.height);
        canvas.toBlob(function (blob) {
          if (blob && blob.size <= teto) {
            pronto(blob);
            return;
          }
          var prox = passoReducaoFoto(qualidade, escala);
          if (!prox || giros > 28) {
            pronto(blob || file);
            return;
          }
          qualidade = prox.qualidade;
          escala = prox.escala;
          tentar();
        }, 'image/jpeg', qualidade);
      }
      tentar();
    };
    img.onerror = function () {
      URL.revokeObjectURL(url);
      window.alert('Não deu para preparar essa foto.');
    };
    img.src = url;
  }
  function armarFoto(f) {
    if (!f || !convId) return;
    if (String(f.type || '').indexOf('image/') !== 0) {
      window.alert('Só imagem.');
      return;
    }
    reduzirFoto(f, MIDIA_IMAGEM, function (blob) {
      var nome = f.name || 'foto.jpg';
      if (blob && blob.type === 'image/jpeg' && !/\.jpe?g$/i.test(nome)) {
        nome = nome.replace(/\.[^.]+$/, '') + '.jpg';
      }
      arquivoParaB64(blob || f, function (b64, mime) {
        fotoPronta = {
          b64: b64,
          mime: mime || 'image/jpeg',
          nome: nome,
        };
        var box = $('wa-foto-prev');
        var img = $('wa-foto-prev-img');
        if (img) img.src = 'data:' + fotoPronta.mime + ';base64,' + b64;
        if (box) box.classList.remove('hidden');
        atualizarBarra();
        var campo = $('wa-foto-legenda');
        if (campo) campo.focus();
      }, (blob && blob.size) || f.size);
    });
  }

  document.addEventListener('paste', function (ev) {
    if (!convId) return;
    var alvo = ev.target;
    if (alvo && alvo.closest && (alvo.closest('#wa-bot-form') || alvo.closest('#wa-busca'))) return;
    var cd = ev.clipboardData;
    if (!cd || !cd.items) return;
    var file = null;
    for (var i = 0; i < cd.items.length; i++) {
      var it = cd.items[i];
      if (it.kind === 'file' && String(it.type || '').indexOf('image/') === 0) {
        file = it.getAsFile();
        break;
      }
    }
    if (!file) return;
    ev.preventDefault();
    armarFoto(file);
  });

  var micBtn = $('wa-mic');
  var micX = $('wa-mic-x');
  if (micBtn) {
    micBtn.addEventListener('click', function () {
      if (!convId) {
        window.alert('Abra uma conversa primeiro.');
        return;
      }
      if (recObj) {
        pararRec(true);
        return;
      }
      navigator.mediaDevices.getUserMedia({ audio: true }).then(function (stream) {
        recStream = stream;
        recChunks = [];
        var opts = {};
        if (window.MediaRecorder.isTypeSupported && MediaRecorder.isTypeSupported('audio/webm;codecs=opus')) {
          opts.mimeType = 'audio/webm;codecs=opus';
        }
        recObj = new MediaRecorder(stream, opts);
        recObj.ondataavailable = function (e) {
          if (e.data && e.data.size) recChunks.push(e.data);
        };
        recObj.start();
        ligarRecUi(true);
        if (micX) micX.classList.remove('hidden');
      }).catch(function () {
        window.alert('Não deu para gravar. Permita o microfone ou mande um arquivo de áudio.');
      });
    });
  }
  if (micX) {
    micX.addEventListener('click', function () {
      pararRec(false);
    });
  }
  var audioArq = $('wa-audio-arq');
  var audioInp = $('wa-audio-inp');
  if (audioArq && audioInp) {
    audioArq.addEventListener('click', function () {
      if (!convId) {
        window.alert('Abra uma conversa primeiro.');
        return;
      }
      audioInp.value = '';
      audioInp.click();
    });
    audioInp.addEventListener('change', function () {
      var f = audioInp.files && audioInp.files[0];
      audioInp.value = '';
      if (!f) return;
      arquivoParaB64(f, function (b64, mime, nome) {
        enviarPayload({
          conversa_id: convId,
          texto: '',
          tipo_midia: 'audio',
          midia_b64: b64,
          mime: mime || 'audio/ogg',
          nome_arquivo: nome || 'audio.ogg',
        });
      });
    });
  }

  function pinZapAberto() {
    var root = document.getElementById('sspin-root');
    if (!root) return false;
    if (root.getAttribute('aria-hidden') === 'true') return false;
    return !root.classList.contains('pointer-events-none');
  }

  function dispararTextoComposer() {
    if (pinZapAberto()) return;
    var inp = $('wa-input');
    var leg = $('wa-foto-legenda');
    var t = fotoPronta
      ? ((leg && leg.value) || '').trim()
      : ((inp && inp.value) || '').trim();
    if (!convId) {
      avisarEnvio('Abra uma conversa na lista antes de enviar.');
      return;
    }
    if (!t && !fotoPronta) return;
    if (enviandoMsg) {
      avisarEnvio('Ainda enviando… aguarde.');
      return;
    }
    var payload = { conversa_id: convId, texto: t };
    if (fotoPronta) {
      payload.tipo_midia = 'image';
      payload.midia_b64 = fotoPronta.b64;
      payload.mime = fotoPronta.mime;
      payload.nome_arquivo = fotoPronta.nome;
      payload._aoEnviar = limparFotoPronta;
    }
    enviarPayload(payload, fotoPronta ? '' : t);
  }

  $('wa-form').addEventListener('submit', function (ev) {
    ev.preventDefault();
    dispararTextoComposer();
  });

  var sendBtn = $('wa-send');
  if (sendBtn) {
    // type=button evita click+submit duplo (1º some o texto, 2º seta morta)
    try {
      sendBtn.type = 'button';
    } catch (_) {}
    sendBtn.addEventListener('click', function (ev) {
      ev.preventDefault();
      ev.stopPropagation();
      dispararTextoComposer();
    });
  }
  if (inpBarra) {
    /* Enter envia; Shift+Enter pula linha (padrão WhatsApp — não remover). */
    inpBarra.addEventListener('keydown', function (ev) {
      if (ev.key !== 'Enter') return;
      if (ev.isComposing || ev.keyCode === 229) return;
      if (ev.shiftKey) return;
      ev.preventDefault();
      dispararTextoComposer();
    });
  }

  var lojaTag = $('wa-loja-tag');
  if (lojaTag) {
    lojaTag.addEventListener('click', function (ev) {
      ev.stopPropagation();
      var pop = $('wa-loja-pop');
      if (pop) pop.classList.toggle('hidden');
    });
  }
  // A etiqueta e os botões do rodapé respeitam os mesmos ajustes de repasse.
  function passarAtendimento(dest, fecharAoPassar) {
    var cid = convId;
    if (!cid || !separarLojas) return;
    var reset = dest === 'reset';
    var nome = dest === 'vila' ? 'Vila' : 'Centro';
    var txt = reset
      ? 'Tirar a loja e mandar o menu de novo para o cliente escolher?'
      : 'Passar este atendimento para a ' + nome + '? ' +
        (xferAvisarCliente ? 'O cliente é avisado no Zap.' : 'O cliente NÃO recebe aviso no Zap.');
    waConfirm(txt, reset ? 'Escolher de novo' : 'Passar atendimento').then(function (ok) {
      if (!ok || cid !== convId) return;
      var pNota = !reset && recursosWa.feat_xfer_nota
        ? waPrompt('Nota interna para a outra loja (opcional):', '', 'Nota interna')
        : Promise.resolve('');
      pNota.then(function (nota) {
        if (nota === null || cid !== convId || !separarLojas) return;
        fetchJson('/api/atendimento-whatsapp/transferir/', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
          body: JSON.stringify({ conversa_id: cid, loja: dest, nota: String(nota || '') }),
        }).then(function (j) {
          if (!j || !j.ok) {
            waAlert((j && j.erro) || 'Não passou.', 'Não passou');
            return;
          }
          if (cid === convId) {
            if (fecharAoPassar) {
              limparChatAberto();
              telaCel(false);
            } else {
              convLoja = reset ? 'pendente' : dest;
              var item = document.querySelector('#wa-lista .wa-item[data-id="' + cid + '"]');
              if (item) item.setAttribute('data-loja', convLoja);
              pintarLojaTag();
              pintarXfer();
            }
            waToast(reset ? 'Menu enviado de novo.' : 'Passou para a ' + nome + '.', true);
          }
          carregarEstado();
          carregarLista();
        });
      });
    });
  }

  document.querySelectorAll('[data-loja-op], [data-xfer]').forEach(function (b) {
    b.addEventListener('click', function (ev) {
      ev.stopPropagation();
      if (b.disabled) return;
      var pop = $('wa-loja-pop');
      if (pop) pop.classList.add('hidden');
      passarAtendimento(b.getAttribute('data-loja-op') || b.getAttribute('data-xfer'), b.hasAttribute('data-xfer'));
    });
  });
  document.addEventListener('click', function () {
    var pop = $('wa-loja-pop');
    if (pop) pop.classList.add('hidden');
  });

  var recadoAbrir = $('wa-recado-abrir');
  if (recadoAbrir) {
    recadoAbrir.addEventListener('click', function () {
      if (!convId) return;
      var box = $('wa-recado');
      if (box) box.classList.remove('hidden');
      var txt = $('wa-recado-txt');
      if (txt) txt.focus();
    });
  }
  var recadoX = $('wa-recado-x');
  if (recadoX) recadoX.addEventListener('click', fecharRecado);
  var recadoOk = $('wa-recado-ok');
  if (recadoOk) {
    recadoOk.addEventListener('click', function () {
      if (!convId) return;
      var txt = $('wa-recado-txt');
      var corpo = ((txt && txt.value) || '').trim();
      if (!corpo) return;
      fetchJson('/api/atendimento-whatsapp/recado/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ conversa_id: convId, texto: corpo }),
      }).then(function (j) {
        if (!j || !j.ok) {
          waAlert((j && j.erro) || 'Não gravou o recado.', 'Recado');
          return;
        }
        fecharRecado();
        if (j.mensagem) pintarMsgs([j.mensagem], true);
      });
    });
  }
  var msgsClick = $('wa-msgs');
  if (msgsClick) {
    msgsClick.addEventListener('click', function (ev) {
      var b = ev.target.closest('[data-ciente]');
      if (!b) return;
      var mid = b.getAttribute('data-ciente') || '';
      fetchJson('/api/atendimento-whatsapp/recado-ciente/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ mensagem_id: mid }),
      }).then(function (j) {
        if (!j || !j.ok || !j.mensagem) return;
        var faixa = b.closest('.wa-recado-faixa');
        var nome = j.mensagem.reply_texto || '';
        if (!faixa || !nome) return;
        var selo = document.createElement('span');
        selo.className = 'wa-recado-ok';
        selo.textContent = 'Ok · ' + nome;
        b.replaceWith(selo);
      });
    });
  }

  var pixBtn = $('wa-send-pix');
  if (pixBtn) {
    pixBtn.addEventListener('click', function () {
      if (!convId) return;
      if (!nomeOperadorPin()) {
        avisarEnvio('Digite o PIN para atender.');
        trocarOperadorPin();
        return;
      }
      var cid = convId;
      pixBtn.disabled = true;
      postRecurso({ acao: 'pix', conversa_id: cid }, { silent: true }).then(function (j) {
        if (!j || !j.ok) {
          waAlert((j && j.erro) || 'Não enviou a chave Pix.', 'Chave Pix');
          return;
        }
        if (convId === cid) pollMsgs();
        carregarLista();
        waToast('Chave Pix enviada (2 mensagens no Zap do cliente).', true);
      }).finally(function () {
        pixBtn.disabled = false;
      });
    });
  }

  var quickBox = $('wa-quick');
  if (quickBox) {
    quickBox.addEventListener('click', function (ev) {
      var b = ev.target.closest('[data-wa-quick]');
      if (!b || !convId) return;
      var t = b.getAttribute('data-wa-quick') || '';
      if (!t) return;
      enviarPayload({ conversa_id: convId, texto: t }, t);
    });
  }
  function mostrarBusca(on) {
    var hits = $('wa-busca-hits');
    var lista = $('wa-lista');
    if (!hits || !lista) return;
    hits.classList.toggle('hidden', !on);
    lista.classList.toggle('hidden', !!on);
  }

  function rotuloOrigem(o) {
    if (o === 'cadastro') return 'cadastro';
    if (o === 'zap') return 'zap';
    if (o === 'conversa') return 'já no chat';
    return 'número';
  }

  function irParaConversa(conv) {
    if (!conv || !conv.id) return;
    loja = !separarLojas ? 'todas' : conv.loja === 'pendente' ? 'espera' : conv.loja === 'vila' ? 'vila' : 'centro';
    try {
      localStorage.setItem(TAB_KEY, loja);
    } catch (e) {}
    setTab();
    if ($('wa-busca')) $('wa-busca').value = '';
    mostrarBusca(false);
    carregarLista();
    abrirConversa(conv.id, conv.loja);
  }

  function abrirHit(c) {
    if (!c) return;
    if (c.conversa_id) {
      irParaConversa({ id: c.conversa_id, loja: c.loja || 'pendente' });
      return;
    }
    fetchJson('/api/atendimento-whatsapp/abrir/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: JSON.stringify({ telefone: c.telefone || '', nome: c.nome || '', jid: c.jid || '' }),
    }).then(function (j) {
      if (!j || !j.ok) {
        window.alert((j && j.erro) || 'Não abriu.');
        return;
      }
      irParaConversa(j.conversa);
    });
  }

  function buscarTopo(tentativa) {
    var q = (($('wa-busca') && $('wa-busca').value) || '').trim();
    var hits = $('wa-busca-hits');
    if (!hits) return;
    if (!q) {
      mostrarBusca(false);
      return;
    }
    mostrarBusca(true);
    fetchJson('/api/atendimento-whatsapp/contatos/?q=' + encodeURIComponent(q)).then(function (j) {
      var rows = (j && j.contatos) || [];
      if (!rows.length) {
        var n0 = tentativa || 0;
        if (q.length >= 2 && n0 < 5) {
          hits.innerHTML = '<p class="p-4 text-sm font-semibold text-slate-400">Procurando…</p>';
        } else {
          hits.innerHTML = '<p class="p-4 text-sm font-semibold text-slate-400">Nada achado. Digite o telefone com DDD, cadastre no Agro, ou importe a agenda em <b>Bot</b>.</p>';
        }
      } else {
        hits.innerHTML = rows
          .map(function (c) {
            var titulo = nomeExibicao(c);
            var semNum = String(titulo || '').replace(/^[\d\s.\-]+/, '');
            var ini = (semNum || titulo || '?').trim().charAt(0).toUpperCase() || '?';
            var foto = fotoLocal(c.foto_url);
            var av = foto
              ? '<span class="wa-av"><img alt="" src="' + escapeHtml(foto) + '" /></span>'
              : '<span class="wa-av"><span class="wa-av-ini">' + escapeHtml(ini) + '</span></span>';
            return (
              '<button type="button" class="wa-item" data-tel="' +
              escapeHtml(c.telefone || '') +
              '" data-nome="' +
              escapeHtml(c.nome || '') +
              '" data-jid="' +
              escapeHtml(c.jid || '') +
              '" data-cid="' +
              String(c.conversa_id || 0) +
              '" data-loja="' +
              escapeHtml(c.loja || '') +
              '">' +
              av +
              '<div class="wa-item-body"><div class="wa-row1"><div class="wa-n">' +
              escapeHtml(titulo) +
              '</div></div><div class="wa-row2"><div class="wa-p"><span class="wa-p-txt">' +
              escapeHtml(rotuloOrigem(c.origem)) +
              (c.telefone && titulo !== c.telefone ? ' · toque p/ abrir' : '') +
              '</span></div></div></div></button>'
            );
          })
          .join('');
      }
      var n = tentativa || 0;
      var temZap = rows.some(function (c) {
        return c.origem === 'zap';
      });
      var faltaFoto = rows.some(function (c) {
        return c.conversa_id && !c.foto_url;
      });
      if (q.length >= 2 && n < 5 && !temZap) {
        window.setTimeout(function () {
          buscarTopo(n + 1);
        }, 900);
      } else if (faltaFoto && n < 3) {
        window.setTimeout(function () {
          var agora = (($('wa-busca') && $('wa-busca').value) || '').trim();
          if (agora === q) buscarTopo(n + 1);
        }, 4000);
      }
    });
  }

  var buscaTimer = 0;
  var inpBusca = $('wa-busca');
  if (inpBusca) {
    inpBusca.addEventListener('input', function () {
      window.clearTimeout(buscaTimer);
      buscaTimer = window.setTimeout(buscarTopo, 220);
    });
  }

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
          var txt = 'Pronto: ' + String(j.gravados || 0) + ' contato(s). Busque pelo nome.';
          if (vcfMsg) vcfMsg.textContent = txt;
          window.alert(txt);
          if (((inpBusca && inpBusca.value) || '').trim()) buscarTopo(0);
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
  var hitsEl = $('wa-busca-hits');
  if (hitsEl) {
    hitsEl.addEventListener('click', function (ev) {
      var btn = ev.target.closest('[data-tel], [data-jid]');
      if (!btn) return;
      abrirHit({
        telefone: btn.getAttribute('data-tel') || '',
        nome: btn.getAttribute('data-nome') || '',
        jid: btn.getAttribute('data-jid') || '',
        conversa_id: parseInt(btn.getAttribute('data-cid') || '0', 10) || 0,
        loja: btn.getAttribute('data-loja') || '',
      });
    });
  }
  var btnHist = $('wa-hist');
  if (btnHist) {
    btnHist.addEventListener('click', function () {
      if (!convId) return;
      var antes = (($('wa-msgs') && $('wa-msgs').querySelectorAll('.wa-b').length) || 0);
      btnHist.disabled = true;
      var rotulo = btnHist.textContent;
      btnHist.textContent = '…';
      fetchJson('/api/atendimento-whatsapp/historico/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ conversa_id: convId }),
      }).then(function (j) {
        if (!j || !j.ok) {
          window.alert((j && j.erro) || 'Não puxou. Ponte ligada?');
          btnHist.disabled = false;
          btnHist.textContent = rotulo;
          return;
        }
        window.setTimeout(function () {
          abrirConversa(convId);
          window.setTimeout(function () {
            var depois = (($('wa-msgs') && $('wa-msgs').querySelectorAll('.wa-b').length) || 0);
            btnHist.disabled = false;
            btnHist.textContent = rotulo;
            if (depois <= antes) {
              window.alert('O Zap não mandou mensagens novas deste chat (só ~7 dias, e às vezes não libera).');
            }
          }, 2500);
        }, 4500);
      }).catch(function () {
        btnHist.disabled = false;
        btnHist.textContent = rotulo;
        window.alert('Falha ao pedir anteriores.');
      });
    });
  }
  var btnPair = $('wa-pair-ok');
  if (btnPair) {
    btnPair.addEventListener('click', function () {
      var tel = ($('wa-pair-tel') && $('wa-pair-tel').value) || '';
      fetchJson('/api/atendimento-whatsapp/pairing/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ telefone: tel }),
      }).then(function (j) {
        if (!j || !j.ok) {
          window.alert((j && j.erro) || 'Não gerou. Ponte ligada?');
          return;
        }
        window.setTimeout(carregarEstado, 1500);
      });
    });
  }
  function executarTrocarZap() {
    if (
      !window.confirm(
        'Desligar este WhatsApp neste PC?\nVai precisar ler o QR ou gerar um código de novo (pode ser outro número).'
      )
    ) {
      return;
    }
    var ponteOff = String(ultimaStatusTxt || '').trim().toLowerCase() === 'off';
    if (
      !ponteOff &&
      $('wa-status') &&
      String(($('wa-status').textContent || '').trim()).toLowerCase() === 'off'
    ) {
      ponteOff = true;
    }
    if (ponteOff) {
      window.alert(
        'A ponte está OFF (janela preta fechada).\n\n' +
          '1) Feche qualquer iniciar.bat\n' +
          '2) Apague a pasta whatsapp_atendimento\\auth\n' +
          '3) Abra de novo SÓ UM iniciar.bat\n' +
          '4) Volte aqui e leia o QR / código\n\n' +
          'O botão Trocar Zap só funciona com a janela preta ligada.'
      );
      return;
    }
    var btnTrocar = $('wa-trocar');
    if (btnTrocar) btnTrocar.disabled = true;
    fetchJson('/api/atendimento-whatsapp/trocar/', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
      body: '{}',
    })
      .then(function (j) {
        if (!j || !j.ok) {
          window.alert((j && j.erro) || 'Não desligou. Ponte ligada?');
          return;
        }
        window.alert(
          'Pedido enviado à ponte.\nEm alguns segundos some o Online e aparece QR/código.\nSe nada mudar, feche o iniciar.bat, apague a pasta auth e ligue de novo.'
        );
        window.setTimeout(carregarEstado, 1200);
        window.setTimeout(carregarEstado, 3500);
        window.setTimeout(carregarEstado, 8000);
      })
      .catch(function () {
        window.alert('Falha de rede ao trocar o Zap.');
      })
      .finally(function () {
        if (btnTrocar) btnTrocar.disabled = false;
      });
  }

  var btnTrocar = $('wa-trocar');
  if (btnTrocar) {
    btnTrocar.addEventListener('click', function () {
      executarTrocarZap();
    });
  }
  var btnTrocarAj = $('wa-trocar-ajustes');
  if (btnTrocarAj) {
    btnTrocarAj.addEventListener('click', function () {
      executarTrocarZap();
    });
  }
  var btnOk = $('wa-ok');
  if (btnOk) {
    btnOk.addEventListener('click', function () {
      if (!convId) return;
      fetchJson('/api/atendimento-whatsapp/concluir/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ conversa_id: convId }),
      }).then(function (j) {
        if (!j || !j.ok) {
          window.alert((j && j.erro) || 'Não arquivou.');
          return;
        }
        limparChatAberto();
        telaCel(false);
        carregarEstado();
        carregarLista();
      });
    });
  }
  var btnReabrir = $('wa-reabrir');
  if (btnReabrir) {
    btnReabrir.addEventListener('click', function () {
      if (!convId) return;
      fetchJson('/api/atendimento-whatsapp/reabrir/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ conversa_id: convId }),
      }).then(function (j) {
        if (!j || !j.ok) {
          window.alert((j && j.erro) || 'Não reabriu.');
          return;
        }
        limparChatAberto();
        telaCel(false);
        carregarEstado();
        carregarLista();
      });
    });
  }
  var btnDel = $('wa-del');
  if (btnDel) {
    btnDel.addEventListener('click', function () {
      if (!convId) return;
      if (!window.confirm('Apagar esta conversa da lista? (Só no Agro — não apaga no celular.)')) return;
      fetchJson('/api/atendimento-whatsapp/excluir/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ conversa_id: convId }),
      }).then(function (j) {
        if (!j || !j.ok) {
          window.alert((j && j.erro) || 'Não apagou.');
          return;
        }
        limparChatAberto();
        telaCel(false);
        carregarLista();
      });
    });
  }
  var msgsBox = $('wa-msgs');
  if (msgsBox) {
    msgsBox.addEventListener('click', function (ev) {
      var btn = ev.target && ev.target.closest ? ev.target.closest('[data-apagar-msg]') : null;
      if (!btn) return;
      ev.preventDefault();
      ev.stopPropagation();
      var mid = Number(btn.getAttribute('data-apagar-msg') || 0);
      if (!mid) return;
      waDlg({
        mode: 'confirm',
        title: 'Apagar mensagem',
        text: 'Apagar esta mensagem no WhatsApp do cliente também? (Como “Apagar para todos”.)',
        okLabel: 'Apagar',
        cancelLabel: 'Cancelar',
      }).then(function (ok) {
        if (!ok) return;
        btn.disabled = true;
        btn.textContent = '…';
        fetchJson('/api/atendimento-whatsapp/apagar-mensagem/', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
          body: JSON.stringify({ mensagem_id: mid }),
        }).then(function (j) {
          if (!j || !j.ok) {
            waAlert((j && j.erro) || 'Não apagou.');
            btn.disabled = false;
            btn.textContent = '×';
            return;
          }
          if (!convId) return;
          fetchJson('/api/atendimento-whatsapp/mensagens/?conversa_id=' + convId).then(function (mj) {
            pintarMsgs((mj && mj.mensagens) || [], false);
          });
        });
      });
    });
  }

  var btnBack = $('wa-cel-back');
  if (btnBack) {
    btnBack.addEventListener('click', function () {
      limparChatAberto();
      telaCel(false);
      carregarLista();
    });
  }

  function fecharFicha() {
    var box = $('wa-ficha');
    if (box) box.classList.remove('is-on');
  }

  function linhaFicha(label, valor) {
    if (!valor) return '';
    return (
      '<div class="wa-ficha-row"><dt>' +
      escapeHtml(label) +
      '</dt><dd>' +
      escapeHtml(valor) +
      '</dd></div>'
    );
  }

  function abrirFicha() {
    if (!convId) return;
    var box = $('wa-ficha');
    var body = $('wa-ficha-body');
    var link = $('wa-ficha-cadastro');
    if (!box || !body) return;
    body.innerHTML = '<p class="text-sm font-semibold text-slate-500">Carregando…</p>';
    if (link) {
      link.classList.add('hidden');
      link.removeAttribute('href');
    }
    box.classList.add('is-on');
    fetchJson('/api/atendimento-whatsapp/ficha/?conversa_id=' + convId).then(function (j) {
      if (!j || !j.ok || !j.ficha) {
        body.innerHTML = '<p class="text-sm font-semibold text-red-600">' + escapeHtml((j && j.erro) || 'Não carregou.') + '</p>';
        return;
      }
      var f = j.ficha;
      var html = '';
      html += linhaFicha('Nome no chat', f.nome || '—');
      html += linhaFicha('Telefone / WhatsApp', f.telefone || '—');
      html += linhaFicha('Fila', f.loja_label || f.loja || '—');
      if (f.agenda_nome && f.agenda_nome !== f.nome) {
        html += linhaFicha('Nome na agenda', f.agenda_nome);
      }
      if (f.cadastro) {
        html += linhaFicha('Cadastro Agro', f.cadastro.nome || '—');
        html += linhaFicha('WhatsApp no cadastro', f.cadastro.whatsapp || '—');
        if (f.cadastro.cpf) html += linhaFicha('CPF', f.cadastro.cpf);
        if (f.cadastro.endereco) html += linhaFicha('Endereço', f.cadastro.endereco);
        else if (f.cadastro.cidade) html += linhaFicha('Cidade', f.cadastro.cidade);
        if (link && f.cadastro.url) {
          link.href = f.cadastro.url;
          link.classList.remove('hidden');
        }
      } else if (f.cadastro_varios) {
        html += linhaFicha('Cadastro Agro', 'Mais de um cliente com este número');
      } else {
        html += linhaFicha('Cadastro Agro', 'Não encontrado pelo número');
      }
      body.innerHTML = html;
      var tit = $('wa-ficha-titulo');
      if (tit) tit.textContent = nomeExibicao({ nome: f.nome, telefone: f.telefone }) || 'Contato';
    });
  }

  function abrirCadastroOverlay(url) {
    var href = String(url || '').trim();
    if (!href || href === '#') return;
    if (window.AgroPdvOverlay && typeof window.AgroPdvOverlay.open === 'function') {
      window.AgroPdvOverlay.open(href, 'Cadastro', { force: true });
      return;
    }
    window.location.href = href;
  }

  var topoWho = $('wa-topo-who');
  if (topoWho) {
    topoWho.addEventListener('click', function (ev) {
      if (!convId) return;
      if (ev.target && ev.target.closest && ev.target.closest('#wa-topo-av')) return;
      abrirFicha();
    });
  }
  var topoStatus = $('wa-topo-status');
  if (topoStatus) {
    topoStatus.addEventListener('click', function () {
      var idx = topoStatus.getAttribute('data-st-idx');
      if (idx == null || idx === '') return;
      abrirStatusViewer(idx, 0);
    });
  }
  document.addEventListener('click', function (ev) {
    var fecharBtn = ev.target && ev.target.closest ? ev.target.closest('#wa-ficha-fechar') : null;
    if (fecharBtn) {
      ev.preventDefault();
      ev.stopPropagation();
      fecharFicha();
      return;
    }
    var cadBtn = ev.target && ev.target.closest ? ev.target.closest('#wa-ficha-cadastro') : null;
    if (cadBtn) {
      ev.preventDefault();
      ev.stopPropagation();
      abrirCadastroOverlay(cadBtn.getAttribute('href') || cadBtn.href || '');
      return;
    }
    var fichaBox = $('wa-ficha');
    if (fichaBox && ev.target === fichaBox) fecharFicha();
  });
  document.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape') {
      if ($('wa-st-view') && !$('wa-st-view').classList.contains('hidden')) {
        fecharStatusViewer();
        return;
      }
      fecharFicha();
    }
    if (!$('wa-st-view') || $('wa-st-view').classList.contains('hidden')) return;
    if (ev.key === 'ArrowRight') proximoStatusItem();
    if (ev.key === 'ArrowLeft') anteriorStatusItem();
  });

  var stX = $('wa-st-view-x');
  if (stX) stX.addEventListener('click', fecharStatusViewer);
  var stPrev = $('wa-st-prev');
  if (stPrev) stPrev.addEventListener('click', anteriorStatusItem);
  var stNext = $('wa-st-next');
  if (stNext) stNext.addEventListener('click', proximoStatusItem);
  var stView = $('wa-st-view');
  if (stView) {
    stView.addEventListener('click', function (ev) {
      if (ev.target === stView) fecharStatusViewer();
    });
  }

  function garantirPicLite() {
    var box = document.getElementById('wa-pic-lite');
    if (box) return box;
    box = document.createElement('div');
    box.id = 'wa-pic-lite';
    box.className = 'wa-pic-lite';
    box.setAttribute('role', 'dialog');
    box.setAttribute('aria-label', 'Foto em tela cheia');
    box.innerHTML = '<img alt="" /><button type="button" class="wa-pic-fav" hidden>Adicionar às favoritas</button>';
    document.body.appendChild(box);
    box.addEventListener('click', function (ev) {
      var fav = ev.target.closest && ev.target.closest('.wa-pic-fav');
      if (fav) {
        ev.preventDefault();
        ev.stopPropagation();
        var mid = fav.getAttribute('data-msg-id') || '';
        salvarFigurinha(mid).then(function (j) {
          if (j && j.ok) fav.textContent = 'Adicionada às favoritas';
        });
        return;
      }
      if (ev.target === box || (ev.target && ev.target.tagName === 'IMG')) {
        box.classList.remove('is-on');
        box.querySelector('img').removeAttribute('src');
      }
    });
    return box;
  }

  function abrirPicLite(url, msgId) {
    var src = String(url || '').trim();
    if (!src) return;
    var box = garantirPicLite();
    var img = box.querySelector('img');
    if (img) img.src = src;
    var fav = box.querySelector('.wa-pic-fav');
    if (fav) {
      if (msgId) {
        fav.hidden = false;
        fav.setAttribute('data-msg-id', String(msgId));
        fav.textContent = 'Adicionar às favoritas';
      } else {
        fav.hidden = true;
        fav.removeAttribute('data-msg-id');
      }
    }
    box.classList.add('is-on');
  }

  document.addEventListener('click', function (ev) {
    var alvo = ev.target;
    if (!alvo || !alvo.closest) return;
    var av = alvo.closest('#wa-topo-av');
    if (av) {
      var fotoAv = av.querySelector('img');
      var urlAv = fotoAv ? fotoAv.getAttribute('src') || '' : '';
      if (urlAv) {
        ev.preventDefault();
        abrirPicLite(urlAv);
      }
      return;
    }
    var pic = alvo.closest('.wa-pic[data-wa-pic-full]');
    if (!pic) return;
    ev.preventDefault();
    var bolha = pic.closest('.wa-b');
    var ehFig = bolha && (bolha.getAttribute('data-tipo') || '') === 'sticker';
    abrirPicLite(
      pic.getAttribute('data-wa-pic-full') || pic.getAttribute('src') || '',
      ehFig ? bolha.getAttribute('data-msg-id') || '' : ''
    );
  });

  document.addEventListener('keydown', function (ev) {
    if (ev.key !== 'Escape') return;
    var box = document.getElementById('wa-pic-lite');
    if (box && box.classList.contains('is-on')) {
      box.classList.remove('is-on');
      var img = box.querySelector('img');
      if (img) img.removeAttribute('src');
    }
  });

  function nomeOperadorPin() {
    try {
      return String(localStorage.getItem('gm_sspin_operador') || '').trim();
    } catch (_) {
      return '';
    }
  }

  function nomeCurtoOperador(n) {
    n = String(n || '').trim();
    if (!n) return '';
    var parts = n.split(/\s+/).filter(Boolean);
    if (parts.length <= 1) return parts[0] || n;
    // Nome + 1º sobrenome — cabe no card sem amontoar
    return (parts[0] + ' ' + parts[1]).slice(0, 22);
  }

  function pintarOperadorPin() {
    var btn = $('wa-operador-pin');
    var nomeEl = $('wa-operador-pin-nome');
    if (!btn) return;
    var n = nomeOperadorPin();
    var curto = nomeCurtoOperador(n);
    if (nomeEl) nomeEl.textContent = curto || 'PIN?';
    else btn.textContent = curto || 'PIN?';
    if (n) {
      btn.classList.remove('is-empty');
      btn.title = 'Assinatura: ' + n + ' — clique para trocar o PIN';
      btn.setAttribute('aria-label', 'Trocar PIN — agora ' + n);
    } else {
      btn.classList.add('is-empty');
      btn.title = 'Ninguém no PIN — clique para identificar';
      btn.setAttribute('aria-label', 'Identificar com PIN');
    }
  }

  function trocarOperadorPin() {
    if (typeof window.gmSspinSairEAbrirPin === 'function') {
      window.gmSspinSairEAbrirPin();
      return;
    }
    if (typeof window.gmSspinAbrirEntrada === 'function') {
      window.gmSspinAbrirEntrada();
      return;
    }
    window.alert('Abra o PIN do modo descanso nesta tela (recarregue a página).');
  }

  var btnOpPin = $('wa-operador-pin');
  if (btnOpPin) {
    btnOpPin.addEventListener('click', function (ev) {
      ev.preventDefault();
      ev.stopPropagation();
      trocarOperadorPin();
    });
  }
  window.addEventListener('gm-sspin-operador', pintarOperadorPin);
  pintarOperadorPin();
  fetch('/api/pdv/operador/', { credentials: 'same-origin', headers: { Accept: 'application/json' } })
    .then(function (r) { return r.json(); })
    .then(function (j) {
      if (j && j.ok && j.fresco && j.operador) {
        try { localStorage.setItem('gm_sspin_operador', String(j.operador).trim()); } catch (_) {}
        pintarOperadorPin();
        return;
      }
      // Resposta atrasada não pode apagar operador / reabrir PIN no meio do envio.
      if (aguardandoPinEnvio || enviandoMsg) return;
      try {
        if (document.body.classList.contains('sspin-locked')) return;
      } catch (_) {}
      try { localStorage.removeItem('gm_sspin_operador'); } catch (_) {}
      pintarOperadorPin();
      trocarOperadorPin();
    })
    .catch(function () {});

  if (ehOverlay) {
    document.body.classList.add('wa-in-overlay');
    var topBar = document.querySelector('.wa-top');
    if (topBar) topBar.classList.add('hidden');
    syncOverlayChrome({
      showWaChrome: true,
      showWaBot: true,
      showWaTrocar: false,
      waStatus: '…',
      waDot: 'off',
      botHref: '/atendimento-whatsapp/bot/?agro_pdv_overlay=1',
    });
    window.addEventListener('message', function (ev) {
      try {
        if (!ev || ev.origin !== location.origin) return;
        var d = ev.data || {};
        if (d.type === 'agro-wa-trocar') executarTrocarZap();
      } catch (_) {}
    });
  }

  setTab();
  pintarEstadoFiltro();
  pedirAviso();
  document.addEventListener('click', pedirAviso, { once: true });
  (function initAvisoCel() {
    if (!ehCel) return;
    var btn = $('wa-aviso-btn');
    var pop = $('wa-aviso-pop');
    var chk = $('wa-aviso-on');
    var som = $('wa-aviso-som');
    var pri = $('wa-aviso-primeira');
    var perm = $('wa-aviso-perm');
    var teste = $('wa-aviso-teste');
    function pintarForm() {
      var p = lerAvisoCel();
      if (chk) chk.checked = !!p.ligado;
      if (som) som.value = p.som;
      if (pri) pri.checked = !!p.soPrimeira;
      if (perm && window.Notification) {
        perm.textContent =
          Notification.permission === 'granted'
            ? 'Aviso do celular ligado'
            : Notification.permission === 'denied'
              ? 'Aviso bloqueado no celular'
              : 'Permitir aviso do celular';
      }
    }
    function salvarForm() {
      var p = lerAvisoCel();
      p.ligado = !!(chk && chk.checked);
      p.som = som && som.value ? som.value : 'curto';
      p.soPrimeira = !!(pri && pri.checked);
      gravarAvisoCel(p);
    }
    if (btn && pop) {
      btn.addEventListener('click', function (ev) {
        ev.stopPropagation();
        fecharGavetaFig();
        pop.hidden = !pop.hidden;
        if (!pop.hidden) pintarForm();
      });
      pop.addEventListener('click', function (ev) {
        ev.stopPropagation();
      });
      document.addEventListener('click', function () {
        pop.hidden = true;
      });
    }
    if (chk) chk.addEventListener('change', salvarForm);
    if (som) som.addEventListener('change', salvarForm);
    if (pri) pri.addEventListener('change', salvarForm);
    if (perm) {
      perm.addEventListener('click', function () {
        pedirAviso();
        try {
          if (window.Notification && Notification.permission === 'default') {
            Notification.requestPermission().then(function () {
              pintarForm();
            });
          }
        } catch (e) {}
        pintarForm();
      });
    }
    if (teste) {
      teste.addEventListener('click', function () {
        tocarSomAviso((som && som.value) || lerAvisoCel().som);
      });
    }
    var mudo = $('wa-cel-mudo');
    if (mudo) {
      mudo.addEventListener('click', function () {
        alternarMudoConversa(convId);
      });
    }
    pintarForm();
    pintarBotaoMudo();
  })();
  (function initCtrlEsperaPc() {
    if (ehCel) return;
    pintarCtrlEspera();
    var areaEl = $('wa-area-pc');
    if (areaEl) {
      areaEl.addEventListener('change', function () {
        gravarAreaPc(areaEl.value);
        carregarEstado();
      });
    }
    var mudoFila = $('wa-espera-mudo');
    if (mudoFila) {
      mudoFila.addEventListener('click', function () {
        var p = lerEsperaAviso();
        p.mudo = !p.mudo;
        gravarEsperaAviso(p);
        if (p.mudo) {
          pararMp3Espera();
          pintarCtrlEspera();
          return;
        }
        /* Não usar só liberarSom: se já estava «liberado», ele retornava sem tocar. */
        reativarSomEsperaAgora();
      });
    }
    var btnLiberar = $('wa-espera-liberar');
    if (btnLiberar) {
      btnLiberar.addEventListener('click', function () {
        if (lerEsperaAviso().mudo) return;
        liberarSomEsperaPorGesto();
      });
    }
    var rangeVol = $('wa-espera-vol');
    if (rangeVol) {
      var aplicarVolUi = function () {
        var pct = parseInt(rangeVol.value, 10);
        if (!(pct >= 0)) pct = 0;
        if (pct > 100) pct = 100;
        var p = lerEsperaAviso();
        p.vol = pct / 100;
        gravarEsperaAviso(p);
        var pctEl = $('wa-espera-vol-pct');
        if (pctEl) pctEl.textContent = pct + '%';
        rangeVol.setAttribute('aria-valuenow', String(pct));
        /* Só ajusta o áudio em curso — não reinicia o Sans nem o tick. */
        if (esperaAudioAtual) {
          try {
            esperaAudioAtual.volume = volEsperaSom();
          } catch (eV) {}
        }
      };
      rangeVol.addEventListener('input', aplicarVolUi);
      rangeVol.addEventListener('change', aplicarVolUi);
    }
    prepararEsperaSom();
    amarrarUnlockSomEspera();
  })();
  carregarEstado();
  semearCacheCelular();
  carregarLista();
  carregarStatus();
  var tickPoll = 0;
  function waJanelaAtiva() {
    try {
      if (document.hidden) return false;
      if (document.visibilityState && document.visibilityState !== 'visible') return false;
      // Janela Zap ao lado do PDV: sem foco = poll fundo (senão engasga a loja)
      if (typeof document.hasFocus === 'function' && !document.hasFocus()) return false;
    } catch (e) {}
    return true;
  }
  /**
   * Poll leve — o Zap aberto disputava o mesmo Render do PDV.
   * Foco no Zap: msgs 2,5s · lista/estado 10s · status 60s
   * PDV na frente / aba escondida: msgs 15s · estado 30s · lista 60s · status 120s
   */
  setInterval(function () {
    tickPoll += 1;
    if (abrindoConversa) return;
    var ativa = waJanelaAtiva();
    var msgsEvery = ativa ? 1 : 6;
    var estadoEvery = ultimaStatusTxt === 'Desconectado' ? 1 : ativa ? 4 : 12;
    var listaEvery = ativa ? 4 : 24;
    var statusEvery = ativa ? 24 : 48;
    if (convId && tickPoll % msgsEvery === 0) {
      pollMsgs();
    }
    if (tickPoll % estadoEvery === 0) {
      carregarEstado();
    }
    if (tickPoll % listaEvery === 0) {
      carregarLista();
    }
    if (tickPoll % statusEvery === 0) {
      carregarStatus();
    }
  }, 2500);
  function waRefreshSeAtiva() {
    if (!waJanelaAtiva()) return;
    carregarEstado();
    if (loja === 'espera' && Date.now() - ultimaListaFila > 5000) carregarLista();
    if (convId) pollMsgs();
  }
  document.addEventListener('visibilitychange', waRefreshSeAtiva);
  window.addEventListener('focus', waRefreshSeAtiva);

  /* —— Passo 3/4: emoji, scroll, responder, reagir —— */
  (function initWaE34() {
    var panel = $('wa-emoji-panel');
    var emojiBtn = $('wa-emoji');

    function fecharEmojiPanel() {
      reactMsgId = 0;
      if (panel) {
        panel.classList.add('hidden');
        panel.removeAttribute('data-modo');
      }
      if (emojiBtn) emojiBtn.setAttribute('aria-expanded', 'false');
    }

    function abrirEmojiPanel(modo, msgId) {
      if (!panel) return;
      reactMsgId = Number(msgId) || 0;
      panel.setAttribute('data-modo', modo === 'react' ? 'react' : 'digitar');
      panel.classList.remove('hidden');
      if (emojiBtn) emojiBtn.setAttribute('aria-expanded', 'true');
    }

    function enviarReacao(mid, em) {
      fetchJson('/api/atendimento-whatsapp/reagir/', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrf() },
        body: JSON.stringify({ mensagem_id: Number(mid) || 0, emoji: String(em || '').trim().slice(0, 8) }),
      }).then(function (j) {
        if (!j || !j.ok) {
          avisarEnvio((j && j.erro) || 'Não reagiu.');
          return;
        }
        recarregarMsgsAbertas();
      });
    }

    var msgs = $('wa-msgs');
    if (msgs) {
      msgs.addEventListener('scroll', atualizarScrollFim);
      msgs.addEventListener('contextmenu', function (ev) {
        var bubble = ev.target.closest('.wa-b[data-msg-id]');
        if (!bubble || bubble.classList.contains('is-apagada')) return;
        var mid = bubble.getAttribute('data-msg-id') || '';
        if (!mid || mid.indexOf('tmp-') === 0 || mid.indexOf('previa-') === 0) return;
        ev.preventDefault();
        var itensCtx = [{ id: 'responder', label: 'Responder' }];
        if ((bubble.getAttribute('data-tipo') || '') === 'sticker') {
          itensCtx.push({ id: 'salvar-fig', label: 'Salvar figurinha' });
        }
        abrirCtx(ev.clientX, ev.clientY, itensCtx);
        menuCtx.setAttribute('data-modo', 'msg');
        menuCtx.setAttribute('data-mid', mid);
      });
      msgs.addEventListener('click', function (ev) {
        var quoteEl = ev.target.closest('.wa-quote[data-reply-wa-id]');
        if (quoteEl) {
          var citado = quoteEl.getAttribute('data-reply-wa-id') || '';
          if (citado) {
            var alvoCit = document.querySelector('#wa-msgs .wa-b[data-wa-id="' + citado.replace(/"/g, '') + '"]');
            if (alvoCit) {
              ev.preventDefault();
              alvoCit.scrollIntoView({ block: 'center', behavior: 'smooth' });
              alvoCit.classList.add('is-citada');
              setTimeout(function () { alvoCit.classList.remove('is-citada'); }, 1600);
            }
          }
          return;
        }
        var act = ev.target.closest('[data-wa-act]');
        if (!act) return;
        var mid = act.getAttribute('data-msg-id') || '';
        var tipo = act.getAttribute('data-wa-act') || '';
        var bubble = act.closest('.wa-b');
        if (tipo === 'menu') {
          ev.stopPropagation();
          var itensMenu = [{ id: 'responder', label: 'Responder' }];
          if (bubble && (bubble.getAttribute('data-tipo') || '') === 'sticker') {
            itensMenu.push({ id: 'salvar-fig', label: 'Salvar figurinha' });
          }
          var box = act.getBoundingClientRect();
          abrirCtx(box.left, box.bottom + 4, itensMenu);
          menuCtx.setAttribute('data-modo', 'msg');
          menuCtx.setAttribute('data-mid', mid);
          return;
        }
        if (tipo === 'reply') {
          setReplyBar(mid, textoBolha(bubble));
          return;
        }
        if (tipo === 'salvar-fig') {
          salvarFigurinha(mid);
          return;
        }
        if (tipo === 'transcrever') {
          ev.preventDefault();
          pedirTranscricao(mid, bubble);
          return;
        }
        if (tipo === 'react') {
          abrirEmojiPanel('react', mid);
        }
      });
    }
    var scrollBtn = $('wa-scroll-fim');
    if (scrollBtn) {
      scrollBtn.addEventListener('click', function () {
        var el = $('wa-msgs');
        if (el) el.scrollTop = el.scrollHeight;
        atualizarScrollFim();
      });
    }
    var replyX = $('wa-reply-x');
    if (replyX) replyX.addEventListener('click', limparReply);

    if (panel) {
      panel.innerHTML = EMOJIS_WA.map(function (e) {
        return (
          '<button type="button" class="wa-emoji-btn" data-emoji="' +
          e +
          '">' +
          e +
          '</button>'
        );
      }).join('');
      panel.addEventListener('click', function (ev) {
        var b = ev.target.closest('[data-emoji]');
        if (!b) return;
        var em = b.getAttribute('data-emoji') || '';
        var modo = panel.getAttribute('data-modo') || 'digitar';
        if (modo === 'react' && reactMsgId) {
          var mid = reactMsgId;
          fecharEmojiPanel();
          enviarReacao(mid, em);
          return;
        }
        var inp = $('wa-input');
        if (!inp) return;
        var start = inp.selectionStart != null ? inp.selectionStart : inp.value.length;
        var end = inp.selectionEnd != null ? inp.selectionEnd : start;
        inp.value = inp.value.slice(0, start) + em + inp.value.slice(end);
        try {
          inp.setSelectionRange(start + em.length, start + em.length);
        } catch (e) {}
        inp.focus();
        atualizarBarra();
        fecharEmojiPanel();
      });
    }
    var figBtn = $('wa-fig');
    var figPanel = $('wa-fig-panel');

    function fecharFig() {
      if (figPanel) figPanel.classList.add('hidden');
      if (figBtn) figBtn.setAttribute('aria-expanded', 'false');
    }
    fecharGavetaFig = fecharFig;

    pintarFigsSalvas = function (rows) {
      if (!figPanel) return;
      figPanel.classList.remove('hidden');
      if (figBtn) figBtn.setAttribute('aria-expanded', 'true');
      pintarFigs(rows);
    };

    function pintarFigs(rows) {
      if (!figPanel) return;
      if (!rows || !rows.length) {
        figPanel.innerHTML = '<p class="wa-fig-vazio">Salve uma figurinha da conversa para ela aparecer aqui.</p>';
        return;
      }
      figPanel.innerHTML = rows
        .map(function (f) {
          return (
            '<button type="button" class="wa-fig-item" data-fig-id="' +
            escapeHtml(String(f.id)) +
            '" data-fig-url="' +
            escapeHtml(f.url || '') +
            '" title="Enviar figurinha"><img alt="" src="' +
            escapeHtml(f.url || '') +
            '" /></button>'
          );
        })
        .join('');
    }

    function abrirFig() {
      if (!figPanel) return;
      fecharEmojiPanel();
      figPanel.classList.remove('hidden');
      if (figBtn) figBtn.setAttribute('aria-expanded', 'true');
      figPanel.innerHTML = '<p class="wa-fig-vazio">Carregando…</p>';
      fetchJson('/api/atendimento-whatsapp/figurinhas/', { timeoutMs: 15000 }).then(function (j) {
        if (!figPanel || figPanel.classList.contains('hidden')) return;
        pintarFigs((j && j.figurinhas) || []);
      });
    }

    if (figBtn && figPanel) {
      figBtn.addEventListener('click', function () {
        if (!figPanel.classList.contains('hidden')) {
          fecharFig();
          return;
        }
        abrirFig();
      });
      figPanel.addEventListener('click', function (ev) {
        var b = ev.target.closest('[data-fig-id]');
        if (!b) return;
        var id = Number(b.getAttribute('data-fig-id') || 0);
        if (!id) return;
        fecharFig();
        enviarPayload(
          {
            conversa_id: Number(convId),
            texto: '',
            tipo_midia: 'sticker',
            figurinha_id: id,
            fig_url: b.getAttribute('data-fig-url') || '',
          },
          ''
        );
      });
    }
    document.addEventListener('keydown', function (ev) {
      if (ev.key === 'Escape') fecharFig();
    });
    document.addEventListener('click', function (ev) {
      if (!figPanel || figPanel.classList.contains('hidden')) return;
      var alvo = ev.target;
      if (figPanel.contains(alvo)) return;
      if (figBtn && figBtn.contains(alvo)) return;
      fecharFig();
    });
    var inpFechaFig = $('wa-input');
    if (inpFechaFig) {
      inpFechaFig.addEventListener('focus', fecharFig);
    }

    if (emojiBtn && panel) {
      emojiBtn.addEventListener('click', function () {
        fecharFig();
        if (!panel.classList.contains('hidden') && (panel.getAttribute('data-modo') || 'digitar') === 'digitar') {
          fecharEmojiPanel();
          return;
        }
        abrirEmojiPanel('digitar', 0);
      });
    }
    document.addEventListener('keydown', function (ev) {
      if (ev.key === 'Escape') fecharEmojiPanel();
    });
  })();
})();
