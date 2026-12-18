/**
 * ESC fecha o overlay/modal visível de cima para baixo.
 * Cadastro ERP e telas que incluírem este script. Não liga no PDV.
 */
(function (w) {
  'use strict';

  if (w.__agroEscFechaOverlay) return;
  w.__agroEscFechaOverlay = true;

  function visivel(el) {
    if (!el) return false;
    if (el.classList.contains('hidden')) return false;
    if (el.getAttribute('aria-hidden') === 'true') return false;
    var st = w.getComputedStyle(el);
    if (!st || st.display === 'none' || st.visibility === 'hidden') return false;
    var r = el.getBoundingClientRect();
    return r.width > 2 && r.height > 2;
  }

  function zIndex(el) {
    var z = parseInt((w.getComputedStyle(el) || {}).zIndex, 10);
    return isFinite(z) ? z : 0;
  }

  function btnClicavel(btn) {
    return !!(btn && visivel(btn) && !btn.disabled);
  }

  function clicarFechar(overlay) {
    var ids = [
      'fechar-modal-editar',
      'modal-precos-forma-fechar',
      'modal-erp-fechar',
      'btn-cadastro-ajuda-fechar',
      'cadastro-import-fechar',
      'cadastro-export-fechar',
      'cadastro-hist-fechar',
      'cadastro-estoque-export-fechar',
      'cadastro-estoque-import-fechar',
      'cadastro-estoque-hist-fechar',
      'ncm-pendencias-fechar',
      'cad-etq-cancelar',
      'agro-pick-pin-cancel',
      'btn-cancelar-edit'
    ];
    var i;
    var btn;
    for (i = 0; i < ids.length; i++) {
      btn = overlay.querySelector('#' + ids[i]) || (overlay.id === ids[i] ? overlay : document.getElementById(ids[i]));
      if (btn && overlay.contains(btn) && btnClicavel(btn)) {
        btn.click();
        return true;
      }
    }
    btn = overlay.querySelector('[data-agro-esc-close], [id$="-fechar"], [id$="-cancelar"]');
    if (btnClicavel(btn)) {
      btn.click();
      return true;
    }
    overlay.classList.add('hidden');
    overlay.classList.remove('flex');
    overlay.setAttribute('aria-hidden', 'true');
    if (overlay.id) {
      var back = document.getElementById(overlay.id.replace(/-modal$/, '-back'));
      if (back) {
        back.classList.add('hidden');
        back.setAttribute('aria-hidden', 'true');
      }
    }
    return true;
  }

  function noPdv() {
    var path = String((w.location && w.location.pathname) || '').toLowerCase();
    return path.indexOf('/pdv') === 0 || path.indexOf('/consulta') === 0;
  }

  function onEsc(e) {
    if (e.key !== 'Escape' && e.key !== 'Esc') return;
    if (e.defaultPrevented) return;
    if (noPdv()) return;
    if (document.body && document.body.classList.contains('sspin-locked')) return;
    var sspin = document.getElementById('sspin-root');
    if (sspin && sspin.getAttribute('aria-hidden') === 'false') return;

    var cal = document.getElementById('agro-cal-pop-shared');
    if (visivel(cal)) {
      e.preventDefault();
      e.stopPropagation();
      cal.classList.add('hidden');
      return;
    }

    var tip = document.querySelector('.agro-med-sub-tip-panel.is-open');
    if (tip) {
      e.preventDefault();
      e.stopPropagation();
      tip.classList.remove('is-open');
      return;
    }

    var pickBoxes = document.querySelectorAll('[id$="-sugestoes"], .agro-pick-box');
    var pb;
    var fechouPick = false;
    for (var p = 0; p < pickBoxes.length; p++) {
      pb = pickBoxes[p];
      if (visivel(pb) && pb.querySelector('.agro-pick-opt')) {
        pb.classList.add('hidden');
        fechouPick = true;
      }
    }
    if (fechouPick) {
      e.preventDefault();
      e.stopPropagation();
      return;
    }

    var nodes = document.querySelectorAll('[role="dialog"], [aria-modal="true"]');
    var top = null;
    var topZ = -1;
    var el;
    var z;
    for (var n = 0; n < nodes.length; n++) {
      el = nodes[n];
      if (!visivel(el)) continue;
      if (el.id === 'sspin-root') continue;
      z = zIndex(el);
      if (z >= topZ) {
        topZ = z;
        top = el;
      }
    }
    if (!top) return;
    e.preventDefault();
    e.stopPropagation();
    clicarFechar(top);
  }

  document.addEventListener('keydown', onEsc, true);
})(window);
