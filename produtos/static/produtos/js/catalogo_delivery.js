/**
 * Catálogo delivery GM Agro — carrinho + checkout (celular/PC).
 */
(function (global) {
  "use strict";

  function getCookie(n) {
    var v = document.cookie.match("(^|;)\\s*" + n + "\\s*=\\s*([^;]+)");
    return v ? v.pop() : "";
  }

  function fmt(v) {
    return Number(v).toLocaleString("pt-BR", { style: "currency", currency: "BRL" });
  }

  function digitsTel(s) {
    return String(s || "").replace(/\D/g, "");
  }

  function textoHtml(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c];
    });
  }

  function initCatalogoDelivery(opts) {
    opts = opts || {};
    var catalogo = Array.isArray(opts.catalogo) ? opts.catalogo : [];
    var byId = {};
    catalogo.forEach(function (p) {
      byId[String(p.id)] = p;
      var embs = Array.isArray(p.embalagens) ? p.embalagens : [];
      embs.forEach(function (e) {
        var eid = String(e.id || e.produto_id || "");
        if (!eid) return;
        if (!byId[eid]) {
          byId[eid] = {
            id: eid,
            nome: e.nome || p.nome || eid,
            preco: e.preco,
            marca: p.marca || "",
            peso_texto: e.peso_texto || e.rotulo || "",
            imagem: p.imagem || "",
          };
        }
      });
    });
    var carrinho = {};
    var medidas = Object.create(null), dadosGM = Object.create(null);
    function registrarGM(p) {
      if(!p||!p.embalagens||(!p.ficha&&!p.embalagens.some(e=>e.granel)))return;
      p.embalagens.forEach(function(e){
        dadosGM[e.id]={nome:p.nome+" · "+(e.granel?"A granel":e.rotulo||e.peso_texto||e.nome), preco:e.preco, peso_texto:e.rotulo||e.peso_texto, pai:p.id, esgotado:e.esgotado};
      });
    }
    catalogo.forEach(registrarGM);
    function itemGM(k){return dadosGM[k]||byId[k]}
    function subtotalGM(k){
      return medidas[k]?medidas[k].total/100:Number(itemGM(k).preco||0)*carrinho[k];
    }
    function detalheGM(p,initial){
      var dialog=document.getElementById('modal-racao');
      var area=document.getElementById('gm-detalhe');
      if(!area){
        area=document.createElement('div');area.id='gm-detalhe';area.style.width='100%';dialog.append(area);
      }
      Array.from(dialog.children).forEach(function(n){if(n!==area)n.style.display='none'});
      area.hidden=false;dialog.classList.add('gm-aberto');document.body.classList.add('gm-ficha');dialog.setAttribute('aria-label',p.nome);dialog.removeAttribute('aria-labelledby');
      GMV.detail(area,p,initial,fecharPainel,function(e,r){
        var k=String(e.id);
        if(r.modo){
          if(carrinho[k]&&!confirm('Substituir a quantidade a granel deste produto no carrinho?'))return;
          medidas[k]=r;
          carrinho[k]=1;
        }else{
          if((carrinho[k]||0)+r.qtd>99){alert('Limite de 99 unidades por produto.');return}
          carrinho[k]=(carrinho[k]||0)+r.qtd;
        }
        eventoCatalogo('adicao');salvarCarrinho();renderBarra();fecharPainel();
      });
      scrollAntesPainel=window.scrollY||0;
      abrirDialogo(dialog);dialog.scrollTop=0;eventoCatalogo('produto');
    }
    function restaurarGM(){
      var area=document.getElementById('gm-detalhe');
      if(!area)return;
      var dialog=area.parentElement;
      area.hidden=true;area.textContent='';area.classList.remove('gm','screen');
      var dlg=document.getElementById('modal-racao');if(dlg)dlg.classList.remove('gm-aberto');
      document.body.classList.remove('gm-ficha');
      Array.from(dialog.children).forEach(function(n){if(n!==area)n.style.removeProperty('display')});
      dialog.removeAttribute('aria-label');dialog.setAttribute('aria-labelledby','racao-nome');
    }
    var CARRINHO_KEY = "catalogo_carrinho_v1";
    var chavePedido = "";
    var checkoutContado = false;
    var localizacaoToken = "";

    function novaChavePedido() {
      var bytes = new Uint8Array(16);
      global.crypto.getRandomValues(bytes);
      return Array.from(bytes, function (b) { return b.toString(16).padStart(2, "0"); }).join("");
    }

    function eventoCatalogo(evento) {
      if (!opts.apiEvento) return;
      fetch(opts.apiEvento, {
        method: "POST",
        credentials: "same-origin",
        keepalive: true,
        headers: {
          "Content-Type": "application/json",
          "X-CSRFToken": getCookie("csrftoken"),
        },
        body: JSON.stringify({ evento: evento }),
      }).catch(function () {});
    }
    var pathStack = []; // [{slug, nome}]
    var pathExact = false;
    var pesoAtual = "";
    var apresentacao = "";
    var ultimaBusca = "";
    var modoBusca = false;
    var viewMode = "home"; // home | nivel | pesos | produtos
    var vitrineAbort = null;

    function lerCarrinhoSalvo() {
      try {
        var raw = localStorage.getItem(CARRINHO_KEY);
        if (!raw) return;
        var data = JSON.parse(raw);
        if (!data || data.v !== 1 || !data.itens || typeof data.itens !== "object") return;
        var agora = Date.now();
        if (data.exp && agora > Number(data.exp)) {
          localStorage.removeItem(CARRINHO_KEY);
          return;
        }
        chavePedido = typeof data.chavePedido === "string" ? data.chavePedido : "";
        checkoutContado = data.checkoutContado === true;
        (data.cardsGM||[]).forEach(function(p){if(!byId[p.id])lembrarProduto(p)});
        Object.keys(data.itens).forEach(function (k) {
          var q = parseInt(data.itens[k], 10);
          var m=(data.medidas||{})[k];
          if(m){
            var ver=GMV.calc(m.modo,m.entrada,m.preco_centavos);
            if(!ver||!ver.gramas||!itemGM(k))return;
            medidas[k]=ver;
          }
          if (k && q > 0 && q <= 99) carrinho[String(k)] = q;
        });
      } catch (e) {}
    }

    function salvarCarrinho() {
      if (totalQtd()) {
        if (!chavePedido) chavePedido = novaChavePedido();
      } else {
        chavePedido = "";
        checkoutContado = false;
      }
      try {
        if (!chavePedido) {
          localStorage.removeItem(CARRINHO_KEY);
          return;
        }
        localStorage.setItem(
          CARRINHO_KEY,
          JSON.stringify({
            v: 1,
            exp: Date.now() + 6 * 60 * 60 * 1000,
            itens: carrinho,
            medidas: medidas,
            cardsGM: catalogo.filter(p=>p.embalagens&&p.embalagens.some(e=>carrinho[e.id])).map(p=>({...p,imagem:'',imagem_full:'',descricao:'',nutricao:''})),
            chavePedido: chavePedido,
            checkoutContado: checkoutContado,
          })
        );
      } catch (e) {}
    }

    function limparCarrinhoSalvo() {
      medidas=Object.create(null);
      carrinho = {};
      chavePedido = "";
      checkoutContado = false;
      try {
        localStorage.removeItem(CARRINHO_KEY);
      } catch (e) {}
    }

    lerCarrinhoSalvo();
    eventoCatalogo("visita");

    var focoAntesDialogo = null;

    function primeiroFocavel(root) {
      if (!root) return null;
      return root.querySelector(
        'button:not([disabled]), [href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])'
      );
    }

    function marcarDialogoAberto(m, aberto) {
      if (!m) return;
      m.setAttribute("aria-hidden", aberto ? "false" : "true");
    }

    function abrirDialogo(m, focusId) {
      if (!m) return;
      focoAntesDialogo = document.activeElement;
      m.classList.remove("hidden");
      if (m.id === "modal-carrinho" || m.id === "modal-checkout") {
        m.classList.add("flex");
      } else if (m.id === "modal-racao") {
        m.classList.add("flex");
      }
      marcarDialogoAberto(m, true);
      document.body.classList.add("catalogo-modal");
      setTimeout(function () {
        var alvo = focusId ? document.getElementById(focusId) : primeiroFocavel(m);
        if (alvo && typeof alvo.focus === "function") {
          try { alvo.focus(); } catch (e) {}
        }
      }, 40);
    }

    function fecharDialogo(m) {
      if (!m) return;
      m.classList.add("hidden");
      m.classList.remove("flex");
      marcarDialogoAberto(m, false);
      var ainda =
        (document.getElementById("modal-carrinho") && !document.getElementById("modal-carrinho").classList.contains("hidden")) ||
        (document.getElementById("modal-checkout") && !document.getElementById("modal-checkout").classList.contains("hidden")) ||
        (document.getElementById("modal-racao") && !document.getElementById("modal-racao").classList.contains("hidden"));
      if (!ainda) document.body.classList.remove("catalogo-modal");
      if (focoAntesDialogo && typeof focoAntesDialogo.focus === "function") {
        try { focoAntesDialogo.focus(); } catch (e) {}
      }
      focoAntesDialogo = null;
    }

    function dialogoAbertoTopo() {
      var ids = ["modal-checkout", "modal-carrinho", "modal-racao"];
      var i;
      for (i = 0; i < ids.length; i++) {
        var el = document.getElementById(ids[i]);
        if (el && !el.classList.contains("hidden")) return el;
      }
      return null;
    }

    document.addEventListener("keydown", function (ev) {
      if (ev.key !== "Escape") return;
      var m = dialogoAbertoTopo();
      if (!m) return;
      ev.preventDefault();
      if (m.id === "modal-checkout") fecharCheckout();
      else if (m.id === "modal-carrinho") fecharCarrinho();
      else if (m.id === "modal-racao") fecharPainel();
    });

    function totalQtd() {
      var n = 0;
      Object.keys(carrinho).forEach(function (k) {
        n += carrinho[k];
      });
      return n;
    }

    function totalValor() {
      var t = 0;
      Object.keys(carrinho).forEach(function (k) {
        var p = byId[k];
        if (itemGM(k)) t += subtotalGM(k);
      });
      return t;
    }

    function renderBarra() {
      var bar = document.getElementById("barra-carrinho");
      var q = totalQtd();
      if (!bar) return;
      if (q <= 0) {
        bar.classList.add("hidden");
        return;
      }
      bar.classList.remove("hidden");
      var qEl = document.getElementById("carrinho-qtd");
      var tEl = document.getElementById("carrinho-total");
      if (qEl) qEl.textContent = q + (q === 1 ? " item" : " itens");
      if (tEl) tEl.textContent = fmt(totalValor());
    }

    function freteCheckoutCentavos() {
      var valor = (opts.fretes || {})[val("checkout-bairro")];
      return Number.isInteger(valor) && valor >= 0 ? valor : null;
    }

    function renderFreteCheckout() {
      var resumo = document.getElementById("checkout-frete-resumo");
      if (!resumo) return;
      var frete = freteCheckoutCentavos();
      if (!val("checkout-bairro")) {
        resumo.textContent = "Selecione o bairro para ver o frete.";
      } else if (frete === null) {
        resumo.textContent = "Produtos: " + fmt(totalValor()) + " · Frete a combinar pelo WhatsApp.";
      } else {
        resumo.textContent = (frete === 0 ? "Frete grátis" : "Frete: " + fmt(frete / 100)) +
          " · Total: " + fmt(totalValor() + frete / 100);
      }
    }

    function renderCheckoutItens() {
      var box = document.getElementById("checkout-itens");
      if (!box) return;
      var html = "";
      Object.keys(carrinho).forEach(function (k) {
        var p = byId[k];
        if (!p) return;
        var q = carrinho[k];
        html +=
          '<div class="flex justify-between gap-2"><span class="font-semibold">' +
          (medidas[k]?(medidas[k].modo==='brl'?'≈ ':'')+GMV.kg(medidas[k].gramas)+' · ':q+'× ')+
          textoHtml(itemGM(k).nome || "") +
          '</span><span class="font-black text-emerald-700">' +
          fmt(subtotalGM(k)) +
          "</span></div>";
      });
      box.innerHTML = html || '<p class="text-slate-500">Carrinho vazio</p>';
      renderFreteCheckout();
    }

    function abrirCheckout() {
      var m = document.getElementById("modal-checkout");
      if (!m) return;
      renderCheckoutItens();
      iniciarIdentificacao();
      abrirDialogo(m, campo("busca").hidden ? "checkout-titulo" : "checkout-telefone");
      if (!checkoutContado) {
        checkoutContado = true;
        salvarCarrinho();
        eventoCatalogo("checkout");
      }
    }

    function fecharCheckout() {
      cancelarBuscaGeo();
      fecharDialogo(document.getElementById("modal-checkout"));
    }

    function setQtd(id, q) {
      id = String(id || "");
      q = Math.min(parseInt(q, 10) || 0, 99);
      if (q > (carrinho[id] || 0)) eventoCatalogo("adicao");
      if (q <= 0) {delete medidas[id];delete carrinho[id];}
      else carrinho[id] = q;
      salvarCarrinho();
      renderBarra();
      renderCarrinho();
      renderCheckoutItens();
    }

    function paiCarrinho(k) {
      var item = itemGM(k);
      return (item && item.pai && byId[item.pai]) || byId[k] || null;
    }
    function embalagemCarrinho(pai, k) {
      var lista = (pai && pai.embalagens) || [];
      for (var i = 0; i < lista.length; i++) if (String(lista[i].id) === String(k)) return lista[i];
      return itemGM(k);
    }
    function renderCarrinho() {
      var box = document.getElementById("carrinho-itens");
      var tot = document.getElementById("carrinho-resumo-total");
      if (!box) return;
      var html = "";
      Object.keys(carrinho).forEach(function (k) {
        var pai = paiCarrinho(k);
        if (!pai && !byId[k]) return;
        var q = carrinho[k];
        if (pai && (pai.ficha || (pai.embalagens || []).some(function (e) { return e.granel; }))) {
          html += GMV.cartItem(pai, embalagemCarrinho(pai, k), q, medidas[k] || null).replace('data-edit', 'data-edit data-k="' + textoHtml(k) + '"').replace('data-remove', 'data-remove data-k="' + textoHtml(k) + '"');
          return;
        }
        var p = itemGM(k) || byId[k];
        html +=
          '<div class="flex items-center justify-between gap-2 border-b pb-2">' +
          '<div class="min-w-0"><p class="font-bold leading-snug">' + textoHtml(p.nome) + '</p>' +
          '<p class="text-sm text-slate-500">' + textoHtml(p.peso_texto || p.unidade) + " · " + fmt(p.preco) + "</p></div>" +
          '<div class="flex items-center gap-2 shrink-0">' +
          '<button type="button" class="qtd-menos min-h-[2.75rem] min-w-[2.75rem] rounded-xl border-2 font-black" data-id="' + k + '">−</button>' +
          '<span class="font-black w-6 text-center">' + q + "</span>" +
          '<button type="button" class="qtd-mais min-h-[2.75rem] min-w-[2.75rem] rounded-xl border-2 font-black" data-id="' + k + '">+</button>' +
          "</div></div>";
      });
      box.innerHTML = (html || '<div class="box">Seu carrinho está vazio.</div>') + '<button type="button" id="btn-continuar-comprando" class="outline">Continuar comprando</button>';
      var btnContinua = document.getElementById("btn-continuar-comprando");
      if (btnContinua) btnContinua.onclick = fecharCarrinho;
      if (tot) tot.textContent = GMV.money(Math.round(totalValor() * 100));
      if (GMV.apararRaiz) GMV.apararRaiz(box);
      var segue = document.getElementById("btn-seguir-checkout");
      if (segue) segue.disabled = !Object.keys(carrinho).length;
      box.querySelectorAll("[data-remove]").forEach(function (b) {
        b.onclick = function () { setQtd(b.dataset.k, 0); };
      });
      box.querySelectorAll("[data-edit]").forEach(function (b) {
        b.onclick = function () {
          var k = b.dataset.k;
          fecharCarrinho();
          detalheGM(paiCarrinho(k), k);
        };
      });
      box.querySelectorAll(".qtd-menos").forEach(function (b) {
        b.addEventListener("click", function () {
          var id = b.getAttribute("data-id");
          setQtd(id, (carrinho[id] || 0) - 1);
        });
      });
      box.querySelectorAll(".qtd-mais").forEach(function (b) {
        b.addEventListener("click", function () {
          var id = b.getAttribute("data-id");
          setQtd(id, (carrinho[id] || 0) + 1);
        });
      });
    }

    function abrirCarrinho() {
      renderCarrinho();
      var modal = document.getElementById("modal-carrinho");
      if (modal) modal.classList.add("gm-aberto");
      document.body.classList.add("gm-carrinho");
      abrirDialogo(modal, "btn-seguir-checkout");
    }

    function fecharCarrinho() {
      var modal = document.getElementById("modal-carrinho");
      if (modal) modal.classList.remove("gm-aberto");
      document.body.classList.remove("gm-carrinho");
      fecharDialogo(modal);
    }

    var painelSku = "";
    var scrollAntesPainel = 0;

    function pintarPainel() {
      var p = byId[painelSku] || byId[String(document.getElementById("racao-nome") && "")] ;
      var base = null;
      Object.keys(byId).forEach(function (k) {
        var item = byId[k];
        if (item && item.embalagens && String(item.id) === String(painelSku)) base = item;
      });
      if (!base) {
        catalogo.forEach(function (item) {
          (item.embalagens || []).forEach(function (e) {
            if (String(e.id || e.produto_id) === String(painelSku)) base = item;
          });
          if (String(item.id) === String(painelSku)) base = item;
        });
      }
      var dono = base || byId[painelSku] || {};
      var embs = Array.isArray(dono.embalagens) && dono.embalagens.length
        ? dono.embalagens
        : [{ id: dono.id, rotulo: dono.peso_texto || "Único", preco: dono.preco, peso_texto: dono.peso_texto, nome: dono.nome }];
      var esc = embs.filter(function (e) { return String(e.id || e.produto_id) === String(painelSku); })[0] || embs[0];
      painelSku = String((esc && (esc.id || esc.produto_id)) || dono.id || "");
      var foto = document.getElementById("racao-foto");
      if (foto) {
        foto.textContent = "";
        var srcFull = dono.imagem_full || dono.imagem || "";
        if (srcFull) {
          var imgP = document.createElement("img");
          imgP.src = srcFull;
          imgP.alt = dono.nome || "";
          imgP.className = "w-full h-full object-contain bg-white";
          imgP.decoding = "async";
          foto.appendChild(imgP);
        } else {
          foto.textContent = (dono.marca || dono.nome || "?").charAt(0);
        }
      }
      var marcaEl = document.getElementById("racao-marca");
      if (marcaEl) marcaEl.textContent = dono.marca || "";
      var nomeEl = document.getElementById("racao-nome");
      if (nomeEl) nomeEl.textContent = dono.nome || "";
      var apEl = document.getElementById("racao-apresentacao");
      if (apEl) apEl.textContent = (esc && (esc.rotulo || esc.peso_texto)) || "";
      var descEl = document.getElementById("racao-descricao");
      var descBox = document.getElementById("racao-descricao-box");
      var descTxt = String(dono.descricao || "").trim();
      if (descEl) descEl.textContent = descTxt;
      if (descBox) descBox.classList.toggle("hidden", !descTxt);
      var nutriEl = document.getElementById("racao-nutri");
      var nutriBox = document.getElementById("racao-nutri-box");
      var nutriTxt = String(dono.nutricao || "").trim();
      if (nutriEl) nutriEl.textContent = nutriTxt;
      if (nutriBox) nutriBox.classList.toggle("hidden", !nutriTxt);
      var precoEl = document.getElementById("racao-preco");
      if (precoEl) precoEl.textContent = esc && esc.esgotado ? "Esgotado" : fmt((esc && esc.preco) || 0);
      var btnAddR = document.getElementById("racao-add");
      if (btnAddR) {
        var sem = !!(esc && esc.esgotado);
        btnAddR.disabled = sem;
        btnAddR.textContent = sem ? "Esgotado" : "Adicionar ao carrinho";
        btnAddR.classList.toggle("bg-slate-300", sem);
        btnAddR.classList.toggle("bg-primary", !sem);
      }
      var escEl = document.getElementById("racao-escolha");
      if (escEl) escEl.textContent = (esc && (esc.rotulo || esc.peso_texto)) || "Opção";
      var box = document.getElementById("racao-opcoes");
      if (!box) return;
      box.innerHTML = embs.map(function (e) {
        var eid = String(e.id || e.produto_id || "");
        var on = eid === painelSku;
        return '<button type="button" class="emb-op w-full flex items-center justify-between gap-3 rounded-xl border-2 px-4 py-3.5 text-left ' +
          (e.esgotado ? "border-slate-200 bg-slate-50 opacity-70" : on ? "border-emerald-600 bg-emerald-50" : "border-slate-200 bg-white") +
          '" data-id="' + textoHtml(eid) + '" data-esgotado="' + (e.esgotado ? "1" : "0") + '"><span class="font-black text-slate-900">' +
          textoHtml(e.rotulo || e.peso_texto || e.nome || "Opção") +
          (e.esgotado ? " · Esgotado" : "") +
          '</span><span class="font-black text-emerald-700">' + (e.esgotado ? "" : fmt(Number(e.preco || 0))) + "</span></button>";
      }).join("");
      box.querySelectorAll(".emb-op").forEach(function (b) {
        b.addEventListener("click", function () {
          painelSku = String(b.getAttribute("data-id") || "");
          pintarPainel();
        });
      });
    }

    function chavePesoTexto(raw) {
      var t = String(raw || "")
        .toLowerCase()
        .replace(",", ".")
        .replace(/\s+/g, " ")
        .trim();
      if (!t) return "";
      if (t.indexOf("granel") >= 0) return "kg:1";
      var m = t.match(/(\d+(?:\.\d+)?)\s*k\s*g/);
      if (!m) m = t.match(/^(\d+(?:\.\d+)?)$/);
      if (!m) return "";
      var n = Number(m[1]);
      if (!isFinite(n)) return "";
      if (Math.abs(n - 2.5) < 0.001) return "kg:2.5";
      if ([1, 5, 10, 15, 20, 25].indexOf(n) >= 0) return "kg:" + n;
      return "";
    }

    function chavesPesoDaBusca(q) {
      var f = foldBusca(q);
      var out = {};
      if (!f) return out;
      var m25 = f.match(/\b2[\s.,]?5\s*kg\b/) || f.match(/\b2[\s.,]?5\b/);
      if (m25) out["kg:2.5"] = true;
      var re = /\b(\d+)\s*kg\b/g;
      var hit;
      while ((hit = re.exec(f))) {
        var n = Number(hit[1]);
        if ([1, 5, 10, 15, 20, 25].indexOf(n) >= 0) out["kg:" + n] = true;
      }
      if (!Object.keys(out).length) {
        var soNum = f.match(/\b(\d+)\b/g) || [];
        soNum.forEach(function (tok) {
          var nn = Number(tok);
          if ([1, 5, 10, 15, 20, 25].indexOf(nn) >= 0) out["kg:" + nn] = true;
        });
      }
      return out;
    }

    function escolherSkuPainel(embs, tocadoId) {
      var lista = Array.isArray(embs) && embs.length ? embs : [];
      if (!lista.length) return String(tocadoId || "");
      var quer = chavesPesoDaBusca(ultimaBusca);
      var preferidoBusca = "";
      if (Object.keys(quer).length) {
        lista.forEach(function (e) {
          if (preferidoBusca) return;
          var k = e.peso_key || chavePesoTexto(e.peso_texto || "") || chavePesoTexto(e.rotulo || "") || chavePesoTexto(e.nome || "");
          if (k && quer[k]) preferidoBusca = String(e.id || e.produto_id || "");
        });
      }
      if (preferidoBusca) return preferidoBusca;
      var tocado = String(tocadoId || "");
      var tocadoNaLista = lista.some(function (e) {
        return String(e.id || e.produto_id || "") === tocado;
      });
      if (tocadoNaLista && !lista.some(function (e) { return Number(e.ordem) > 0; })) return tocado;
      var disp = null;
      lista.forEach(function (e) {
        if (disp || e.esgotado) return;
        disp = e;
      });
      var escolhido = disp || lista[0];
      return String(escolhido.id || escolhido.produto_id || tocado || "");
    }

    function abrirPainel(id) {
      if(byId[id] && (byId[id].ficha || byId[id].embalagens?.some(e=>e.granel)))return detalheGM(byId[id],escolherSkuPainel(byId[id].embalagens,id));
      restaurarGM();
      var p = byId[String(id)];
      if (!p) return;
      var embs = Array.isArray(p.embalagens) && p.embalagens.length ? p.embalagens : [{ id: p.id, peso_texto: p.peso_texto, nome: p.nome }];
      painelSku = escolherSkuPainel(embs, p.id);
      scrollAntesPainel = window.scrollY || 0;
      pintarPainel();
      abrirDialogo(document.getElementById("modal-racao"), "racao-fechar");
      eventoCatalogo("produto");
    }

    function fecharPainel() {
      restaurarGM();
      fecharDialogo(document.getElementById("modal-racao"));
      window.scrollTo(0, scrollAntesPainel || 0);
    }

    function addToCart(id) {
      id = String(id || "");
      var p = byId[id];
      if (!p || p.esgotado || (carrinho[id] || 0) >= 99) return;
      carrinho[id] = (carrinho[id] || 0) + 1;
      eventoCatalogo("adicao");
      salvarCarrinho();
      renderBarra();
    }

    function fecharModalEmbalagem() {
      var m = document.getElementById("modal-embalagem");
      if (!m) return;
      m.classList.add("hidden");
      m.classList.remove("flex");
      m.removeAttribute("data-card-id");
    }

    function abrirModalEmbalagem(cardId) {
      var p = byId[String(cardId)];
      if (!p) return;
      var embs = Array.isArray(p.embalagens) ? p.embalagens.slice() : [];
      if (pesoAtual) {
        embs = embs.filter(function (e) {
          if (e.peso_key) return e.peso_key === pesoAtual;
          var keys = [];
          var raws = [e.peso_texto || "", e.rotulo || ""];
          raws.forEach(function (raw) {
            var t = String(raw || "")
              .toLowerCase()
              .replace(",", ".")
              .replace(/\s*k\s*g\s*$/, "")
              .trim();
            var map = {
              "1": "kg:1",
              "2.5": "kg:2.5",
              "5": "kg:5",
              "10": "kg:10",
              "15": "kg:15",
              "20": "kg:20",
              "25": "kg:25",
              granel: "kg:1",
            };
            if (t.indexOf("granel") >= 0) keys.push("kg:1");
            else if (map[t]) keys.push(map[t]);
            else {
              var n = parseFloat(t);
              if (!isNaN(n)) {
                [1, 2.5, 5, 10, 15, 20, 25].forEach(function (pKg) {
                  if (Math.abs(n - pKg) <= 0.05) {
                    keys.push(pKg === Math.round(pKg) ? "kg:" + Math.round(pKg) : "kg:" + pKg);
                  }
                });
              }
            }
          });
          return keys.indexOf(pesoAtual) >= 0;
        });
      }
      if (embs.length <= 1) {
        addToCart(embs.length === 1 ? embs[0].id || embs[0].produto_id || p.id : p.id);
        return;
      }
      var m = document.getElementById("modal-embalagem");
      var list = document.getElementById("modal-embalagem-opcoes");
      var tit = document.getElementById("modal-embalagem-titulo");
      if (!m || !list) {
        addToCart(p.id);
        return;
      }
      if (tit) tit.textContent = p.nome || "Escolha a embalagem";
      list.innerHTML = embs
        .map(function (e) {
          var eid = String(e.id || e.produto_id || "");
          return (
            '<button type="button" class="emb-opt w-full flex items-center justify-between gap-3 px-4 py-3.5 rounded-xl border-2 border-emerald-200 bg-white hover:bg-emerald-50 text-left" data-id="' +
            textoHtml(eid) +
            '">' +
            '<span class="font-black text-slate-900">' +
            textoHtml(e.rotulo || e.peso_texto || "Opção") +
            "</span>" +
            '<span class="font-black text-emerald-700 tabular-nums">' +
            fmt(Number(e.preco || 0)) +
            "</span>" +
            "</button>"
          );
        })
        .join("");
      list.querySelectorAll(".emb-opt").forEach(function (btn) {
        btn.addEventListener("click", function () {
          addToCart(btn.getAttribute("data-id"));
          fecharModalEmbalagem();
        });
      });
      m.setAttribute("data-card-id", String(cardId));
      m.classList.remove("hidden");
      m.classList.add("flex");
    }

    document.querySelectorAll("#home-categorias .produto-linha").forEach(function (el) {
      var id = String(el.getAttribute("data-id") || "");
      var p = byId[id];
      if (!p || !p.ficha) return;
      el.replaceWith(montarCard(p));
    });
    document.querySelectorAll(".produto-linha").forEach(ligarCard);
    var btnVerMais = document.getElementById("btn-ver-mais");
    if (btnVerMais) btnVerMais.addEventListener("click", function () { aplicarFiltros(true); });

    var embClose = document.getElementById("modal-embalagem-fechar");
    if (embClose) embClose.addEventListener("click", fecharModalEmbalagem);
    var embRoot = document.getElementById("modal-embalagem");
    if (embRoot) {
      embRoot.addEventListener("click", function (ev) {
        /* Fundo nao fecha — so X / FECHAR / Esc */
      });
    }

    var busca = document.getElementById("busca-catalogo");
    var homeEl = document.getElementById("home-categorias");
    var viewSubs = document.getElementById("view-subcategorias");
    var viewPesos = document.getElementById("view-pesos");
    var viewProd = document.getElementById("view-produtos");
    var gradeSubs = document.getElementById("grade-subcategorias");
    var gradePesos = document.getElementById("grade-pesos");
    var pesosVazio = document.getElementById("pesos-vazio");
    var tituloSubPasso = document.getElementById("titulo-sub-passo");
    var tituloSubAjuda = document.getElementById("titulo-sub-ajuda");
    var tituloPesoPasso = document.getElementById("titulo-peso-passo");
    var tituloCat = document.getElementById("titulo-cat-atual");
    var listaVazia = document.getElementById("lista-vazia-cat");
    var arvore = Array.isArray(opts.arvore) ? opts.arvore : [];
    var pesosGrade = Array.isArray(opts.pesosGrade) ? opts.pesosGrade : [];
    var arvoreBySlug = {};
    function indexArvore(nodes, map) {
      (nodes || []).forEach(function (n) {
        map[n.slug] = n;
        indexArvore(n.filhos || [], map);
      });
    }
    indexArvore(arvore, arvoreBySlug);

    function pathPrefix() {
      return pathStack.map(function (x) { return x.slug; }).join("/");
    }
    function pathTitulo() {
      return pathStack.map(function (x) { return x.nome; }).filter(Boolean).join(" · ");
    }
    function noAtual() {
      if (!pathStack.length) return null;
      var cur = null;
      var list = arvore;
      for (var i = 0; i < pathStack.length; i++) {
        var slug = pathStack[i].slug;
        cur = null;
        for (var j = 0; j < list.length; j++) {
          if (list[j].slug === slug) {
            cur = list[j];
            break;
          }
        }
        if (!cur) return null;
        list = cur.filhos || [];
      }
      return cur;
    }
    function filhosReaisNo() {
      var no = noAtual();
      return no && Array.isArray(no.filhos) ? no.filhos : [];
    }

    function temProdutosNoNivelAtual() {
      var no = noAtual();
      return !!(no && (no.qtd_exata || 0) > 0);
    }

    function opcoesFilhosNo() {
      var no = noAtual();
      if (!no) return [];
      var optsN = [];
      (no.filhos || []).forEach(function (f) {
        optsN.push({
          slug: f.slug,
          nome: f.nome,
          qtd: f.qtd || 0,
          filhos: f.filhos || [],
          qtd_exata: f.qtd_exata || 0,
          imagem: f.imagem || "",
          cor: f.cor || "",
        });
      });
      if ((no.qtd_exata || 0) > 0) {
        optsN.push({
          slug: "_geral",
          nome: "Geral",
          qtd: no.qtd_exata || 0,
          filhos: [],
          qtd_exata: no.qtd_exata || 0,
          imagem: "",
          cor: no.cor || "",
        });
      }
      return optsN;
    }

    function esconderTodasViews() {
      if (homeEl) homeEl.classList.add("hidden");
      if (viewSubs) viewSubs.classList.add("hidden");
      if (viewPesos) viewPesos.classList.add("hidden");
      if (viewProd) viewProd.classList.add("hidden");
      document.body.classList.remove("gm-lista");
      devolverBusca();
    }

    var buscaCasa = null;
    function porBuscaNaLista() {
      var buscaEl = document.getElementById("busca-catalogo");
      var lista = viewProd && viewProd.querySelector(".list");
      if (!buscaEl || !lista) return;
      if (!buscaCasa) buscaCasa = buscaEl.parentElement;
      if (buscaEl.parentElement !== lista) lista.insertBefore(buscaEl, lista.firstChild);
      buscaEl.classList.add("search");
    }
    function devolverBusca() {
      var buscaEl = document.getElementById("busca-catalogo");
      if (!buscaEl || !buscaCasa) return;
      if (buscaEl.parentElement !== buscaCasa) buscaCasa.appendChild(buscaEl);
      buscaEl.classList.remove("search");
    }

    function mostrarHome() {
      pathStack = [];
      pathExact = false;
      pesoAtual = "";
      modoBusca = false;
      viewMode = "home";
      esconderTodasViews();
      if (homeEl) homeEl.classList.remove("hidden");
      if (busca) busca.value = "";
      window.scrollTo({ top: 0, behavior: "smooth" });
    }

    function mostrarGradeNivel(titulo, ajuda) {
      viewMode = "nivel";
      esconderTodasViews();
      if (viewSubs) viewSubs.classList.remove("hidden");
      if (tituloSubPasso) tituloSubPasso.textContent = titulo || "";
      if (tituloSubAjuda) tituloSubAjuda.textContent = ajuda || "Escolha";
      var trilhaNivel = document.getElementById("trilha-nivel");
      if (trilhaNivel) trilhaNivel.innerHTML = "";
      window.scrollTo({ top: 0, behavior: "smooth" });
    }

    function foldBusca(s) {
      return String(s || "")
        .toLowerCase()
        .normalize("NFD")
        .replace(/[\u0300-\u036f]/g, "")
        .replace(/[^a-z0-9]+/g, " ")
        .replace(/\s+/g, " ")
        .trim();
    }

    function combinaBusca(texto, q) {
      var tokens = foldBusca(q).split(" ").filter(Boolean);
      if (!tokens.length) return true;
      var n = foldBusca(texto);
      var col = n.replace(/ /g, "");
      var i;
      for (i = 0; i < tokens.length; i++) {
        var t = tokens[i];
        if (n.indexOf(t) >= 0 || col.indexOf(t) >= 0) continue;
        if (/^\d+$/.test(t) && (n.indexOf(t + "kg") >= 0 || col.indexOf(t + "kg") >= 0)) continue;
        return false;
      }
      return true;
    }

    function irmaosNoNivel(depth) {
      var list = arvore;
      var i;
      for (i = 0; i < depth; i++) {
        var slug = pathStack[i] && pathStack[i].slug;
        var cur = null;
        var j;
        for (j = 0; j < list.length; j++) {
          if (list[j].slug === slug) cur = list[j];
        }
        list = (cur && cur.filhos) || [];
      }
      return list || [];
    }

    function desenharTrilha(el) {
      if (!el) return;
      var html = "";
      var d;
      for (d = 0; d < pathStack.length; d++) {
        var irmaos = irmaosNoNivel(d);
        html += '<div class="flex flex-wrap gap-2">';
        irmaos.forEach(function (n) {
          var on = pathStack[d] && pathStack[d].slug === n.slug;
          html +=
            '<button type="button" class="chip-sub' +
            (on ? " is-on" : "") +
            '" data-depth="' +
            d +
            '" data-slug="' +
            String(n.slug || "") +
            '" data-nome="' +
            String(n.nome || "").replace(/"/g, "&quot;") +
            '">' +
            (n.nome || "") +
            "</button>";
        });
        html += "</div>";
      }
      el.innerHTML = html;
      el.querySelectorAll("button").forEach(function (btn) {
        btn.addEventListener("click", function () {
          var depth = Number(btn.getAttribute("data-depth") || 0);
          pathStack = pathStack.slice(0, depth);
          pathExact = false;
          pesoAtual = "";
          apresentacao = "";
          abrirNivel(
            String(btn.getAttribute("data-slug") || ""),
            String(btn.getAttribute("data-nome") || "")
          );
        });
      });
    }

    function marcarApresentacao() {
      document.querySelectorAll("#filtro-apresentacao .chip-sub").forEach(function (b) {
        b.classList.toggle("is-on", (b.getAttribute("data-ap") || "") === apresentacao);
      });
    }

    function mostrarPesos(titulo) {
      viewMode = "produtos";
      pesoAtual = "";
      apresentacao = "";
      esconderTodasViews();
      if (viewProd) viewProd.classList.remove("hidden");
      document.body.classList.add("gm-lista");
      porBuscaNaLista();
      if (tituloCat) tituloCat.textContent = titulo || "Rações";
      var filtro = document.getElementById("filtro-apresentacao");
      if (filtro) filtro.classList.add("hidden");
      aplicarFiltros();
      window.scrollTo({ top: 0, behavior: "smooth" });
    }

    function mostrarProdutos(titulo) {
      viewMode = "produtos";
      esconderTodasViews();
      if (viewProd) viewProd.classList.remove("hidden");
      document.body.classList.add("gm-lista");
      porBuscaNaLista();
      if (tituloCat) tituloCat.textContent = titulo || "Produtos";
      var filtro = document.getElementById("filtro-apresentacao");
      if (filtro) filtro.classList.add("hidden");
      var trilha = document.getElementById("trilha-prod");
      if (trilha) trilha.innerHTML = "";
      window.scrollTo({ top: 0, behavior: "smooth" });
    }

    function produtosNoPath() {
      var pref = pathPrefix();
      var out = [];
      catalogo.forEach(function (p) {
        var path = String(p.path || (p.path_slugs || []).join("/") || "");
        if (!pref) {
          out.push(p);
          return;
        }
        if (pathExact) {
          if (path === pref) out.push(p);
        } else if (path === pref || path.indexOf(pref + "/") === 0) {
          out.push(p);
        }
      });
      return out;
    }

    function pesosDisponiveis() {
      var set = {};
      produtosNoPath().forEach(function (p) {
        (p.peso_keys || []).forEach(function (k) {
          set[k] = true;
        });
      });
      // Também pelos data-pesos do DOM se JSON antigo
      document.querySelectorAll(".produto-linha").forEach(function (el) {
        var path = el.getAttribute("data-path") || "";
        var pref = pathPrefix();
        var okPath = !pref
          ? true
          : pathExact
            ? path === pref
            : path === pref || path.indexOf(pref + "/") === 0;
        if (!okPath) return;
        String(el.getAttribute("data-pesos") || "")
          .split(",")
          .forEach(function (k) {
            k = String(k || "").trim();
            if (k) set[k] = true;
          });
      });
      return set;
    }

    function renderPesos() {
      if (!gradePesos) return;
      var avail = pesosDisponiveis();
      var html = "";
      pesosGrade.forEach(function (g) {
        if (!avail[g.key]) return;
        html +=
          '<button type="button" class="card-cat peso-home-card" data-peso="' +
          g.key +
          '">' +
          '<div class="card-cat-ph">' +
          (g.label || "?").charAt(0) +
          "</div>" +
          '<div class="px-2.5 py-2.5">' +
          '<p class="font-black text-slate-900 text-[0.95rem] leading-tight">' +
          (g.label || g.key) +
          "</p></div></button>";
      });
      gradePesos.innerHTML = html;
      if (pesosVazio) pesosVazio.classList.toggle("hidden", !!html);
      gradePesos.querySelectorAll(".peso-home-card").forEach(function (btn) {
        btn.addEventListener("click", function () {
          abrirListaComPeso(String(btn.getAttribute("data-peso") || ""));
        });
      });
    }

    function renderCardsNivel(lista, onPick) {
      if (!gradeSubs) return;
      var html = "";
      lista.forEach(function (s) {
        var letra = (s.nome || "?").charAt(0).toUpperCase();
        var cor = String(s.cor || "").trim();
        if (!/^#[0-9a-fA-F]{6}$/.test(cor)) cor = "#059669";
        var img = String(s.imagem || "").replace(/"/g, "");
        var media = img
          ? '<img class="card-cat-img" src="' + img + '" alt="">'
          : '<div class="card-cat-ph">' + letra + "</div>";
        html +=
          '<button type="button" class="card-cat sub-home-card" style="--cat-card:' +
          cor +
          '" data-slug="' +
          s.slug +
          '" data-nome="' +
          String(s.nome || "").replace(/"/g, "&quot;") +
          '">' +
          media +
          '<div class="px-2.5 py-2.5">' +
          '<p class="font-black text-slate-900 text-[0.95rem] leading-tight">' +
          (s.nome || "") +
          "</p>" +
          '<p class="text-[0.7rem] font-semibold text-slate-500 mt-0.5">' +
          (s.qtd
            ? s.qtd + " produto" + (s.qtd !== 1 ? "s" : "")
            : "Em breve") +
          "</p></div></button>";
      });
      gradeSubs.innerHTML =
        html || '<p class="col-span-2 text-sm text-slate-500 py-8 text-center">Nenhuma opção.</p>';
      gradeSubs.querySelectorAll(".sub-home-card").forEach(function (card) {
        card.addEventListener("click", function () {
          onPick(
            String(card.getAttribute("data-slug") || ""),
            String(card.getAttribute("data-nome") || "")
          );
        });
      });
    }

    var paginaOffset = 0;
    var cargaToken = 0;
    var apiVitrine = opts.apiVitrine || "/catalogo/api/vitrine/";

    function lembrarProduto(p) {
      if (!p || !p.id) return;
      registrarGM(p);
      byId[String(p.id)] = p;
      (p.embalagens || []).forEach(function (e) {
        var eid = String(e.id || e.produto_id || "");
        if (!eid) return;
        if (!byId[eid]) {
          byId[eid] = {
            id: eid,
            nome: e.nome || p.nome || eid,
            preco: e.preco,
            marca: p.marca || "",
            peso_texto: e.peso_texto || e.rotulo || "",
            imagem: p.imagem || "",
            imagem_full: p.imagem_full || p.imagem || "",
            esgotado: !!e.esgotado,
          };
        }
      });
      catalogo = catalogo.filter(function (x) { return String(x.id) !== String(p.id); });
      catalogo.push(p);
      (p.embalagens || []).forEach(function (e) {
        var eid = String(e.id || e.produto_id || "");
        if (!eid || (byId[eid] && byId[eid].embalagens)) return;
        byId[eid] = {
          id: eid,
          nome: e.nome || p.nome || eid,
          preco: e.preco,
          marca: p.marca || "",
          peso_texto: e.peso_texto || e.rotulo || "",
          imagem: p.imagem || "",
          imagem_full: p.imagem_full || p.imagem || "",
          esgotado: !!e.esgotado,
        };
      });
    }

    function montarCard(p) {
      if(window.GMV && p.ficha){
        var novo=document.createElement('article');
        novo.dataset.id=p.id;novo.className='produto-linha';
        GMV.card(novo,p,()=>abrirPainel(p.id));return novo;
      }
      var art = document.createElement("article");
      art.className = "card-prod p-3 flex gap-3 produto-linha";
      art.setAttribute("data-id", p.id);
      var foto = document.createElement("button");
      foto.type = "button";
      foto.className = "abre-racao w-[4.75rem] h-[4.75rem] shrink-0 rounded-xl bg-slate-100 overflow-hidden flex items-center justify-center text-xl font-black text-emerald-700";
      foto.setAttribute("aria-label", "Ver " + (p.nome || "produto"));
      if (p.imagem) {
        var img = document.createElement("img");
        img.src = p.imagem;
        img.alt = "";
        img.width = 76;
        img.height = 76;
        img.loading = "lazy";
        img.decoding = "async";
        img.className = "w-full h-full object-contain bg-white";
        foto.appendChild(img);
      } else {
        foto.textContent = String(p.marca || p.nome || "?").charAt(0);
      }
      var corpo = document.createElement("div");
      corpo.className = "flex-1 min-w-0 flex flex-col";
      if (p.marca) {
        var marca = document.createElement("p");
        marca.className = "text-[0.65rem] font-black uppercase tracking-wide text-slate-500 truncate";
        marca.textContent = p.marca;
        corpo.appendChild(marca);
      }
      var nome = document.createElement("button");
      nome.type = "button";
      nome.className = "abre-racao font-bold text-slate-900 leading-snug text-[0.92rem] text-left";
      nome.textContent = p.nome || "";
      nome.setAttribute("aria-label", "Ver " + (p.nome || "produto"));
      corpo.appendChild(nome);
      var rod = document.createElement("div");
      rod.className = "mt-auto pt-2 flex items-end justify-between gap-2";
      var preco = document.createElement("p");
      preco.className = "text-primary font-black text-lg leading-none";
      var variosPreco = Array.isArray(p.embalagens) && p.embalagens.length > 1;
      preco.textContent = p.esgotado
        ? "Esgotado"
        : (variosPreco || p.preco_desde ? "a partir de " : "") + fmt(p.preco_lista != null ? p.preco_lista : p.preco) + (p.por_kg ? "/kg" : "") + (variosPreco && p.por_kg ? " · quilo e saco" : "");
      var btn = document.createElement("button");
      btn.type = "button";
      btn.className = "btn-add text-sm font-black px-3.5 py-2.5 rounded-xl min-h-[2.75rem]";
      btn.setAttribute("data-id", p.id);
      var varios = Array.isArray(p.embalagens) && p.embalagens.length > 1;
      if (p.esgotado) {
        btn.disabled = true;
        btn.textContent = "Esgotado";
        btn.className += " bg-slate-200 text-slate-500";
      } else {
        btn.textContent = varios ? "Ver tamanhos" : "Adicionar";
        btn.className += " bg-primary text-white shadow";
      }
      rod.appendChild(preco);
      rod.appendChild(btn);
      corpo.appendChild(rod);
      art.appendChild(foto);
      art.appendChild(corpo);
      return art;
    }

    function ligarCard(el) {
      if (!el || el.getAttribute("data-ligado")) return;
      el.setAttribute("data-ligado", "1");
      el.querySelectorAll(".btn-add").forEach(function (btn) {
        if (btn.disabled) return;
        var idBtn = String(btn.getAttribute("data-id") || "");
        var itemBtn = byId[idBtn];
        var variosBtn = itemBtn && Array.isArray(itemBtn.embalagens) && itemBtn.embalagens.length > 1;
        if (btn.textContent === "Adicionar" || btn.textContent === "Ver tamanhos") {
          btn.textContent = variosBtn ? "Ver tamanhos" : "Adicionar";
        }
        btn.addEventListener("click", function (ev) {
          ev.stopPropagation();
          var id = String(btn.getAttribute("data-id") || "");
          var item = byId[id];
          if (!item || item.esgotado) return;
          var varios = Array.isArray(item.embalagens) && item.embalagens.length > 1;
          if (varios || item.ficha || item.embalagens?.some(e=>e.granel)) abrirPainel(id);
          else addToCart(id);
        });
      });
      el.querySelectorAll(".abre-racao").forEach(function (alvo) {
        alvo.addEventListener("click", function (ev) {
          ev.stopPropagation();
          var card = alvo.closest(".produto-linha");
          var id = card ? String(card.getAttribute("data-id") || "") : "";
          if (byId[id]) abrirPainel(id);
        });
      });
    }

    function aplicarFiltros(acrescentar) {
      var grade = document.getElementById("grade-produtos");
      var verMais = document.getElementById("btn-ver-mais");
      if (!grade) return;
      if (!acrescentar) paginaOffset = 0;
      var token = ++cargaToken;
      var params = new URLSearchParams();
      params.set("offset", String(paginaOffset));
      params.set("limite", "24");
      if (modoBusca) {
        params.set("q", String((busca && busca.value) || "").trim());
      } else {
        var pref = pathPrefix();
        if (pref) params.set("path", pref);
        if (pathExact) params.set("exato", "1");
        if (pesoAtual) params.set("peso", pesoAtual);
        if (apresentacao) params.set("ap", apresentacao);
      }
      if (vitrineAbort) {
        try { vitrineAbort.abort(); } catch (e) {}
      }
      vitrineAbort = typeof AbortController !== "undefined" ? new AbortController() : null;
      fetch(apiVitrine + "?" + params.toString(), {
        credentials: "same-origin",
        signal: vitrineAbort ? vitrineAbort.signal : undefined,
      })
        .then(function (r) {
          if (!r.ok) throw new Error("http");
          return r.json();
        })
        .then(function (data) {
          if (token !== cargaToken) return;
          var itens = (data && data.itens) || [];
          if (!acrescentar) grade.textContent = "";
          itens.forEach(function (p) {
            lembrarProduto(p);
            var card = montarCard(p);
            ligarCard(card);
            grade.appendChild(card);
          });
          paginaOffset = (data.offset || 0) + itens.length;
          if (verMais) verMais.classList.toggle("hidden", !data.has_more);
          if (listaVazia) {
            listaVazia.textContent = "Nenhum produto neste filtro.";
            listaVazia.classList.toggle("hidden", !!grade.querySelector(".produto-linha"));
          }
        })
        .catch(function (err) {
          if (err && err.name === "AbortError") return;
          if (token !== cargaToken) return;
          if (acrescentar && grade.querySelector(".produto-linha")) return;
          if (listaVazia) {
            listaVazia.textContent = "Não foi possível carregar. Tente de novo.";
            listaVazia.classList.remove("hidden");
          }
        });
    }

    function irParaPesosOuFilhos() {
      // Sem subcategorias reais: último nível preenchido → peso da embalagem (sem passo «Geral»).
      if (!filhosReaisNo().length) {
        pathExact = temProdutosNoNivelAtual();
        mostrarPesos(pathTitulo() || "Peso");
        return;
      }
      var filhos = opcoesFilhosNo();
      if (filhos.length > 0) {
        renderCardsNivel(filhos, abrirNivel);
        mostrarGradeNivel(pathTitulo() || "Categoria", "Escolha a próxima categoria");
        return;
      }
      pathExact = false;
      mostrarPesos(pathTitulo() || "Peso");
    }

    function abrirNivel(slug, nome) {
      modoBusca = false;
      if (slug === "_geral") {
        pathExact = true;
        mostrarPesos(pathTitulo() + (nome ? " · " + nome : ""));
        return;
      }
      pathExact = false;
      pathStack.push({ slug: slug, nome: nome || slug });
      irParaPesosOuFilhos();
    }

    function abrirCategoria(slug, nome) {
      modoBusca = false;
      pathStack = [{ slug: slug || "", nome: nome || "" }];
      pathExact = false;
      pesoAtual = "";
      if (busca) busca.value = "";
      irParaPesosOuFilhos();
    }

    function abrirListaComPeso(pesoKey) {
      pesoAtual = pesoKey || "";
      var label = pesoKey;
      pesosGrade.forEach(function (g) {
        if (g.key === pesoKey) label = g.label;
      });
      mostrarProdutos(
        (pathTitulo() || "Produtos") + (label ? " · " + label : "")
      );
      aplicarFiltros();
    }

    function voltarDoProdutos() {
      if (modoBusca) {
        mostrarHome();
        return;
      }
      voltarPesos();
    }

    function voltarPesos() {
      pesoAtual = "";
      if (!pathStack.length) {
        mostrarHome();
        return;
      }
      if (pathExact) {
        pathExact = false;
        if (!filhosReaisNo().length) {
          pathStack.pop();
          if (!pathStack.length) {
            mostrarHome();
            return;
          }
          irParaPesosOuFilhos();
          return;
        }
        var filhosG = opcoesFilhosNo();
        if (filhosG.length > 0) {
          renderCardsNivel(filhosG, abrirNivel);
          mostrarGradeNivel(pathTitulo() || "Categoria", "Escolha a próxima categoria");
          return;
        }
      }
      pathStack.pop();
      if (!pathStack.length) {
        mostrarHome();
        return;
      }
      irParaPesosOuFilhos();
    }

    function voltarGrade() {
      if (!pathStack.length) {
        mostrarHome();
        return;
      }
      pathStack.pop();
      if (!pathStack.length) {
        mostrarHome();
        return;
      }
      irParaPesosOuFilhos();
    }

    document.querySelectorAll(".cat-home-card").forEach(function (card) {
      card.addEventListener("click", function () {
        abrirCategoria(
          String(card.getAttribute("data-cat") || ""),
          String(card.getAttribute("data-nome") || "")
        );
      });
    });

    var btnVoltarHome = document.getElementById("btn-voltar-home");
    if (btnVoltarHome) btnVoltarHome.addEventListener("click", voltarGrade);

    var btnVoltarPesos = document.getElementById("btn-voltar-pesos");
    if (btnVoltarPesos) btnVoltarPesos.addEventListener("click", voltarPesos);

    var btnVoltar = document.getElementById("btn-voltar-cats");
    if (btnVoltar) btnVoltar.addEventListener("click", voltarDoProdutos);

    var buscaTimer = null;
    if (busca) {
      function rodarBuscaAgora() {
        var q = String(busca.value || "").trim();
        ultimaBusca = q;
        if (q) {
          modoBusca = true;
          apresentacao = "";
          pathStack = [];
          pathExact = false;
          pesoAtual = "";
          mostrarProdutos("Busca");
          aplicarFiltros();
        } else if (modoBusca) {
          mostrarHome();
        } else if (viewMode === "produtos") {
          aplicarFiltros();
        }
      }
      busca.addEventListener("input", function () {
        clearTimeout(buscaTimer);
        buscaTimer = setTimeout(rodarBuscaAgora, 300);
      });
      busca.addEventListener("keydown", function (ev) {
        if (ev.key === "Enter") {
          clearTimeout(buscaTimer);
          rodarBuscaAgora();
        }
      });
    }

    var btnFechaR = document.getElementById("racao-fechar");
    if (btnFechaR) btnFechaR.addEventListener("click", fecharPainel);
    var btnAddR = document.getElementById("racao-add");
    if (btnAddR) btnAddR.addEventListener("click", function () {
      if (btnAddR.disabled) return;
      if (painelSku) addToCart(painelSku);
      if (!byId[painelSku] || !byId[painelSku].esgotado) fecharPainel();
    });
    document.querySelectorAll("#filtro-apresentacao .chip-sub").forEach(function (b) {
      b.addEventListener("click", function () {
        apresentacao = b.getAttribute("data-ap") || "";
        marcarApresentacao();
        aplicarFiltros();
      });
    });
    var btnOpen = document.getElementById("btn-abrir-checkout");
    if (btnOpen) btnOpen.addEventListener("click", abrirCarrinho);
    var btnFechaCar = document.getElementById("btn-fechar-carrinho");
    if (btnFechaCar) btnFechaCar.addEventListener("click", fecharCarrinho);
    var btnSegue = document.getElementById("btn-seguir-checkout");
    if (btnSegue) btnSegue.addEventListener("click", function () {
      fecharCarrinho();
      abrirCheckout();
    });
    var btnClose = document.getElementById("btn-fechar-checkout");
    if (btnClose) btnClose.addEventListener("click", function () {
      var passoPed = document.getElementById("checkout-passo-pedido");
      if (passoPed && !passoPed.hidden) etapa("entrega");
      else if (!form.hidden) mostrarLocalizacao();
      else if (!campo("geo").hidden) mostrarBusca();
      else fecharCheckout();
    });

    var forma = document.getElementById("checkout-forma");
    var trocoWrap = document.getElementById("checkout-troco-wrap");
    var trocoValorWrap = document.getElementById("checkout-troco-valor-wrap");
    var trocoChk = document.getElementById("checkout-troco");
    function syncTroco() {
      var dinheiro = forma && forma.value === "Dinheiro";
      if (trocoWrap) trocoWrap.classList.toggle("hidden", !dinheiro);
      var pede = dinheiro && trocoChk && trocoChk.checked;
      if (trocoValorWrap) trocoValorWrap.classList.toggle("hidden", !pede);
      if (!pede) setVal("checkout-troco-valor", "");
    }
    if (forma) forma.addEventListener("change", syncTroco);
    if (trocoChk) trocoChk.addEventListener("change", syncTroco);

    function val(id) {
      var el = document.getElementById(id);
      return el ? String(el.value || "").trim() : "";
    }

    function setVal(id, v) {
      var el = document.getElementById(id);
      if (el) el.value = v != null ? String(v) : "";
    }

    function setGeoStatus(msg, ok) {
      var el = document.getElementById("checkout-geo-status");
      if (!el) return;
      if (!msg) {
        el.classList.add("hidden");
        el.textContent = "";
        return;
      }
      el.textContent = msg;
      el.classList.remove("hidden");
      el.className =
        "text-xs font-medium " + (ok ? "text-emerald-700" : "text-rose-700");
    }

    function setCheckoutErro(msg) {
      ["checkout-erro", "checkout-erro-endereco"].forEach(function (id) {
        var el = document.getElementById(id);
        if (!el) return;
        if (!msg) {
          el.classList.add("hidden");
          el.textContent = "";
          return;
        }
        el.textContent = msg;
        el.classList.remove("hidden");
      });
    }

    function enderecoPronto() {
      if (!val("checkout-nome")) return "Informe o nome.";
      if (!val("checkout-bairro")) return "Selecione um bairro ou localidade de Jacupiranga.";
      if (!localizacaoToken && !(val("checkout-logradouro") && val("checkout-numero"))) {
        return "Informe a rua, estrada ou sítio e o número, ou use a localização.";
      }
      return "";
    }

    function seguirParaPedido() {
      setCheckoutErro("");
      if (btnGeo && btnGeo.disabled) {
        setCheckoutErro("Aguarde o GPS ou escolha continuar sem localização.");
        return;
      }
      var falta = enderecoPronto();
      if (falta) {
        setCheckoutErro(falta);
        return;
      }
      var resumo = document.getElementById("checkout-resumo-entrega");
      if (resumo) {
        resumo.textContent = [val("checkout-nome"), val("checkout-logradouro") + (val("checkout-numero") ? ", " + val("checkout-numero") : ""),
          val("checkout-complemento"), val("checkout-bairro")].filter(Boolean).join(" · ");
      }
      etapa("pedido");
    }

    function setEnderecoModo(geo) {
      var manual = document.getElementById("checkout-endereco-manual");
      var trocar = document.getElementById("checkout-trocar-manual");
      if (manual) manual.classList.toggle("hidden", geo);
      if (trocar) trocar.classList.toggle("hidden", !geo);
    }

    var buscaGeo = 0;
    var antesDoGps = null;
    function cancelarBuscaGeo() {
      buscaGeo++;
      if (btnGeo && btnGeo.disabled) {
        atualizarBotaoGeo(textoInicialGeo, false);
        setGeoStatus("", true);
      }
    }

    function limparLocalizacao() {
      cancelarBuscaGeo();
      localizacaoToken = "";
      campo("ponto").hidden = true;
      atualizarBotaoGeo(textoInicialGeo, false);
      campo("memoria").hidden = false;
      var bairro = document.getElementById("checkout-bairro");
      if (bairro) bairro.disabled = false;
      setEnderecoModo(false);
      setGeoStatus("", true);
    }

    function preencherLocalizacao(data) {
      antesDoGps = {salvo: !campo("salvo").hidden};
      camposEntrega.forEach(function (k) { antesDoGps[k] = campo(k).value; });
      if (!campo("salvo").hidden) {
        campo("complemento").value = "";
      }
      prepararDados(null);
      campo("ruas").replaceChildren();
      localizacaoToken = data.localizacao_token;
      campo("lembrar").checked = false;
      campo("memoria").hidden = true;
      setVal("checkout-bairro", data.bairro);
      renderFreteCheckout();
      var bairro = document.getElementById("checkout-bairro");
      if (bairro) bairro.disabled = !!data.bairro;
      setVal("checkout-logradouro", data.logradouro);
      setVal("checkout-numero", data.numero);
      setEnderecoModo(true);
      etapa("entrega");
    }

    var btnGeo = document.getElementById("btn-usar-localizacao");
    var geoLabel = document.getElementById("checkout-geo-label");
    var geoSpinner = document.getElementById("checkout-geo-spinner");
    var btnTrocarManual = document.getElementById("checkout-trocar-manual");
    var textoInicialGeo = "Sim, usar minha localização";

    function atualizarBotaoGeo(texto, carregando) {
      geoLabel.textContent = texto;
      geoSpinner.hidden = !carregando;
      btnGeo.disabled = carregando;
      btnGeo.hidden = !!localizacaoToken;
      btnGeo.style.display = localizacaoToken ? "none" : "";
      btnGeo.setAttribute("aria-busy", String(carregando));
    }

    if (btnGeo && geoLabel && geoSpinner && opts.apiLocalizacao) {
      campo("sem-gps").onclick = function () {
        cancelarBuscaGeo();
        etapa("entrega");
      };
      if (btnTrocarManual) {
        btnTrocarManual.addEventListener("click", function () {
          limparLocalizacao();
          antesDoGps = null;
          campo("logradouro").focus();
        });
      }
      btnGeo.addEventListener("click", function () {
        if (localizacaoToken) return;
        if (!navigator.geolocation) {
          setGeoStatus("Seu aparelho não suporta GPS.", false);
          return;
        }
        limparLocalizacao();
        var tentativa = buscaGeo;
        atualizarBotaoGeo("Aguarde, buscando sua localização…", true);
        setGeoStatus("Se o navegador pedir permissão, permita o acesso à localização.", true);
        navigator.geolocation.getCurrentPosition(
          function (pos) {
            if (tentativa !== buscaGeo) return;
            atualizarBotaoGeo("Aguarde, conferindo o endereço…", true);
            setGeoStatus("", true);
            fetch(opts.apiLocalizacao, {
              method: "POST",
              credentials: "same-origin",
              headers: {
                "Content-Type": "application/json",
                "X-CSRFToken": getCookie("csrftoken"),
              },
              body: JSON.stringify({
                lat: pos.coords.latitude,
                lng: pos.coords.longitude,
              }),
            })
              .then(function (r) {
                return r.json();
              })
              .then(function (data) {
                if (tentativa !== buscaGeo) return;
                if (!data || !data.ok || !data.localizacao_token) throw new Error((data && data.erro) || "Erro ao localizar");
                preencherLocalizacao(data);
                var ponto = [data.logradouro, data.numero, data.bairro].filter(Boolean).join(", ");
                campo("ponto").hidden = false;
                campo("ponto").textContent = (ponto || "Ponto do GPS em Jacupiranga") + ". " +
                  (data.bairro ? "" : "Selecione o bairro ou localidade. ") +
                  "Confira o destino. Na área rural, informe a entrada ou porteira no complemento.";
              })
              .catch(function (ex) {
                if (tentativa !== buscaGeo) return;
                setGeoStatus((ex && ex.message) || "Falha ao obter endereço.", false);
              })
              .finally(function () {
                if (tentativa !== buscaGeo) return;
                atualizarBotaoGeo(localizacaoToken ? "✓ Localização em Jacupiranga" : textoInicialGeo, false);
              });
          },
          function (err) {
            if (tentativa !== buscaGeo) return;
            atualizarBotaoGeo(textoInicialGeo, false);
            var msg = "Não foi possível usar o GPS.";
            if (err && err.code === 1) msg = "Localização não autorizada. Escolha a opção sem GPS para continuar.";
            setGeoStatus(msg, false);
          },
          { enableHighAccuracy: true, timeout: 20000, maximumAge: 60000 }
        );
      });
    }

    // Somente o navegador autorizado fornece dados antes do envio.
    var chaveEntrega = "gm_entrega_v1";
    var contato = "";
    var camposEntrega = ["nome", "logradouro", "numero", "bairro", "complemento"];
    function campo(id) { return document.getElementById("checkout-" + id); }

    function lerEntrega() {
      try {
        var d = JSON.parse(localStorage.getItem(chaveEntrega));
        if (d && /^\d{10,11}$/.test(d.telefone) && d.nome && d.logradouro && d.numero &&
            Array.from(campo("bairro").options).some(function (o) { return o.value === d.bairro && d.bairro; })) return d;
      } catch (e) {}
      return null;
    }

    function guardarEntrega(p) {
      if (!campo("lembrar").checked || p.localizacao_token) return;
      try {
        localStorage.setItem(chaveEntrega, JSON.stringify({
          telefone: p.telefone, nome: p.cliente_nome, logradouro: p.logradouro,
          numero: p.numero, complemento: p.complemento, bairro: p.bairro
        }));
      } catch (e) {}
    }

    function etapa(nome) {
      campo("busca").hidden = nome !== "busca";
      campo("geo").hidden = nome !== "geo";
      form.hidden = nome !== "entrega" && nome !== "pedido";
      var passoEnd = document.getElementById("checkout-passo-endereco");
      var passoPed = document.getElementById("checkout-passo-pedido");
      if (passoEnd) passoEnd.hidden = nome !== "entrega";
      if (passoPed) passoPed.hidden = nome !== "pedido";
      var titulo = campo("titulo");
      titulo.textContent = {busca: "Finalizar pedido", geo: "Você está no local da entrega?",
        entrega: "Nome e endereço", pedido: "Pedido e pagamento"}[nome];
      titulo.parentElement.scrollTop = 0;
      if (nome === "busca") campo("telefone").focus();
      else titulo.focus({preventScroll:true});
    }

    function mostrarLocalizacao() {
      if (localizacaoToken && antesDoGps) {
        camposEntrega.forEach(function (k) {
          if (k !== "nome" || antesDoGps.salvo) campo(k).value = antesDoGps[k];
        });
        campo("salvo").hidden = !antesDoGps.salvo;
        campo("dados").hidden = antesDoGps.salvo;
        antesDoGps = null;
      }
      limparLocalizacao();
      renderFreteCheckout();
      campo("sem-gps").textContent = campo("salvo").hidden
        ? "Não, vou informar o endereço" : "Não, usar o endereço salvo";
      etapa("geo");
    }

    function prepararDados(salvo) {
      campo("dados").hidden = !!salvo;
      campo("salvo").hidden = !salvo;
      campo("esquecer").hidden = !lerEntrega();
      campo("gravar").textContent = lerEntrega() ? "Substituir os dados lembrados neste celular" : "Lembrar meus dados neste celular";
      campo("contato").textContent = "(" + contato.slice(0,2) + ") " + contato.slice(2,-4) + "-" + contato.slice(-4);
      if (salvo) {
        campo("resumo").textContent = [salvo.nome, salvo.logradouro + ", " + salvo.numero,
          salvo.complemento, salvo.bairro, "Jacupiranga/SP"].filter(Boolean).join(" · ");
      }
      renderFreteCheckout();
    }

    function mostrarBusca() {
      cancelarBuscaGeo();
      etapa("busca");
      campo("cliente-hint").textContent = "";
    }

    function iniciarIdentificacao() {
      if (contato && campo("busca").hidden) return;
      if (contato) return mostrarBusca();
      var salvo = lerEntrega();
      if (!salvo) return mostrarBusca();
      contato = salvo.telefone;
      campo("ddd").value = contato.slice(0,2);
      campo("telefone").value = contato.slice(2);
      camposEntrega.forEach(function (k) { campo(k).value = salvo[k] || ""; });
      prepararDados(salvo);
      mostrarLocalizacao();
    }

    function limparPessoa() {
      form.reset();
      limparLocalizacao();
      antesDoGps = null;
      syncTroco();
      setCheckoutErro("");
      campo("ruas").replaceChildren();
      contato = "";
    }

    function separarTelefone() {
      var n = digitsTel(campo("telefone").value);
      if (/^55\d{10,11}$/.test(n)) n = n.slice(2);
      if (/^\d{10,11}$/.test(n)) {
        campo("ddd").value = n.slice(0,2);
        n = n.slice(2);
      }
      campo("telefone").value = n.length >= 8 ? n.slice(0,-4) + "-" + n.slice(-4) : n;
      return n;
    }

    if (campo("busca")) {
      try { localStorage.removeItem("catalogo_checkout_wa_v1"); } catch (e) {}
      campo("telefone").onchange = separarTelefone;
      campo("editar").onclick = function () { mostrarLocalizacao(); mostrarBusca(); };
      campo("esquecer").onclick = function () {
        try { localStorage.removeItem(chaveEntrega); } catch (e) {}
        limparPessoa();
        campo("busca").reset();
        mostrarBusca();
      };
      campo("alterar").onclick = function () {
        cancelarBuscaGeo();
        prepararDados(null);
        campo("logradouro").focus();
      };
      campo("busca").onsubmit = function (ev) {
        ev.preventDefault();
        var numero = separarTelefone(), ddd = campo("ddd").value;
        if (!/^[1-9]\d$/.test(ddd) || !/^(\d{8}|9\d{8})$/.test(numero)) {
          campo("cliente-hint").textContent = "Confira o DDD e o telefone com 8 ou 9 dígitos.";
          return;
        }
        if (contato !== ddd + numero) {
          limparPessoa();
          contato = ddd + numero;
          prepararDados(null);
        }
        mostrarLocalizacao();
      };

      // Lista local IBGE/OSM. Sem consulta na hora. Digitação livre inclusive na zona rural.
      var ruas = Array.isArray(opts.ruas) ? opts.ruas : [];
      function chaveRua(s) {
        return String(s || "").normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase().trim();
      }
      function notaRua(nome, q) {
        var k = chaveRua(nome);
        var miolo = k.replace(/^(rua|avenida|alameda|travessa|estrada municipal|estrada|rodovia|praca|ladeira|viela)\s+/, "");
        if (miolo.indexOf(q) === 0 || k.indexOf(q) === 0) return 0;
        if (miolo.split(" ").some(function (t) { return t.indexOf(q) === 0; })) return 1;
        if (k.indexOf(q) >= 0) return 2;
        return 9;
      }
      function buscarRuas(q, bairro) {
        function filtrar(base) {
          return base.map(function (r) {
            return {r: r, n: notaRua(r.n, q)};
          }).filter(function (x) { return x.n < 9; })
            .sort(function (a, b) { return a.n - b.n || chaveRua(a.r.n).localeCompare(chaveRua(b.r.n)); })
            .slice(0, 6)
            .map(function (x) { return x.r; });
        }
        if (bairro) {
          var doBairro = ruas.filter(function (r) { return r.b === bairro; });
          var locais = filtrar(doBairro);
          if (locais.length) return locais;
        }
        return filtrar(ruas);
      }
      campo("logradouro").oninput = function () {
        var lista = campo("ruas");
        lista.replaceChildren();
        var texto = campo("logradouro").value;
        var prefixo = texto.match(/^(rua|r\.?|avenida|av\.?|alameda|travessa|estrada|rodovia|pra[cç]a)\s+/i);
        var q = chaveRua(texto.slice(prefixo ? prefixo[0].length : 0));
        if (q.length < 2) return;
        var opcoes = buscarRuas(q, campo("bairro").value);
        if (!opcoes.length) return;
        var titulo = document.createElement("p");
        titulo.textContent = opcoes.length === 1 ? "Rua sugerida · Toque para escolher"
          : opcoes.length + " ruas sugeridas · Escolha a sua";
        lista.appendChild(titulo);
        opcoes.forEach(function (r) {
          var btn = document.createElement("button");
          btn.type = "button";
          var onde = r.b || r.l || "Jacupiranga";
          btn.setAttribute("aria-label", "Escolher " + r.n + ", " + onde);
          var nome = document.createElement("span");
          nome.textContent = r.n;
          var bairro = document.createElement("small");
          bairro.textContent = onde;
          nome.appendChild(bairro);
          btn.appendChild(nome);
          btn.onclick = function () {
            cancelarBuscaGeo();
            campo("logradouro").value = r.n;
            if (r.b && Array.from(campo("bairro").options).some(function (o) { return o.value === r.b; })) {
              campo("bairro").value = r.b;
            }
            renderFreteCheckout();
            lista.replaceChildren();
            campo("numero").focus();
          };
          lista.appendChild(btn);
        });
        lista.scrollIntoView({block:"nearest"});
      };
    }

    var campoBairro = document.getElementById("checkout-bairro");
    if (campoBairro) campoBairro.addEventListener("change", function () {
      campo("ruas").replaceChildren();
      renderFreteCheckout();
    });

    var form = document.getElementById("form-pedido");
    if (form) {
      var btnSeguirPedido = document.getElementById("btn-seguir-pedido");
      if (btnSeguirPedido) btnSeguirPedido.addEventListener("click", seguirParaPedido);
      form.addEventListener("submit", function (ev) {
        ev.preventDefault();
        setCheckoutErro("");
        var passoPed = document.getElementById("checkout-passo-pedido");
        if (passoPed && passoPed.hidden) {
          seguirParaPedido();
          return;
        }
        if (btnGeo && btnGeo.disabled) {
          setCheckoutErro("Aguarde o GPS ou escolha continuar sem localização.");
          return;
        }
        if (totalQtd() <= 0) {
          setCheckoutErro("Carrinho vazio.");
          return;
        }
        var faltaEnd = enderecoPronto();
        if (faltaEnd) {
          setCheckoutErro(faltaEnd);
          etapa("entrega");
          return;
        }
        if (!val("checkout-forma")) {
          setCheckoutErro("Escolha a forma de pagamento.");
          return;
        }
        var trocoEl = document.getElementById("checkout-troco");
        var querTroco = forma && forma.value === "Dinheiro" && trocoEl && trocoEl.checked;
        var trocoPara = val("checkout-troco-valor");
        if (querTroco) {
          var trocoNum = Number(String(trocoPara).replace(/\./g, "").replace(",", "."));
          if (!trocoPara || !(trocoNum > totalValor() + (freteCheckoutCentavos() || 0) / 100)) {
            setCheckoutErro("O troco precisa ser maior que o total do pedido.");
            return;
          }
        }
        var btn = document.getElementById("btn-enviar-pedido");
        if (btn) {
          if (btn.disabled) return;
          btn.disabled = true;
          btn.textContent = "Enviando…";
        }
        var itens = Object.keys(carrinho).map(function (k) {
          return {produto_id:k,qtd:carrinho[k],medida:medidas[k]||null};
        });
        if (!chavePedido) salvarCarrinho();
        var idem = chavePedido;
        var payload = {
          cliente_nome: val("checkout-nome"),
          telefone: contato,
          complemento: val("checkout-complemento"),
          cidade: val("checkout-cidade"),
          logradouro: val("checkout-logradouro"),
          numero: val("checkout-numero"),
          bairro: val("checkout-bairro"),
          frete_centavos: freteCheckoutCentavos(),
          uf: val("checkout-uf") || "SP",
          localizacao_token: localizacaoToken,
          forma_pagamento: val("checkout-forma"),
          troco_precisa: !!querTroco,
          troco_para: val("checkout-troco-valor"),
          observacoes: val("checkout-obs"),
          itens: itens,
          idempotency_key: idem,
        };
        fetch(opts.apiPedido, {
          method: "POST",
          credentials: "same-origin",
          headers: {
            "Content-Type": "application/json",
            "X-CSRFToken": getCookie("csrftoken"),
            "Idempotency-Key": idem,
          },
          body: JSON.stringify(payload),
        })
          .then(function (r) { return r.json(); })
          .catch(function () {
            throw new Error("Não foi possível confirmar o envio. Toque em Enviar pedido para tentar de novo.");
          })
          .then(function (res) {
            if (!res || !res.ok) {
              throw new Error((res && res.erro) || "Falha ao enviar pedido");
            }
            guardarEntrega(payload);
            limparCarrinhoSalvo();
            window.location.href = res.redirect || "/catalogo/pedido-ok/?t=" + encodeURIComponent(res.token || "");
          })
          .catch(function (err) {
            setCheckoutErro(err.message);
            if (btn) {
              btn.disabled = false;
              btn.textContent = "Enviar pedido";
            }
          });
      });
    }

    renderBarra();
  }

  global.initCatalogoDelivery = initCatalogoDelivery;
})(typeof window !== "undefined" ? window : this);
