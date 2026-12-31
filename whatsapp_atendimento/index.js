/**
 * Ponte WhatsApp (QR no celular) → Django Agro Consulta.
 * Uso próprio, volume baixo, sem disparo. Deixe o processo ligado.
 */
import { Boom } from "@hapi/boom";
import makeWASocket, {
  Browsers,
  DisconnectReason,
  downloadContentFromMessage,
  downloadMediaMessage,
  fetchLatestBaileysVersion,
  generateWAMessageFromContent,
  isJidGroup,
  normalizeMessageContent,
  proto,
  useMultiFileAuthState,
} from "@whiskeysockets/baileys";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import pino from "pino";
import QRCode from "qrcode";
import { repacketizeOggOpusToCode3 } from "./opus_ptt.js";

const require = createRequire(import.meta.url);
const ffmpegStatic = require("ffmpeg-static");
if (ffmpegStatic) console.log("ffmpeg:", ffmpegStatic);

const __dirname = path.dirname(fileURLToPath(import.meta.url));
carregarEnv(path.join(__dirname, ".env"));
carregarEnv(path.join(__dirname, "..", ".env"));
carregarEnv(path.join(__dirname, "..", ".env.wa-servidor"));

const BASE = (process.env.AGRO_WA_DJANGO_URL || "http://127.0.0.1:8000").replace(/\/+$/, "");
const TOKEN = process.env.AGRO_WA_BRIDGE_TOKEN || "gm-agro-wa-ponte-local";
const AUTH = process.env.AGRO_WA_AUTH_DIR
  ? path.resolve(process.env.AGRO_WA_AUTH_DIR)
  : path.join(__dirname, "auth");
const AGENDA_FILE = path.join(__dirname, "contatos_agenda.json");
const LID_FILE = path.join(__dirname, "lid_map.json");
const SYNC_FILE = path.join(__dirname, "last_agenda_foto_sync.txt");
const CAIU_FILE = path.join(AUTH, "caiu-em.txt");
const LOCK_FILE = path.join(__dirname, ".ponte.lock");
const logger = pino({ level: "silent" });
// Só esta função. Não chama o trace original (ele imprime chave de sessão).
logger.trace = (obj, msg) => {
  if (msg !== "processing sync action" || !obj || !obj.syncAction) return;
  const pack = obj.syncAction;
  const index = Array.isArray(pack.index) ? pack.index : [];
  const action = pack.syncAction && pack.syncAction.value;
  const arch = action && action.archiveChatAction;
  const tipo = index[0];
  if (!arch && tipo !== "archive" && tipo !== "unarchive") return;
  console.log(
    "[ARCHIVE MUTATION]",
    tipo || "",
    index[1] || "",
    arch ? arch.archived : ""
  );
};
// A sessão do Zap imprime chave e Buffer no cmd. Isso deixa a janela lenta.
const _logRuido = /baseKey|indexInfo|ephemeralKey|preKey|chainKey|registrationId|messageKeys|closed session|remoteIdentityKey|pendingPreKey|Buffer /;
for (const nome of ["log", "info", "debug"]) {
  const orig = console[nome].bind(console);
  console[nome] = (...args) => {
    for (const a of args) {
      if (typeof a === "string" && _logRuido.test(a)) return;
      if (a && typeof a === "object") {
        if (a.baseKey || a.chainKey || a.ephemeralKeyPair || a.indexInfo || a.pendingPreKey) return;
      }
    }
    orig(...args);
  };
}
let ultimoQrEm = 0;
let salvarAgendaTimer = 0;
let enviarAgendaTimer = 0;
let salvarLidTimer = 0;
let pollSegAtual = 10;
let syncHoraCfg = "00:00";
let syncRodando = false;
let pollQuerFotos = false;
let syncCheckTimer = 0;
let nomeLojaZap = "";

function ehNomeLoja(s) {
  const a = semAcento(String(s || "")).toLowerCase().replace(/\s+/g, " ").trim();
  const b = semAcento(String(nomeLojaZap || "")).toLowerCase().replace(/\s+/g, " ").trim();
  return !!(a && b && a === b);
}

function carregarEnv(fp) {
  try {
    if (!fs.existsSync(fp)) return;
    const txt = fs.readFileSync(fp, "utf8");
    for (const line of txt.split(/\r?\n/)) {
      const s = line.trim();
      if (!s || s.startsWith("#") || !s.includes("=")) continue;
      const i = s.indexOf("=");
      const k = s.slice(0, i).trim();
      let v = s.slice(i + 1).trim();
      if ((v.startsWith('"') && v.endsWith('"')) || (v.startsWith("'") && v.endsWith("'"))) {
        v = v.slice(1, -1);
      }
      if (!k) continue;
      if (process.env.AGRO_WA_ALVO === "local" && k === "AGRO_WA_DJANGO_URL") {
        continue;
      }
      const cur = process.env[k];
      const padraoBat =
        (k === "AGRO_WA_DJANGO_URL" && cur === "http://127.0.0.1:8000") ||
        (k === "AGRO_WA_BRIDGE_TOKEN" && cur === "gm-agro-wa-ponte-local");
      if (cur == null || cur === "" || padraoBat) process.env[k] = v;
    }
  } catch {
    /* ignore */
  }
}

function garantirUmaInstancia() {
  if (fs.existsSync(LOCK_FILE)) {
    try {
      const pid = parseInt(String(fs.readFileSync(LOCK_FILE, "utf8")).trim(), 10);
      if (pid > 0) process.kill(pid, 0);
      console.error("");
      console.error("ERRO: Ja existe outra ponte WhatsApp neste PC (PID " + pid + ").");
      console.error("Feche a outra janela do iniciar.bat e abra so uma.");
      console.error("");
      process.exit(1);
    } catch {
      try {
        fs.unlinkSync(LOCK_FILE);
      } catch {
        /* ignore */
      }
    }
  }
  fs.writeFileSync(LOCK_FILE, String(process.pid));
  const limpar = () => {
    try {
      fs.unlinkSync(LOCK_FILE);
    } catch {
      /* ignore */
    }
  };
  process.on("exit", limpar);
  process.on("SIGINT", () => {
    limpar();
    process.exit(0);
  });
  process.on("SIGTERM", () => {
    limpar();
    process.exit(0);
  });
}

function headersAuth() {
  return { "X-Agro-Wa-Token": TOKEN };
}

function headersJson() {
  return {
    "Content-Type": "application/json",
    "X-Agro-Wa-Token": TOKEN,
  };
}

async function post(url, body) {
  let ultimo = null;
  for (let tentativa = 0; tentativa < 4; tentativa++) {
    try {
      const r = await fetch(BASE + url, {
        method: "POST",
        headers: headersJson(),
        body: JSON.stringify(body || {}),
      });
      if (!r.ok) {
        const t = await r.text();
        throw new Error(`HTTP ${r.status} ${url} ${t.slice(0, 180)}`);
      }
      return r.json().catch(() => ({}));
    } catch (e) {
      ultimo = e;
      const msg = String((e && e.message) || e);
      const rede = /fetch failed|ECONNRESET|ECONNREFUSED|socket|network/i.test(msg);
      if (!rede || tentativa === 3) throw e;
      await new Promise((ok) => setTimeout(ok, 350 * (tentativa + 1)));
    }
  }
  throw ultimo;
}

async function get(url) {
  const r = await fetch(BASE + url, { headers: headersJson() });
  if (!r.ok) {
    const t = await r.text();
    throw new Error(`HTTP ${r.status} ${url} ${t.slice(0, 180)}`);
  }
  return r.json().catch(() => ({}));
}

function conteudoDe(msg) {
  try {
    return normalizeMessageContent(msg && msg.message) || (msg && msg.message) || null;
  } catch {
    return (msg && msg.message) || null;
  }
}

function textoDe(msg) {
  const m = conteudoDe(msg);
  if (!m) return "";
  if (m.conversation) return String(m.conversation);
  if (m.extendedTextMessage && m.extendedTextMessage.text) return String(m.extendedTextMessage.text);
  if (m.imageMessage) return String(m.imageMessage.caption || "[imagem]");
  if (m.videoMessage) return String(m.videoMessage.caption || "[vídeo]");
  if (m.audioMessage) return "[áudio]";
  if (m.documentMessage) {
    const doc = m.documentMessage;
    const cap = String(doc.caption || "").trim();
    if (cap) return cap;
    return String(doc.fileName || doc.title || "[arquivo]");
  }
  if (m.stickerMessage) return "[figurinha]";
  if (m.reactionMessage) return String(m.reactionMessage.text || "");
  return "";
}

function quoteInfoDe(msg) {
  const m = conteudoDe(msg);
  if (!m) return { reply_wa_id: "", reply_texto: "" };
  const ctx =
    (m.extendedTextMessage && m.extendedTextMessage.contextInfo) ||
    (m.imageMessage && m.imageMessage.contextInfo) ||
    (m.videoMessage && m.videoMessage.contextInfo) ||
    (m.audioMessage && m.audioMessage.contextInfo) ||
    (m.documentMessage && m.documentMessage.contextInfo) ||
    (m.stickerMessage && m.stickerMessage.contextInfo) ||
    null;
  if (!ctx) return { reply_wa_id: "", reply_texto: "" };
  const reply_wa_id = String(ctx.stanzaId || "").slice(0, 80);
  let reply_texto = "";
  const q = ctx.quotedMessage;
  if (q) {
    if (q.conversation) reply_texto = String(q.conversation);
    else if (q.extendedTextMessage && q.extendedTextMessage.text)
      reply_texto = String(q.extendedTextMessage.text);
    else if (q.imageMessage) reply_texto = String(q.imageMessage.caption || "[imagem]");
    else if (q.videoMessage) reply_texto = String(q.videoMessage.caption || "[vídeo]");
    else if (q.audioMessage) reply_texto = "[áudio]";
    else if (q.documentMessage) reply_texto = String(q.documentMessage.fileName || "[arquivo]");
    else if (q.stickerMessage) reply_texto = "[figurinha]";
  }
  const origem = String(ctx.remoteJid || "").toLowerCase();
  const reply_status = origem === "status@broadcast" || origem.endsWith("status@broadcast");
  if (reply_status) {
    reply_texto = reply_texto ? "Status · " + reply_texto : "Status";
  }
  return { reply_wa_id, reply_texto: reply_texto.slice(0, 200), reply_status };
}

function contextoCitacao(msg) {
  const m = conteudoDe(msg);
  if (!m) return null;
  return (
    (m.extendedTextMessage && m.extendedTextMessage.contextInfo) ||
    (m.imageMessage && m.imageMessage.contextInfo) ||
    (m.videoMessage && m.videoMessage.contextInfo) ||
    (m.audioMessage && m.audioMessage.contextInfo) ||
    (m.documentMessage && m.documentMessage.contextInfo) ||
    (m.stickerMessage && m.stickerMessage.contextInfo) ||
    null
  );
}

async function baixarPreviaDeConteudo(q) {
  if (!q) return { b64: "", mime: "", tipo: "" };
  const node = q.imageMessage || q.stickerMessage || q.videoMessage || null;
  const tipo = q.stickerMessage ? "sticker" : q.videoMessage ? "video" : q.imageMessage ? "image" : "";
  if (!node || !tipo) return { b64: "", mime: "", tipo: "" };
  if (tipo === "video") {
    const thumbV = node.jpegThumbnail;
    if (thumbV && thumbV.length) {
      return { b64: Buffer.from(thumbV).toString("base64"), mime: "image/jpeg", tipo: "image" };
    }
    return { b64: "", mime: "", tipo: "" };
  }
  const mime = String(node.mimetype || (tipo === "sticker" ? "image/webp" : "image/jpeg"));
  try {
    if (node.mediaKey || node.url || node.directPath) {
      const kind = tipo === "sticker" ? "sticker" : "image";
      const stream = await downloadContentFromMessage(node, kind, {});
      const buf = await streamParaBuf(stream);
      if (buf && buf.length && buf.length <= 2500000) {
        return { b64: Buffer.from(buf).toString("base64"), mime, tipo };
      }
    }
  } catch (e) {
    console.error("previa status:", e.message || e);
  }
  const thumb = node.jpegThumbnail;
  if (thumb && thumb.length) {
    return { b64: Buffer.from(thumb).toString("base64"), mime: "image/jpeg", tipo: "image" };
  }
  return { b64: "", mime: "", tipo: "" };
}

async function baixarPreviaCitacaoStatus(msg) {
  const ctx = contextoCitacao(msg);
  return baixarPreviaDeConteudo(ctx && ctx.quotedMessage);
}

async function baixarPreviaStatusPorId(statusId) {
  const hit = msgCache.get(String(statusId || ""));
  if (!hit) return { b64: "", mime: "", tipo: "" };
  return baixarPreviaDeConteudo(conteudoDe(hit));
}

function mensagemCitada(item, destJid) {
  const qid = String((item && item.reply_wa_id) || "").trim();
  if (!qid) return null;
  const hit = msgCache.get(qid);
  if (hit) return hit;
  const txt = String((item && item.reply_texto) || "").trim() || "Mensagem";
  return {
    key: { remoteJid: destJid || "", id: qid, fromMe: false },
    message: { conversation: txt.slice(0, 200) },
  };
}

function ackNivelDeStatus(st) {
  const n = Number(st);
  if (!Number.isFinite(n)) return 0;
  // Baileys: PENDING=1 SERVER_ACK=2 DELIVERY_ACK=3 READ=4 PLAYED=5
  if (n >= 4) return 3;
  if (n >= 3) return 2;
  if (n >= 2) return 1;
  return 0;
}

let sock = null;
let pollTimer = null;
let lastPairing = "";
let connId = 0;
let primeiraLigacao = true;
const agenda = new Map();
const lidParaJid = new Map();
/** getPNForLID/getLIDForPN pegam o mesmo cadeado da sessão. Chamar no receive trava o Zap. Só o mapa local. */
const AVISO_SESSAO =
  "Sessão não abre as mensagens. O número segue ligado. O QR só quando você autorizar.";
let numeroZap = "";
let sessaoRuim = false;
const falhasCripto = [];
function notaCripto(motivo) {
  const t = String(motivo || "");
  if (!/future|into the future|over\s+\d+|bad mac|no session record/i.test(t)) return;
  // Logo após o QR, o WhatsApp reenvia texto da chave antiga. Isso não condena a sessão nova.
  if (connOpenAt && Date.now() - connOpenAt < BURACO_JANELA_MS) return;
  const agora = Date.now();
  falhasCripto.push(agora);
  while (falhasCripto.length && agora - falhasCripto[0] > 3 * 60 * 1000) falhasCripto.shift();
  if (sessaoRuim || falhasCripto.length < 8) return;
  sessaoRuim = true;
  const linha = "Sessao nao abre mensagem: " + t.slice(0, 160);
  if (typeof _consoleError === "function") _consoleError(linha);
  else console.error(linha);
  estado({ status: "desconectado", numero: numeroZap, aviso: AVISO_SESSAO }).catch(() => {});
}
function notaEntradaCliente() {
  if (!sessaoRuim) return;
  sessaoRuim = false;
  falhasCripto.length = 0;
  estado({ status: "conectado", numero: numeroZap, aviso: "" }).catch(() => {});
}
const msgCache = new Map();
/** Evita mandar a mesma saída 2x se o poll cruzar (foto/áudio demora). */
const saidaEmVoo = new Set();
/** Evita postar a mesma entrada 2x (notify + append / retry). */
const entradaJaPostada = new Set();
const ENTRADA_DEDUP_MAX = 800;
let puxarSaidaRodando = false;
const HIST_MS = 7 * 24 * 60 * 60 * 1000;
/** Mensagem “ao vivo” (dispara bot). Notify antigo no reconnect NÃO conta. */
const LIVE_MS = 3 * 60 * 1000;
/** Append = sync; só fila offline bem recente. */
const APPEND_LIVE_MS = 90 * 1000;
/** Quarentena pós-conexão: notify nos primeiros segundos = msg velha reenviada. */
const CONN_QUARANTINE_MS = 15000;
/** Depois de abrir, só este tempo aceita o replay do buraco. */
const BURACO_JANELA_MS = 3 * 60 * 1000;
/** PC reiniciou sem anotar a queda: puxa no máximo estas horas. */
const BURACO_FRIO_MS = 6 * 60 * 60 * 1000;
const BURACO_FOLGA_MS = 2 * 60 * 1000;
const BURACO_TETO = 800;
let connOpenAt = 0;
let desconectouEm = 0;
let buracoDesde = 0;
let buracoAceitaAte = 0;
let buracoGravadas = 0;
let waAberto = false;
let ligando = false;
let religarTimer = 0;
/** Só aceita append/histórico antigo quando a loja pediu «Anteriores» neste chat. */
let histJids = new Set();
let histAte = 0;

function normJid(j) {
  return String(j || "")
    .split(":")[0]
    .trim()
    .toLowerCase();
}

function marcarHistPedido(...jids) {
  histJids = new Set();
  histAte = Date.now() + 180000;
  for (const raw of jids) {
    const j = String(raw || "");
    if (!j) continue;
    histJids.add(normJid(j));
    if (j.endsWith("@lid")) {
      const pn = pnDeLid(j);
      if (pn) histJids.add(normJid(pn));
    } else if (j.endsWith("@s.whatsapp.net")) {
      const lid = lidDePhone(j);
      if (lid) histJids.add(normJid(lid));
    }
  }
  console.log("Hist pedido jids:", [...histJids]);
}

function historicoPermitido(jid) {
  if (!histJids.size || Date.now() >= histAte) return false;
  const j = normJid(jid);
  if (!j) return false;
  if (histJids.has(j)) return true;
  if (j.endsWith("@lid")) {
    const pn = pnDeLid(j);
    if (pn && histJids.has(normJid(pn))) return true;
  } else if (j.endsWith("@s.whatsapp.net")) {
    const lid = lidDePhone(j);
    if (lid && histJids.has(normJid(lid))) return true;
  }
  return false;
}

function histJanelaAberta() {
  return histJids.size > 0 && Date.now() < histAte;
}

function anotarQueda() {
  desconectouEm = Date.now();
  try {
    fs.mkdirSync(AUTH, { recursive: true });
    fs.writeFileSync(CAIU_FILE, String(desconectouEm));
  } catch {
    /* ignore */
  }
}

function abrirBuraco() {
  let t = desconectouEm;
  try {
    const n = Number(fs.readFileSync(CAIU_FILE, "utf8"));
    if (n > 0) t = t ? Math.min(t, n) : n;
  } catch {
    /* sem arquivo: queda não anotada */
  }
  const agora = Date.now();
  if (!t || t > agora) t = agora - BURACO_FRIO_MS;
  if (agora - t > HIST_MS) t = agora - HIST_MS;
  buracoDesde = Math.max(0, t - BURACO_FOLGA_MS);
  buracoAceitaAte = agora + BURACO_JANELA_MS;
  buracoGravadas = 0;
  desconectouEm = 0;
  try {
    fs.rmSync(CAIU_FILE, { force: true });
  } catch {
    /* ignore */
  }
  console.log("Buraco desde", new Date(buracoDesde).toISOString(), "ate", new Date(buracoAceitaAte).toISOString());
}

function noBuraco(m) {
  if (!buracoAceitaAte || Date.now() > buracoAceitaAte) return false;
  if (buracoGravadas >= BURACO_TETO) return false;
  const quando = tsMs(m);
  if (!quando) return false;
  if (Date.now() - quando > HIST_MS) return false;
  return quando >= buracoDesde;
}

function tsMs(m) {
  const raw = m && (m.messageTimestamp || m.timestamp);
  const n = Number(raw || 0);
  if (!n) return 0;
  return n > 1e12 ? n : n * 1000;
}

function ehMensagemAoVivo(m, type) {
  if (type === "notify") return true;
  const quando = tsMs(m);
  if (!quando) return type === "append";
  const age = Date.now() - quando;
  if (age < 0 || age > LIVE_MS) return false;
  if (type === "append") return age < LIVE_MS;
  return false;
}

/** Última msg real por chat — archive no servidor exige key válida (fabricada não grava no Desktop). */
const ultimaMsgPorChat = new Map();
/** Última msg RECEBIDA (fromMe=false) — Baileys MD exige isso no fim de lastMessages. */
const ultimaMsgRecvPorChat = new Map();

function _chavesMsgChat(raw) {
  const keys = new Set();
  keys.add(chaveArquivoJid(raw));
  const phone = jidPhoneDeValor(raw) || pnDeLid(raw);
  const lid = raw.endsWith("@lid") ? raw : lidDePhone(phone || raw);
  if (phone) keys.add(chaveArquivoJid(phone));
  if (lid) keys.add(chaveArquivoJid(lid));
  return [...keys].filter(Boolean);
}

function registrarUltimaMsgChat(m) {
  if (!m || !m.key || !m.key.id) return;
  const raw = String(m.key.remoteJid || "");
  if (!raw || ehStatusOuGrupo(raw)) return;
  const ts = Number(m.messageTimestamp || 0) || Math.floor((tsMs(m) || Date.now()) / 1000);
  const entry = {
    key: {
      remoteJid: raw,
      fromMe: !!m.key.fromMe,
      id: String(m.key.id),
      participant: m.key.participant,
    },
    messageTimestamp: ts,
  };
  for (const k of _chavesMsgChat(raw)) {
    ultimaMsgPorChat.set(k, entry);
    if (!m.key.fromMe) ultimaMsgRecvPorChat.set(k, entry);
  }
  if (ultimaMsgPorChat.size > 500) {
    const first = ultimaMsgPorChat.keys().next().value;
    ultimaMsgPorChat.delete(first);
  }
  if (ultimaMsgRecvPorChat.size > 500) {
    const first = ultimaMsgRecvPorChat.keys().next().value;
    ultimaMsgRecvPorChat.delete(first);
  }
}

function guardarMsgCache(m) {
  const id = m && m.key && m.key.id;
  if (!id) return;
  msgCache.set(id, m);
  registrarUltimaMsgChat(m);
  if (msgCache.size > 400) {
    const first = msgCache.keys().next().value;
    msgCache.delete(first);
  }
}

/** Evita eco do nosso chatModify virar POST de novo (já está no Agro). */
const arquivoLocalAte = new Map();
const arquivoAvisado = new Map();

function chaveArquivoJid(jid) {
  const phone = jidPhoneDeValor(jid) || (String(jid || "").endsWith("@s.whatsapp.net") ? String(jid) : "");
  const lid = String(jid || "").endsWith("@lid") ? String(jid) : "";
  return normJid(phone || lid || jid);
}

function marcarArquivoLocal(jid, arquivada) {
  const k = chaveArquivoJid(jid);
  if (!k) return;
  arquivoLocalAte.set(k, { arquivada: !!arquivada, ate: Date.now() + 20000 });
  const phone = jidPhoneDeValor(jid);
  const lid = String(jid || "").endsWith("@lid") ? String(jid) : lidDePhone(phone || jid);
  for (const extra of [phone, lid]) {
    const ek = chaveArquivoJid(extra);
    if (ek) arquivoLocalAte.set(ek, { arquivada: !!arquivada, ate: Date.now() + 20000 });
  }
}

function arquivoLocalRecente(jid, arquivada) {
  const k = chaveArquivoJid(jid);
  if (!k) return false;
  const hit = arquivoLocalAte.get(k);
  if (!hit || hit.ate < Date.now()) return false;
  return hit.arquivada === !!arquivada;
}

function _entryMsgArquivo(entry, jidAlvo, tsFallback) {
  if (!entry || !entry.key || !entry.key.id) return null;
  return {
    key: {
      remoteJid: String(jidAlvo || entry.key.remoteJid || ""),
      fromMe: !!entry.key.fromMe,
      id: String(entry.key.id),
      participant: entry.key.participant,
    },
    messageTimestamp: Number(entry.messageTimestamp || tsFallback) || tsFallback || Math.floor(Date.now() / 1000),
  };
}

/**
 * lastMessages p/ archive MD: newest first; se a última é nossa (fromMe),
 * o último item do array PRECISA ser a última msg RECEBIDA — senão o Desktop ignora.
 */
function montarLastMessagesArquivo(latest, recv, jidAlvo, tsFallback) {
  const top = _entryMsgArquivo(latest, jidAlvo, tsFallback);
  if (!top) return [];
  if (top.key.fromMe) {
    const lastRecv = _entryMsgArquivo(recv, jidAlvo, tsFallback);
    if (lastRecv && lastRecv.key.id && lastRecv.key.id !== top.key.id) {
      return [top, lastRecv];
    }
  }
  return [top];
}

function ultimaMsgParaArquivo(p, jidFallback) {
  const waId = String((p && p.last_wa_id) || "").trim();
  let ts = Number((p && p.last_ts) || 0);
  if (ts > 1e12) ts = Math.floor(ts / 1000);
  if (!ts) ts = Math.floor(Date.now() / 1000);
  const jidAlvo = String(jidFallback || "");
  const alvo = chaveArquivoJid(jidAlvo);
  let latest = null;
  if (waId) {
    const hit = msgCache.get(waId);
    if (hit && hit.key && hit.key.id) {
      latest = {
        key: {
          remoteJid: String(hit.key.remoteJid || jidAlvo),
          fromMe: !!hit.key.fromMe,
          id: String(hit.key.id),
          participant: hit.key.participant,
        },
        messageTimestamp: Number(hit.messageTimestamp || ts) || ts,
      };
    }
  }
  if (!latest && alvo && ultimaMsgPorChat.has(alvo)) {
    latest = ultimaMsgPorChat.get(alvo);
  }
  if (!latest) {
    let melhor = null;
    for (const m of msgCache.values()) {
      const raw = String((m && m.key && m.key.remoteJid) || "");
      if (!raw) continue;
      if (chaveArquivoJid(raw) !== alvo && chaveArquivoJid(pnDeLid(raw) || raw) !== alvo) continue;
      const quando = tsMs(m) || 0;
      if (!melhor || quando >= (tsMs(melhor) || 0)) melhor = m;
    }
    if (melhor && melhor.key && melhor.key.id) {
      latest = {
        key: {
          remoteJid: String(melhor.key.remoteJid || jidAlvo),
          fromMe: !!melhor.key.fromMe,
          id: String(melhor.key.id),
          participant: melhor.key.participant,
        },
        messageTimestamp:
          Number(melhor.messageTimestamp || Math.floor((tsMs(melhor) || Date.now()) / 1000)) || ts,
      };
    }
  }
  if (!latest) {
    // Sem msg real em memória: NÃO inventar key — servidor ignora o archive (Desktop não muda).
    console.warn("archive sem msg real em cache", jidAlvo, waId || "(sem wa_id)");
    return [];
  }
  // Preferir last_recv do Agro (confiável). Cache local às vezes guarda id fantasma → Desktop ignora o archive.
  let recv = null;
  const recvWaId = String((p && p.last_recv_wa_id) || "").trim();
  if (recvWaId) {
    const hitRecv = msgCache.get(recvWaId);
    let recvTs = Number((p && p.last_recv_ts) || 0);
    if (recvTs > 1e12) recvTs = Math.floor(recvTs / 1000);
    if (hitRecv && hitRecv.key && hitRecv.key.id) {
      recv = {
        key: {
          remoteJid: String(hitRecv.key.remoteJid || jidAlvo),
          fromMe: false,
          id: String(hitRecv.key.id),
          participant: hitRecv.key.participant,
        },
        messageTimestamp: Number(hitRecv.messageTimestamp || recvTs || ts) || ts,
      };
    } else {
      recv = {
        key: { remoteJid: jidAlvo, fromMe: false, id: recvWaId },
        messageTimestamp: recvTs || ts,
      };
    }
  }
  if (!recv && alvo && ultimaMsgRecvPorChat.has(alvo)) {
    recv = ultimaMsgRecvPorChat.get(alvo);
  }
  if (!recv) {
    let melhorRecv = null;
    for (const m of msgCache.values()) {
      if (!m || !m.key || m.key.fromMe) continue;
      const raw = String(m.key.remoteJid || "");
      if (!raw) continue;
      if (chaveArquivoJid(raw) !== alvo && chaveArquivoJid(pnDeLid(raw) || raw) !== alvo) continue;
      const quando = tsMs(m) || 0;
      if (!melhorRecv || quando >= (tsMs(melhorRecv) || 0)) melhorRecv = m;
    }
    if (melhorRecv && melhorRecv.key && melhorRecv.key.id) {
      recv = {
        key: {
          remoteJid: String(melhorRecv.key.remoteJid || jidAlvo),
          fromMe: false,
          id: String(melhorRecv.key.id),
          participant: melhorRecv.key.participant,
        },
        messageTimestamp:
          Number(melhorRecv.messageTimestamp || Math.floor((tsMs(melhorRecv) || Date.now()) / 1000)) || ts,
      };
    }
  }
  // Pedido Django: last_from_me=false → a própria last_wa_id já é a recebida.
  if (!recv && p && p.last_from_me === false && waId && latest && latest.key && latest.key.id === waId) {
    recv = latest;
  }
  return montarLastMessagesArquivo(latest, recv, jidAlvo, ts);
}

function lerArchivedFlag(ch) {
  if (!ch || typeof ch !== "object") return null;
  if (typeof ch.archived === "boolean") return ch.archived;
  const v = ch.archived;
  if (v === 1 || v === "1" || v === "true") return true;
  if (v === 0 || v === "0" || v === "false") return false;
  return null;
}

let arquivoFila = Promise.resolve();
function avisarArquivoZap(ch) {
  const archived = lerArchivedFlag(ch);
  if (archived === null) return;
  const raw = String(ch.id || ch.jid || "");
  if (!raw || ehStatusOuGrupo(raw) || !ehChatPrivado(raw)) return;
  // NÃO ignorar por arquivoLocalRecente: isso engolia o echo E o archive vindo do Desktop.
  // Se o Agro já está igual, a API devolve "igual" — POST é barato e idempotente.
  const k = chaveArquivoJid(raw) + "|" + (archived ? "1" : "0");
  const agora = Date.now();
  const prev = arquivoAvisado.get(k) || 0;
  if (agora - prev < 1500) return;
  arquivoAvisado.set(k, agora);
  if (arquivoAvisado.size > 300) {
    const first = arquivoAvisado.keys().next().value;
    arquivoAvisado.delete(first);
  }
  const phone = jidPhoneDeValor(raw) || (raw.endsWith("@s.whatsapp.net") ? raw : pnDeLid(raw));
  const lid = raw.endsWith("@lid") ? raw : lidDePhone(phone || raw);
  const tel = telefoneDeJid(phone || raw);
  console.log(archived ? "Arquivo no Zap:" : "Saiu do arquivo no Zap:", phone || lid || raw);
  const corpoArquivo = {
    jid: phone || raw,
    jid_lid: lid || "",
    telefone: tel || "",
    arquivada: !!archived,
    operador: "WhatsApp",
  };
  arquivoFila = arquivoFila
    .then(() => post("/api/atendimento-whatsapp/bridge/arquivo/", corpoArquivo))
    .catch((e) => console.error("arquivo zap->agro:", e.message || e));
}

/** Coleções do Zap que trazem arquivar/fixar/mute entre aparelhos. */
const WA_APP_STATE_COLS = ["regular", "regular_high", "regular_low", "critical_block", "critical_unblock_low"];
let appStateSyncTimer = 0;
let appStateSyncRodando = false;
let appStateSyncUltimo = 0;
let appStateSyncOpenTimer = 0;

let appStateSnapshotUltimo = 0;

async function sincronizarAppStateArquivo(motivo, opts) {
  const tag = motivo || "";
  const forcarSnapshot = !!(opts && opts.forcarSnapshot);
  const agora = Date.now();
  // Desktop→Zap: sync curto — archive no Oficial às vezes só chega no resync.
  if (appStateSyncRodando || (!forcarSnapshot && agora - appStateSyncUltimo < 12 * 1000)) {
    console.log("Sync estado Zap: pulado", tag);
    return;
  }
  if (!sock) {
    console.log("Sync estado Zap: sem sock", tag);
    return;
  }
  if (typeof sock.resyncAppState !== "function") {
    console.log(
      "Sync estado Zap: API ausente",
      tag,
      Object.keys(sock)
        .filter((k) => /sync|patch|app|chat/i.test(k))
        .join(",")
    );
    return;
  }
  appStateSyncRodando = true;
  appStateSyncUltimo = agora;
  try {
    // Snapshot de regular_low: Oficial→Zap às vezes não manda patch incremental;
    // zerando a versão a ponte lê o estado atual (arquivadas inclusive).
    if (forcarSnapshot && sock.authState && sock.authState.keys && typeof sock.authState.keys.set === "function") {
      try {
        await sock.authState.keys.set({
          "app-state-sync-version": {
            regular_low: null,
            regular: null,
            regular_high: null,
          },
        });
        appStateSnapshotUltimo = agora;
        console.log("Sync estado Zap: snapshot forçado", tag);
      } catch (e) {
        console.error("sync snapshot reset:", e.message || e);
      }
    }
    console.log("Sync estado Zap (arquivo/mute):", tag);
    // false = updates de archive chegam sem “conditional” do histórico.
    await sock.resyncAppState(WA_APP_STATE_COLS, false);
    try {
      if (sock.ev && typeof sock.ev.flush === "function") sock.ev.flush();
    } catch {
      /* ignore */
    }
    console.log("Sync estado Zap: ok", tag);
  } catch (e) {
    console.error("sync app state:", e.message || e);
  } finally {
    appStateSyncRodando = false;
  }
}

function ehStatusBroadcast(jid) {
  const j = String(jid || "").toLowerCase();
  return j === "status@broadcast" || j.includes("status@");
}

function ehGrupoJid(jid) {
  const j = String(jid || "").toLowerCase();
  return j.includes("@g.us") || isJidGroup(jid);
}

function jidAlvoReacao(m) {
  const reac = conteudoDe(m) && conteudoDe(m).reactionMessage;
  return String((reac && reac.key && reac.key.remoteJid) || "");
}

function reacaoEhDeGrupo(m) {
  const orig = String((m && m.key && m.key.remoteJid) || "");
  return ehGrupoJid(orig) || ehGrupoJid(jidAlvoReacao(m));
}

function reacaoEhDeStatus(m) {
  if (reacaoEhDeGrupo(m)) return false;
  const orig = String((m && m.key && m.key.remoteJid) || "");
  return ehStatusBroadcast(orig) || ehStatusBroadcast(jidAlvoReacao(m));
}

function ehStatusOuGrupo(jid) {
  const j = String(jid || "").toLowerCase();
  return (
    j === "status@broadcast" ||
    j.includes("@broadcast") ||
    j.includes("@g.us") ||
    j.includes("@newsletter") ||
    j.includes("@status")
  );
}

function ehChatPrivado(jid) {
  const j = String(jid || "").toLowerCase();
  if (ehStatusOuGrupo(j)) return false;
  const num = j.split("@")[0].replace(/\D/g, "");
  if (!num) return false;
  if (j.endsWith("@lid")) return num.length >= 6 && num.length <= 22;
  if (!j.endsWith("@s.whatsapp.net")) return false;
  if (num.startsWith("120") && num.length >= 15) return false;
  return num.length >= 10 && num.length <= 13;
}

function jidPhoneDeValor(v) {
  const s = String(v || "").trim();
  if (!s) return "";
  const low = s.toLowerCase();
  if (low.endsWith("@lid")) return "";
  if (low.endsWith("@s.whatsapp.net")) return ehChatPrivado(s) ? s : "";
  const d = s.replace(/\D+/g, "");
  if (d.length >= 10 && d.length <= 13) return d + "@s.whatsapp.net";
  return "";
}

function pnDeLid(lid) {
  const L = String(lid || "");
  if (!L.endsWith("@lid")) return "";
  return lidParaJid.get(L) || "";
}

function telefoneDeJid(jid) {
  return (jidPhoneDeValor(jid) || "").split("@")[0].replace(/\D/g, "");
}

function lidDeContato(c) {
  if (!c) return "";
  for (const x of [c.lid, c.id, c.jid]) {
    const s = String(x || "");
    if (s.endsWith("@lid")) return s;
  }
  return "";
}

function jidDeContato(c) {
  if (!c) return "";
  for (const x of [c.phoneNumber, c.pn, c.jid, c.id]) {
    const pn = jidPhoneDeValor(x);
    if (pn) return pn;
  }
  const lid = lidDeContato(c);
  const mapped = lid && pnDeLid(lid);
  if (mapped) return mapped;
  if (lid && ehChatPrivado(lid)) return lid;
  return "";
}

function enviarLidMap() {
  const lids = {};
  for (const [lid, phone] of lidParaJid.entries()) lids[lid] = phone;
  if (!Object.keys(lids).length) return;
  post("/api/atendimento-whatsapp/bridge/lids/", { lids }).catch(() => {});
}

function salvarLidDebounced() {
  if (salvarLidTimer) clearTimeout(salvarLidTimer);
  salvarLidTimer = setTimeout(() => {
    salvarLidTimer = 0;
    try {
      const obj = {};
      for (const [lid, phone] of lidParaJid.entries()) obj[lid] = phone;
      fs.writeFileSync(LID_FILE, JSON.stringify(obj));
    } catch {
      /* ignore */
    }
    enviarLidMap();
  }, 400);
}

function carregarLidMap() {
  try {
    if (!fs.existsSync(LID_FILE)) return;
    const data = JSON.parse(fs.readFileSync(LID_FILE, "utf8"));
    for (const [lid, phone] of Object.entries(data || {})) {
      if (String(lid).endsWith("@lid") && ehChatPrivado(phone)) lidParaJid.set(lid, phone);
    }
  } catch {
    /* ignore */
  }
}

function vincularLid(c) {
  const lid = lidDeContato(c);
  let phone = "";
  for (const x of [(c && c.phoneNumber) || "", (c && c.pn) || "", (c && c.jid) || "", (c && c.id) || ""]) {
    phone = jidPhoneDeValor(x);
    if (phone) break;
  }
  if (!phone && lid) phone = pnDeLid(lid);
  if (lid.endsWith("@lid") && phone && !phone.endsWith("@lid")) {
    lidParaJid.set(lid, phone);
    salvarLidDebounced();
  }
}

function telefoneDeKey(key) {
  if (!key) return "";
  const cands = [key.senderPn, key.participantPn, key.remoteJidAlt, key.participantAlt, key.peerRecipientPn];
  for (const c of cands) {
    const j = jidPhoneDeValor(c);
    if (j) return j;
  }
  return "";
}

function jidDaMensagem(m) {
  const key = m && m.key;
  if (!key) return "";
  let jid = String(key.remoteJid || "");
  if (ehStatusOuGrupo(jid)) return jid;
  const phone = telefoneDeKey(key) || pnDeLid(jid);
  if (jid.endsWith("@lid")) {
    if (phone) {
      lidParaJid.set(jid, phone);
      salvarLidDebounced();
      jid = phone;
    } else if (lidParaJid.has(jid)) {
      jid = lidParaJid.get(jid);
    }
  }
  if (phone) return phone;
  if (!ehChatPrivado(jid) && key.participant) {
    const p = String(key.participant);
    if (ehChatPrivado(p)) jid = p;
  }
  return jid;
}

function nomeDeContato(c, prev) {
  const salvo = String((c && c.name) || "").trim();
  const zap = String((c && c.notify) || (c && c.verifiedName) || "").trim();
  const escolhe = (s) => (s && !ehNomeLoja(s) ? s.slice(0, 120) : "");
  const a = escolhe(salvo);
  if (a) return a;
  const b = escolhe(zap);
  if (b) return b;
  const prevNome = (prev && prev.nome) || "";
  return ehNomeLoja(prevNome) ? "" : prevNome;
}

function carregarAgenda() {
  try {
    if (!fs.existsSync(AGENDA_FILE)) return;
    const data = JSON.parse(fs.readFileSync(AGENDA_FILE, "utf8"));
    for (const [jid, v] of Object.entries(data || {})) {
      if (ehChatPrivado(jid) && v && typeof v === "object") {
        agenda.set(jid, {
          nome: String(v.nome || "").slice(0, 120),
          telefone: String(v.telefone || jid.split("@")[0]),
        });
      }
    }
  } catch {
    /* ignore */
  }
}

function salvarAgendaDebounced() {
  if (salvarAgendaTimer) clearTimeout(salvarAgendaTimer);
  salvarAgendaTimer = setTimeout(() => {
    salvarAgendaTimer = 0;
    try {
      const obj = {};
      for (const [jid, v] of agenda.entries()) obj[jid] = v;
      fs.writeFileSync(AGENDA_FILE, JSON.stringify(obj));
    } catch {
      /* ignore */
    }
  }, 800);
}

function agendarEnvioAgenda() {
  /* WA-PONTE-LEVE: agenda sobe 1×/dia (sync madrugada), não a cada contato. */
}

function ymdLocal(d = new Date()) {
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, "0");
  const day = String(d.getDate()).padStart(2, "0");
  return `${y}-${m}-${day}`;
}

function lerUltimoSyncYmd() {
  try {
    return fs.readFileSync(SYNC_FILE, "utf8").trim().slice(0, 10);
  } catch {
    return "";
  }
}

function gravarSyncYmd(ymd) {
  try {
    fs.writeFileSync(SYNC_FILE, String(ymd || "") + "\n", "utf8");
  } catch (e) {
    console.error("sync file:", e.message || e);
  }
}

function minutosAgora(d = new Date()) {
  return d.getHours() * 60 + d.getMinutes();
}

function parseHoraCfg(s) {
  const m = /^(\d{1,2}):(\d{2})$/.exec(String(s || "00:00").trim());
  if (!m) return 0;
  const hh = Math.min(23, Math.max(0, parseInt(m[1], 10)));
  const mm = Math.min(59, Math.max(0, parseInt(m[2], 10)));
  return hh * 60 + mm;
}

function precisaSyncAgendaFotos() {
  const hoje = ymdLocal();
  if (lerUltimoSyncYmd() === hoje) return false;
  return minutosAgora() >= parseHoraCfg(syncHoraCfg);
}

function ajustarPollSaida(seg) {
  const n = Math.max(8, Math.min(30, Number(seg) || 10));
  if (pollTimer && n === pollSegAtual) return;
  pollSegAtual = n;
  if (pollTimer) clearInterval(pollTimer);
  pollTimer = setInterval(() => {
    puxarSaida().catch(() => {});
  }, pollSegAtual * 1000);
  console.log("Poll saída:", pollSegAtual, "s");
}

async function rodarSyncAgendaFotos() {
  if (syncRodando || !sock) return;
  if (!precisaSyncAgendaFotos()) return;
  syncRodando = true;
  console.log("Sync diário agenda+fotos… hora cfg", syncHoraCfg);
  try {
    await enviarAgenda(0, "", { completo: true });
    pollQuerFotos = true;
    gravarSyncYmd(ymdLocal());
    setTimeout(() => {
      pollQuerFotos = false;
      console.log("Janela de fotos do sync diário encerrada.");
    }, 3 * 60 * 1000);
  } catch (e) {
    console.error("sync diário:", e.message || e);
  } finally {
    syncRodando = false;
  }
}

function guardarContato(c) {
  if (!c) return;
  vincularLid(c);
  const jid = jidDeContato(c);
  if (!ehChatPrivado(jid)) return;
  if (agenda.size >= 2000 && !agenda.has(jid)) return;
  const prev = agenda.get(jid);
  const nome = nomeDeContato(c, prev);
  if (prev && prev.nome && !nome) return;
  agenda.set(jid, { nome: nome || (prev && prev.nome) || "", telefone: jid.split("@")[0] });
  salvarAgendaDebounced();
  agendarEnvioAgenda();
}

function tipoMidiaDe(msg) {
  const m = conteudoDe(msg);
  if (!m) return "";
  if (m.imageMessage) return "image";
  if (m.audioMessage) return "audio";
  if (m.stickerMessage) return "sticker";
  if (m.videoMessage) return "video";
  if (m.documentMessage) return "document";
  return "";
}

function mimeDe(msg) {
  const m = conteudoDe(msg);
  if (!m) return "";
  if (m.imageMessage) return String(m.imageMessage.mimetype || "");
  if (m.audioMessage) return String(m.audioMessage.mimetype || "");
  if (m.stickerMessage) return String(m.stickerMessage.mimetype || "image/webp");
  if (m.videoMessage) return String(m.videoMessage.mimetype || "");
  if (m.documentMessage) return String(m.documentMessage.mimetype || "");
  return "";
}

async function streamParaBuf(stream) {
  const chunks = [];
  for await (const c of stream) chunks.push(c);
  return Buffer.concat(chunks);
}

async function baixarMidiaCompleta(m, tipos) {
  const tipo = tipoMidiaDe(m);
  const permitidos = tipos || ["image", "audio", "sticker", "video"];
  if (!permitidos.includes(tipo)) {
    return { tipo, b64: "", mime: mimeDe(m) };
  }
  const inner = conteudoDe(m);
  const node =
    (inner &&
      (inner.imageMessage ||
        inner.audioMessage ||
        inner.stickerMessage ||
        inner.videoMessage ||
        inner.documentMessage)) ||
    null;
  const kind =
    tipo === "sticker" ? "sticker" : tipo === "video" ? "video" : tipo === "document" ? "document" : tipo;
  for (let i = 0; i < 4; i++) {
    try {
      let buf = null;
      if (node && (node.mediaKey || node.url || node.directPath)) {
        const stream = await downloadContentFromMessage(node, kind, {});
        buf = await streamParaBuf(stream);
      }
      if (!buf || !buf.length) {
        buf = await downloadMediaMessage(
          m,
          "buffer",
          {},
          { logger, reuploadRequest: sock.updateMediaMessage }
        );
      }
      if (buf && buf.length && buf.length <= 6000000) {
        return { tipo, b64: Buffer.from(buf).toString("base64"), mime: mimeDe(m) };
      }
    } catch (e) {
      console.error("midia:", e.message || e);
    }
    await new Promise((r) => setTimeout(r, 500 * (i + 1)));
  }
  return { tipo, b64: "", mime: mimeDe(m) };
}

function nomeArquivoDe(m) {
  const doc = conteudoDe(m) && conteudoDe(m).documentMessage;
  if (!doc) return "";
  return String(doc.fileName || doc.title || "");
}

async function baixarMidia(m) {
  return baixarMidiaCompleta(m, ["image", "audio", "sticker", "video", "document"]);
}

function autorDeStatus(m) {
  const key = m && m.key;
  if (!key) return "";
  const cands = [
    key.participant,
    key.participantAlt,
    key.participantPn,
    key.senderPn,
    key.remoteJidAlt,
    telefoneDeKey(key),
  ];
  for (const c of cands) {
    let autor = String(c || "");
    if (!autor || ehStatusBroadcast(autor)) continue;
    if (autor.endsWith("@lid")) {
      const pn = pnDeLid(autor);
      if (pn) return pn;
      if (ehChatPrivado(autor)) return autor;
      continue;
    }
    const phone = jidPhoneDeValor(autor);
    if (phone) return phone;
    if (ehChatPrivado(autor)) return autor;
  }
  return "";
}

async function enviarStatus(m) {
  if (!m || !(m.message || conteudoDe(m))) return;
  const key = m.key || {};
  const orig = String(key.remoteJid || "");
  if (!ehStatusBroadcast(orig)) return;
  if (key.fromMe) return;
  let jid = autorDeStatus(m);
  const lid = String(key.participant || "").endsWith("@lid") ? String(key.participant) : "";
  if (jid.endsWith("@lid")) {
    const pn = pnDeLid(jid);
    if (pn) jid = pn;
  }
  if (!ehChatPrivado(jid)) return;
  const quando = tsMs(m) || Date.now();
  if (Date.now() - quando > 24 * 60 * 60 * 1000) return;
  const texto = textoDe(m);
  const tipo = tipoMidiaDe(m);
  if (!texto && !tipo) return;
  const nome = String(m.pushName || "").slice(0, 120);
  const waId = String((key && key.id) || "");
  const midia = await baixarMidiaCompleta(m, ["image", "video"]);
  const tel = telefoneDeJid(jid) || telefoneDeJid(telefoneDeKey(key));
  await post("/api/atendimento-whatsapp/bridge/status/", {
    jid,
    jid_lid: lid,
    telefone: tel,
    texto,
    nome,
    wa_id: waId,
    ts: Math.floor(quando / 1000),
    tipo_midia: midia.tipo || tipo,
    midia_b64: midia.b64 || "",
    mime: midia.mime || "",
    nome_arquivo: String(
      (conteudoDe(m) && conteudoDe(m).documentMessage && conteudoDe(m).documentMessage.fileName) || ""
    ),
  });
}

async function baixarSaidaArquivo(id) {
  const r = await fetch(BASE + "/api/atendimento-whatsapp/bridge/midia/" + id + "/", {
    headers: headersAuth(),
  });
  if (!r.ok) return null;
  const buf = Buffer.from(await r.arrayBuffer());
  return buf.length ? buf : null;
}

async function enviarReacaoStatus(m) {
  const key = m.key || {};
  const c = conteudoDe(m);
  const reac = c && c.reactionMessage;
  if (!reac) return;
  if (reacaoEhDeGrupo(m) || !reacaoEhDeStatus(m)) return;
  if (key.fromMe) return;
  const targetId = String((reac.key && reac.key.id) || "").slice(0, 80);
  if (!targetId) return;
  const emoji = String(reac.text || "");
  if (!emoji) return;
  let jid = autorDeStatus(m);
  const lid = String(key.participant || "").endsWith("@lid") ? String(key.participant) : "";
  if (jid.endsWith("@lid")) {
    const pn = pnDeLid(jid);
    if (pn) jid = pn;
  }
  if (!ehChatPrivado(jid)) return;
  const tel = telefoneDeJid(jid) || telefoneDeJid(telefoneDeKey(key));
  const previa = await baixarPreviaStatusPorId(targetId);
  await post("/api/atendimento-whatsapp/bridge/reacao/", {
    jid,
    jid_lid: lid,
    telefone: tel,
    nome: String(m.pushName || "").slice(0, 120),
    target_wa_id: targetId,
    evento_wa_id: String(key.id || ""),
    emoji,
    de_mim: false,
    de_status: true,
    ts: Math.floor((tsMs(m) || Date.now()) / 1000),
    reply_midia_b64: previa.b64 || "",
    reply_mime: previa.mime || "",
    reply_tipo_midia: previa.tipo || "",
  });
}

async function enviarReacao(m) {
  const key = m.key || {};
  const c = conteudoDe(m);
  const reac = c && c.reactionMessage;
  if (!reac) return;
  const targetId = String((reac.key && reac.key.id) || "").slice(0, 80);
  if (!targetId) return;
  const emoji = String(reac.text || "");
  const orig = String(key.remoteJid || "");
  if (reacaoEhDeGrupo(m)) {
    let jid = autorDeStatus(m);
    const lid = String(key.participant || "").endsWith("@lid") ? String(key.participant) : "";
    if (jid.endsWith("@lid")) {
      const pn = pnDeLid(jid);
      if (pn) jid = pn;
    }
    const tel = telefoneDeJid(jid) || telefoneDeJid(telefoneDeKey(key));
    await post("/api/atendimento-whatsapp/bridge/reacao/", {
      jid,
      jid_lid: lid,
      telefone: tel,
      target_wa_id: targetId,
      target_jid: jidAlvoReacao(m) || orig,
      emoji,
      de_mim: !!(key && key.fromMe),
      de_grupo: true,
      de_status: false,
    });
    return;
  }
  if (reacaoEhDeStatus(m) || ehStatusBroadcast(orig)) {
    await enviarReacaoStatus(m);
    return;
  }
  if (ehStatusOuGrupo(orig)) return;
  const lid = orig.endsWith("@lid") ? orig : "";
  let jid = jidDaMensagem(m);
  if (jid.endsWith("@lid")) {
    const pn = pnDeLid(jid);
    if (pn) jid = pn;
  }
  if (!ehChatPrivado(jid)) return;
  const tel = telefoneDeJid(jid) || telefoneDeJid(telefoneDeKey(key));
  await post("/api/atendimento-whatsapp/bridge/reacao/", {
    jid,
    jid_lid: lid,
    telefone: tel,
    target_wa_id: targetId,
    emoji,
    de_mim: !!(key && key.fromMe),
  });
}

async function enviarEntrada(m, extra) {
  if (!m || !(m.message || conteudoDe(m))) return;
  const c0 = conteudoDe(m);
  if (c0 && c0.reactionMessage) {
    await enviarReacao(m);
    return;
  }
  const key = m.key || {};
  const waId = String((key && key.id) || "");
  if (waId) {
    if (entradaJaPostada.has(waId)) return;
    entradaJaPostada.add(waId);
    if (entradaJaPostada.size > ENTRADA_DEDUP_MAX) {
      const first = entradaJaPostada.keys().next().value;
      entradaJaPostada.delete(first);
    }
  }
  const orig = String(key.remoteJid || "");
  if (ehStatusOuGrupo(orig)) return;
  const lid = orig.endsWith("@lid") ? orig : "";
  let jid = jidDaMensagem(m);
  if (jid.endsWith("@lid")) {
    const pn = pnDeLid(jid);
    if (pn) jid = pn;
  }
  if (!ehChatPrivado(jid)) return;
  const quando = tsMs(m) || Date.now();
  const historico = !!(extra && extra.historico);
  if (historico && Date.now() - quando > HIST_MS) return;
  const texto = textoDe(m);
  const tipo = tipoMidiaDe(m);
  if (!texto && !tipo) return;
  const fromMe = !!(key && key.fromMe);
  const push = String(m.pushName || "").slice(0, 120);
  if (fromMe && push) nomeLojaZap = push;
  const nome = fromMe || ehNomeLoja(push) ? "" : push;
  const midia = await baixarMidia(m);
  const tel = telefoneDeJid(jid) || telefoneDeJid(telefoneDeKey(key));
  const quote = quoteInfoDe(m);
  const previa = quote.reply_status ? await baixarPreviaCitacaoStatus(m) : { b64: "", mime: "", tipo: "" };
  try {
    await post("/api/atendimento-whatsapp/bridge/entrada/", {
      jid,
      jid_lid: lid,
      telefone: tel,
      texto,
      nome,
      nome_loja: fromMe ? push : "",
      wa_id: waId,
      historico,
      de_mim: fromMe,
      ts: Math.floor(quando / 1000),
      tipo_midia: midia.tipo || tipo,
      midia_b64: midia.b64 || "",
      mime: midia.mime || "",
      nome_arquivo: nomeArquivoDe(m),
      reply_wa_id: quote.reply_wa_id || "",
      reply_texto: quote.reply_texto || "",
      reply_de_status: !!quote.reply_status,
      reply_midia_b64: previa.b64 || "",
      reply_mime: previa.mime || "",
      reply_tipo_midia: previa.tipo || "",
      buraco: !!(extra && extra.buraco),
      buraco_desde: extra && extra.buraco ? buracoDesde : 0,
    });
  } catch (e) {
    if (waId) entradaJaPostada.delete(waId);
    throw e;
  }
  if (!historico && !(m.key && m.key.fromMe)) {
    notaEntradaCliente();
    agendarFotoPerfil(jid, { telefone: tel, jid_lid: lid });
  }
}

const fotoProximaTentativa = new Map();
const FOTO_TTL_FAIL_MS = 2 * 60 * 1000;
const FOTOS_FEITAS_FILE = path.join(__dirname, "fotos_ja_baixadas.json");
const fotosJaBaixadas = new Set();
try {
  const bruto = JSON.parse(fs.readFileSync(FOTOS_FEITAS_FILE, "utf8"));
  for (const id of bruto || []) fotosJaBaixadas.add(String(id));
} catch {
  /* primeira vez */
}
function marcarFotoBaixada(chave) {
  const k = String(chave || "");
  if (!k || fotosJaBaixadas.has(k)) return;
  fotosJaBaixadas.add(k);
  try {
    fs.writeFileSync(FOTOS_FEITAS_FILE, JSON.stringify([...fotosJaBaixadas]), "utf8");
  } catch {
    /* ignore */
  }
}
let fotoFila = Promise.resolve();

function agendarFotoPerfil(jid, extra) {
  const j = String(jid || "");
  const lid = String((extra && extra.jid_lid) || "");
  if (!ehChatPrivado(j) && !lid.endsWith("@lid")) return;
  const chave = j || lid;
  const forcar = !!(extra && extra.forcar);
  const ja = fotosJaBaixadas.has(chave) || fotosJaBaixadas.has(j) || (lid && fotosJaBaixadas.has(lid));
  if (ja && !forcar) return;
  const prox = fotoProximaTentativa.get(chave) || 0;
  const falta = prox - Date.now();
  // Pedido do Zap: o arquivo sumiu. A trava longa de "já baixou" não vale.
  // Só segura se a busca desta foto ainda está em andamento.
  if (falta > 0 && (!forcar || falta <= 3 * 60 * 1000)) return;
  // trava curta enquanto baixa (anti-spam do poll)
  fotoProximaTentativa.set(chave, Date.now() + 60 * 1000);
  fotoFila = fotoFila
    .then(async () => {
      const ok = await enviarFotoPerfil(j, extra || {});
      if (ok) marcarFotoBaixada(chave);
      fotoProximaTentativa.set(chave, Date.now() + (ok ? 365 * 24 * 60 * 60 * 1000 : FOTO_TTL_FAIL_MS));
    })
    .catch((e) => {
      console.error("foto perfil:", e.message || e);
      fotoProximaTentativa.set(chave, Date.now() + FOTO_TTL_FAIL_MS);
    });
}

function candidatosFotoPerfil(jid, extra) {
  const out = [];
  const seen = new Set();
  const push = (v) => {
    const s = String(v || "").trim();
    if (!s || seen.has(s)) return;
    if (!ehChatPrivado(s) && !s.endsWith("@lid")) return;
    seen.add(s);
    out.push(s);
  };
  const tel = (extra && extra.telefone) || telefoneDeJid(jid) || "";
  const phone = jidPhoneDeValor(tel) || jidPhoneDeValor(jid);
  if (phone) push(phone);
  push(jid);
  const lidExtra = (extra && extra.jid_lid) || (String(jid || "").endsWith("@lid") ? jid : "");
  if (lidExtra) {
    push(lidExtra);
    const pn = pnDeLid(lidExtra);
    if (pn) push(pn);
  }
  return out;
}

async function enviarFotoPerfil(jid, extra) {
  if (!sock || typeof sock.profilePictureUrl !== "function") return false;
  let url = "";
  let jidUsado = "";
  for (const cand of candidatosFotoPerfil(jid, extra)) {
    try {
      url = await sock.profilePictureUrl(cand, "image");
      if (url) {
        jidUsado = cand;
        break;
      }
    } catch {
      /* LID costuma falhar; número @s.whatsapp.net costuma ir */
    }
  }
  if (!url) return false;
  let buf = null;
  try {
    const r = await fetch(url);
    if (!r.ok) return false;
    buf = Buffer.from(await r.arrayBuffer());
  } catch {
    return false;
  }
  if (!buf || !buf.length || buf.length > 2500000) return false;
  const mime = String((url.split("?")[0] || "").endsWith(".png") ? "image/png" : "image/jpeg");
  const tel = (extra && extra.telefone) || telefoneDeJid(jidUsado) || telefoneDeJid(jid) || "";
  const lid = (extra && extra.jid_lid) || (String(jid || "").endsWith("@lid") ? jid : "");
  await post("/api/atendimento-whatsapp/bridge/foto/", {
    jid: jidPhoneDeValor(jidUsado) || jidPhoneDeValor(jid) || jidUsado || jid,
    telefone: tel,
    jid_lid: lid,
    midia_b64: buf.toString("base64"),
    mime,
    forcar: true,
  });
  return true;
}

function semearFotosPerfil() {
  /* fotos pendentes vêm no poll da saída */
}

async function estado(payload) {
  try {
    await post("/api/atendimento-whatsapp/bridge/estado/", payload);
  } catch (e) {
    console.error("estado:", e.message || e);
  }
}

function fecharSockAntigo() {
  const s = sock;
  sock = null;
  if (!s) return;
  try {
    s.ev.removeAllListeners();
  } catch {
    /* ignore */
  }
  try {
    if (s.ws && typeof s.ws.close === "function") s.ws.close();
  } catch {
    /* ignore */
  }
}

function pedirReligar(ms, motivo) {
  if (religarTimer) return;
  const espera = Math.max(1000, Number(ms) || 5000);
  console.error("Religa em " + Math.round(espera / 1000) + "s", motivo || "");
  religarTimer = setTimeout(() => {
    religarTimer = 0;
    ligar().catch((e) => {
      console.error("ligar:", (e && e.message) || e);
      pedirReligar(8000, "falhou");
    });
  }, espera);
}

function comTempo(promessa, ms, nome) {
  return Promise.race([
    promessa,
    new Promise((_, rejeita) => {
      setTimeout(() => rejeita(new Error("tempo esgotado: " + nome)), ms);
    }),
  ]);
}

async function ligar() {
  if (ligando) return;
  ligando = true;
  waAberto = false;
  const myId = ++connId;
  fecharSockAntigo();
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
  fs.mkdirSync(AUTH, { recursive: true });
  if (primeiraLigacao) {
    await estado({ status: "desconectado", aviso: "Ligando WhatsApp…" });
  }
  let state;
  let saveCreds;
  let version;
  try {
    const auth = await comTempo(useMultiFileAuthState(AUTH), 15000, "sessao");
    state = auth.state;
    saveCreds = auth.saveCreds;
    try {
      const info = await comTempo(fetchLatestBaileysVersion(), 12000, "versao");
      version = info.version;
    } catch (e) {
      console.error("versao WhatsApp:", (e && e.message) || e);
    }
  } catch (e) {
    ligando = false;
    console.error("ligar preparo:", (e && e.message) || e);
    pedirReligar(8000, "preparo");
    return;
  }
  sock = makeWASocket({
    version,
    auth: state,
    logger,
    ...(version ? { version } : {}),
    browser: Browsers.ubuntu("Chrome"),
    markOnlineOnConnect: false,
    syncFullHistory: false,
    // false em tudo = Baileys pula bootstrap de app-state; Oficial→Zap de arquivo some.
    // Aceita sync leve (RECENT/APP_STATE) pra chave + patches de archive chegarem.
    shouldSyncHistoryMessage: (msg) => {
      const t = Number(msg && msg.syncType);
      // 1 RECENT, 2 ARCHIVE_V2, 5 APP_STATE. Sem o 0 (histórico inteiro): isso derrubava a ligação.
      return t === 1 || t === 2 || t === 5;
    },
    getMessage: async (key) => {
      const id = key && key.id;
      const hit = id && msgCache.get(id);
      return (hit && hit.message) || undefined;
    },
  });
  ligando = false;
  sock.ev.on("creds.update", saveCreds);
  sock.ev.on("connection.update", async (u) => {
    if (myId !== connId) return;
    const { connection, lastDisconnect, qr } = u;
    if (qr) {
      ultimoQrEm = Date.now();
      const dataUrl = await QRCode.toDataURL(qr, { margin: 1, width: 320 });
      await estado({
        status: "qr",
        qr: dataUrl,
        pairing_code: lastPairing,
        aviso: lastPairing ? "Digite o código no celular (sem câmera)" : "Leia o QR ou use o código",
      });
      console.log("QR enviado ao Agro. Abra /atendimento-whatsapp/");
    }
    if (connection === "open") {
      waAberto = true;
      primeiraLigacao = false;
      lastPairing = "";
      const me = (sock.user && (sock.user.id || sock.user.lid)) || "";
      const numero = String(me).split(":")[0].split("@")[0];
      const nomeConta = String((sock.user && (sock.user.verifiedName || sock.user.name)) || "").trim();
      if (nomeConta) nomeLojaZap = nomeConta;
      connOpenAt = Date.now();
      numeroZap = numero;
      sessaoRuim = false;
      falhasCripto.length = 0;
      await estado({ status: "conectado", numero, aviso: "" });
      console.log("WhatsApp conectado", numero);
      abrirBuraco();
      enviarLidMap();
      // Sem history sync o Baileys pula o app-state inicial — aí arquivar no Web/celular
      // não vira chats.update. Sync 1× após conexão estável (não a cada reconnect).
      if (appStateSyncOpenTimer) clearTimeout(appStateSyncOpenTimer);
      const openId = myId;
      appStateSyncOpenTimer = setTimeout(() => {
        if (myId !== openId || !sock) return;
        sincronizarAppStateArquivo("apos-conectar").catch(() => {});
      }, 12000);
      // Sem repetir o sync. Zerar a versão fazia o WhatsApp parar de entregar mensagem e o envio continuar.
      setTimeout(() => {
        varrerStore();
        // WA-PONTE-LEVE: sync 1×/dia — espera 45s após connect (sessão estabilizar)
        setTimeout(() => {
          rodarSyncAgendaFotos().catch(() => {});
        }, 45000);
      }, 4000);
      if (!syncCheckTimer) {
        syncCheckTimer = setInterval(() => {
          rodarSyncAgendaFotos().catch(() => {});
        }, 60 * 1000);
      }
    }
    if (connection === "close") {
      if (myId !== connId) return;
      waAberto = false;
      const err = lastDisconnect && lastDisconnect.error;
      const code = err instanceof Boom ? err.output.statusCode : 0;
      const loggedOut = code === DisconnectReason.loggedOut;
      anotarQueda();
      console.error("WhatsApp caiu", code || "", err && (err.message || err), new Date().toISOString());
      estado({
        status: "desconectado",
        aviso: loggedOut ? "Desconectou. Escaneie o QR de novo." : "Reconectando…",
      }).catch(() => {});
      fecharSockAntigo();
      if (loggedOut) {
        primeiraLigacao = true;
        try {
          fs.rmSync(AUTH, { recursive: true, force: true });
        } catch {
          /* ignore */
        }
      }
      pedirReligar(loggedOut ? 2000 : 5000, loggedOut ? "saiu" : "caiu");
    }
  });
  sock.ev.on("contacts.upsert", (lista) => {
    for (const c of lista || []) guardarContato(c);
  });
  sock.ev.on("contacts.update", (lista) => {
    for (const c of lista || []) guardarContato(c);
  });
  sock.ev.on("contacts.set", (dados) => {
    const lista = (dados && dados.contacts) || dados || [];
    for (const c of lista || []) guardarContato(c);
  });
  sock.ev.on("chats.upsert", (lista) => {
    for (const ch of lista || []) {
      guardarContato({ id: ch.id, jid: ch.jid || ch.id, name: ch.name, notify: ch.notify || ch.name });
      avisarArquivoZap(ch);
    }
  });
  sock.ev.on("chats.update", (lista) => {
    // Oficial/celular arquivou → chega aqui (não só no chats.set do boot).
    for (const ch of lista || []) {
      guardarContato({ id: ch.id, jid: ch.jid || ch.id, name: ch.name, notify: ch.notify || ch.name });
      if (lerArchivedFlag(ch) !== null) {
        console.log("chats.update arquivo:", ch.id || ch.jid, "archived=", lerArchivedFlag(ch));
      }
      avisarArquivoZap(ch);
    }
  });
  sock.ev.on("chats.set", (dados) => {
    // Sync inicial (ligar PC / reconectar): espelha arquivadas do celular/Web no Agro.
    for (const ch of (dados && dados.chats) || []) {
      guardarContato({ id: ch.id, jid: ch.jid || ch.id, name: ch.name, notify: ch.notify || ch.name });
      avisarArquivoZap(ch);
    }
  });
  sock.ev.on("chats.phoneNumberShare", ({ lid, jid }) => {
    const jj = String(jid || "");
    const lj = String(lid || "");
    if (lj.endsWith("@lid") && ehChatPrivado(jj)) {
      lidParaJid.set(lj, jj);
      salvarLidDebounced();
    }
    if (!ehChatPrivado(jj)) return;
    const prev = agenda.get(lj) || agenda.get(jj);
    if (!prev) return;
    if (lj) agenda.delete(lj);
    agenda.set(jj, { nome: prev.nome || "", telefone: jj.split("@")[0] });
    salvarAgendaDebounced();
  });
  sock.ev.on("messaging-history.set", async (dados) => {
    const contacts = (dados && dados.contacts) || [];
    const chats = (dados && dados.chats) || [];
    const messages = (dados && dados.messages) || [];
    for (const c of contacts || []) guardarContato(c);
    for (const ch of chats || []) {
      guardarContato({ id: ch.id, jid: ch.jid || ch.id, name: ch.name, notify: ch.notify || ch.name });
      avisarArquivoZap(ch);
    }
    if (!messages.length) return;
    console.log("Hist sync msgs:", messages.length, "janela:", histJanelaAberta());
    for (const m of messages) {
      try {
        guardarMsgCache(m);
        const raw = String((m && m.key && m.key.remoteJid) || "");
        if (ehStatusOuGrupo(raw)) continue;
        const jid = jidDaMensagem(m);
        const quando = tsMs(m);
        if (Date.now() - quando > HIST_MS) continue;
        const gap = noBuraco(m);
        if (!gap) {
          if (!histJanelaAberta()) continue;
          if (!historicoPermitido(jid) && !historicoPermitido(raw)) continue;
        } else {
          buracoGravadas += 1;
        }
        await enviarEntrada(m, { historico: true, buraco: gap });
      } catch (e) {
        console.error("hist set:", e.message || e);
      }
    }
  });
  sock.ev.on("messages.upsert", async ({ messages, type }) => {
    console.log("chegou", type, (messages && messages.length) || 0);
    if (type === "notify") recebeuAoVivoEm = Date.now();
    if (type !== "notify" && type !== "append") return;
    const emQuarentena = connOpenAt && (Date.now() - connOpenAt < CONN_QUARANTINE_MS);
    for (const m of messages || []) {
      try {
        guardarMsgCache(m);
        const raw = String((m && m.key && m.key.remoteJid) || "");
        if (ehStatusBroadcast(raw)) {
          const cStatus = conteudoDe(m);
          if (cStatus && cStatus.reactionMessage) {
            if (reacaoEhDeGrupo(m)) await enviarReacao(m);
            else await enviarReacaoStatus(m);
          } else await enviarStatus(m);
          continue;
        }
        if (ehStatusOuGrupo(raw)) {
          const cGrupo = conteudoDe(m);
          if (cGrupo && cGrupo.reactionMessage) await enviarReacao(m);
          continue;
        }
        const jid = jidDaMensagem(m);
        const fromMe = !!(m.key && m.key.fromMe);
        const stub = (m.messageStubParameters || []).join(" ");
        if (stub) notaCripto(stub);
        // Ao vivo: cliente E eco do celular (fromMe). Sem isso a tela só “recebe”.
        if (type === "notify") {
          const quando = tsMs(m);
          const idade = quando ? Date.now() - quando : 0;
          if (emQuarentena && idade > 60000) {
            if (noBuraco(m)) {
              buracoGravadas += 1;
              await enviarEntrada(m, { historico: true, buraco: true });
            }
            continue;
          }
          await enviarEntrada(m, { historico: false });
          continue;
        }
        if (noBuraco(m)) {
          buracoGravadas += 1;
          await enviarEntrada(m, { historico: true, buraco: true });
          continue;
        }
        // append = sync histórico (só janela pedida)
        if (fromMe && !histJanelaAberta()) continue;
        if (!historicoPermitido(jid) && !historicoPermitido(raw)) continue;
        const quando = tsMs(m);
        if (Date.now() - quando > HIST_MS) continue;
        await enviarEntrada(m, { historico: true });
      } catch (e) {
        console.error("entrada:", e.message || e);
      }
    }
  });
  sock.ev.on("messages.update", async (updates) => {
    for (const u of updates || []) {
      try {
        const key = u && u.key;
        const waId = String((key && key.id) || "");
        if (!waId) continue;
        const st = u.update && (u.update.status != null ? u.update.status : u.update);
        const nivel = ackNivelDeStatus(typeof st === "object" && st && st.status != null ? st.status : st);
        if (nivel < 1) continue;
        await post("/api/atendimento-whatsapp/bridge/ack/", { wa_id: waId, ack: nivel });
      } catch (e) {
        console.error("ack:", e.message || e);
      }
    }
  });
  sock.ev.on("presence.update", async (p) => {
    try {
      const id = String((p && p.id) || "");
      if (!id || ehStatusOuGrupo(id)) return;
      const presc = (p && p.presences) || {};
      let composing = false;
      for (const v of Object.values(presc)) {
        const last = String((v && (v.lastKnownPresence || v.presence)) || "").toLowerCase();
        if (last.includes("composing") || last.includes("recording")) {
          composing = true;
          break;
        }
      }
      let jid = id;
      const lid = id.endsWith("@lid") ? id : "";
      if (jid.endsWith("@lid")) {
        const pn = pnDeLid(jid);
        if (pn) jid = pn;
      }
      if (!ehChatPrivado(jid) && !lid) return;
      const tel = telefoneDeJid(jid);
      await post("/api/atendimento-whatsapp/bridge/presenca/", {
        jid,
        jid_lid: lid,
        telefone: tel,
        digitando: composing,
      });
    } catch (e) {
      console.error("presenca:", e.message || e);
    }
  });
  ajustarPollSaida(pollSegAtual);
}

function varrerStore() {
  try {
    const st = sock && sock.store;
    if (!st) return;
    for (const c of Object.values(st.contacts || {})) guardarContato(c);
    const chats = st.chats;
    const lista = chats && typeof chats.all === "function" ? chats.all() : Object.values(chats || {});
    for (const ch of lista || []) {
      guardarContato({
        id: ch.id,
        jid: ch.jid || ch.id,
        name: ch.name,
        notify: ch.notify || ch.name,
      });
    }
  } catch {
    /* ignore */
  }
}

function semAcento(s) {
  return String(s || "")
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "");
}

async function enviarAgenda(pedidoId, filtro, opts) {
  const f = semAcento(filtro);
  const completo = !!(opts && opts.completo) && !f;
  const itens = [];
  const teto = completo ? 5000 : 400;
  for (const [jid, v] of agenda.entries()) {
    const lid = jid.endsWith("@lid") ? jid : "";
    const phone = jid.endsWith("@s.whatsapp.net") ? jid : pnDeLid(jid);
    const dest = phone || jid;
    if (!dest.endsWith("@s.whatsapp.net") && !dest.endsWith("@lid")) continue;
    const nome = String((v && v.nome) || "").slice(0, 120);
    const tel = String((v && v.telefone) || (phone || "").split("@")[0] || "");
    const dig = String(filtro || "").replace(/\D/g, "");
    if (f && !semAcento(nome).includes(f) && !(dig && tel.includes(dig))) continue;
    itens.push({ jid: dest, jid_lid: lid, nome, telefone: tel });
    if (itens.length >= teto) break;
  }
  console.log(
    "Agenda Zap:",
    agenda.size,
    "filtro:",
    f || "(todos)",
    "enviados:",
    itens.length,
    completo ? "(sync completo)" : ""
  );
  if (!itens.length && !pedidoId) return;
  const lote = 80;
  for (let i = 0; i < Math.max(itens.length, 1); i += lote) {
    const fatia = itens.slice(i, i + lote);
    await post("/api/atendimento-whatsapp/bridge/contatos/", {
      pedido_id: i === 0 ? pedidoId || 0 : 0,
      itens: fatia,
    });
    if (!fatia.length) break;
  }
}

async function executarPedido(p) {
  if (!sock || !p) return;
  const pid = p.id;
  try {
    if (p.tipo === "contatos") {
      await enviarAgenda(pid, String(p.q || p.termo || ""));
      return;
    }
    if (p.tipo === "pairing") {
      let tel = String(p.telefone || "").replace(/\D/g, "");
      if (tel.length === 10 || tel.length === 11) tel = "55" + tel;
      if (tel.length < 12 || tel.length > 13) {
        throw new Error("Número inválido");
      }
      if (sock.authState && sock.authState.creds && sock.authState.creds.registered) {
        throw new Error("Já está ligado neste PC. Use Trocar Zap antes.");
      }
      const ate = Date.now() + 20000;
      while (Date.now() < ate && ultimoQrEm === 0) {
        await new Promise((r) => setTimeout(r, 400));
      }
      const raw = await sock.requestPairingCode(tel);
      const code = String(raw || "").replace(/[^A-Za-z0-9]/g, "").toUpperCase();
      lastPairing = code.replace(/(.{4})/g, "$1-").replace(/-$/, "");
      await estado({
        status: "qr",
        pairing_code: lastPairing,
        aviso: "No celular: Vincular com número de telefone",
      });
      console.log("Código de ligação:", lastPairing);
      await post("/api/atendimento-whatsapp/bridge/pedido-ok/", { pedido_id: pid });
      return;
    }
    if (p.tipo === "logout") {
      lastPairing = "";
      primeiraLigacao = true;
      try {
        if (sock && typeof sock.logout === "function") {
          await sock.logout();
        }
      } catch (e) {
        console.error("logout zap:", e.message || e);
      }
      fecharSockAntigo();
      try {
        fs.rmSync(AUTH, { recursive: true, force: true });
      } catch {
        /* ignore */
      }
      await estado({
        status: "desconectado",
        aviso: "Zap desligado neste PC. Leia o QR ou gere um código.",
        numero: "",
        qr: "",
        pairing_code: "",
      });
      await post("/api/atendimento-whatsapp/bridge/pedido-ok/", { pedido_id: pid });
      setTimeout(() => ligar(), 800);
      return;
    }
    if (p.tipo === "historico") {
      const count = Math.min(40, Math.max(5, Number(p.count) || 30));
      const jidPed = String(p.jid || "");
      const jidPhone = String(p.jid_phone || "");
      const candidatos = [];
      for (const j of [jidPed, jidPhone, pnDeLid(jidPed), lidDePhone(jidPhone || jidPed)]) {
        const s = String(j || "");
        if (s && !candidatos.includes(s)) candidatos.push(s);
      }
      marcarHistPedido(...candidatos);
      const oldestKeyBase = {
        id: String(p.oldest_id || ""),
        fromMe: !!p.oldest_from_me,
      };
      const ts = Number(p.oldest_ts) || Date.now();
      let ok = false;
      let lastErr = null;
      for (const jid of candidatos) {
        try {
          console.log("fetchMessageHistory", count, jid, oldestKeyBase.id);
          await sock.fetchMessageHistory(count, { ...oldestKeyBase, remoteJid: jid }, ts);
          ok = true;
          break;
        } catch (e) {
          lastErr = e;
          console.error("fetchMessageHistory falhou", jid, e.message || e);
        }
      }
      if (!ok && lastErr) throw lastErr;
      await post("/api/atendimento-whatsapp/bridge/pedido-ok/", { pedido_id: pid });
      return;
    }
    if (p.tipo === "apagar") {
      const waId = String(p.wa_id || "").trim();
      if (!waId) throw new Error("Sem ID da mensagem");
      const jidPed = String(p.jid || "");
      const jidPhone = String(p.jid_phone || "");
      const jidLid = String(p.jid_lid || "");
      const candidatos = [];
      for (const j of [jidLid, jidPed, jidPhone, pnDeLid(jidPed), lidDePhone(jidPhone || jidPed)]) {
        const s = String(j || "");
        if (s && !candidatos.includes(s)) candidatos.push(s);
      }
      if (!candidatos.length) throw new Error("Sem destino para apagar");
      let ok = false;
      let lastErr = null;
      for (const jid of candidatos) {
        try {
          console.log("apagar msg", waId, "->", jid);
          await sock.sendMessage(jid, {
            delete: { remoteJid: jid, fromMe: true, id: waId },
          });
          ok = true;
          break;
        } catch (e) {
          lastErr = e;
          console.error("apagar falhou", jid, e.message || e);
        }
      }
      if (!ok && lastErr) throw lastErr;
      await post("/api/atendimento-whatsapp/bridge/pedido-ok/", { pedido_id: pid });
      return;
    }
    if (p.tipo === "arquivar") {
      const archive =
        p.arquivar === true ||
        p.arquivar === 1 ||
        p.arquivar === "1" ||
        String(p.arquivar || "").toLowerCase() === "true";
      const jidPed = String(p.jid || "");
      const jidPhone = String(p.jid_phone || "");
      const jidLid = String(p.jid_lid || "");
      // Desktop costuma indexar o chat no @s.whatsapp.net; a ponte manda no @lid.
      // Patch só no LID → Zap local “ok”, Oficial não arquiva. Aplicar nos dois.
      const candidatos = [];
      for (const j of [
        jidPhone,
        pnDeLid(jidPed),
        jidPed.endsWith("@s.whatsapp.net") ? jidPed : "",
        jidLid,
        jidPed.endsWith("@lid") ? jidPed : "",
        lidDePhone(jidPhone || jidPed),
      ]) {
        const s = String(j || "");
        if (s && !candidatos.includes(s)) candidatos.push(s);
      }
      if (!candidatos.length) throw new Error("Sem destino para arquivar");
      let ok = false;
      let lastErr = null;
      const idsUsados = [];
      for (const jid of candidatos) {
        try {
          const msgs = ultimaMsgParaArquivo(p, jid);
          if (!msgs.length) {
            console.warn("archive sem msg real para", jid);
            continue;
          }
          console.log(
            archive ? "arquivar chat" : "desarquivar chat",
            jid,
            "msgs",
            msgs.map((m) => `${m.key && m.key.id}:${m.key && m.key.fromMe ? "me" : "in"}`).join(",")
          );
          marcarArquivoLocal(jid, archive);
          await sock.chatModify({ archive, lastMessages: msgs }, jid);
          ok = true;
          idsUsados.push(jid);
          // Evita rate-overlimit ao patchar telefone + LID.
          await new Promise((r) => setTimeout(r, 600));
        } catch (e) {
          lastErr = e;
          console.error("chatModify archive falhou", jid, e.message || e);
        }
      }
      if (!ok && lastErr) throw lastErr;
      if (!ok) throw new Error("Sem última mensagem real (mande ou receba 1 msg neste chat e arquive de novo)");
      console.log("archive patches ok:", idsUsados.join(" | "));
      // Empurra/puxa app-state pra Oficial enxergar o patch (não só o echo local).
      appStateSyncUltimo = 0;
      sincronizarAppStateArquivo(archive ? "pos-arquivar" : "pos-desarquivar").catch(() => {});
      await post("/api/atendimento-whatsapp/bridge/pedido-ok/", { pedido_id: pid });
      return;
    }
  } catch (e) {
    console.error("pedido:", e.message || e);
    await post("/api/atendimento-whatsapp/bridge/pedido-ok/", {
      pedido_id: pid,
      erro: String(e.message || e).slice(0, 180),
    });
  }
}

function lidDePhone(phoneJid) {
  const j = jidPhoneDeValor(phoneJid) || String(phoneJid || "");
  if (!j || j.endsWith("@lid")) return "";
  for (const [lid, pn] of lidParaJid.entries()) {
    if (pn === j || jidPhoneDeValor(pn) === j) return lid;
  }
  return "";
}

function jidParaEnvio(item) {
  const raw = String((item && item.jid) || "");
  const lidItem = String((item && item.jid_lid) || "");
  if (lidItem.endsWith("@lid")) return lidItem;
  if (raw.endsWith("@lid")) return raw;
  return lidDePhone(raw) || raw;
}

/** Lista de destinos: tenta @lid e telefone (Bad MAC / sessão torta às vezes só em um). */
function destinosEnvio(item) {
  const raw = String((item && item.jid) || "");
  const lidItem = String((item && item.jid_lid) || "");
  const phone = jidPhoneDeValor(raw) || (raw.endsWith("@s.whatsapp.net") ? raw : "");
  const lid = (lidItem.endsWith("@lid") ? lidItem : "") || (raw.endsWith("@lid") ? raw : "") || lidDePhone(phone || raw);
  const out = [];
  const push = (j) => {
    const s = String(j || "").trim();
    if (!s || out.includes(s)) return;
    out.push(s);
  };
  push(lid);
  push(phone);
  push(raw);
  return out.length ? out : [jidParaEnvio(item)].filter(Boolean);
}

async function audioParaZap(buf, mime) {
  const m = String(mime || "").toLowerCase();
  const bin = typeof ffmpegStatic === "string" && ffmpegStatic ? ffmpegStatic : "ffmpeg";
  const stamp = Date.now();
  const inn = path.join(os.tmpdir(), "agro-wa-" + stamp + ".webm");
  const out = path.join(os.tmpdir(), "agro-wa-" + stamp + ".ogg");

  const finalizar = (oggBuf, seconds) => {
    let finalBuf = oggBuf;
    try {
      const remade = repacketizeOggOpusToCode3(oggBuf);
      if (remade && remade.length && remade !== oggBuf) {
        finalBuf = remade;
        console.log("audio ptt code3:", oggBuf.length, "->", remade.length);
      }
    } catch (e) {
      console.error("audio code3:", e.message || e);
    }
    return { ok: true, buf: finalBuf, mime: "audio/ogg; codecs=opus", ptt: true, seconds: seconds || 0 };
  };

  if (m.includes("ogg") && !m.includes("webm")) {
    return finalizar(buf, 0);
  }

  try {
    fs.writeFileSync(inn, buf);
    let seconds = 0;
    await new Promise((resolve, reject) => {
      const args = [
        "-y",
        "-i",
        inn,
        "-vn",
        "-ac",
        "1",
        "-ar",
        "48000",
        "-c:a",
        "libopus",
        "-b:a",
        "32k",
        "-application",
        "voip",
        "-frame_duration",
        "20",
        "-avoid_negative_ts",
        "make_zero",
        "-map_metadata",
        "-1",
        "-f",
        "ogg",
        out,
      ];
      const p = spawn(bin, args, { windowsHide: true });
      let errTxt = "";
      p.stderr.on("data", (d) => {
        errTxt += String(d || "");
      });
      p.on("error", reject);
      p.on("close", (c) => {
        const hit = /Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)/i.exec(errTxt);
        if (hit) {
          seconds = Math.max(1, Math.round(Number(hit[1]) * 3600 + Number(hit[2]) * 60 + Number(hit[3])));
        }
        c === 0 ? resolve() : reject(new Error("ffmpeg " + c + " " + errTxt.slice(-180)));
      });
    });
    const converted = fs.readFileSync(out);
    if (!converted || !converted.length) throw new Error("ffmpeg vazio");
    console.log("audio ok:", buf.length, "->", converted.length, "s=", seconds);
    return finalizar(converted, seconds);
  } catch (e) {
    console.error("audio ffmpeg:", e.message || e);
    return { ok: false, buf, mime: m || "audio/webm", ptt: false, seconds: 0, erro: String(e.message || e) };
  } finally {
    try {
      fs.unlinkSync(inn);
    } catch {
      /* ignore */
    }
    try {
      fs.unlinkSync(out);
    } catch {
      /* ignore */
    }
  }
}

const PRIVACY_MODE_TS_OFFSET = 77980457;

function pixPrivacyModeTs() {
  return String(Math.floor(Date.now() / 1000) - PRIVACY_MODE_TS_OFFSET);
}

function pixBizAttrs(extra) {
  return {
    actual_actors: "2",
    host_storage: "2",
    privacy_mode_ts: pixPrivacyModeTs(),
    ...(extra || {}),
  };
}

function buildMixedNativeFlowBizNode() {
  return {
    tag: "biz",
    attrs: pixBizAttrs(),
    content: [
      {
        tag: "interactive",
        attrs: { type: "native_flow", v: "1" },
        content: [{ tag: "native_flow", attrs: { v: "9", name: "mixed" } }],
      },
      { tag: "quality_control", attrs: { source_type: "third_party" } },
    ],
  };
}

function buildPaymentBizNode(flowName) {
  return {
    tag: "biz",
    attrs: pixBizAttrs({ native_flow_name: flowName }),
  };
}

function tipoPixKey(chave) {
  const bruto = String(chave || "").trim();
  if (bruto.includes("@")) return "EMAIL";
  const dig = bruto.replace(/\D/g, "");
  if (dig.length === 11) return "CPF";
  if (dig.length === 14) return "EVP";
  if (bruto.startsWith("+") || (dig.length >= 10 && dig.length <= 13)) return "PHONE";
  return "EVP";
}

/** Ensaio/local: payment_info via relayMessage ganha wa_id mas ack fica em 1 e não chega no celular. */
function pixEntregaSoTexto() {
  const alvo = String(process.env.AGRO_WA_ALVO || "").trim().toLowerCase();
  if (alvo === "local") return true;
  return String(process.env.AGRO_WA_PIX_SO_TEXTO || "").trim() === "1";
}

async function enviarPixEntregaTexto(jidOrList, intro, chave) {
  const destinos = Array.isArray(jidOrList)
    ? jidOrList.filter(Boolean)
    : [jidOrList].filter(Boolean);
  const corpoIntro = String(intro || "").trim() || "Chave Pix";
  const code = String(chave || "").trim().replace(/\u200b/g, "");
  if (!destinos.length) throw new Error("sem destino jid");
  let sent = null;
  for (const jid of destinos) {
    if (corpoIntro) {
      sent = await enviarComRetry(jid, { text: corpoIntro });
      console.log("pix texto intro ok ->", jid, (sent && sent.key && sent.key.id) || "");
    }
    sent = await enviarComRetry(jid, { text: code || corpoIntro });
    console.log("pix texto chave ok ->", jid, (sent && sent.key && sent.key.id) || "");
  }
  return sent;
}

async function relayInteractivePix(jid, interactiveMessage) {
  const userJid = sock && sock.user && sock.user.id ? sock.user.id : "";
  const waMessage = generateWAMessageFromContent(jid, { interactiveMessage }, { userJid });
  const bizNode = buildPaymentBizNode("payment_info");
  const botNode = { tag: "bot", attrs: { biz_bot: "1" } };
  const additionalNodes = isJidGroup(jid) ? [bizNode] : [botNode, bizNode];
  await sock.relayMessage(jid, waMessage.message, {
    messageId: waMessage.key.id,
    additionalNodes,
  });
  return waMessage;
}

async function relayInteractiveCopy(jid, interactiveMessage) {
  const userJid = sock && sock.user && sock.user.id ? sock.user.id : "";
  const waMessage = generateWAMessageFromContent(jid, { interactiveMessage }, { userJid });
  const bizNode = buildMixedNativeFlowBizNode();
  const botNode = { tag: "bot", attrs: { biz_bot: "1" } };
  const additionalNodes = isJidGroup(jid) ? [bizNode] : [botNode, bizNode];
  await sock.relayMessage(jid, waMessage.message, {
    messageId: waMessage.key.id,
    additionalNodes,
  });
  return waMessage;
}

function nativeFlowMessage(buttons) {
  return proto.Message.InteractiveMessage.NativeFlowMessage.create({
    buttons: buttons.map((b) =>
      proto.Message.InteractiveMessage.NativeFlowMessage.NativeFlowButton.create(b)
    ),
    messageParamsJson: "{}",
    messageVersion: 1,
  });
}

async function enviarPixComBotao(jidOrList, intro, chave) {
  const destinos = Array.isArray(jidOrList)
    ? jidOrList.filter(Boolean)
    : [jidOrList].filter(Boolean);
  const corpo = String(intro || "").trim() || "Chave Pix";
  const code = String(chave || "").trim().replace(/\u200b/g, "");
  if (!destinos.length) throw new Error("sem destino jid");
  if (!code) {
    return enviarComRetry(destinos, { text: corpo });
  }
  let lastErr = null;
  for (const jid of destinos) {
    try {
      const paymentBtn = {
        name: "payment_info",
        buttonParamsJson: JSON.stringify({
          payment_settings: [
            {
              type: "pix_static_code",
              pix_static_code: {
                merchant_name: "Copiar chave Pix",
                key: code,
                key_type: tipoPixKey(code),
              },
            },
          ],
        }),
      };
      const interactiveMessage = proto.Message.InteractiveMessage.create({
        body: proto.Message.InteractiveMessage.Body.create({ text: corpo }),
        footer: proto.Message.InteractiveMessage.Footer.create({ text: "Pix" }),
        nativeFlowMessage: nativeFlowMessage([paymentBtn]),
      });
      console.log("pix payment_info ->", jid, tipoPixKey(code));
      const relayed = await relayInteractivePix(jid, interactiveMessage);
      const rid = relayed && relayed.key && relayed.key.id;
      console.log("pix payment_info relay wa_id=", rid || "");
      return relayed;
    } catch (e1) {
      lastErr = e1;
      console.error("pix payment_info falhou:", e1.message || e1);
    }
    try {
      const copyBtn = {
        name: "cta_copy",
        buttonParamsJson: JSON.stringify({
          display_text: "Copiar chave Pix",
          copy_code: code,
        }),
      };
      const interactiveMessage = proto.Message.InteractiveMessage.create({
        body: proto.Message.InteractiveMessage.Body.create({ text: corpo }),
        footer: proto.Message.InteractiveMessage.Footer.create({ text: "Pix" }),
        nativeFlowMessage: nativeFlowMessage([copyBtn]),
      });
      console.log("pix cta_copy ->", jid);
      const relayed = await relayInteractiveCopy(jid, interactiveMessage);
      console.log("pix cta_copy relay wa_id=", (relayed && relayed.key && relayed.key.id) || "");
      return relayed;
    } catch (e2) {
      lastErr = e2;
      console.error("pix cta_copy falhou:", e2.message || e2);
    }
    try {
      console.warn("pix fallback texto (2 msgs) ->", jid);
      return await enviarPixEntregaTexto(jid, corpo, code);
    } catch (e3) {
      lastErr = e3;
    }
  }
  throw lastErr || new Error("pix_copy falhou");
}

async function enviarComRetry(jidOrList, content, options) {
  const destinos = Array.isArray(jidOrList)
    ? jidOrList.filter(Boolean)
    : [jidOrList].filter(Boolean);
  if (!destinos.length) throw new Error("sem destino jid");
  let last = null;
  for (const jid of destinos) {
    for (let i = 0; i < 2; i++) {
      try {
        const sent = options
          ? await sock.sendMessage(jid, content, options)
          : await sock.sendMessage(jid, content);
        if (sent) guardarMsgCache(sent);
        if (destinos.length > 1) console.log("envio ok via", jid);
        return sent;
      } catch (e) {
        last = e;
        console.error("envio falhou ->", jid, String(e.message || e).slice(0, 120));
        await new Promise((r) => setTimeout(r, 350 * (i + 1)));
      }
    }
  }
  throw last || new Error("envio falhou");
}

async function enviarAudioZap(dest, aud) {
  const base = {
    audio: aud.buf,
    mimetype: "audio/ogg; codecs=opus",
  };
  if (aud.seconds > 0) base.seconds = aud.seconds;
  try {
    return await enviarComRetry(dest, { ...base, ptt: true });
  } catch (e1) {
    console.error("audio ptt:", e1.message || e1);
  }
  try {
    return await enviarComRetry(dest, { ...base, ptt: false });
  } catch (e2) {
    console.error("audio file:", e2.message || e2);
  }
  return await enviarComRetry(dest, {
    document: aud.buf,
    mimetype: "audio/ogg",
    fileName: "audio.ogg",
  });
}

async function puxarSaida() {
  if (!sock || puxarSaidaRodando) return;
  puxarSaidaRodando = true;
  try {
    const qs = pollQuerFotos ? "?fotos=1" : "";
    const j = await get("/api/atendimento-whatsapp/bridge/saida/" + qs);
    if (j && j.poll_seg != null) ajustarPollSaida(j.poll_seg);
    if (j && j.sync_agenda_fotos_hora) syncHoraCfg = String(j.sync_agenda_fotos_hora);
    const lista = (j && j.saida) || [];
    if (lista.length) {
      console.log(
        "Saida pendente:",
        lista.length,
        lista.map((x) => x && x.id).filter(Boolean).join(",")
      );
    }
    for (const item of lista) {
      const idItem = Number(item && item.id) || 0;
      if (!idItem || saidaEmVoo.has(idItem)) continue;
      saidaEmVoo.add(idItem);
      try {
        const tipo = String(item.tipo_midia || "");
        const b64 = String(item.midia_b64 || "");
        const txt = String(item.texto || "");
        const caption = txt === "[imagem]" || txt === "[áudio]" ? "" : txt;
        let content;
        if (tipo === "image" || tipo === "audio" || tipo === "sticker") {
          let buf = await baixarSaidaArquivo(item.id);
          if (!buf && b64) buf = Buffer.from(b64, "base64");
          if (!buf || !buf.length) {
            await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
              ids: [item.id],
              erro: "arquivo midia vazio",
            });
            continue;
          }
          if (tipo === "sticker") {
            content = { sticker: buf };
          } else if (tipo === "image") {
            content = { image: buf, caption, mimetype: String(item.mime || "image/jpeg") };
          } else {
            const aud = await audioParaZap(buf, item.mime);
            if (!aud.ok) {
              throw new Error("Conversão de áudio falhou: " + (aud.erro || "ffmpeg"));
            }
            const dest = destinosEnvio(item);
            console.log("enviando audio ->", dest.join("|"), "bytes", aud.buf.length, "s", aud.seconds);
            const sent = await enviarAudioZap(dest, aud);
            const waId = sent && sent.key && sent.key.id;
            await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
              ids: [item.id],
              wa_id: waId || "",
            });
            continue;
          }
        } else if (tipo === "pix_copy") {
          if (!txt.trim()) {
            await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
              ids: [item.id],
              erro: "pix vazio",
            });
            continue;
          }
          const sep = "|||PIX|||";
          let intro = txt;
          let chave = "";
          const ix = txt.indexOf(sep);
          if (ix >= 0) {
            intro = txt.slice(0, ix).trim();
            chave = txt.slice(ix + sep.length).trim();
          } else {
            chave = txt.trim();
            intro = "Chave Pix";
          }
          const dest = destinosEnvio(item);
          let sent;
          if (pixEntregaSoTexto()) {
            console.log(
              "enviando pix_copy (texto entrega) ->",
              dest.join("|"),
              "chave_len=",
              chave.length
            );
            sent = await enviarPixEntregaTexto(dest, intro, chave);
          } else {
            console.log("enviando pix_copy (interativo) ->", dest.join("|"), "chave_len=", chave.length);
            sent = await enviarPixComBotao(dest, intro, chave);
          }
          if (sent) guardarMsgCache(sent);
          const waId = sent && sent.key && sent.key.id;
          console.log("Enviado ok:", item.id, "pix_copy ->", dest.join("|"), waId || "");
          await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
            ids: [item.id],
            wa_id: waId || "",
          });
          continue;
        } else if (tipo === "reaction") {
          const targetId = String(item.reply_wa_id || "").trim();
          if (!targetId) {
            await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
              ids: [item.id],
              erro: "reacao sem alvo",
            });
            continue;
          }
          const dest = destinosEnvio(item);
          const hit = msgCache.get(targetId);
          const key =
            (hit && hit.key) ||
            {
              remoteJid: dest[0],
              id: targetId,
              fromMe: false,
            };
          const sent = await enviarComRetry(dest, {
            react: { text: String(txt || "").trim(), key },
          });
          const waId = sent && sent.key && sent.key.id;
          await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
            ids: [item.id],
            wa_id: waId || "",
          });
          continue;
        } else {
          if (!txt.trim()) {
            await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
              ids: [item.id],
              erro: "texto vazio",
            });
            continue;
          }
          content = { text: txt };
        }
        const dest = destinosEnvio(item);
        const citada = mensagemCitada(item, dest[0]);
        const sent = await enviarComRetry(dest, content, citada ? { quoted: citada } : undefined);
        if (sent) guardarMsgCache(sent);
        const waId = sent && sent.key && sent.key.id;
        console.log("Enviado ok:", item.id, "->", dest.join("|"), waId || "");
        await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
          ids: [item.id],
          wa_id: waId || "",
        });
      } catch (e) {
        console.error("saida:", e.message || e);
        await post("/api/atendimento-whatsapp/bridge/saida-ok/", {
          ids: [item.id],
          erro: String(e.message || e).slice(0, 180),
        });
      } finally {
        saidaEmVoo.delete(idItem);
      }
    }
    // Msgs da loja primeiro; agenda/busca no máximo 1 por poll (senão engasga e não envia).
    const pedidos = (j && j.pedidos) || [];
    const temSaida = lista.length > 0;
    let fezContatos = false;
    for (const p of pedidos) {
      if (p && p.tipo === "contatos") {
        if (temSaida || fezContatos) continue;
        fezContatos = true;
      }
      await executarPedido(p);
    }
    for (const f of (j && j.fotos) || []) {
      if (!f || (!f.jid && !f.jid_lid)) continue;
      agendarFotoPerfil(f.jid || f.jid_lid, {
        telefone: f.telefone || "",
        jid_lid: f.jid_lid || "",
        forcar: true,
      });
    }
  } catch (e) {
    console.error("poll:", e.message || e);
  } finally {
    puxarSaidaRodando = false;
  }
}

console.log("Django:", BASE);
if (TOKEN === "gm-agro-wa-ponte-local") {
  console.log("AVISO: token ponte = padrao lab. Se o .env.wa-servidor usa token Render, rode git pull e reinicie esta janela.");
} else {
  console.log("Token ponte: ok (mesmo do .env.wa-servidor).");
}
garantirUmaInstancia();
carregarLidMap();
carregarAgenda();
// Ao subir a ponte: 3 min pedindo fotos pendentes (corrige perfil que sumiu / pasta errada).
pollQuerFotos = true;
setTimeout(() => {
  pollQuerFotos = false;
  console.log("Janela inicial de fotos encerrada.");
}, 3 * 60 * 1000);
setInterval(() => {
  if (waAberto || ligando || religarTimer) return;
  pedirReligar(1000, "mudo");
}, 30 * 1000);
process.on("uncaughtException", (e) => {
  console.error("ponte nao pode morrer:", (e && e.message) || e);
  waAberto = false;
  try { fecharSockAntigo(); } catch { /* ignore */ }
  pedirReligar(5000, "excecao");
});
process.on("unhandledRejection", (e) => {
  console.error("ponte rejeicao:", (e && e.message) || e);
});
let badMacRecente = [];
let recebeuAoVivoEm = 0;
let trocandoChave = false;
const _consoleError = console.error;
console.error = (...args) => {
  try {
    const texto = args.map((a) => (a && a.stack) || (a && a.message) || String(a)).join(" ");
    notaCripto(texto);
    if (texto.includes("Bad MAC") && !(connOpenAt && Date.now() - connOpenAt < BURACO_JANELA_MS)) {
      const agora = Date.now();
      badMacRecente.push(agora);
      badMacRecente = badMacRecente.filter((t) => agora - t < 60000);
      const aoVivo = recebeuAoVivoEm && agora - recebeuAoVivoEm < 3 * 60 * 1000;
      if (!trocandoChave && !aoVivo && badMacRecente.length >= 25) {
        trocandoChave = true;
        _consoleError("Chave estragada. Vou abrir o QR.");
        const copia = path.join("C:\\AgroWhatsApp\\Dados", "auth-antes-qr-" + new Date().toISOString().replace(/[:.]/g, "-"));
        try { fs.cpSync(AUTH, copia, { recursive: true }); } catch { /* ignore */ }
        waAberto = false;
        try { fecharSockAntigo(); } catch { /* ignore */ }
        try { fs.rmSync(AUTH, { recursive: true, force: true }); } catch { /* ignore */ }
        estado({
          status: "qr",
          aviso: "Não está recebendo. Leia o QR nesta tela.",
        }).catch(() => {});
        pedirReligar(1500, "chave");
      }
    }
  } catch { /* ignore */ }
  _consoleError.apply(console, args);
};
ligar().catch((e) => {
  console.error(e);
  pedirReligar(8000, "inicio");
});
