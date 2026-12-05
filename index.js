import http from 'http';
import pino from 'pino';
import QRCode from 'qrcode';
import makeWASocket, {
  DisconnectReason, BufferJSON, initAuthCreds, fetchLatestBaileysVersion,
  makeCacheableSignalKeyStore, proto,
} from '@whiskeysockets/baileys';
import { makeStore } from './store.js';
import { matches } from './match.js';

const env = process.env;
const SOURCE = env.SOURCE_GROUP || 'test';
const TARGET = env.TARGET_GROUP || 'test1';
const PAIR_PHONE = (env.PAIR_PHONE || '201011625420').replace(/\D/g, '');
const ADMIN = env.ADMIN_TOKEN || 'change-me';
const PORT = Number(env.PORT || 3000);
const LABEL_SENDER = (env.LABEL_SENDER || 'true') === 'true';
const MAX_AGE_S = Number(env.MAX_AGE_S || 900);
const PHRASES = (env.REPLY_PHRASES ? env.REPLY_PHRASES.split('|') : ['جاري المتابعة', 'تمام، بنتابع', 'تم الاستلام، جاري المتابعة', 'checking']);
const logger = pino({ level: env.LOG_LEVEL || 'warn' });
const log = (...a) => console.log(new Date().toISOString(), ...a);

const store = makeStore(env);
const mem = await store.loadAll();
log('store', store.kind, 'keys', mem.size);

const ser = (o) => JSON.stringify(o, BufferJSON.replacer);
const de = (s) => JSON.parse(s, BufferJSON.reviver);
let creds = mem.has('creds') ? de(mem.get('creds')) : initAuthCreds();
const keys = {
  get: async (type, ids) => {
    const out = {};
    for (const id of ids) {
      const v = mem.get(`k:${type}:${id}`);
      if (v === undefined) continue;
      let val = de(v);
      if (type === 'app-state-sync-key' && val) val = proto.Message.AppStateSyncKeyData.fromObject(val);
      out[id] = val;
    }
    return out;
  },
  set: async (data) => {
    const jobs = [];
    for (const type in data) for (const id in data[type]) {
      const val = data[type][id], k = `k:${type}:${id}`;
      if (val) { const s = ser(val); mem.set(k, s); jobs.push(store.set(k, s)); }
      else { mem.delete(k); jobs.push(store.del(k)); }
    }
    await Promise.all(jobs);
  },
};
const saveCreds = async () => { const s = ser(creds); mem.set('creds', s); await store.set('creds', s); };

const state = { connection: 'init', pairingCode: null, qr: null, registered: !!creds.registered, lastError: null, groups: {}, handled: 0, lastEvent: null };
const groupMeta = new Map();
const sent = new Set();
const processed = new Set();
for (const [k] of mem) if (k.startsWith('done:')) processed.add(k.slice(5));
let lastPhrase = mem.get('lastphrase') || null;
let sock = null, pairingRequested = false, retry = 0;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const rand = (a) => a[Math.floor(Math.random() * a.length)];

async function refreshGroups() {
  const all = await sock.groupFetchAllParticipating();
  state.groups = {};
  for (const [jid, md] of Object.entries(all)) { groupMeta.set(jid, md); state.groups[jid] = md.subject; }
  return all;
}
const sameName = (a, b) => a.trim().toLowerCase() === b.trim().toLowerCase();
function jidByName(name) {
  const hits = Object.entries(state.groups).filter(([, s]) => sameName(s, name));
  return hits.length ? hits[0][0] : null;
}
async function resolveGroup(name) {
  let j = jidByName(name);
  if (!j && sock) { try { await refreshGroups(); } catch (e) { log('group refresh failed', e.message); } j = jidByName(name); }
  return j;
}

function unwrap(m) {
  let c = m?.message;
  for (let i = 0; i < 4 && c; i++) {
    if (c.ephemeralMessage) c = c.ephemeralMessage.message;
    else if (c.viewOnceMessage) c = c.viewOnceMessage.message;
    else if (c.viewOnceMessageV2) c = c.viewOnceMessageV2.message;
    else if (c.documentWithCaptionMessage) c = c.documentWithCaptionMessage.message;
    else if (c.editedMessage) c = c.editedMessage.message?.protocolMessage?.editedMessage || c.editedMessage.message;
    else break;
  }
  return c || {};
}
function textOf(m) {
  const c = unwrap(m);
  return c.conversation || c.extendedTextMessage?.text || c.imageMessage?.caption || c.videoMessage?.caption || c.documentMessage?.caption || c.documentMessage?.fileName || '';
}

async function markDone(id) { processed.add(id); mem.set('done:' + id, '1'); await store.set('done:' + id, '1'); }

async function handle(m) {
  const jid = m.key.remoteJid;
  if (!jid || !jid.endsWith('@g.us') || !m.message) return;
  const id = m.key.id;
  if (sent.has(id) || processed.has(id)) return;
  let srcJid = jidByName(SOURCE);
  if (!srcJid && sock) srcJid = await resolveGroup(SOURCE);
  if (jid !== srcJid) return;
  const c = unwrap(m);
  if (c.protocolMessage || c.reactionMessage) return;
  const text = textOf(m);
  if (!matches(text)) return;
  const ts = Number(m.messageTimestamp?.low ?? m.messageTimestamp ?? 0);
  if (ts && Date.now() / 1000 - ts > MAX_AGE_S) { log('skip old message', id); await markDone(id); return; }

  await markDone(id); // mark first: never double-handle, even if a send below fails
  state.handled++;
  state.lastEvent = { id, at: new Date().toISOString(), text: text.slice(0, 80) };
  log('MATCH', id, JSON.stringify(text.slice(0, 80)));

  try {
    const pool = PHRASES.filter((p) => p !== lastPhrase);
    const phrase = rand(pool.length ? pool : PHRASES);
    const r = await sock.sendMessage(jid, { text: phrase }, { quoted: m });
    if (r?.key?.id) sent.add(r.key.id);
    lastPhrase = phrase; mem.set('lastphrase', phrase); store.set('lastphrase', phrase);
  } catch (e) { log('reply failed', e.message); state.lastError = 'reply: ' + e.message; }

  try {
    const tgt = await resolveGroup(TARGET);
    if (!tgt) throw new Error(`target group "${TARGET}" not found`);
    const r = await sock.sendMessage(tgt, { forward: m });
    if (r?.key?.id) sent.add(r.key.id);
    if (LABEL_SENDER) {
      const who = m.pushName || (m.key.participant || '').split('@')[0] || 'unknown';
      const r2 = await sock.sendMessage(tgt, { text: `⬆️ من: ${who}${m.key.fromMe ? ' (أنت)' : ''} — جروب ${SOURCE}` });
      if (r2?.key?.id) sent.add(r2.key.id);
    }
    log('forwarded', id);
  } catch (e) { log('forward failed', e.message); state.lastError = 'forward: ' + e.message; }
}

async function start() {
  const { version } = await fetchLatestBaileysVersion().catch(() => ({ version: undefined }));
  sock = makeWASocket({
    version,
    logger,
    auth: { creds, keys: makeCacheableSignalKeyStore(keys, logger) },
    browser: ['Ubuntu', 'Chrome', '22.04.4'],
    markOnlineOnConnect: false,
    syncFullHistory: false,
    generateHighQualityLinkPreview: false,
    cachedGroupMetadata: async (jid) => groupMeta.get(jid),
    getMessage: async () => undefined,
  });
  sock.ev.on('creds.update', async () => { try { await saveCreds(); } catch (e) { log('saveCreds', e.message); } });
  sock.ev.on('groups.update', (us) => { for (const u of us) { const o = groupMeta.get(u.id); if (o) groupMeta.set(u.id, { ...o, ...u }); if (u.subject) state.groups[u.id] = u.subject; } });
  sock.ev.on('group-participants.update', async (u) => { try { groupMeta.set(u.id, await sock.groupMetadata(u.id)); } catch {} });
  sock.ev.on('connection.update', async (u) => {
    const { connection, lastDisconnect, qr } = u;
    if (qr) {
      state.qr = qr;
      if (!creds.registered && PAIR_PHONE && !pairingRequested) {
        pairingRequested = true;
        try { await sleep(1500); state.pairingCode = await sock.requestPairingCode(PAIR_PHONE); log('PAIRING CODE generated'); }
        catch (e) { pairingRequested = false; log('pairing code failed', e.message); }
      }
    }
    if (connection) state.connection = connection;
    if (connection === 'open') {
      retry = 0; state.qr = null; state.pairingCode = null; state.registered = true; pairingRequested = false;
      log('connected as', sock.user?.id);
      try { await refreshGroups(); log('groups', JSON.stringify(Object.values(state.groups))); } catch (e) { log('groups err', e.message); }
    }
    if (connection === 'close') {
      const code = lastDisconnect?.error?.output?.statusCode;
      state.lastError = 'close ' + code + ' ' + (lastDisconnect?.error?.message || '');
      log('closed', code);
      pairingRequested = false; state.pairingCode = null; state.qr = null;
      if (code === DisconnectReason.loggedOut) {
        log('logged out: wiping session'); for (const k of [...mem.keys()]) { if (k === 'creds' || k.startsWith('k:')) { mem.delete(k); await store.del(k); } }
        creds = initAuthCreds(); state.registered = false; pairingRequested = false;
      }
      retry++;
      setTimeout(() => start().catch((e) => log('restart err', e.message)), code === DisconnectReason.restartRequired ? 500 : Math.min(30000, 1000 * retry));
    }
  });
  sock.ev.on('messages.upsert', async ({ messages, type }) => {
    if (type !== 'notify' && type !== 'append') return;
    for (const m of messages) { try { await handle(m); } catch (e) { log('handle err', e.message); } }
  });
}

http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x');
  const send = (code, body, type = 'text/plain; charset=utf-8') => { res.writeHead(code, { 'Content-Type': type }); res.end(body); };
  if (u.pathname === '/' || u.pathname === '/health') return send(200, 'ok ' + state.connection);
  if (u.searchParams.get('t') !== ADMIN) return send(404, 'not found');
  if (u.pathname === '/status') return send(200, JSON.stringify({ ...state, qr: !!state.qr, store: store.kind, sock: !!sock?.user, user: sock?.user?.id }, null, 1), 'application/json');
  if (u.pathname === '/newcode') {
    if (state.registered) return send(200, 'already linked');
    try { state.pairingCode = await sock.requestPairingCode(PAIR_PHONE); return send(200, state.pairingCode); } catch (e) { return send(500, 'failed: ' + e.message); }
  }
  if (u.pathname === '/pair') return send(200, state.pairingCode || (state.registered ? 'already linked' : 'no code yet'));
  if (u.pathname === '/qr.png') { if (!state.qr) return send(404, 'no qr'); const b = await QRCode.toBuffer(state.qr, { width: 600, margin: 2 }); res.writeHead(200, { 'Content-Type': 'image/png' }); return res.end(b); }
  if (u.pathname === '/test') {
    try { const t = await resolveGroup(TARGET); if (!t) return send(404, 'target not found'); await sock.sendMessage(t, { text: 'bot test ✅' }); return send(200, 'sent'); } catch (e) { return send(500, e.message); }
  }
  send(404, 'not found');
}).listen(PORT, () => log('http on', PORT));

if (env.RENDER_EXTERNAL_URL) setInterval(() => { fetch(env.RENDER_EXTERNAL_URL + '/health').catch(() => {}); }, 8 * 60 * 1000); // keep Render free instance awake

process.on('unhandledRejection', (e) => log('unhandled', e?.message || e));
process.on('uncaughtException', (e) => log('uncaught', e?.message || e));
await start();
