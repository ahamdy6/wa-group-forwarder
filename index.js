import http from 'http';
import pino from 'pino';
import QRCode from 'qrcode';
import makeWASocket, {
  DisconnectReason, BufferJSON, initAuthCreds, fetchLatestBaileysVersion,
  makeCacheableSignalKeyStore, proto,
} from '@whiskeysockets/baileys';
import { makeStore } from './store.js';
import { matchesKeywords } from './match.js';
import crypto from 'crypto';

const env = process.env;
const SOURCE = env.SOURCE_GROUP || 'test';
const TARGET = env.TARGET_GROUP || 'test1';
const PAIR_PHONE = (env.PAIR_PHONE || '201011625420').replace(/\D/g, '');
const ADMIN = env.ADMIN_TOKEN || 'change-me';
const PORT = Number(env.PORT || 3000);
const LABEL_SENDER = (env.LABEL_SENDER || 'false') === 'true';
const MAX_AGE_S = Number(env.MAX_AGE_S || 900);
const PHRASES = (env.REPLY_PHRASES ? env.REPLY_PHRASES.split('|') : ['جاري المتابعة', 'تمام، بنتابع', 'تم الاستلام، جاري المتابعة', 'checking']);
const logger = pino({ level: env.LOG_LEVEL || 'warn' });
const log = (...a) => console.log(new Date().toISOString(), ...a);

const store = makeStore(env);
const mem = await store.loadAll();
function defaultSchedule() {
  const both = [{ from: '10:00', to: '22:00', mode: 'both' }];
  const split = [{ from: '10:00', to: '17:00', mode: 'reply' }, { from: '17:00', to: '22:00', mode: 'both' }];
  return { 0: split, 1: split, 2: split, 3: split, 4: both, 5: both, 6: split }; // 0=Sunday ... 6=Saturday
}
const DEFAULTS = { enabled: true, source: SOURCE, target: TARGET, keywords: ['مول مصر', 'Mall of Egypt'], phrases: PHRASES, label: LABEL_SENDER, schedule: defaultSchedule() };
let settings = { ...DEFAULTS };
try { if (mem.get('settings')) settings = { ...DEFAULTS, ...JSON.parse(mem.get('settings')) }; } catch {}
let events = [];
try { if (mem.get('events')) events = JSON.parse(mem.get('events')); } catch {}
const toMin = (hhmm) => { const [h, m] = String(hhmm).split(':').map(Number); return h * 60 + (m || 0); };
// Cairo time, whatever the server timezone is. Returns 'both' | 'reply' | 'off'
function modeAt(ms) {
  const p = new Intl.DateTimeFormat('en-US', { timeZone: 'Africa/Cairo', weekday: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).formatToParts(new Date(ms));
  const g = (t) => p.find((x) => x.type === t).value;
  const day = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(g('weekday'));
  const now = Number(g('hour')) * 60 + Number(g('minute'));
  for (const seg of (settings.schedule?.[day] || [])) {
    if (!seg.from || !seg.to) continue;
    if (now >= toMin(seg.from) && now < toMin(seg.to)) return seg.mode === 'reply' ? 'reply' : 'both';
  }
  return 'off';
}
function addEvent(kind, msg) {
  events.unshift({ t: new Date().toISOString(), kind, msg: String(msg).slice(0, 200) });
  events = events.slice(0, 20);
  const s = JSON.stringify(events); mem.set('events', s); store.set('events', s);
}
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
  if (!settings.enabled) return;
  if (!jid || !jid.endsWith('@g.us') || !m.message) return;
  const id = m.key.id;
  if (sent.has(id) || processed.has(id)) return;
  let srcJid = jidByName(settings.source);
  if (!srcJid && sock) srcJid = await resolveGroup(settings.source);
  if (jid !== srcJid) return;
  const c = unwrap(m);
  if (c.protocolMessage || c.reactionMessage) return;
  const text = textOf(m);
  if (!matchesKeywords(text, settings.keywords)) return;
  const ts = Number(m.messageTimestamp?.low ?? m.messageTimestamp ?? 0);
  if (ts && Date.now() / 1000 - ts > MAX_AGE_S) { log('skip old message', id); await markDone(id); return; }
  const mode = modeAt(ts ? ts * 1000 : Date.now());
  if (mode === 'off') { log('outside schedule', id); addEvent('خارج الوقت', 'تجاهلت: ' + text.slice(0, 60)); await markDone(id); return; }

  await markDone(id); // mark first: never double-handle, even if a send below fails
  state.handled++;
  state.lastEvent = { id, at: new Date().toISOString(), text: text.slice(0, 80) };
  log('MATCH', id, JSON.stringify(text.slice(0, 80)));
  addEvent('استلام', text.slice(0, 80));

  try {
    const pool = settings.phrases.filter((p) => p !== lastPhrase);
    const phrase = rand(pool.length ? pool : (settings.phrases.length ? settings.phrases : ['checking']));
    const r = await sock.sendMessage(jid, { text: phrase }, { quoted: m });
    if (r?.key?.id) sent.add(r.key.id);
    addEvent('رد', phrase);
    lastPhrase = phrase; mem.set('lastphrase', phrase); store.set('lastphrase', phrase);
  } catch (e) { log('reply failed', e.message); state.lastError = 'reply: ' + e.message; addEvent('خطأ', 'reply: ' + e.message); }

  if (mode === 'reply') { addEvent('رد فقط', 'من غير تحويل (حسب الجدول)'); return; }
  try {
    const tgt = await resolveGroup(settings.target);
    if (!tgt) throw new Error(`target group "${TARGET}" not found`);
    const r = await sock.sendMessage(tgt, { forward: m });
    if (r?.key?.id) sent.add(r.key.id);
    if (settings.label) {
      const who = m.pushName || (m.key.participant || '').split('@')[0] || 'unknown';
      const r2 = await sock.sendMessage(tgt, { text: `⬆️ من: ${who}${m.key.fromMe ? ' (أنت)' : ''} — جروب ${settings.source}` });
      if (r2?.key?.id) sent.add(r2.key.id);
    }
    log('forwarded', id);
    addEvent('تحويل', `إلى ${settings.target}`);
  } catch (e) { log('forward failed', e.message); state.lastError = 'forward: ' + e.message; addEvent('خطأ', 'forward: ' + e.message); }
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


// ---------- admin panel (Arabic, RTL, mobile) ----------
const pw = () => mem.get('adminpw') || env.ADMIN_PASSWORD || ADMIN;
const sid = () => crypto.createHash('sha256').update('wabot|' + pw()).digest('hex');
const esc = (x) => String(x ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const cookieOf = (req) => Object.fromEntries((req.headers.cookie || '').split(';').map((c) => c.trim().split('=')).filter((p) => p[0]));
const readBody = (req) => new Promise((r) => { let b = ''; req.on('data', (d) => { b += d; if (b.length > 100000) req.destroy(); }); req.on('end', () => r(Object.fromEntries(new URLSearchParams(b)))); });
const lines = (v) => String(v || '').split(/\r?\n/).map((x) => x.trim()).filter(Boolean);
const CSS = `body{font-family:system-ui,Segoe UI,Tahoma,Arial;margin:0;background:#f3f4f6;color:#111;direction:rtl}main{max-width:640px;margin:0 auto;padding:14px}h1{font-size:20px}.card{background:#fff;border-radius:12px;padding:14px;margin:12px 0;box-shadow:0 1px 3px #0002}label{display:block;font-weight:600;margin:10px 0 4px}input[type=text],input[type=password],textarea{width:100%;box-sizing:border-box;padding:10px;font-size:16px;border:1px solid #ccd;border-radius:8px}textarea{min-height:110px}button{padding:12px 18px;font-size:16px;border:0;border-radius:8px;background:#2563eb;color:#fff;margin-top:12px}button.g{background:#16a34a}button.r{background:#dc2626}.ok{color:#16a34a}.bad{color:#dc2626}.ev{font-size:14px;border-bottom:1px solid #eee;padding:6px 0}.seg{margin:6px 0;display:flex;gap:6px;align-items:center}.seg input,.seg select{font-size:16px;padding:6px;border:1px solid #ccd;border-radius:8px}.day{border-top:1px solid #eee;padding:8px 0}.k{display:inline-block;min-width:54px;font-weight:700}.sw{display:flex;align-items:center;gap:10px;font-size:18px}.sw input{width:24px;height:24px}small{color:#666}`;
const page = (body) => `<!doctype html><html lang="ar" dir="rtl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>لوحة البوت</title><style>${CSS}</style></head><body><main>${body}</main></body></html>`;
function statusHtml() {
  const on = state.connection === 'open';
  const ev = events.length ? events.map((e) => `<div class="ev"><span class="k">${esc(e.kind)}</span> ${esc(e.msg)}<br><small>${esc(new Date(e.t).toLocaleString('ar-EG', { timeZone: 'Africa/Cairo' }))}</small></div>`).join('') : '<small>مفيش أحداث لسه</small>';
  const sj = jidByName(settings.source), tj = jidByName(settings.target);
  return `<p>الاتصال: <b class="${on ? 'ok' : 'bad'}">${on ? 'متصل ✔' : esc(state.connection)}</b> ${state.registered ? '' : '<span class="bad">(الرقم مش مربوط)</span>'}</p>
<p>جروب المصدر: ${sj ? '<span class="ok">لقيته ✔</span>' : '<span class="bad">مش موجود ✘</span>'} | الجروب الهدف: ${tj ? '<span class="ok">لقيته ✔</span>' : '<span class="bad">مش موجود ✘</span>'}</p>
<p>الوضع دلوقتي (بتوقيت القاهرة): <b>${{ both: 'رد + تحويل', reply: 'رد بس', off: 'متوقف (خارج الأوقات)' }[modeAt(Date.now())]}</b></p>
<p>عدد الرسائل اللي اتعالجت: ${state.handled}</p>${state.lastError ? `<p><small>آخر خطأ اتصال: ${esc(state.lastError)}</small></p>` : ''}
<h3>آخر ${events.length} حدث</h3>${ev}`;
}
function parseSchedule(b) {
  const sch = {};
  for (let d = 0; d < 7; d++) {
    sch[d] = [];
    for (let i = 0; i < 3; i++) {
      const f = b[`d${d}_${i}_from`], t = b[`d${d}_${i}_to`], m = b[`d${d}_${i}_mode`];
      if (/^\d{2}:\d{2}$/.test(f || '') && /^\d{2}:\d{2}$/.test(t || '') && (m === 'both' || m === 'reply')) sch[d].push({ from: f, to: t, mode: m });
    }
  }
  return sch;
}
const DAYS = [[6, 'السبت'], [0, 'الأحد'], [1, 'الاثنين'], [2, 'الثلاثاء'], [3, 'الأربعاء'], [4, 'الخميس'], [5, 'الجمعة']];
function scheduleHtml() {
  return DAYS.map(([d, name]) => {
    const segs = settings.schedule?.[d] || [];
    const rows = [0, 1, 2].map((i) => { const sg = segs[i] || {}; return `<div class="seg"><input type="time" name="d${d}_${i}_from" value="${esc(sg.from || '')}"> <span>إلى</span> <input type="time" name="d${d}_${i}_to" value="${esc(sg.to || '')}"> <select name="d${d}_${i}_mode"><option value="both" ${sg.mode !== 'reply' ? 'selected' : ''}>رد + تحويل</option><option value="reply" ${sg.mode === 'reply' ? 'selected' : ''}>رد بس</option></select></div>`; }).join('');
    return `<div class="day"><b>${name}</b>${rows}</div>`;
  }).join('');
}
async function adminRoute(req, res, u) {
  const html = (c, code = 200, extra = {}) => { res.writeHead(code, { 'Content-Type': 'text/html; charset=utf-8', ...extra }); res.end(c); };
  const redirect = (to, extra = {}) => { res.writeHead(303, { Location: to, ...extra }); res.end(); };
  const loginForm = (msg = '') => html(page(`<h1>لوحة تحكم البوت</h1><div class="card"><form method="post" action="/admin/login"><label>الباسورد</label><input type="password" name="pw" autofocus>${msg ? `<p class="bad">${esc(msg)}</p>` : ''}<button>دخول</button></form></div>`));
  if (u.pathname === '/admin/login' && req.method === 'POST') {
    const b = await readBody(req);
    if (b.pw === pw()) return redirect('/admin', { 'Set-Cookie': `sid=${sid()}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=2592000` });
    return loginForm('الباسورد غلط');
  }
  if (cookieOf(req).sid !== sid()) return loginForm();
  if (u.pathname === '/admin/logout') return redirect('/admin', { 'Set-Cookie': 'sid=; Path=/; Max-Age=0' });
  if (u.pathname === '/admin/state') return html(statusHtml());
  if (u.pathname === '/admin/save' && req.method === 'POST') {
    const b = await readBody(req);
    settings = { enabled: b.enabled === '1', source: (b.source || '').trim() || settings.source, target: (b.target || '').trim() || settings.target, keywords: lines(b.keywords), phrases: lines(b.phrases), label: b.label === '1', schedule: parseSchedule(b) };
    if (!settings.keywords.length) settings.keywords = DEFAULTS.keywords;
    if (!settings.phrases.length) settings.phrases = DEFAULTS.phrases;
    const s = JSON.stringify(settings); mem.set('settings', s); await store.set('settings', s);
    addEvent('إعدادات', 'اتحفظت');
    return redirect('/admin?saved=1');
  }
  if (u.pathname === '/admin/password' && req.method === 'POST') {
    const b = await readBody(req);
    if (!b.new || b.new.length < 6) return redirect('/admin?pwerr=1');
    mem.set('adminpw', b.new); await store.set('adminpw', b.new);
    return redirect('/admin', { 'Set-Cookie': `sid=${sid()}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=2592000` });
  }
  if (u.pathname === '/admin/test' && req.method === 'POST') {
    let msg;
    try { if (!sock?.user) throw new Error('البوت مش متصل'); const t = await resolveGroup(settings.target); if (!t) throw new Error(`الجروب "${settings.target}" مش موجود`); const r = await sock.sendMessage(t, { text: 'رسالة تجريبية من البوت ✅' }); if (r?.key?.id) sent.add(r.key.id); addEvent('اختبار', `اتبعتت إلى ${settings.target}`); msg = 'test=ok'; }
    catch (e) { addEvent('خطأ', 'اختبار: ' + e.message); msg = 'test=' + encodeURIComponent(e.message); }
    return redirect('/admin?' + msg);
  }
  const saved = u.searchParams.get('saved') ? '<p class="ok">✔ اتحفظت</p>' : '';
  const test = u.searchParams.get('test');
  const testMsg = test ? (test === 'ok' ? '<p class="ok">✔ الرسالة التجريبية اتبعتت</p>' : `<p class="bad">✘ ${esc(test)}</p>`) : '';
  return html(page(`<h1>لوحة تحكم البوت</h1>
<div class="card" id="st">${statusHtml()}</div>${testMsg}
<form class="card" method="post" action="/admin/save">${saved}
<label class="sw"><input type="checkbox" name="enabled" value="1" ${settings.enabled ? 'checked' : ''}> البوت شغال</label>
<label>اسم جروب المصدر</label><input type="text" name="source" value="${esc(settings.source)}">
<label>اسم الجروب الهدف</label><input type="text" name="target" value="${esc(settings.target)}">
<label>الكلمات المفتاحية (سطر لكل كلمة)</label><textarea name="keywords">${esc(settings.keywords.join('\n'))}</textarea>
<small>التشكيل والهمزات والحروف الكبيرة والمسافات مش فارقة.</small>
<label>جمل الردود (سطر لكل جملة)</label><textarea name="phrases">${esc(settings.phrases.join('\n'))}</textarea>
<h3>جدول التشغيل (بتوقيت القاهرة)</h3><small>خارج الأوقات المكتوبة: مفيش رد ولا تحويل. سيب الخانات فاضية لو مش عايز فترة.</small>${scheduleHtml()}
<label class="sw"><input type="checkbox" name="label" value="1" ${settings.label ? 'checked' : ''}> أضف اسم المرسل (سطر بعد التحويل)</label>
<button class="g">حفظ</button></form>
<form class="card" method="post" action="/admin/test"><b>اختبار التحويل</b><br><small>يبعت رسالة تجريبية على الجروب الهدف.</small><br><button>ابعت رسالة تجريبية</button></form>
<form class="card" method="post" action="/admin/password"><b>تغيير الباسورد</b>${u.searchParams.get('pwerr') ? '<p class="bad">6 حروف على الأقل</p>' : ''}<input type="text" name="new" placeholder="باسورد جديد"><button class="r">تغيير</button></form>
<p><a href="/admin/logout">خروج</a></p>
<script>setInterval(async()=>{try{const r=await fetch('/admin/state');if(r.ok)document.getElementById('st').innerHTML=await r.text()}catch(e){}},5000)</script>`));
}

http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x');
  const send = (code, body, type = 'text/plain; charset=utf-8') => { res.writeHead(code, { 'Content-Type': type }); res.end(body); };
  if (u.pathname === '/' || u.pathname === '/health') return send(200, 'ok ' + state.connection);
  if (u.pathname.startsWith('/admin')) return adminRoute(req, res, u);
  if (u.searchParams.get('t') !== ADMIN) return send(404, 'not found');
  if (u.pathname === '/status') return send(200, JSON.stringify({ ...state, qr: !!state.qr, store: store.kind, sock: !!sock?.user, user: sock?.user?.id }, null, 1), 'application/json');
  if (u.pathname === '/newcode') {
    if (state.registered) return send(200, 'already linked');
    try { state.pairingCode = await sock.requestPairingCode(PAIR_PHONE); return send(200, state.pairingCode); } catch (e) { return send(500, 'failed: ' + e.message); }
  }
  if (u.pathname === '/pair') return send(200, state.pairingCode || (state.registered ? 'already linked' : 'no code yet'));
  if (u.pathname === '/qr.png') { if (!state.qr) return send(404, 'no qr'); const b = await QRCode.toBuffer(state.qr, { width: 600, margin: 2 }); res.writeHead(200, { 'Content-Type': 'image/png' }); return res.end(b); }
  if (u.pathname === '/test') {
    try { const t = await resolveGroup(settings.target); if (!t) return send(404, 'target not found'); await sock.sendMessage(t, { text: 'bot test ✅' }); return send(200, 'sent'); } catch (e) { return send(500, e.message); }
  }
  send(404, 'not found');
}).listen(PORT, () => log('http on', PORT));

if (env.RENDER_EXTERNAL_URL) setInterval(() => { fetch(env.RENDER_EXTERNAL_URL + '/health').catch(() => {}); }, 8 * 60 * 1000); // keep Render free instance awake

process.on('unhandledRejection', (e) => log('unhandled', e?.message || e));
process.on('uncaughtException', (e) => log('uncaught', e?.message || e));
await start();
