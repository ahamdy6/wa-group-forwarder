import fs from 'fs';
import path from 'path';
import crypto from 'crypto';

// Key/value persistence. Appwrite DB if configured (survives Render redeploys), else local files.
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function makeStore(env) {
  if (env.DATABASE_URL) return pgStore(env.DATABASE_URL);
  if (env.APPWRITE_KEY && env.APPWRITE_PROJECT) return appwriteStore(env);
  return fileStore(env.DATA_DIR || './data');
}

function fileStore(dir) {
  fs.mkdirSync(dir, { recursive: true });
  const f = (k) => path.join(dir, crypto.createHash('sha1').update(k).digest('hex') + '.json');
  return {
    kind: 'file',
    async loadAll() {
      const m = new Map();
      for (const n of fs.readdirSync(dir)) {
        if (!n.endsWith('.json')) continue;
        try { const o = JSON.parse(fs.readFileSync(path.join(dir, n), 'utf8')); m.set(o.k, o.v); } catch {}
      }
      return m;
    },
    async set(k, v) { fs.writeFileSync(f(k), JSON.stringify({ k, v })); },
    async del(k) { try { fs.unlinkSync(f(k)); } catch {} },
  };
}

function appwriteStore(env) {
  const base = (env.APPWRITE_ENDPOINT || 'https://cloud.appwrite.io/v1').replace(/\/$/, '');
  const db = env.APPWRITE_DB, coll = env.APPWRITE_COLL || 'wastate';
  const H = { 'Content-Type': 'application/json', 'X-Appwrite-Project': env.APPWRITE_PROJECT, 'X-Appwrite-Key': env.APPWRITE_KEY };
  const id = (k) => crypto.createHash('sha1').update(k).digest('hex').slice(0, 36);
  const url = `${base}/databases/${db}/collections/${coll}/documents`;
  async function call(method, u, body) {
    for (let i = 0; i < 5; i++) {
      try {
        const r = await fetch(u, { method, headers: H, body: body ? JSON.stringify(body) : undefined });
        if (r.status === 429 || r.status >= 500) { await sleep(500 * (i + 1)); continue; }
        const t = await r.text();
        return { status: r.status, json: t ? JSON.parse(t) : {} };
      } catch (e) { await sleep(500 * (i + 1)); }
    }
    throw new Error('appwrite unreachable');
  }
  let chain = Promise.resolve();
  const enqueue = (fn) => (chain = chain.then(fn).catch((e) => console.error('store error', e.message)));
  return {
    kind: 'appwrite',
    async loadAll() {
      const m = new Map();
      let cursor = null;
      for (;;) {
        const q = [JSON.stringify({ method: 'limit', values: [100] })];
        if (cursor) q.push(JSON.stringify({ method: 'cursorAfter', values: [cursor] }));
        const qs = q.map((x) => 'queries[]=' + encodeURIComponent(x)).join('&');
        const r = await call('GET', `${url}?${qs}`);
        if (r.status !== 200) throw new Error('appwrite list failed ' + r.status + ' ' + JSON.stringify(r.json));
        const docs = r.json.documents || [];
        for (const d of docs) m.set(d.k, d.v);
        if (docs.length < 100) break;
        cursor = docs[docs.length - 1].$id;
      }
      return m;
    },
    set(k, v) {
      return enqueue(async () => {
        const data = { k, v };
        let r = await call('PATCH', `${url}/${id(k)}`, { data });
        if (r.status === 404) r = await call('POST', url, { documentId: id(k), data });
        if (r.status >= 300) throw new Error(`set ${k} ${r.status} ${JSON.stringify(r.json)}`);
      });
    },
    del(k) { return enqueue(async () => { await call('DELETE', `${url}/${id(k)}`); }); },
  };
}

function pgStore(url) {
  let pool;
  const get = async () => {
    if (pool) return pool;
    const { default: pg } = await import('pg');
    pool = new pg.Pool({ connectionString: url, ssl: { rejectUnauthorized: false }, max: 3 });
    pool.on('error', (e) => console.error('pg pool error', e.message));
    await pool.query('CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)');
    return pool;
  };
  let chain = Promise.resolve();
  const enqueue = (fn) => (chain = chain.then(fn).catch((e) => console.error('store error', e.message)));
  return {
    kind: 'postgres',
    async loadAll() {
      const p = await get();
      const r = await p.query('SELECT k, v FROM kv');
      return new Map(r.rows.map((x) => [x.k, x.v]));
    },
    set(k, v) { return enqueue(async () => { const p = await get(); await p.query('INSERT INTO kv(k,v) VALUES($1,$2) ON CONFLICT (k) DO UPDATE SET v=EXCLUDED.v', [k, v]); }); },
    del(k) { return enqueue(async () => { const p = await get(); await p.query('DELETE FROM kv WHERE k=$1', [k]); }); },
  };
}
