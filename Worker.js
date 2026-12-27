// Haraka Risiti Worker (haraka-risiti-offline)
//
//   D1 sync      POST /api/sync/push                         phone -> cloud (changed records only)
//                GET  /api/sync/pull?shop_id=..&since=..     cloud -> phone (only records stored after `since`)
//   Legacy sync  POST /sync                                  uses Durable Object if SHOP binding exists, else D1
//   AI proxy     POST /                                      { prompt, images } -> { text }
//   Health       GET  /                                      shows what is switched on (no secrets)

const TABLES = ['products', 'receipts', 'debts'];
const SHOP_RE = /^[A-Za-z0-9_-]{16,64}$/;
const ID_RE = /^[A-Za-z0-9_.:-]{1,64}$/;
const SINCE_RE = /^[0-9TZ:.\-]{0,32}$/;
const MAX_PUSH = 200;
const MAX_DATA = 64 * 1024;
const MAX_SYNC_BODY = 1_000_000;
const ROWS_PER_STMT = 16;
const PULL_DEFAULT = 500;
const PULL_MAX = 1000;
const TOMBSTONE_DAYS = 180;

const MAX_IMAGES = 3;
const MAX_IMG_B64 = 3_500_000;
const MAX_PROMPT = 6000;
const MAX_BODY = 12_000_000;
const AI_TIMEOUT_MS = 45_000;
const DEFAULT_MODEL = 'claude-sonnet-5-5';
const B64 = /^[A-Za-z0-9+/]+={0,2}$/;

function mediaType(b64) {
  if (b64.startsWith('/9j/')) return 'image/jpeg';
  if (b64.startsWith('iVBORw0KGgo')) return 'image/png';
  if (b64.startsWith('UklGR')) return 'image/webp';
  if (b64.startsWith('R0lGOD')) return 'image/gif';
  return '';
}

let lastMs = 0;
let seq = 0;
function stamp() {
  let ms = Date.now();
  if (ms < lastMs) ms = lastMs;
  if (ms === lastMs) {
    seq++;
    if (seq > 999) {
      ms++;
      seq = 0;
      lastMs = ms;
    }
  } else {
    seq = 0;
    lastMs = ms;
  }
  return new Date(ms).toISOString().replace('Z', String(seq).padStart(3, '0') + 'Z');
}

export default {
  async fetch(req, env, ctx) {
    const url = new URL(req.url);
    const origin = req.headers.get('Origin') || '';
    const list = String(env.ALLOWED_ORIGINS || env.ALLOWED_ORIGIN || '')
      .split(',')
      .map(s => s.trim())
      .filter(Boolean);
    const open = !list.length || list.includes('*');
    const okOrigin = open || !origin || list.includes(origin);

    const cors = {
      'Access-Control-Allow-Origin': open ? '*' : (list.includes(origin) ? origin : list[0]),
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
      'Access-Control-Allow-Headers': 'content-type',
      'Access-Control-Max-Age': '86400',
      'Vary': 'Origin',
    };

    const json = (o, status = 200) =>
      new Response(JSON.stringify(o), {
        status,
        headers: { ...cors, 'content-type': 'application/json', 'cache-control': 'no-store' },
      });

    if (req.method === 'OPTIONS') {
      return okOrigin
        ? new Response(null, { status: 204, headers: cors })
        : new Response(null, { status: 403, headers: cors });
    }

    /* ---------------- D1 sync ---------------- */
    if (url.pathname === '/api/sync/pull' && req.method === 'GET') {
      if (!okOrigin) return json({ error: 'Origin not allowed' }, 403);
      return pull(url, env, json);
    }

    if (url.pathname === '/api/sync/push' && req.method === 'POST') {
      if (!okOrigin) return json({ error: 'Origin not allowed' }, 403);
      return push(req, env, json);
    }

    if (req.method === 'GET') {
      return json({
        app: 'haraka-risiti-worker',
        ok: true,
        ai: !!env.ANTHROPIC_API_KEY,
        sync: !!(env.DB || env.SHOP),
      });
    }

    if (req.method !== 'POST') return json({ error: 'POST only' }, 405);
    if (!okOrigin) return json({ error: 'Origin not allowed' }, 403);
    if (Number(req.headers.get('content-length') || 0) > MAX_BODY) {
      return json({ error: 'Request too large' }, 413);
    }

    /* ---------------- Legacy /sync (Durable Object or D1 fallback) ---------------- */
    if (url.pathname === '/sync') {
      let b;
      try {
        b = await req.json();
      } catch {
        return json({ error: 'Bad JSON' }, 400);
      }

      const code = String(b.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
      if (code.length < 12) return json({ error: 'Bad sync code' }, 400);

      const hash = [
        ...new Uint8Array(
          await crypto.subtle.digest('SHA-256', new TextEncoder().encode('haraka:' + code))
        ),
      ]
        .map(x => x.toString(16).padStart(2, '0'))
        .join('');

      if (env.SHOP) {
        const stub = env.SHOP.get(env.SHOP.idFromName(hash));
        const r = await stub.fetch('https://shop/sync', {
          method: 'POST',
          body: JSON.stringify({ since: b.since, changes: b.changes }),
        });
        return new Response(await r.text(), {
          status: r.status,
          headers: { ...cors, 'content-type': 'application/json' },
        });
      }

      if (!env.DB) return json({ error: 'Sync is not set up on this Worker' }, 501);

      let sinceIso = '';
      if (typeof b.since === 'string' && SINCE_RE.test(b.since) && b.since.includes('T')) {
        sinceIso = b.since;
      } else if (Number(b.since) > 1e12) {
        sinceIso = new Date(Number(b.since)).toISOString();
      }

      const changes = Array.isArray(b.changes) ? b.changes : [];
      const byTable = { products: [], receipts: [], debts: [] };

      for (const c of changes) {
        if (!c || typeof c.k !== 'string') continue;
        const ts = new Date(Number(c.u) || Date.now()).toISOString();
        const row = {
          id: c.k.slice(0, 64),
          data: c.v ?? {},
          is_deleted: c.d ? 1 : 0,
          client_updated_at: ts,
        };
        if (c.k.startsWith('rc:')) byTable.receipts.push(row);
        else if (/^(?:pu|qi|wi):/.test(c.k)) byTable.products.push(row);
        else if (/^(?:qc|wc|rp):/.test(c.k)) byTable.debts.push(row);
      }

      if (byTable.products.length || byTable.receipts.length || byTable.debts.length) {
        const pushReq = new Request('https://local/api/sync/push', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ shop_id: hash, records: byTable }),
        });
        const pushRes = await push(pushReq, env, json);
        if (!pushRes.ok) return pushRes;
      }

      const pullUrl = new URL('https://local/api/sync/pull');
      pullUrl.searchParams.set('shop_id', hash);
      if (sinceIso) pullUrl.searchParams.set('since', sinceIso);

      const pullRes = await pull(pullUrl, env, json);
      const pulled = await pullRes.json().catch(() => ({}));
      const recs = [];

      for (const list of Object.values(pulled.records || {})) {
        for (const r of list) {
          recs.push({
            k: r.id,
            u: Date.parse(r.client_updated_at || r.updated_at) || Date.now(),
            d: r.is_deleted ? 1 : 0,
            v: r.data,
          });
        }
      }

      return json({
        rev: Date.parse(pulled.cursor || '') || Date.now(),
        recs,
        rej: [],
        more: Boolean(pulled.has_more),
      });
    }

    /* ---------------- AI proxy ---------------- */
    if (!env.ANTHROPIC_API_KEY) return json({ error: 'Server not configured' }, 500);
    let body;
    try {
      body = await req.json();
    } catch {
      return json({ error: 'Bad JSON' }, 400);
    }

    const prompt = typeof body.prompt === 'string' ? body.prompt.slice(0, MAX_PROMPT) : '';
    if (!prompt.trim()) return json({ error: 'Missing prompt' }, 400);

    const images = Array.isArray(body.images) ? body.images.slice(0, MAX_IMAGES) : [];
    const content = [];
    for (const data of images) {
      if (typeof data !== 'string' || !data) return json({ error: 'Bad image' }, 400);
      if (data.length > MAX_IMG_B64) return json({ error: 'Image too large' }, 413);
      const mt = B64.test(data) ? mediaType(data) : '';
      if (!mt) return json({ error: 'Bad image' }, 400);
      content.push({ type: 'image', source: { type: 'base64', media_type: mt, data } });
    }
    content.push({ type: 'text', text: prompt });

    let r;
    try {
      r = await fetch('https://api.anthropic.com/v1/messages', {
        method: 'POST',
        headers: {
          'x-api-key': env.ANTHROPIC_API_KEY,
          'anthropic-version': '2023-06-01',
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          model: env.MODEL || DEFAULT_MODEL,
          max_tokens: 1500,
          messages: [{ role: 'user', content }],
        }),
        signal: AbortSignal.timeout(AI_TIMEOUT_MS),
      });
    } catch {
      return json({ error: 'AI request timed out' }, 504);
    }

    if (r.status === 429) return json({ error: 'Rate limited' }, 429);
    if (!r.ok) return json({ error: 'AI request failed' }, 502);

    let out;
    try {
      out = await r.json();
    } catch {
      return json({ error: 'AI request failed' }, 502);
    }

    return json({
      text: (out.content || [])
        .filter(b => b.type === 'text')
        .map(b => b.text)
        .join(''),
    });
  },

  async scheduled(event, env, ctx) {
    if (!env.DB) return;
    const cutoff = new Date(Date.now() - TOMBSTONE_DAYS * 864e5).toISOString();
    await env.DB.batch(
      TABLES.map(t =>
        env.DB.prepare(`DELETE FROM ${t} WHERE is_deleted = 1 AND updated_at < ?`).bind(cutoff)
      )
    );
  },
};

/* ---------------- PUSH ---------------- */
async function push(req, env, json) {
  if (!env.DB) return json({ error: 'D1 is not connected (binding DB)' }, 501);
  if (Number(req.headers.get('content-length') || 0) > MAX_SYNC_BODY) {
    return json({ error: 'Request too large' }, 413);
  }

  let b;
  try {
    b = await req.json();
  } catch {
    return json({ error: 'Bad JSON' }, 400);
  }

  const shop = String((b && b.shop_id) || '');
  if (!SHOP_RE.test(shop)) {
    return json({ error: 'Bad shop_id (16 to 64 letters, digits, - or _)' }, 400);
  }

  const recs = b.records && typeof b.records === 'object' ? b.records : null;
  if (!recs) return json({ error: 'Missing records' }, 400);

  const now = Date.now();
  const maxClient = new Date(now + 5 * 60_000).toISOString();
  const byTable = {};
  let total = 0;

  for (const t of Object.keys(recs)) {
    if (!TABLES.includes(t)) return json({ error: 'Unknown table: ' + t }, 400);
    if (!Array.isArray(recs[t])) return json({ error: 'records.' + t + ' must be a list' }, 400);

    const keep = new Map();
    for (const r of recs[t]) {
      if (!r || typeof r.id !== 'string' || !ID_RE.test(r.id)) {
        return json({ error: 'Bad id in ' + t }, 400);
      }
      if (r.shop_id != null && String(r.shop_id) !== shop) {
        return json({ error: 'shop_id of ' + r.id + ' does not match' }, 400);
      }

      const ts = new Date(r.client_updated_at != null ? r.client_updated_at : r.updated_at);
      if (isNaN(ts)) return json({ error: 'Bad client_updated_at for ' + r.id }, 400);

      let cu = ts.toISOString();
      if (cu > maxClient) cu = maxClient;

      let obj = r.data;
      if (typeof obj === 'string') {
        try {
          obj = JSON.parse(obj);
        } catch {
          obj = null;
        }
      }

      const data = JSON.stringify(obj && typeof obj === 'object' ? obj : {});
      if (data.length > MAX_DATA) return json({ error: 'Record too big: ' + r.id }, 413);

      const row = { id: r.id, data, del: r.is_deleted ? 1 : 0, cu };
      const prev = keep.get(r.id);
      if (!prev || row.cu > prev.cu) keep.set(r.id, row);
    }

    byTable[t] = [...keep.values()];
    total += byTable[t].length;
  }

  if (total > MAX_PUSH) {
    return json({ error: 'Too many records. Send ' + MAX_PUSH + ' or fewer at a time.' }, 413);
  }
  if (!total) return json({ ok: true, accepted: 0, server_time: stamp() });

  const stmts = [];
  for (const t of TABLES) {
    const rows = byTable[t];
    if (!rows || !rows.length) continue;

    for (let i = 0; i < rows.length; i += ROWS_PER_STMT) {
      const chunk = rows.slice(i, i + ROWS_PER_STMT);
      const args = [];
      chunk.forEach(r => args.push(shop, r.id, r.data, r.del, r.cu, stamp()));

      stmts.push(
        env.DB.prepare(
          `INSERT INTO ${t} (shop_id, id, data, is_deleted, client_updated_at, updated_at) VALUES ${chunk
            .map(() => '(?,?,?,?,?,?)')
            .join(',')} ` +
            `ON CONFLICT(shop_id, id) DO UPDATE SET data = excluded.data, is_deleted = excluded.is_deleted, ` +
            `client_updated_at = excluded.client_updated_at, updated_at = excluded.updated_at ` +
            `WHERE excluded.client_updated_at > ${t}.client_updated_at`
        ).bind(...args)
      );
    }
  }

  try {
    await env.DB.batch(stmts);
  } catch (e) {
    console.error('D1 push failed:', e && e.message);
    if (/ON CONFLICT/i.test(String(e && e.message))) {
      return json(
        { error: 'Database error: add a unique index on (shop_id, id) for each table.' },
        500
      );
    }
    return json({ error: 'Database error. Try again.' }, 500);
  }

  return json({ ok: true, accepted: total, server_time: stamp() });
}

/* ---------------- PULL ---------------- */
async function pull(url, env, json) {
  if (!env.DB) return json({ error: 'D1 is not connected (binding DB)' }, 501);

  const shop = url.searchParams.get('shop_id') || '';
  if (!SHOP_RE.test(shop)) return json({ error: 'Bad shop_id' }, 400);

  const since = url.searchParams.get('since') || '';
  if (!SINCE_RE.test(since)) return json({ error: 'Bad since' }, 400);

  const limit = Math.max(
    1,
    Math.min(PULL_MAX, parseInt(url.searchParams.get('limit') || PULL_DEFAULT, 10) || PULL_DEFAULT)
  );

  let res;
  try {
    res = await env.DB.batch(
      TABLES.map(t =>
        env.DB.prepare(
          `SELECT id, data, is_deleted, client_updated_at, updated_at FROM ${t} WHERE shop_id = ? AND updated_at > ? ORDER BY updated_at LIMIT ?`
        ).bind(shop, since, limit)
      )
    );
  } catch {
    return json({ error: 'Database error. Try again.' }, 500);
  }

  const records = {};
  let maxAll = '';
  let minFull = '';
  let anyFull = false;

  TABLES.forEach((t, i) => {
    const rows = (res[i] && res[i].results) || [];
    records[t] = rows.map(r => {
      let d = {};
      try {
        d = JSON.parse(r.data);
      } catch {}
      return {
        id: r.id,
        shop_id: shop,
        data: d,
        is_deleted: r.is_deleted ? 1 : 0,
        client_updated_at: r.client_updated_at,
        updated_at: r.updated_at,
      };
    });

    if (rows.length) {
      const last = rows[rows.length - 1].updated_at;
      if (last > maxAll) maxAll = last;
      if (rows.length >= limit) {
        anyFull = true;
        if (!minFull || last < minFull) minFull = last;
      }
    }
  });

  const cursor = anyFull ? minFull : maxAll || since;
  return json({ records, cursor, has_more: anyFull });
}

/* ---------------- Optional Durable Object class ---------------- */
const KEY = /^(?:(?:rc|pu|qi|wi|qc|wc|rp|ph):[A-Za-z0-9._-]{1,64}|shop|ctr)$/;
const MAX_ROW = 400_000;
const MAX_PHOTO = 90_000;
const MAX_ROWS = 40_000;
const MAX_CHANGES = 300;
const MAX_REPLY = 700_000;

export class Shop {
  constructor(state) {
    this.state = state;
    this.sql = state.storage.sql;
    this.sql.exec(
      'CREATE TABLE IF NOT EXISTS rec (k TEXT PRIMARY KEY, u INTEGER NOT NULL, s INTEGER NOT NULL, d INTEGER NOT NULL DEFAULT 0, v TEXT)'
    );
    this.sql.exec('CREATE INDEX IF NOT EXISTS rec_s ON rec(s)');
    this.sql.exec('CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, n INTEGER NOT NULL)');
    this.sql.exec("INSERT OR IGNORE INTO meta (k, n) VALUES ('rev', 0)");
  }

  async fetch(req) {
    const body = await req.json();
    const since = Math.max(0, Number(body.since) || 0);
    const changes = Array.isArray(body.changes) ? body.changes.slice(0, MAX_CHANGES) : [];
    const rej = [];
    const rowOf = r => ({
      k: r.k,
      u: r.u,
      s: r.s,
      d: r.d,
      v: r.v == null ? null : JSON.parse(r.v),
    });

    this.state.storage.transactionSync(() => {
      let rev = this.sql.exec("SELECT n FROM meta WHERE k='rev'").one().n;
      let count = this.sql.exec('SELECT COUNT(*) AS c FROM rec').one().c;

      for (const c of changes) {
        if (!c || typeof c.k !== 'string' || !KEY.test(c.k)) continue;
        const u = Math.floor(Number(c.u));
        if (!(u > 0)) continue;
        const d = c.d ? 1 : 0;
        const v = d ? null : JSON.stringify(c.v === undefined ? null : c.v);
        if (v && v.length > (c.k.startsWith('ph:') ? MAX_PHOTO : MAX_ROW)) continue;

        const old = [...this.sql.exec('SELECT k, u, s, d, v FROM rec WHERE k = ?', c.k)][0];
        if (old && old.u >= u) {
          rej.push(rowOf(old));
          continue;
        }
        if (!old) {
          if (count >= MAX_ROWS) continue;
          count++;
        }
        rev++;
        this.sql.exec(
          'INSERT INTO rec (k, u, s, d, v) VALUES (?, ?, ?, ?, ?) ON CONFLICT(k) DO UPDATE SET u = excluded.u, s = excluded.s, d = excluded.d, v = excluded.v',
          c.k,
          u,
          rev,
          d,
          v
        );
      }

      this.sql.exec("UPDATE meta SET n = ? WHERE k='rev'", rev);
    });

    const rev = this.sql.exec("SELECT n FROM meta WHERE k='rev'").one().n;
    const recs = [];
    let size = 0;
    let more = false;

    for (const r of this.sql.exec('SELECT k, u, s, d, v FROM rec WHERE s > ? ORDER BY s LIMIT 400', since)) {
      size += (r.v ? r.v.length : 0) + 60;
      if (size > MAX_REPLY && recs.length) {
        more = true;
        break;
      }
      recs.push(rowOf(r));
    }

    if (!more && recs.length === 400) more = true;
    return new Response(JSON.stringify({ rev, recs, rej, more }), {
      headers: { 'content-type': 'application/json' },
    });
  }
}
