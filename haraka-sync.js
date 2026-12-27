/*  haraka-sync.js: offline-first sync for Haraka Risiti  (works with the haraka-risiti-offline Worker + D1)
 *
 *  What it does
 *   - Your app saves to its own IndexedDB as usual. After each save/delete you call sync.queue() / sync.remove().
 *   - Those changes wait in a small outbox (its own IndexedDB database, so they survive closing the app or a dead battery).
 *   - Whenever the phone is online it sends the waiting changes in batches, then asks the cloud for anything newer
 *     from your other phones. It starts by itself when the app opens, when the connection comes back, when you return
 *     to the app, a few seconds after you save something, and every few minutes while the app is open.
 *   - sync.syncNow() runs it right now (for a "Sync now" button).
 *
 *  Quick start
 *    <script src="haraka-sync.js"></script>
 *    const sync = HarakaSync.create({
 *      apiBase: 'https://haraka-risiti-offline.antonychege975.workers.dev',
 *      tables: ['products', 'receipts', 'debts'],
 *      applyRemote: async (table, rec) => {            // write what came from the cloud into YOUR IndexedDB
 *        if (rec.is_deleted) await myDb.delete(table, rec.id);
 *        else await myDb.put(table, { ...rec.data, id: rec.id, client_updated_at: rec.client_updated_at });
 *      },
 *      onStatus: s => showStatus(s)                    // { state: 'idle'|'syncing'|'offline'|'error', pending, lastSync, error }
 *    });
 *    await myDb.put('receipts', receipt);  sync.queue('receipts', receipt);   // receipt must have an id
 *    await myDb.delete('receipts', id);    sync.remove('receipts', id);
 *    syncButton.onclick = () => sync.syncNow();
 *    Optional listAll: async table => [...all records of that table in your IndexedDB]. If you give it, records that were
 *    already on the phone before you added sync are uploaded once automatically (and again when you link another shop code).
 *
 *  Linking phones: every phone of one shop must use the same shop id. sync.getShopId() shows it,
 *  sync.setShopId(code) uses a code from another phone (then it pulls everything down). It is a long random code
 *  and acts as the shop's key, so share it only with your own phones.
 */
(function (root) {
  'use strict';
  const DB_NAME = 'haraka-sync-v1', PUSH_CHUNK = 100, PULL_LIMIT = 500, REQ_TIMEOUT = 20000;
  const nowISO = () => new Date().toISOString();
  const key = (t, id) => t + ':' + id;

  /* ---- tiny promise wrapper around IndexedDB ---- */
  function openDb() {
    return new Promise((res, rej) => {
      const r = indexedDB.open(DB_NAME, 1);
      r.onupgradeneeded = () => { const d = r.result; d.createObjectStore('outbox', { keyPath: 'k' }); d.createObjectStore('meta', { keyPath: 'key' }); };
      r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error);
    });
  }
  const req = r => new Promise((res, rej) => { r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error); });

  function randomShopId() {
    const abc = 'abcdefghjkmnpqrstuvwxyz23456789', a = new Uint8Array(24); crypto.getRandomValues(a);
    return 'hrk-' + Array.from(a, x => abc[x % abc.length]).join('');
  }

  function create(opts) {
    const o = Object.assign({
      apiBase: '', tables: ['products', 'receipts', 'debts'], shopId: '',
      listAll: null,                // optional async (table) => [records]   all records already on this phone: uploaded once so old data joins the cloud
      applyRemote: null,            // async (table, rec) => void     rec = { id, shop_id, data, is_deleted, client_updated_at, updated_at }
      getLocalUpdatedAt: null,      // optional async (table, id) => ISO string | null   (skips remote copies older than yours)
      onStatus: null, autoSync: true, debounceMs: 2500, pullEveryMs: 5 * 60 * 1000, minGapMs: 30 * 1000
    }, opts || {});
    o.apiBase = String(o.apiBase || '').replace(/\/+$/, '');
    if (!o.apiBase) throw new Error('HarakaSync: apiBase is required');

    let dbp = null, running = null, timer = null, retryTimer = null, failures = 0, lastSync = null, lastRun = 0, lastError = '';
    const db = () => dbp || (dbp = openDb());
    const getMeta = async k => { const d = await db(); const r = await req(d.transaction('meta').objectStore('meta').get(k)); return r ? r.value : undefined; };
    const setMeta = async (k, v) => { const d = await db(); await req(d.transaction('meta', 'readwrite').objectStore('meta').put({ key: k, value: v })); };
    const outboxAll = async () => { const d = await db(); return req(d.transaction('outbox').objectStore('outbox').getAll()); };
    const pendingCount = async () => { const d = await db(); return req(d.transaction('outbox').objectStore('outbox').count()); };

    const status = async (state, extra) => {
      const s = Object.assign({ state, pending: await pendingCount().catch(() => 0), lastSync, error: state === 'error' ? lastError : '' }, extra || {});
      if (typeof o.onStatus === 'function') { try { o.onStatus(s); } catch (e) {} }
      return s;
    };

    /* ---- shop id ---- */
    async function getShopId() {
      if (o.shopId) return o.shopId;
      let id = await getMeta('shopId'); if (!id) { id = randomShopId(); await setMeta('shopId', id); }
      return (o.shopId = id);
    }
    async function setShopId(code) {
      code = String(code || '').trim(); if (!/^[A-Za-z0-9_-]{16,64}$/.test(code)) throw new Error('That shop code does not look right.');
      if (running) { try { await running; } catch (e) {} }        // let a sync that is already running finish under the old code
      o.shopId = code; await setMeta('shopId', code); await setMeta('cursor', '');
      await queueAll();                                           // this phone's own records join the shop too
      await status('idle');
      return syncNow();                                           // start from the beginning: pull everything for this shop
    }

    /* ---- the outbox: newest version of each changed record ---- */
    async function put(table, rec, deleted, atISO) {
      if (!o.tables.includes(table)) throw new Error('HarakaSync: unknown table ' + table);
      if (!rec || rec.id == null || rec.id === '') throw new Error('HarakaSync: every record needs an id');
      const id = String(rec.id), d = await db(), st = d.transaction('outbox', 'readwrite').objectStore('outbox'), prev = await req(st.get(key(table, id)));
      const data = deleted ? {} : Object.assign({}, rec);
      const entry = { k: key(table, id), table, id, updated_at: atISO || nowISO(), is_deleted: deleted ? 1 : 0, data, v: (prev ? prev.v : 0) + 1 };
      await req(st.put(entry));
      status(navigator.onLine ? 'idle' : 'offline');
      if (o.autoSync) schedule(o.debounceMs);
      return entry;
    }
    const queue = (table, rec) => put(table, rec, false);
    const remove = (table, id) => put(table, { id }, true);

    /* put everything that is already on this phone into the outbox (needs the listAll option) */
    async function queueAll() {
      if (typeof o.listAll !== 'function') return 0;
      let n = 0;
      for (const t of o.tables) {
        for (const rec of (await o.listAll(t)) || []) {
          if (!rec || rec.id == null || rec.id === '') continue;
          const ms = Date.parse(rec.client_updated_at || rec.updated_at);                 // keep the record's own edit time if it has one, so old data never beats newer edits
          await put(t, rec, false, isNaN(ms) ? nowISO() : new Date(ms).toISOString()); n++;
        }
      }
      return n;
    }

    /* ---- network ---- */
    async function call(path, init) {
      const ac = new AbortController(), to = setTimeout(() => ac.abort(), REQ_TIMEOUT);
      try {
        const r = await fetch(o.apiBase + path, Object.assign({ signal: ac.signal }, init));
        let j = null; try { j = await r.json(); } catch (e) {}
        if (!r.ok) { const e = new Error((j && j.error) || ('Server said ' + r.status)); e.status = r.status; throw e; }
        return j;
      } finally { clearTimeout(to); }
    }

    async function pushAll(shop) {
      let pushed = 0;
      for (;;) {
        const all = (await outboxAll()).sort((a, b) => (a.updated_at < b.updated_at ? -1 : 1)).slice(0, PUSH_CHUNK);
        if (!all.length) return pushed;
        const records = {}; all.forEach(e => { (records[e.table] = records[e.table] || []).push({ id: e.id, shop_id: shop, client_updated_at: e.updated_at, is_deleted: e.is_deleted, data: e.data }); });
        await call('/api/sync/push', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ shop_id: shop, records }) });
        /* clear what was sent, but keep an entry if you changed that record again while the request was travelling */
        const d = await db(), st = d.transaction('outbox', 'readwrite').objectStore('outbox');
        for (const e of all) { const cur = await req(st.get(e.k)); if (cur && cur.v === e.v) st.delete(e.k); }
        await new Promise((res, rej) => { st.transaction.oncomplete = res; st.transaction.onerror = () => rej(st.transaction.error); });
        pushed += all.length;
      }
    }

    async function pullAll(shop) {
      let pulled = 0, cursor = (await getMeta('cursor')) || '';
      for (let page = 0; page < 200; page++) {
        const j = await call('/api/sync/pull?shop_id=' + encodeURIComponent(shop) + '&since=' + encodeURIComponent(cursor) + '&limit=' + PULL_LIMIT);
        const pending = new Map((await outboxAll()).map(e => [e.k, e]));
        for (const t of o.tables) {
          for (const rec of (j.records && j.records[t]) || []) {
            const mine = pending.get(key(t, rec.id));
            if (mine && mine.updated_at >= rec.client_updated_at) continue;          // you have a newer edit waiting to be sent
            if (o.getLocalUpdatedAt) { const lu = await o.getLocalUpdatedAt(t, rec.id); if (lu && lu >= rec.client_updated_at) continue; }
            if (o.applyRemote) await o.applyRemote(t, rec);
            pulled++;
          }
        }
        cursor = j.cursor || cursor; await setMeta('cursor', cursor);        // saved after the records are applied
        if (!j.has_more) break;
      }
      return pulled;
    }

    /* ---- one sync run at a time ---- */
    function syncNow() {
      if (running) return running;
      const p = runOnce(); running = p;
      const clear = () => { if (running === p) running = null; };
      p.then(clear, clear);                                       // always release the lock, even after an error
      return p;
    }
    async function runOnce() {
      if (!navigator.onLine) return status('offline', { offline: true });
      await status('syncing');
      try {
        const shop = await getShopId(), pushed = await pushAll(shop), pulled = await pullAll(shop);
        failures = 0; lastError = ''; lastSync = nowISO(); lastRun = Date.now(); await setMeta('lastSync', lastSync);
        return await status('idle', { pushed, pulled });
      } catch (e) {
        failures++; lastError = e && e.name === 'AbortError' ? 'The server took too long.' : ((e && e.message) || 'Sync failed'); lastRun = Date.now();
        if (o.autoSync && navigator.onLine) { clearTimeout(retryTimer); retryTimer = setTimeout(syncNow, Math.min(5 * 60000, 5000 * Math.pow(2, failures - 1))); }
        return await status(navigator.onLine ? 'error' : 'offline', { failed: true });
      }
    }
    function schedule(ms) { clearTimeout(timer); timer = setTimeout(() => { if (navigator.onLine) syncNow(); }, ms); }

    /* ---- automatic triggers ---- */
    if (o.autoSync && typeof window !== 'undefined') {
      window.addEventListener('online', () => { syncNow(); });
      window.addEventListener('offline', () => { status('offline'); });
      document.addEventListener('visibilitychange', () => { if (!document.hidden && navigator.onLine && Date.now() - lastRun > o.minGapMs) syncNow(); });
      setInterval(() => { if (!document.hidden && navigator.onLine && Date.now() - lastRun > o.pullEveryMs - 1000) syncNow(); }, 60 * 1000);
      getMeta('lastSync').then(async v => {
        lastSync = v || null;
        if (typeof o.listAll === 'function' && !(await getMeta('seeded'))) { await queueAll(); await setMeta('seeded', 1); }   // first run: upload what is already here
        if (navigator.onLine) schedule(800); else status('offline');
      }).catch(() => {});
    }

    return { queue, remove, syncNow, getShopId, setShopId, queueAll, pending: pendingCount, status: () => status(navigator.onLine ? 'idle' : 'offline'), _outbox: outboxAll };
  }

  root.HarakaSync = { create };
})(typeof window !== 'undefined' ? window : self);
