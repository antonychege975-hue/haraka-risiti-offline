/* Haraka Risiti service worker: keeps the whole app on the phone so it opens and works with no internet.
   Change VERSION whenever you replace index.html so phones pick up the new copy. */
const VERSION = 'haraka-risiti-v24';
const SHELL = ['./', 'index.html', 'haraka-sync.js', 'manifest.json', 'icon.svg'];

self.addEventListener('install', e => {
  e.waitUntil(caches.open(VERSION).then(c => Promise.all(SHELL.map(u => c.add(new Request(u, { cache: 'reload' })).catch(() => {})))).then(() => self.skipWaiting()));
});
self.addEventListener('activate', e => {
  e.waitUntil(caches.keys().then(ks => Promise.all(ks.filter(k => k !== VERSION).map(k => caches.delete(k)))).then(() => self.clients.claim()));
});

const fromCache = req => caches.match(req, { ignoreSearch: true });
self.addEventListener('fetch', e => {
  const req = e.request; if (req.method !== 'GET') return;           // sync and AI calls always go straight to the network
  const u = new URL(req.url), fonts = /(^|\.)fonts\.(googleapis|gstatic)\.com$/.test(u.hostname);
  if (u.origin !== location.origin && !fonts) return;
  if (req.mode === 'navigate') {                                        // opening the app: fresh copy if the network answers fast, else the saved one
    e.respondWith(new Promise(resolve => {
      let done = false; const use = r => { if (!done && r) { done = true; resolve(r); } };
      const t = setTimeout(() => fromCache('index.html').then(h => use(h)), 2500);
      fetch(req).then(res => { clearTimeout(t); if (res && res.ok) { const cp = res.clone(); caches.open(VERSION).then(c => c.put('index.html', cp)); use(res); } else fromCache('index.html').then(h => use(h || res)); })
        .catch(() => { clearTimeout(t); fromCache('index.html').then(h => use(h || new Response('Offline', { status: 503 }))); });
    }));
    return;
  }
  e.respondWith(fromCache(req).then(hit => {                           // files and fonts: saved copy first, refreshed quietly in the background
    const net = fetch(req).then(res => { if (res && (res.ok || res.type === 'opaque')) { const cp = res.clone(); caches.open(VERSION).then(c => c.put(req, cp)); } return res; }).catch(() => hit);
    return hit || net;
  }));
});

self.addEventListener('notificationclick', e => {
  e.notification.close();
  e.waitUntil(self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then(cs => { for (const c of cs) { if ('focus' in c) return c.focus(); } return self.clients.openWindow('./'); }));
});
