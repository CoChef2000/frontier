// Liefert das heruntergeladene Spiel aus, wenn kein Internet da ist (angemeldet von src/app/offline.ts).
// Mit Internet kommt immer die neueste Datei von der Seite. Dateien außerhalb der Liste bleiben unberührt.
const BASE = self.registration.scope;
const STAND = `frangor-offline:${new URL(BASE).pathname}:stand`;
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (e) => e.waitUntil(self.clients.claim()));

/** bis dahin gilt die Verbindung als tot: nicht bei jeder Datei neu warten */
let deadUntil = 0;

/** Audio wird in Stücken verlangt (Safari spielt sonst nicht) */
async function part(req, hit) {
  const m = /^bytes=(\d*)-(\d*)$/.exec(req.headers.get('range') || '');
  if (!m || (!m[1] && !m[2])) return hit;
  const blob = await hit.blob();
  const from = m[1] ? Number(m[1]) : Math.max(0, blob.size - Number(m[2])), to = m[1] && m[2] ? Math.min(Number(m[2]), blob.size - 1) : blob.size - 1;
  if (from > to) return new Response(null, { status: 416, headers: { 'Content-Range': `bytes */${blob.size}` } });
  return new Response(blob.slice(from, to + 1), { status: 206, headers: { 'Content-Type': hit.headers.get('Content-Type') || '', 'Content-Length': String(to - from + 1), 'Content-Range': `bytes ${from}-${to}/${blob.size}`, 'Accept-Ranges': 'bytes' } });
}
async function answer(req, path) {
  const page = req.mode === 'navigate';
  const saved = async () => {
    const r = await (await caches.open(STAND)).match(`${BASE}offline-stand.json`);
    if (!r) return null;
    const hit = await (await caches.open((await r.json()).cache)).match(BASE + path);
    return hit ? part(req, hit) : null;
  };
  if (!navigator.onLine || (!page && Date.now() < deadUntil)) { const hit = await saved().catch(() => null); if (hit) return hit; }
  const net = fetch(req);
  net.catch(() => {});
  let late;
  try {
    const r = await Promise.race([net, new Promise((_, no) => { late = setTimeout(() => no(new Error('zu langsam')), page ? 5000 : 8000); })]);
    if (r.ok || r.type !== 'basic') return r;
    return (await saved().catch(() => null)) || r;
  } catch {
    const hit = await saved().catch(() => null);
    if (hit) { deadUntil = Date.now() + 20000; return hit; }
    return net;
  } finally { clearTimeout(late); }
}
self.addEventListener('fetch', (e) => {
  const u = new URL(e.request.url);
  if (e.request.method !== 'GET' || !u.href.startsWith(BASE)) return;
  const path = decodeURIComponent((u.origin + u.pathname).slice(BASE.length)) || 'index.html';
  if (path === 'offline.json' || path === 'sw.js') return;
  e.respondWith(answer(e.request, path));
});
