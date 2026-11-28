// Service worker: показывает push-уведомления, когда страница закрыта или телефон заблокирован,
// а тап по уведомлению открывает интерфейс на нужной вкладке.
self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (e) => e.waitUntil((async () => {
  for (const k of await caches.keys()) if (k !== SHELL) await caches.delete(k);
  await self.clients.claim();
})()));

// Сама страница: если копия есть, открываем её сразу и в фоне сверяем с сервером. На мобильной сети
// это экономит секунды на каждом открытии. Устаревшую копию страница заметит по версии с сервера,
// сама скачает новую (fetch с cache: "no-cache" идёт в сеть) и перезагрузится.
// Перезагрузка вручную и первое открытие — из сети, а без связи — из копии.
// xterm: адрес с ?v=версия, файл под ним не меняется — берём из кэша, в сеть только за новой версией.
// API и WebSocket сюда не попадают.
const SHELL = "webui-shell-v2";
const WAIT_MS = 4000;
async function fromNetwork(cache, key, saved) {
  const ctl = new AbortController();
  // нет копии — ждём сеть сколько потребуется; есть — не дольше WAIT_MS
  const timer = saved ? setTimeout(() => ctl.abort(), WAIT_MS) : 0;
  try {
    const r = await fetch(key, { signal: ctl.signal, cache: "no-cache", credentials: "same-origin" });
    if (r.ok) await cache.put(key, r.clone());
    return r;
  } catch (err) {
    if (saved) return saved;
    throw err;
  } finally {
    clearTimeout(timer);
  }
}
self.addEventListener("fetch", (e) => {
  const url = new URL(e.request.url);
  if (e.request.method !== "GET" || url.origin !== self.location.origin) return;
  if (url.pathname === "/") {
    e.respondWith((async () => {
      const cache = await caches.open(SHELL);
      const saved = await cache.match("/");
      const plainOpen = e.request.mode === "navigate" && e.request.cache !== "no-cache" && e.request.cache !== "reload";
      if (saved && plainOpen) {
        e.waitUntil(fromNetwork(cache, "/", null).catch(() => {}));
        return saved;
      }
      return fromNetwork(cache, "/", saved);
    })());
  } else if (url.pathname.startsWith("/vendor/")) {
    const key = url.pathname + url.search;
    e.respondWith((async () => {
      const cache = await caches.open(SHELL);
      const saved = await cache.match(key);
      if (saved) return saved;
      const r = await fetch(key, { credentials: "same-origin" });
      if (r.ok) await cache.put(key, r.clone());
      return r;
    })());
  }
});

self.addEventListener("push", (e) => {
  let d = {};
  try { d = e.data ? e.data.json() : {}; } catch (_) { d = { body: e.data.text() }; }
  e.waitUntil(self.registration.showNotification(d.title || "Claude", {
    body: d.body || "",
    tag: d.tag,            // одно уведомление на вкладку и вид события: новое заменяет старое
    renotify: !!d.tag,     // …но всё равно звенит
    icon: "/icon-192.png",
    badge: "/badge-96.png",
    vibrate: [120, 60, 120],
    data: { url: d.url || "/", tab: d.tab },
  }));
});

self.addEventListener("notificationclick", (e) => {
  e.notification.close();
  const { url, tab } = e.notification.data || {};
  e.waitUntil((async () => {
    const wins = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
    const win = wins.find((w) => new URL(w.url).origin === self.location.origin);
    if (win) {
      await win.focus();
      if (tab) win.postMessage({ type: "focus-tab", tab });
      return;
    }
    await self.clients.openWindow(url || "/");
  })());
});
