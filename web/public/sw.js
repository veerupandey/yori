// Yori Desk SW: caches ONLY static /desk/ shell assets; bypasses /api/, /hooks/, /health, non-GET.
const CACHE_NAME = "yori-desk-shell-v1";
const SHELL_ASSETS = ["/desk/", "/desk/manifest.webmanifest", "/desk/icon-192.png", "/desk/icon-512.png", "/desk/apple-touch-icon.png"];

const isBypassed = (p) => /^\/(api|hooks|health)(\/|$)/.test(p);
const cacheOk = (key, res) => {
  if (res?.ok && res.type === "basic") {
    const copy = res.clone();
    caches.open(CACHE_NAME).then((c) => c.put(key, copy)).catch(() => {});
  }
  return res;
};
const safeDeskUrl = (raw) => {
  try {
    const u = new URL(String(raw || "/desk/"), self.location.origin);
    if (u.origin === self.location.origin && u.pathname.startsWith("/desk/")) return u.href;
  } catch {}
  return new URL("/desk/", self.location.origin).href;
};

self.addEventListener("install", (e) => e.waitUntil(caches.open(CACHE_NAME).then((c) => Promise.all(SHELL_ASSETS.map((u) => c.add(u).catch(() => {})))).then(() => self.skipWaiting())));
self.addEventListener("activate", (e) => e.waitUntil(caches.keys().then((ks) => Promise.all(ks.filter((k) => k.startsWith("yori-desk-shell-") && k !== CACHE_NAME).map((k) => caches.delete(k)))).then(() => self.clients.claim())));
self.addEventListener("fetch", (e) => {
  const req = e.request;
  if (req.method !== "GET") return;
  const u = new URL(req.url);
  if (u.origin !== self.location.origin || isBypassed(u.pathname) || !u.pathname.startsWith("/desk/") || u.pathname === "/desk/sw.js") return;
  if (req.mode === "navigate") {
    e.respondWith(fetch(req).then((r) => cacheOk("/desk/", r)).catch(() => caches.match("/desk/")));
    return;
  }
  e.respondWith(caches.match(req).then((cached) => {
    const net = fetch(req).then((r) => cacheOk(req, r)).catch(() => cached);
    return cached || net;
  }));
});
self.addEventListener("push", (e) => {
  let p = {};
  try { p = e.data ? e.data.json() : {}; } catch { p = { body: e.data ? e.data.text() : "" }; }
  e.waitUntil(self.registration.showNotification(
    typeof p.title === "string" && p.title.trim() ? p.title.trim() : "Yori",
    { body: typeof p.body === "string" ? p.body : "", icon: "/desk/icon-192.png", badge: "/desk/icon-192.png", tag: typeof p.tag === "string" ? p.tag : undefined, data: { url: safeDeskUrl(typeof p.url === "string" ? p.url : "/desk/") } },
  ));
});
self.addEventListener("notificationclick", (e) => {
  e.notification.close();
  const target = safeDeskUrl(typeof e.notification?.data?.url === "string" ? e.notification.data.url : "/desk/");
  const base = new URL("/desk/", self.location.origin).href;
  e.waitUntil(self.clients.matchAll({ type: "window", includeUncontrolled: true }).then((cs) => {
    for (const c of cs) {
      if (c.url.startsWith(base) && "focus" in c) {
        return target !== base && "navigate" in c ? c.navigate(target).then((n) => (n ? n.focus() : c.focus())).catch(() => c.focus()) : c.focus();
      }
    }
    return self.clients.openWindow ? self.clients.openWindow(target) : undefined;
  }));
});
