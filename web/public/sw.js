/* Yori Personal Desk — Minimal Vanilla Service Worker
 *
 * Security & Caching Invariant:
 * - ONLY caches static shell assets under /desk/.
 * - Explicitly bypasses /api/, /hooks/, /health, and all non-GET requests.
 * - NEVER caches API responses, SSE streams, or authentication state.
 */

const CACHE_NAME = "yori-desk-shell-v1";
const SHELL_ASSETS = [
  "/desk/",
  "/desk/manifest.webmanifest",
  "/desk/icon-192.png",
  "/desk/icon-512.png",
  "/desk/apple-touch-icon.png",
];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches
      .open(CACHE_NAME)
      .then((cache) =>
        Promise.all(
          SHELL_ASSETS.map((url) =>
            cache.add(url).catch(() => {
              /* ignore individual precache misses during dev */
            })
          )
        )
      )
      .then(() => self.skipWaiting())
  );
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(
          keys
            .filter((k) => k.startsWith("yori-desk-shell-") && k !== CACHE_NAME)
            .map((k) => caches.delete(k))
        )
      )
      .then(() => self.clients.claim())
  );
});

function isBypassedPath(pathname) {
  return (
    pathname.startsWith("/api/") ||
    pathname === "/api" ||
    pathname.startsWith("/hooks/") ||
    pathname === "/hooks" ||
    pathname === "/health" ||
    pathname.startsWith("/health/")
  );
}

self.addEventListener("fetch", (event) => {
  const req = event.request;
  if (req.method !== "GET") return;

  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (isBypassedPath(url.pathname)) return;
  if (!url.pathname.startsWith("/desk/")) return;

  // Never cache the service worker script itself.
  if (url.pathname === "/desk/sw.js") return;

  // Navigation requests: network-first with cached shell fallback.
  if (req.mode === "navigate") {
    event.respondWith(
      fetch(req)
        .then((res) => {
          if (res && res.ok && res.type === "basic") {
            const copy = res.clone();
            caches.open(CACHE_NAME).then((cache) => cache.put("/desk/", copy)).catch(() => {});
          }
          return res;
        })
        .catch(() => caches.match("/desk/"))
    );
    return;
  }

  // Static shell assets (/desk/assets/*, icons, manifest): cache-first with background refresh.
  event.respondWith(
    caches.match(req).then((cached) => {
      const networkFetch = fetch(req)
        .then((res) => {
          if (res && res.ok && res.type === "basic") {
            const copy = res.clone();
            caches.open(CACHE_NAME).then((cache) => cache.put(req, copy)).catch(() => {});
          }
          return res;
        })
        .catch(() => cached);
      return cached || networkFetch;
    })
  );
});

function safeDeskUrl(raw) {
  try {
    const u = new URL(String(raw || "/desk/"), self.location.origin);
    if (u.origin === self.location.origin && u.pathname.startsWith("/desk/")) return u.href;
  } catch {}
  return new URL("/desk/", self.location.origin).href;
}

self.addEventListener("push", (event) => {
  let payload = {};
  try {
    payload = event.data ? event.data.json() : {};
  } catch {
    payload = { body: event.data ? event.data.text() : "" };
  }

  const title =
    typeof payload.title === "string" && payload.title.trim().length > 0
      ? payload.title.trim()
      : "Yori";
  const body = typeof payload.body === "string" ? payload.body : "";
  const url = safeDeskUrl(typeof payload.url === "string" ? payload.url : "/desk/");
  const tag = typeof payload.tag === "string" ? payload.tag : undefined;

  event.waitUntil(
    self.registration.showNotification(title, {
      body,
      icon: "/desk/icon-192.png",
      badge: "/desk/icon-192.png",
      tag,
      data: { url },
    })
  );
});

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  const data = event.notification && event.notification.data ? event.notification.data : {};
  const targetUrl = safeDeskUrl(typeof data.url === "string" ? data.url : "/desk/");
  const defaultDeskUrl = new URL("/desk/", self.location.origin).href;

  event.waitUntil(
    self.clients
      .matchAll({ type: "window", includeUncontrolled: true })
      .then((clients) => {
        for (const client of clients) {
          if (client.url.startsWith(defaultDeskUrl) && "focus" in client) {
            if (targetUrl !== defaultDeskUrl && "navigate" in client) {
              return client
                .navigate(targetUrl)
                .then((navigated) => (navigated ? navigated.focus() : client.focus()))
                .catch(() => client.focus());
            }
            return client.focus();
          }
        }
        if (self.clients.openWindow) {
          return self.clients.openWindow(targetUrl);
        }
        return undefined;
      })
  );
});
