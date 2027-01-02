const CACHE_NAME = "orchestra-mobile-shell-v1";
const SHELL_URLS = [
  "/app",
  "/app/",
  "/app/manifest.webmanifest",
  "/app/apple-touch-icon.png",
  "/app/icon-192.png",
  "/app/icon-512.png",
];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches
      .open(CACHE_NAME)
      .then((cache) => cache.addAll(SHELL_URLS))
      .catch(() => undefined),
  );
  self.skipWaiting();
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))))
      .then(() => self.clients.claim()),
  );
});

self.addEventListener("fetch", (event) => {
  const req = event.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (!url.pathname.startsWith("/app")) return;
  if (url.pathname === "/app/auth-config.json" || url.pathname === "/app/auth/callback") return;

  if (req.mode === "navigate") {
    event.respondWith(
      fetch(req)
        .then((res) => {
          if (res.ok) {
            const copy = res.clone();
            caches
              .open(CACHE_NAME)
              .then((c) => c.put("/app", copy))
              .catch(() => undefined);
          }
          return res;
        })
        .catch(() => caches.match("/app").then((r) => r || caches.match("/app/"))),
    );
    return;
  }

  event.respondWith(
    caches.match(req).then((cached) => {
      if (cached) return cached;
      return fetch(req).then((res) => {
        if (
          res.ok &&
          (url.pathname.startsWith("/app/assets/") ||
            url.pathname.endsWith(".png") ||
            url.pathname.endsWith(".webmanifest"))
        ) {
          const copy = res.clone();
          caches
            .open(CACHE_NAME)
            .then((c) => c.put(req, copy))
            .catch(() => undefined);
        }
        return res;
      });
    }),
  );
});
