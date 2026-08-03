/* Skoll Trading — service worker: оффлайн-оболочка терминала.
   Стратегия:
   - навигация: сеть первична, оффлайн -> кэшированная оболочка (/);
   - /api/ticker (публичный): сеть первична, оффлайн -> последний кэш;
   - /static/*: кэш первичен.
   Авторизованные API (бэктест, ключи, пресеты) в кэш НЕ пишутся. */
const SW_VERSION = 'skoll-v1';
const CORE_ASSETS = [
  '/',
  '/manifest.json',
  '/static/favicon.svg',
  '/static/icon-180.png',
  '/static/icon-192.png',
  '/static/icon-512.png',
];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(SW_VERSION)
      .then((cache) => Promise.all(
        CORE_ASSETS.map((a) => cache.add(a).catch(() => {}))))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(
        keys.filter((k) => k !== SW_VERSION).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (event) => {
  const { request } = event;
  if (request.method !== 'GET') return;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;

  // Навигация: сеть первична, при обрыве — оболочка из кэша
  if (request.mode === 'navigate') {
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response.ok) {
            const copy = response.clone();
            caches.open(SW_VERSION).then((cache) => cache.put('/', copy));
          }
          return response;
        })
        .catch(() => caches.match('/'))
    );
    return;
  }

  // Публичный тикер: сеть первична, оффлайн — последний успешный ответ
  if (url.pathname === '/api/ticker') {
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response.ok) {
            const copy = response.clone();
            caches.open(SW_VERSION).then((cache) => cache.put(request, copy));
          }
          return response;
        })
        .catch(() => caches.match(request))
    );
    return;
  }

  // Статика: кэш первичен
  if (url.pathname.startsWith('/static/')) {
    event.respondWith(
      caches.match(request).then((hit) => hit || fetch(request).then((response) => {
        const copy = response.clone();
        caches.open(SW_VERSION).then((cache) => cache.put(request, copy));
        return response;
      }))
    );
  }
});
