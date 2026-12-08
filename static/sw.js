/* AlphaFX 6060 — Web Push (v2: audible alerts — unique tag per push) */
const SW_VERSION = "2";

self.addEventListener("install", (event) => {
  event.waitUntil(self.skipWaiting());
});

self.addEventListener("activate", (event) => {
  event.waitUntil(self.clients.claim());
});

self.addEventListener("push", (event) => {
  let payload = { title: "AlphaFX P/L", body: "Floating P/L alert" };
  try {
    if (event.data) payload = { ...payload, ...event.data.json() };
  } catch (_) {}
  const title = payload.title || "AlphaFX P/L";
  const body = payload.body || "";
  const alertId = String(payload.alert_id || payload.alertId || Date.now());
  const slotId = String(payload.slot_id || payload.slotId || "pnl");
  // Unique tag per push — iOS often stays silent when reusing the same tag (even with renotify).
  const tag = `alphafx-${slotId}-${alertId}`;

  event.waitUntil(
    self.registration.showNotification(title, {
      body,
      icon: "/static/icon-192.png",
      badge: "/static/icon-192.png",
      tag,
      renotify: true,
      silent: false,
      requireInteraction: true,
      vibrate: [400, 120, 400, 120, 400],
      timestamp: Date.now(),
      data: { url: "/", slotId, alertId },
    })
  );
});

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  const url = (event.notification.data && event.notification.data.url) || "/";
  event.waitUntil(
    clients.matchAll({ type: "window", includeUncontrolled: true }).then((list) => {
      for (const c of list) {
        if (c.url && "focus" in c) return c.focus();
      }
      if (clients.openWindow) return clients.openWindow(url);
    })
  );
});
