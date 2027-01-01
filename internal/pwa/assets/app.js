(() => {
  'use strict';

  const STORAGE_KEY = 'slo_pwa_last_status_v1';
  const POLL_INTERVAL_MS = 30000;

  const PLANE_DESCRIPTIONS = {
    control: 'Placement, scheduling & job orchestration',
    node: 'Runner enrollment, leases & execution handoff',
    telemetry: 'Logs, events & operational metrics ingestion',
  };

  const els = {
    offlineBanner: document.getElementById('offline-banner'),
    offlineMessage: document.getElementById('offline-message'),
    reconnectBtn: document.getElementById('reconnect-btn'),
    refreshBtn: document.getElementById('refresh-btn'),
    statusBadge: document.getElementById('status-badge'),
    statusText: document.getElementById('status-text'),
    versionBadge: document.getElementById('version-badge'),
    lastUpdated: document.getElementById('last-updated'),
    planesList: document.getElementById('planes-list'),
    endpointsList: document.getElementById('endpoints-list'),
    standaloneState: document.getElementById('standalone-state'),
    swState: document.getElementById('sw-state'),
    navButtons: Array.from(document.querySelectorAll('[data-tab-target]')),
    panels: Array.from(document.querySelectorAll('[data-tab-panel]')),
  };

  function setOfflineBanner(isOffline, detail) {
    if (!els.offlineBanner) return;
    els.offlineBanner.hidden = !isOffline;
    if (els.offlineMessage && detail) {
      els.offlineMessage.textContent = detail;
    }
  }

  function renderPlanes(planes) {
    if (!els.planesList) return;
    els.planesList.textContent = '';
    if (!Array.isArray(planes) || planes.length === 0) {
      const empty = document.createElement('p');
      empty.className = 'muted';
      empty.textContent = 'No active planes reported yet.';
      els.planesList.appendChild(empty);
      return;
    }
    for (const plane of planes) {
      const card = document.createElement('div');
      card.className = 'plane-card';
      const title = document.createElement('div');
      title.className = 'plane-name';
      title.textContent = String(plane);
      const desc = document.createElement('div');
      desc.className = 'plane-desc';
      desc.textContent = PLANE_DESCRIPTIONS[plane] || 'Configured service plane';
      card.append(title, desc);
      els.planesList.appendChild(card);
    }
  }

  function renderEndpoints(endpoints) {
    if (!els.endpointsList) return;
    els.endpointsList.textContent = '';
    if (!Array.isArray(endpoints) || endpoints.length === 0) {
      const empty = document.createElement('li');
      empty.className = 'endpoint-item muted';
      empty.textContent = 'No endpoints reported yet.';
      els.endpointsList.appendChild(empty);
      return;
    }
    for (const ep of endpoints) {
      const item = document.createElement('li');
      item.className = 'endpoint-item';
      const code = document.createElement('code');
      code.textContent = String(ep);
      item.appendChild(code);
      els.endpointsList.appendChild(item);
    }
  }

  function renderStatus(data, fromCache) {
    const isOK = data && data.status === 'ok';
    if (els.statusBadge) {
      els.statusBadge.className = isOK
        ? 'badge badge-ok'
        : 'badge badge-degraded';
    }
    if (els.statusText) {
      els.statusText.textContent = 'Readiness: ' + (data && data.status ? data.status : 'unknown');
    }
    if (els.versionBadge) {
      const ver = data && data.version ? String(data.version) : '';
      els.versionBadge.textContent = ver;
      els.versionBadge.hidden = ver === '';
    }
    if (els.lastUpdated) {
      const stamp = data && data.updatedAt ? new Date(data.updatedAt).toLocaleTimeString() : 'just now';
      els.lastUpdated.textContent = fromCache
        ? 'Last known state from ' + stamp + ' (cached)'
        : 'Updated ' + stamp;
    }
    renderPlanes(data ? data.planes : []);
    renderEndpoints(data ? data.endpoints : []);
  }

  function saveLastStatus(payload) {
    try {
      const snapshot = {
        service: payload.service || 'ChefGroep Smart Load Orchestra',
        status: payload.status || 'degraded',
        version: payload.version || '',
        planes: Array.isArray(payload.planes) ? payload.planes : [],
        endpoints: Array.isArray(payload.endpoints) ? payload.endpoints : [],
        updatedAt: new Date().toISOString(),
      };
      window.localStorage.setItem(STORAGE_KEY, JSON.stringify(snapshot));
      return snapshot;
    } catch (_) {
      return {
        ...payload,
        updatedAt: new Date().toISOString(),
      };
    }
  }

  function loadLastStatus() {
    try {
      const raw = window.localStorage.getItem(STORAGE_KEY);
      return raw ? JSON.parse(raw) : null;
    } catch (_) {
      return null;
    }
  }

  async function refreshStatus() {
    if (els.refreshBtn) {
      els.refreshBtn.disabled = true;
    }
    try {
      const res = await fetch('/', {
        headers: { Accept: 'application/json' },
        cache: 'no-store',
        credentials: 'omit',
      });
      if (!res.ok) {
        throw new Error('HTTP ' + res.status);
      }
      const payload = await res.json();
      const snapshot = saveLastStatus(payload);
      renderStatus(snapshot, false);
      setOfflineBanner(false);
    } catch (_) {
      const cached = loadLastStatus();
      if (cached) {
        renderStatus(cached, true);
      }
      setOfflineBanner(
        true,
        'Connection lost. Showing last known readiness state — tap Reconnect when back online.'
      );
    } finally {
      if (els.refreshBtn) {
        els.refreshBtn.disabled = false;
      }
    }
  }

  function activateTab(tabName) {
    for (const btn of els.navButtons) {
      const active = btn.dataset.tabTarget === tabName;
      btn.classList.toggle('is-active', active);
      if (active) {
        btn.setAttribute('aria-current', 'page');
      } else {
        btn.removeAttribute('aria-current');
      }
    }
    for (const panel of els.panels) {
      panel.hidden = panel.dataset.tabPanel !== tabName;
    }
  }

  function detectDisplayMode() {
    const standalone =
      window.matchMedia('(display-mode: standalone)').matches ||
      window.navigator.standalone === true;
    if (els.standaloneState) {
      els.standaloneState.textContent = standalone
        ? 'Standalone home-screen app'
        : 'Browser tab (Add to Home Screen supported)';
    }
  }

  function registerServiceWorker() {
    if (!('serviceWorker' in navigator)) {
      if (els.swState) {
        els.swState.textContent = 'Service Worker unavailable in this browser';
      }
      return;
    }
    navigator.serviceWorker
      .register('/app/sw.js', { scope: '/app/' })
      .then(() => {
        if (els.swState) {
          els.swState.textContent = 'Shell cache active (scope /app/)';
        }
      })
      .catch(() => {
        if (els.swState) {
          els.swState.textContent = 'Shell cache registration pending';
        }
      });
  }

  for (const btn of els.navButtons) {
    btn.addEventListener('click', () => activateTab(btn.dataset.tabTarget));
  }
  if (els.refreshBtn) {
    els.refreshBtn.addEventListener('click', () => refreshStatus());
  }
  if (els.reconnectBtn) {
    els.reconnectBtn.addEventListener('click', () => refreshStatus());
  }

  window.addEventListener('offline', () => {
    setOfflineBanner(
      true,
      'You are offline. Showing last known readiness state until connectivity returns.'
    );
  });
  window.addEventListener('online', () => {
    refreshStatus();
  });

  detectDisplayMode();
  registerServiceWorker();
  const initial = loadLastStatus();
  if (initial) {
    renderStatus(initial, true);
  }
  refreshStatus();
  window.setInterval(() => {
    if (navigator.onLine !== false) {
      refreshStatus();
    }
  }, POLL_INTERVAL_MS);
})();
