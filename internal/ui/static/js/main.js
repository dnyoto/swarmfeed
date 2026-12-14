// Start-up, hash router, polling loop and the top bar.

import { getToken, setToken, takeTokenFromFragment, getJSON, serverNow, swarmPath } from './api.js';
import { h, rel, untilText } from './dom.js';
import { renderOverview, needsAttention } from './overview.js';
import { renderWorkspace, attentionItems } from './workspace.js';
import { renderDrawer } from './inspector.js';

const TABS = ['topology', 'board', 'timeline', 'health'];
const THEME_KEY = 'swarm_ui_theme';

const el = {
  topbar: document.getElementById('topbar'),
  main: document.getElementById('main'),
  drawer: document.getElementById('drawer'),
  auth: document.getElementById('auth'),
  authForm: document.getElementById('auth-form'),
  authToken: document.getElementById('auth-token'),
  authError: document.getElementById('auth-error'),
  switcher: document.getElementById('swarm-switch'),
  attention: document.getElementById('attention'),
  schema: document.getElementById('schema'),
  sync: document.getElementById('sync'),
  pause: document.getElementById('pause'),
  theme: document.getElementById('theme'),
};

const state = {
  route: { view: 'overview' },
  caps: { transcripts: false, native_mirror: false },
  swarms: null,
  swarmsEtag: '',
  swarmsAt: 0,
  snaps: new Map(), // swarm id -> { data, etag }
  notFound: new Set(),
  sync: 'connecting',
  paused: false,
  error: '',
  // What the user chose; survives data refreshes.
  ui: {
    showMissing: false,
    jobFilter: 'active',
    jobQuery: '',
    postQuery: '',
    more: {}, // kind of drawer -> "More details" open
    collapsed: new Set(),
    showFinished: new Set(),
    openThreads: new Set(),
    kind: '',
    lensAgent: '',
    lensLane: '',
    inbox: null,
    older: new Map(), // swarm id -> { posts, cursor, loading, error, done }
    range: '',
    drawer: null,
  },
};

const ctx = {
  state,
  ui: state.ui,
  now: serverNow,
  rerender: () => render(),
  open: openDrawer,
  close: closeDrawer,
  isSelected: (kind, id) => !!state.ui.drawer && state.ui.drawer.kind === kind && state.ui.drawer.id === id,
  get swarmId() {
    return state.route.view === 'workspace' ? state.route.id : '';
  },
  get snap() {
    const e = state.snaps.get(this.swarmId);
    return e ? e.data : null;
  },
};

// ---------- routing ----------

function parseRoute() {
  let parts = [];
  try {
    parts = location.hash.replace(/^#\/?/, '').split('/').filter(Boolean).map(decodeURIComponent);
  } catch { /* malformed escape: fall back to the overview */ }
  if (parts[0] === 'swarms' && parts[1]) {
    return { view: 'workspace', id: parts[1], tab: TABS.includes(parts[2]) ? parts[2] : 'topology' };
  }
  return { view: 'overview' };
}

function sameRoute(a, b) {
  return a.view === b.view && a.id === b.id && a.tab === b.tab;
}

window.addEventListener('hashchange', () => {
  if (takeTokenFromFragment()) return start();
  const next = parseRoute();
  if (next.id !== state.route.id) {
    closeDrawer(false);
    state.ui.jobQuery = '';
    state.ui.postQuery = '';
  }
  state.route = next;
  render();
  kick();
});

// ---------- rendering ----------

// While an input method is composing text, a rebuild would replace the field and drop the composition.
let composing = false;
let renderPending = false;
document.addEventListener('compositionstart', () => { composing = true; }, true);
document.addEventListener('compositionend', () => {
  composing = false;
  if (renderPending) render();
}, true);

function render() {
  if (el.main.hidden) return;
  if (composing) {
    renderPending = true;
    return;
  }
  renderPending = false;
  const active = document.activeElement;
  const focusKey = active && el.main.contains(active) && active.dataset ? active.dataset.fkey : null;
  const caret = focusKey && typeof active.selectionStart === 'number' ? [active.selectionStart, active.selectionEnd] : null;
  const scrollY = window.scrollY;
  const scrolls = new Map();
  for (const s of el.main.querySelectorAll('[data-scroll]')) scrolls.set(s.dataset.scroll, s.scrollTop);

  const view = state.route.view === 'workspace' ? renderWorkspace(ctx) : renderOverview(ctx);
  el.main.replaceChildren(view);

  for (const s of el.main.querySelectorAll('[data-scroll]')) {
    if (scrolls.has(s.dataset.scroll)) s.scrollTop = scrolls.get(s.dataset.scroll);
  }
  window.scrollTo(0, scrollY);
  if (focusKey) {
    for (const cand of el.main.querySelectorAll('[data-fkey]')) {
      if (cand.dataset.fkey === focusKey) {
        cand.focus({ preventScroll: true });
        if (caret && cand.setSelectionRange) cand.setSelectionRange(caret[0], caret[1]);
        break;
      }
    }
  }
  renderTopbar();
  if (state.ui.drawer) renderDrawer(el.drawer, ctx);
}

function renderTopbar() {
  const swarms = state.swarms || [];
  const route = state.route;

  const names = new Map();
  for (const s of swarms) names.set(s.name, (names.get(s.name) || 0) + 1);
  const options = [h('option', { value: '' }, 'All swarms')];
  for (const s of swarms) {
    const tail = String(s.workspace_root || '').split('/').filter(Boolean).slice(-2).join('/');
    options.push(h('option', { value: s.id }, names.get(s.name) > 1 ? s.name + ' (' + tail + ')' : s.name));
  }
  if (route.view === 'workspace' && !swarms.some((s) => s.id === route.id)) {
    options.push(h('option', { value: route.id }, route.id));
  }
  el.switcher.replaceChildren(...options);
  el.switcher.value = route.view === 'workspace' ? route.id : '';

  let count = 0;
  let href = '#/swarms';
  if (route.view === 'workspace') {
    const snap = ctx.snap;
    count = snap ? attentionItems(snap).length : 0;
    href = '#/swarms/' + encodeURIComponent(route.id);
    el.schema.hidden = !snap || !snap.schema_version;
    el.schema.textContent = snap ? 'schema v' + snap.schema_version : '';
  } else {
    const hot = swarms.filter(needsAttention);
    count = hot.length;
    if (hot.length) href = '#/swarms/' + encodeURIComponent(hot[0].id);
    el.schema.hidden = true;
  }
  el.attention.hidden = count === 0;
  el.attention.textContent = route.view === 'workspace'
    ? count + (count === 1 ? ' item needs you' : ' items need you')
    : count + (count === 1 ? ' swarm needs you' : ' swarms need you');
  el.attention.setAttribute('href', href);

  renderSync();
  el.pause.textContent = state.paused ? 'Resume' : 'Pause';
  el.pause.setAttribute('aria-pressed', String(state.paused));
  el.theme.textContent = currentTheme() === 'dark' ? 'Light theme' : 'Dark theme';
}

function renderSync() {
  const map = {
    live: ['s-green', 'Live'],
    paused: ['s-grey', 'Paused'],
    down: ['s-red', 'Disconnected'],
    connecting: ['s-grey', 'Connecting…'],
  };
  const key = state.paused ? 'paused' : state.sync;
  const [cls, text] = map[key];
  el.sync.replaceChildren(h('span', { class: ['dot', cls], aria: { hidden: 'true' } }), text);
  el.sync.title = key === 'down' && state.error ? state.error : '';
}

el.switcher.addEventListener('change', () => {
  location.hash = el.switcher.value ? '#/swarms/' + encodeURIComponent(el.switcher.value) : '#/swarms';
});

el.attention.addEventListener('click', () => {
  if (state.route.view !== 'workspace') return;
  requestAnimationFrame(() => {
    const strip = document.getElementById('attention-strip');
    if (strip) strip.scrollIntoView({ block: 'start' });
  });
});

el.pause.addEventListener('click', () => {
  state.paused = !state.paused;
  renderTopbar();
  kick();
});

// ---------- theme ----------

function currentTheme() {
  const set = document.documentElement.dataset.theme;
  if (set) return set;
  return window.matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark';
}

function loadTheme() {
  let t = null;
  try {
    t = localStorage.getItem(THEME_KEY);
  } catch { /* default follows the system */ }
  if (t === 'dark' || t === 'light') document.documentElement.dataset.theme = t;
}

el.theme.addEventListener('click', () => {
  const next = currentTheme() === 'dark' ? 'light' : 'dark';
  document.documentElement.dataset.theme = next;
  try {
    localStorage.setItem(THEME_KEY, next);
  } catch { /* not persisted */ }
  render();
});

// ---------- polling ----------

let timer = 0;
let running = false;
let failures = 0;

function delay() {
  if (failures) return [1000, 2000, 5000, 10000][Math.min(failures - 1, 3)];
  if (state.route.view === 'workspace' && state.notFound.has(state.route.id)) return 5000;
  return state.route.view === 'overview' ? 2000 : 1000;
}

function kick() {
  clearTimeout(timer);
  timer = setTimeout(tick, 0);
}

async function loadSwarms() {
  const r = await getJSON('/api/swarms', state.swarmsEtag);
  state.swarmsAt = Date.now();
  if (r.status === 304) return false;
  state.swarms = r.data.swarms || [];
  state.swarmsEtag = r.etag;
  return true;
}

async function loadSnapshot(id) {
  const prev = state.snaps.get(id);
  const r = await getJSON(swarmPath(id, 'snapshot'), prev ? prev.etag : '');
  state.notFound.delete(id);
  if (r.status === 304) return false;
  state.snaps.set(id, { data: r.data, etag: r.etag });
  return true;
}

async function tick() {
  clearTimeout(timer);
  if (running) return;
  if (state.paused || document.hidden || !getToken()) return; // resumed by an event
  running = true;
  const route = state.route;
  let changed = false;
  const was = state.sync;
  try {
    if (route.view === 'overview' || !state.swarms || Date.now() - state.swarmsAt > 10000) {
      changed = (await loadSwarms()) || changed;
    }
    if (route.view === 'workspace') changed = (await loadSnapshot(route.id)) || changed;
    failures = 0;
    state.sync = 'live';
    state.error = '';
  } catch (e) {
    if (e.status === 401) {
      running = false;
      return showAuth(e.message);
    }
    if (e.status === 404 && route.view === 'workspace') {
      changed = !state.notFound.has(route.id);
      state.notFound.add(route.id);
      state.sync = 'live';
    } else {
      failures++;
      state.sync = 'down';
      state.error = e.message;
    }
  }
  running = false;
  if (!sameRoute(route, state.route)) return kick();
  if (changed) render();
  else if (was !== state.sync) renderSync();
  timer = setTimeout(tick, delay());
}

document.addEventListener('visibilitychange', () => {
  if (!document.hidden) kick();
});

// Keeps "x ago" labels and countdowns current without rebuilding anything.
setInterval(() => {
  if (document.hidden) return;
  const now = serverNow();
  for (const t of document.querySelectorAll('[data-rel]')) t.textContent = rel(t.dataset.rel, now);
  for (const t of document.querySelectorAll('[data-until]')) t.textContent = untilText(t.dataset.until, now);
}, 1000);

// ---------- drawer ----------

let openerKey = null;
let lastKey = null; // stable key of the last control used in the main area

el.main.addEventListener('click', (e) => {
  const t = e.target.closest && e.target.closest('[data-fkey]');
  if (t) lastKey = t.dataset.fkey;
}, true);

function openDrawer(target) {
  if (!state.ui.drawer) openerKey = lastKey;
  state.ui.drawer = { ...target };
  el.drawer.hidden = false;
  document.body.classList.add('drawer-open');
  render();
  const heading = el.drawer.querySelector('h2');
  if (heading) heading.focus({ preventScroll: true });
}

function closeDrawer(rerender = true) {
  if (!state.ui.drawer) return;
  state.ui.drawer = null;
  el.drawer.hidden = true;
  el.drawer.replaceChildren();
  document.body.classList.remove('drawer-open');
  if (!rerender) return;
  render();
  if (openerKey) {
    for (const cand of el.main.querySelectorAll('[data-fkey]')) {
      if (cand.dataset.fkey === openerKey) {
        cand.focus({ preventScroll: true });
        break;
      }
    }
  }
}

document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && state.ui.drawer) closeDrawer();
});

// ---------- auth ----------

function showAuth(message) {
  clearTimeout(timer);
  closeDrawer(false);
  el.topbar.hidden = true;
  el.main.hidden = true;
  el.auth.hidden = false;
  el.authError.hidden = !message;
  el.authError.textContent = message || '';
  el.authToken.value = '';
  el.authToken.focus();
}

el.authForm.addEventListener('submit', (e) => {
  e.preventDefault();
  let value = el.authToken.value.trim();
  const m = /token=([A-Za-z0-9._~-]+)/.exec(value); // a whole pasted link works too
  if (m) value = m[1];
  if (!value) return;
  setToken(value);
  start();
});

async function start() {
  if (!getToken()) return showAuth('');
  el.auth.hidden = true;
  el.topbar.hidden = false;
  el.main.hidden = false;
  state.route = parseRoute();
  state.sync = 'connecting';
  render();
  try {
    const r = await getJSON('/api/health');
    state.caps = r.data.capabilities || state.caps;
  } catch (e) {
    if (e.status === 401) return showAuth(e.message);
  }
  kick();
}

loadTheme();
takeTokenFromFragment();
start();
