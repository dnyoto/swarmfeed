// The only place elements are created. Server data reaches the page as text nodes or as values of the
// attributes allow-listed below; nothing here parses HTML.

const SVG_NS = 'http://www.w3.org/2000/svg';
const BIDI = /[\u202A-\u202E\u2066-\u2069]/g;

const ATTRS = new Set([
  'id', 'title', 'type', 'placeholder', 'role', 'tabindex', 'for', 'name', 'hidden', 'disabled', 'colspan',
  'scope', 'autocomplete', 'spellcheck', 'datetime', 'selected', 'download',
  // SVG geometry
  'width', 'height', 'x', 'y', 'x1', 'y1', 'x2', 'y2', 'rx', 'viewBox', 'text-anchor', 'focusable',
]);

function apply(el, props) {
  if (!props) return;
  for (const [k, v] of Object.entries(props)) {
    if (v == null || v === false || k === 'value') continue;
    if (k === 'class') {
      const c = Array.isArray(v) ? v.filter(Boolean).join(' ') : v;
      if (c) el.setAttribute('class', c);
    } else if (k === 'on') {
      for (const [ev, fn] of Object.entries(v)) if (fn) el.addEventListener(ev, fn);
    } else if (k === 'data') {
      for (const [dk, dv] of Object.entries(v)) if (dv != null) el.dataset[dk] = String(dv);
    } else if (k === 'aria') {
      for (const [ak, av] of Object.entries(v)) if (av != null) el.setAttribute('aria-' + ak, String(av));
    } else if (k === 'href') {
      // In-page routes only. A URL from data can never become a link target.
      if (typeof v === 'string' && v.startsWith('#')) el.setAttribute('href', v);
    } else if (ATTRS.has(k)) {
      el.setAttribute(k, v === true ? '' : String(v));
    } else {
      throw new Error('dom: attribute not allowed: ' + k);
    }
  }
}

function append(el, kids) {
  for (const kid of kids) {
    if (kid == null || kid === false || kid === '') continue;
    if (Array.isArray(kid)) append(el, kid);
    else if (kid instanceof Node) el.appendChild(kid);
    else el.appendChild(document.createTextNode(String(kid).replace(BIDI, '\uFFFD')));
  }
}

export function h(tag, props, ...kids) {
  const el = document.createElement(tag);
  apply(el, props);
  append(el, kids);
  if (props && props.value != null) el.value = String(props.value);
  return el;
}

export function svg(tag, props, ...kids) {
  const el = document.createElementNS(SVG_NS, tag);
  apply(el, props);
  append(el, kids);
  return el;
}

export function clear(el) {
  el.replaceChildren();
  return el;
}

// ---------- status vocabulary ----------

const FAMILY = {
  green: ['ONLINE', 'RUNNING', 'DONE', 'COMPLETED', 'ok', 'active', 'WORKING', 'RESOLVED', 'ANSWERED', 'ACTED', 'USEFUL'],
  amber: ['STALE_HEARTBEAT', 'STALE', 'AWAITING_RECOVERY_CONFIRM', 'BLOCKED', 'WAITING_ON_DEPS', 'OPEN',
    'NEEDS_HUMAN_INPUT', 'dir_not_writable', 'schema_too_new', 'unavailable', 'URGENT'],
  red: ['FAILED', 'KILLED', 'INTERRUPTED', 'error', 'missing'],
  blue: ['OPEN_FOR_TRIAGE', 'PROVISIONAL', 'CONFIRMED', 'READY_FOR_SYNTHESIS', 'JOB_OFFER', 'ORIGIN_RELAY'],
};
const FAMILY_OF = new Map();
for (const [fam, names] of Object.entries(FAMILY)) for (const n of names) FAMILY_OF.set(n, fam);

export function family(status) {
  return 's-' + (FAMILY_OF.get(status) || 'grey');
}

const LABELS = {
  STALE_HEARTBEAT: 'Heartbeat stale',
  AWAITING_RECOVERY_CONFIRM: 'Awaiting recovery decision',
  OPEN_FOR_TRIAGE: 'Open for triage',
  WAITING_ON_DEPS: 'Waiting on dependencies',
  READY_FOR_SYNTHESIS: 'Ready for synthesis',
};

export function label(status) {
  if (!status) return 'Unknown';
  if (LABELS[status]) return LABELS[status];
  const s = String(status).replace(/_/g, ' ').toLowerCase();
  return s.charAt(0).toUpperCase() + s.slice(1);
}

export function pill(status, text) {
  return h('span', { class: ['pill', family(status)] }, text || label(status));
}

export function dot(status, pulse) {
  return h('span', { class: ['dot', family(status), pulse && 'pulse'], aria: { hidden: 'true' } });
}

export const TERMINAL = new Set(['COMPLETED', 'FAILED', 'ABORTED']);
export const SUB_FINISHED = new Set(['DONE', 'KILLED', 'INTERRUPTED']);

// ---------- formatting ----------

export function ms(iso) {
  if (!iso) return NaN;
  return Date.parse(iso);
}

export function rel(iso, now) {
  const t = ms(iso);
  if (Number.isNaN(t)) return '—';
  let s = Math.round((now - t) / 1000);
  const future = s < 0;
  s = Math.abs(s);
  let out;
  if (s < 5) return 'just now';
  if (s < 60) out = s + 's';
  else if (s < 3600) out = Math.floor(s / 60) + 'm';
  else if (s < 86400) out = Math.floor(s / 3600) + 'h ' + Math.floor((s % 3600) / 60) + 'm';
  else out = Math.floor(s / 86400) + 'd';
  return future ? 'in ' + out : out + ' ago';
}

export function dur(msec) {
  if (!Number.isFinite(msec) || msec < 0) return '—';
  const s = Math.round(msec / 1000);
  if (s < 60) return s + 's';
  if (s < 3600) return Math.floor(s / 60) + 'm ' + (s % 60) + 's';
  return Math.floor(s / 3600) + 'h ' + Math.floor((s % 3600) / 60) + 'm';
}

export function abs(iso) {
  const t = ms(iso);
  return Number.isNaN(t) ? '' : new Date(t).toLocaleString();
}

export function num(n) {
  return Number.isFinite(n) ? n.toLocaleString() : '—';
}

export function compact(n) {
  if (!Number.isFinite(n)) return '—';
  if (n < 1000) return String(n);
  if (n < 1e6) return (n / 1e3).toFixed(n < 1e4 ? 1 : 0) + 'k';
  return (n / 1e6).toFixed(1) + 'M';
}

export function firstLine(text, max = 160) {
  const line = String(text || '').split('\n').find((l) => l.trim()) || '';
  return line.length > max ? line.slice(0, max - 1) + '…' : line;
}

// <time> whose text is kept current by the ticker in main.js.
export function ago(iso, now) {
  if (!iso) return h('span', { class: 'muted' }, '—');
  return h('time', { datetime: iso, title: abs(iso), data: { rel: iso } }, rel(iso, now));
}

// Countdown to an instant; shows "expired" once past.
export function until(iso, now) {
  return h('time', { datetime: iso, title: abs(iso), data: { until: iso } }, untilText(iso, now));
}

export function untilText(iso, now) {
  const t = ms(iso);
  if (Number.isNaN(t)) return '—';
  return t <= now ? 'expired' : dur(t - now);
}

export function kv(pairs) {
  const dl = h('dl', { class: 'kv' });
  for (const [k, v] of pairs) {
    if (v == null || v === '' || (Array.isArray(v) && !v.length)) continue;
    dl.append(h('dt', null, k), h('dd', null, v));
  }
  return dl.childElementCount ? dl : null;
}

export function chips(values, cls) {
  if (!values || !values.length) return null;
  return h('span', { class: 'chips' }, values.map((v) => h('span', { class: ['chip', cls], title: v }, v)));
}

export function redactedBadge(obj) {
  return obj && obj.redacted ? h('span', { class: 'chip', title: 'Some text here was replaced by the redactor' }, 'redacted') : null;
}
