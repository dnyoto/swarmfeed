// Token handling and the single fetch wrapper. No cookies, no token in any URL sent to the server.

const TOKEN_KEY = 'swarm_ui_token';
let memoryToken = null; // used when localStorage is unavailable
let clockOffset = 0;    // server_time - Date.now()

function store() {
  try {
    return window.localStorage;
  } catch {
    return null;
  }
}

export function getToken() {
  const s = store();
  let t = null;
  try {
    t = s && s.getItem(TOKEN_KEY);
  } catch { /* fall through */ }
  return t || memoryToken;
}

export function setToken(token) {
  memoryToken = token || null;
  const s = store();
  try {
    if (s) token ? s.setItem(TOKEN_KEY, token) : s.removeItem(TOKEN_KEY);
  } catch { /* in-memory only */ }
}

// Moves a token from the URL fragment into storage and removes it from the address bar and history entry.
export function takeTokenFromFragment() {
  const m = /(?:^#|[&?])token=([A-Za-z0-9._~-]+)/.exec(location.hash);
  if (!m) return false;
  setToken(m[1]);
  history.replaceState(null, '', location.pathname + location.search);
  return true;
}

export class ApiError extends Error {
  constructor(status, code, message) {
    super(message || code || 'Request failed');
    this.status = status;
    this.code = code || '';
  }
}

export function serverNow() {
  return Date.now() + clockOffset;
}

function noteServerTime(iso) {
  const t = Date.parse(iso);
  if (!Number.isNaN(t)) clockOffset = t - Date.now();
}

async function request(path, etag) {
  const token = getToken();
  if (!token) throw new ApiError(401, 'UNAUTHORIZED', 'No access token');
  const headers = { Authorization: 'Bearer ' + token };
  if (etag) headers['If-None-Match'] = etag;
  let res;
  try {
    res = await fetch(path, { headers, cache: 'no-store', credentials: 'omit', redirect: 'error' });
  } catch {
    throw new ApiError(0, 'NETWORK', 'Cannot reach the dashboard server');
  }
  if (res.status === 401) {
    setToken(null);
    throw new ApiError(401, 'UNAUTHORIZED', 'The access token was not accepted');
  }
  return res;
}

async function failure(res) {
  let code = '';
  let message = res.statusText;
  try {
    const body = await res.json();
    if (body && body.server_time) noteServerTime(body.server_time);
    if (body && body.error) {
      code = body.error.code || '';
      message = body.error.message || message;
    }
  } catch { /* not JSON */ }
  return new ApiError(res.status, code, message);
}

// JSON GET. Resolves to { status: 304 } or { status: 200, data, etag }.
export async function getJSON(path, etag) {
  const res = await request(path, etag);
  if (res.status === 304) return { status: 304 };
  if (!res.ok) throw await failure(res);
  const data = await res.json();
  if (data && data.server_time) noteServerTime(data.server_time);
  return { status: 200, data, etag: res.headers.get('ETag') || '' };
}

// Text preview of a blob. Resolves to { text, size, truncated, redacted }.
export async function getBlobText(swarmId, ref) {
  const res = await request(blobPath(swarmId, ref));
  if (!res.ok) throw await failure(res);
  return {
    text: await res.text(),
    size: Number(res.headers.get('X-Swarm-Blob-Size')) || 0,
    truncated: res.headers.get('X-Swarm-Truncated') === 'true',
    redacted: res.headers.get('X-Swarm-Redacted') === 'true',
  };
}

// Saves the original bytes through a short-lived object URL; nothing is linked or opened.
export async function downloadBlob(swarmId, ref) {
  const res = await request(blobPath(swarmId, ref) + '?download=1');
  if (!res.ok) throw await failure(res);
  const url = URL.createObjectURL(await res.blob());
  const a = document.createElement('a');
  a.href = url;
  a.download = String(ref).replace(/[^A-Za-z0-9._-]+/g, '_');
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function blobPath(swarmId, ref) {
  return '/api/swarms/' + encodeURIComponent(swarmId) + '/blobs/' + encodeURIComponent(ref);
}

export function swarmPath(swarmId, ...parts) {
  return '/api/swarms/' + encodeURIComponent(swarmId) + parts.map((p) => '/' + p).join('');
}

export function query(params) {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v != null && v !== '') q.set(k, v);
  const s = q.toString();
  return s ? '?' + s : '';
}
