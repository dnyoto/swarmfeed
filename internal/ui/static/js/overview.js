// "All swarms": one card per swarm.

import { h, family, ago } from './dom.js';

// First match wins. Returns [status key for colour, label].
export function cardStatus(s) {
  if (s.health === 'missing') return ['missing', 'Missing'];
  if (s.health === 'dir_not_writable') return ['dir_not_writable', 'Folder not writable'];
  if (s.health === 'schema_too_new') return ['schema_too_new', 'Newer version'];
  if (s.health && s.health !== 'ok') return ['error', 'Error'];
  if (s.jobs_needing_input > 0 || s.open_questions > 0) return ['NEEDS_HUMAN_INPUT', 'Needs input'];
  if (s.agents_stale_heartbeat > 0) return ['STALE_HEARTBEAT', 'Heartbeat stale'];
  if (s.jobs_active > 0) return ['active', 'Active'];
  return ['idle', 'Idle'];
}

export function needsAttention(s) {
  const key = cardStatus(s)[0];
  return key !== 'active' && key !== 'idle' && key !== 'missing';
}

function stat(n, text, warn) {
  return h('div', { class: ['stat', warn && n > 0 && 'warn'] },
    h('div', { class: 'n' }, String(n ?? 0)),
    h('div', { class: 'l' }, text));
}

function card(s, now) {
  const [key, text] = cardStatus(s);
  const ok = !s.health || s.health === 'ok';
  return h('a', {
    class: ['card', family(key)],
    href: '#/swarms/' + encodeURIComponent(s.id),
    data: { fkey: 'card:' + s.id },
  },
  h('div', { class: 'title' },
    h('h2', { class: 'clip' }, s.name || s.id),
    h('span', { class: ['pill', family(key)] }, text)),
  h('div', { class: 'path clip', title: s.workspace_root }, s.workspace_root || ''),
  ok
    ? h('div', { class: 'stats' },
      stat((s.agents_online ?? 0) + ' / ' + (s.agents_total ?? 0), 'agents online'),
      stat(s.agents_stale_heartbeat, 'stale heartbeats', true),
      stat(s.jobs_active, 'active jobs'),
      stat(s.jobs_needing_input, 'jobs need input', true),
      stat(s.open_questions, 'open questions', true),
      stat(s.active_locks, 'file locks'))
    : h('p', { class: 'wrap' }, s.health_message || 'This swarm could not be read.'),
  h('div', { class: 'foot' }, 'Last activity ', ago(s.last_activity_at, now)));
}

export function renderOverview(ctx) {
  const { state, ui } = ctx;
  const now = ctx.now();
  const root = h('div', null, h('div', { class: 'pagehead' }, h('h1', null, 'All swarms')));

  if (!state.swarms) {
    root.append(h('p', { class: 'empty' }, state.sync === 'down' ? 'Cannot reach the dashboard server.' : 'Loading…'));
    return root;
  }

  const missing = state.swarms.filter((s) => s.health === 'missing');
  const shown = state.swarms
    .filter((s) => ui.showMissing || s.health !== 'missing')
    .sort((a, b) => (needsAttention(b) - needsAttention(a))
      || String(b.last_activity_at || '').localeCompare(String(a.last_activity_at || '')));

  if (!shown.length) {
    root.append(h('div', { class: 'empty' },
      h('p', null, 'No swarms to show.'),
      h('p', null, 'A swarm appears here once an agent has used it with this version of swarmctl. To add one yourself, ',
        'start ', h('code', null, 'swarmctl ui'), ' from its folder, or pass ', h('code', null, '--swarm <folder>'),
        ' or ', h('code', null, '--scan <parent folder>'), '.')));
  } else {
    root.append(h('div', { class: 'cards' }, shown.map((s) => card(s, now))));
  }

  if (missing.length) {
    root.append(h('p', { class: 'caption' },
      h('button', {
        class: 'linkish',
        type: 'button',
        data: { fkey: 'toggle-missing' },
        on: { click: () => { ui.showMissing = !ui.showMissing; ctx.rerender(); } },
      }, ui.showMissing ? 'Hide missing' : 'Show missing (' + missing.length + ')'),
      ' — registered swarms whose database is no longer on disk.'));
  }
  return root;
}
