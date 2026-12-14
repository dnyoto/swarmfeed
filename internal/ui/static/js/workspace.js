// Workspace frame: header, attention strip, tabs. Each tab's content lives in its own module.

import { h, pill, ago, firstLine, family } from './dom.js';
import { renderTopology } from './topology.js';
import { renderBoard } from './board.js';
import { renderTimeline } from './timeline.js';
import { renderHealth } from './health.js';

const TABS = [
  ['topology', 'Topology', renderTopology],
  ['board', 'Board', renderBoard],
  ['timeline', 'Timeline', renderTimeline],
  ['health', 'Health', renderHealth],
];

const JOB_ATTENTION = new Set(['AWAITING_RECOVERY_CONFIRM', 'BLOCKED']);

// Everything in a snapshot that is waiting on the human, most urgent first.
export function attentionItems(snap) {
  const items = [];
  for (const q of snap.questions || []) if (q.status === 'OPEN') items.push({ type: 'question', q });
  for (const j of snap.jobs || []) if (JOB_ATTENTION.has(j.status)) items.push({ type: 'job', j });
  for (const a of snap.agents || []) if (a.heartbeat_stale) items.push({ type: 'agent', a });
  for (const r of snap.pending_recoveries || []) items.push({ type: 'recovery', r });
  return items;
}

function openButton(ctx, kind, id, text) {
  return h('button', {
    class: 'linkish',
    type: 'button',
    data: { fkey: 'att:' + kind + ':' + id },
    on: { click: () => ctx.open({ kind, id }) },
  }, text || id);
}

function attentionRow(ctx, item) {
  if (item.type === 'question') {
    const q = item.q;
    return h('li', null,
      pill('OPEN', 'Question'),
      h('div', { class: 'what' },
        h('div', { class: 'wrap' }, firstLine(q.prompt, 300)),
        q.options && q.options.length
          ? h('ol', { class: 'note' }, q.options.map((o, i) => h('li', { class: 'wrap' }, (i + 1) + '. ' + firstLine(o, 200))))
          : null,
        h('div', { class: 'note wrap' }, 'Asked by ' + firstLine(q.asked_by || 'unknown', 60))),
      q.job_id ? openButton(ctx, 'job', q.job_id, 'Open job') : null);
  }
  if (item.type === 'job') {
    const j = item.j;
    return h('li', null,
      pill(j.status),
      h('div', { class: 'what clip' }, firstLine(j.prompt, 200)),
      openButton(ctx, 'job', j.job_id, 'Open job'));
  }
  if (item.type === 'agent') {
    const a = item.a;
    return h('li', null,
      pill('STALE_HEARTBEAT'),
      h('div', { class: 'what' }, 'No heartbeat from ', h('span', { class: 'mono' }, a.agent_id),
        ' within the lease time. Its sentinel may have stopped; the agent itself may still be running.'),
      openButton(ctx, 'agent', a.agent_id, 'Open agent'));
  }
  const r = item.r;
  return h('li', null,
    pill('PROVISIONAL', 'Recovery pending'),
    h('div', { class: 'what' }, 'A recovery launch for ', h('span', { class: 'mono' }, r.agent_id),
      ' (', r.harness || 'unknown harness', ') has not started yet.'),
    openButton(ctx, 'agent', r.agent_id, 'Open agent'));
}

function strip(ctx, items) {
  return h('section', { class: 'strip', id: 'attention-strip', aria: { label: 'Needs you' } },
    h('header', null,
      h('h2', null, items.length === 1 ? '1 item needs you' : items.length + ' items need you'),
      h('span', { class: 'note' }, 'This page is read-only: answer from the agent\'s terminal.')),
    h('ul', null, items.map((it) => attentionRow(ctx, it))));
}

function tabs(ctx) {
  const { route } = ctx.state;
  const base = '#/swarms/' + encodeURIComponent(route.id);
  const list = h('div', { class: 'tabs', role: 'tablist', aria: { label: 'Workspace views' } },
    TABS.map(([key, text]) => h('a', {
      role: 'tab',
      href: key === 'topology' ? base : base + '/' + key,
      aria: { selected: String(route.tab === key) },
      tabindex: route.tab === key ? '0' : '-1',
      data: { fkey: 'tab:' + key },
    }, text)));
  list.addEventListener('keydown', (e) => {
    if (e.key !== 'ArrowRight' && e.key !== 'ArrowLeft') return;
    const all = [...list.querySelectorAll('[role="tab"]')];
    const i = all.indexOf(document.activeElement);
    if (i < 0) return;
    const next = all[(i + (e.key === 'ArrowRight' ? 1 : all.length - 1)) % all.length];
    next.focus();
    next.click();
    e.preventDefault();
  });
  return list;
}

export function renderWorkspace(ctx) {
  const { state } = ctx;
  const id = state.route.id;
  const snap = ctx.snap;
  const root = h('div');

  if (state.notFound.has(id)) {
    root.append(h('div', { class: 'empty' },
      h('p', null, 'This dashboard does not know a swarm with id ', h('code', null, id), '.'),
      h('p', null, h('a', { href: '#/swarms' }, 'Back to all swarms'))));
    return root;
  }
  if (!snap) {
    root.append(h('p', { class: 'empty' }, state.sync === 'down' ? 'Cannot reach the dashboard server.' : 'Loading…'));
    return root;
  }

  const now = ctx.now();
  root.append(h('div', { class: 'pagehead' },
    h('h1', null, snap.name || id),
    h('span', { class: 'path wrap' }, snap.workspace_root || ''),
    h('span', { class: 'grow' }),
    h('span', { class: 'note' }, 'Last change seen ', ago(snap.snapshot_generated_at, now))));

  if (snap.health && snap.health !== 'ok') {
    root.append(h('div', { class: ['banner', family(snap.health)], role: 'alert' },
      h('strong', null, 'This swarm could not be read fully. '),
      snap.health_message || snap.health));
  }

  const items = attentionItems(snap);
  if (items.length) root.append(strip(ctx, items));

  root.append(tabs(ctx));
  const tab = TABS.find(([key]) => key === state.route.tab) || TABS[0];
  root.append(h('div', { role: 'tabpanel', aria: { label: tab[1] } }, tab[2](ctx, snap)));
  return root;
}
