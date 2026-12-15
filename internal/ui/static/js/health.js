// Health tab: the machinery behind the agents.

import { h, pill, label, ago, until, kv, num } from './dom.js';

function table(headers, rows, empty) {
  if (!rows.length) return h('p', { class: 'empty' }, empty);
  return h('div', { class: 'tablewrap' },
    h('table', null,
      h('thead', null, h('tr', null, headers.map((t) => h('th', { scope: 'col' }, t)))),
      h('tbody', null, rows.map((cells) => h('tr', null, cells.map((c) => h('td', { class: 'wrap' }, c)))))));
}

function panel(title, note, ...body) {
  return h('section', { class: 'panel' },
    h('header', null, h('h2', null, title), note ? h('span', { class: 'note' }, note) : null),
    ...body);
}

export function renderHealth(ctx, snap) {
  const now = ctx.now();
  const mirror = new Map((snap.mirror_statuses || []).map((m) => [m.agent_id, m]));
  const agentButton = (id) => h('button', {
    class: 'linkish mono', type: 'button', data: { fkey: 'health:agent:' + id }, on: { click: () => ctx.open({ kind: 'agent', id }) },
  }, id);

  const agents = (snap.agents || []).map((a) => {
    const m = mirror.get(a.agent_id);
    return [
      agentButton(a.agent_id),
      pill(a.effective_status || a.status),
      a.cli_harness || '—',
      a.cli_pid ? String(a.cli_pid) : '—',
      a.sentinel_pid ? String(a.sentinel_pid) : '—',
      a.shutdown_reason || '—',
      a.has_resume_handle ? 'yes' + (a.session_ref_source ? ' (' + a.session_ref_source + ')' : '') : 'no',
      m ? (m.mirror_status === 'active' ? 'active, ' + m.mirror_count + ' seen' : label(m.mirror_status) + ': ' + label(m.mirror_reason)) : '—',
    ];
  });

  const locks = (snap.locks || []).map((l) => [
    h('span', { class: 'mono' }, l.repo_path || l.conflict_key || ''),
    h('span', { class: 'mono' }, l.worktree_root || ''),
    l.holder_agent_id ? agentButton(l.holder_agent_id) : '—',
    ago(l.created_at, now),
  ]);

  const recoveries = (snap.pending_recoveries || []).map((r) => [
    agentButton(r.agent_id), r.harness || '—', r.mode || '—', ago(r.created_at, now), until(r.expires_at, now),
  ]);

  const sw = snap.sweeper;
  const graceActive = sw && sw.recovery_grace_until && Date.parse(sw.recovery_grace_until) > now;
  const c = snap.classifier || {};
  const r = snap.rates || {};

  return h('div', { class: 'stack' },
    panel('Agent processes', 'Process ids are recorded from schema v3 on.',
      table(['Agent', 'Status', 'CLI', 'CLI process', 'Sentinel process', 'Last shutdown', 'Can be resumed', 'Sub-agent view'],
        agents, 'No agents have registered in this swarm.')),
    panel('File locks', 'Lock renewals are not signalled to this page, so no countdown is shown.',
      table(['Path', 'Worktree', 'Holder', 'Held since'], locks, 'No file is locked.')),
    panel('Pending recoveries', 'Launches prepared by swarmctl recover that have not started yet.',
      table(['Agent', 'CLI', 'Mode', 'Prepared', 'Expires in'], recoveries, 'None.')),
    panel('Sweeper and rates', null,
      h('div', { class: 'body' }, kv([
        ['Sweeper holder', sw ? h('span', { class: 'mono' }, sw.holder_id || '—') : 'No sweeper has run'],
        ['Recovery grace', graceActive ? h('span', null, 'active for ', until(sw.recovery_grace_until, now)) : 'not active'],
        ['Urgent escalations, last hour', num(r.urgent_escalations_1h)],
        ['Posts counted by the rate limiter, last hour', num(r.post_rate_count_1h)],
        ['Late discoveries, total', num(r.late_discoveries_total)],
        ['Classifier calls, last hour / 24 hours', num(c.calls_1h) + ' / ' + num(c.calls_24h)],
        ['Classifier cost, last hour / 24 hours', '$' + Number(c.cost_usd_1h || 0).toFixed(4) + ' / $' + Number(c.cost_usd_24h || 0).toFixed(4)],
        ['Classifier hourly cap', '$' + Number(c.max_usd_per_hour || 0).toFixed(2)],
      ]))));
}
