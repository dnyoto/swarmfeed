// Topology tab: who exists (agents and their sub-agents) beside what they are doing (jobs).

import { h, dot, pill, label, compact, firstLine, TERMINAL, SUB_FINISHED } from './dom.js';

const ATTENTION = new Set(['AWAITING_RECOVERY_CONFIRM', 'BLOCKED']);

// One tree row: an expand/collapse control plus the button that opens the drawer.
function row(ctx, opts, children) {
  const { key, kind, id, cells, data, title } = opts;
  const has = children && children.length > 0;
  const open = has && !ctx.ui.collapsed.has(key);
  const twist = h('button', {
    class: ['twist', !has && 'none'],
    type: 'button',
    tabindex: '-1',
    aria: { label: open ? 'Collapse' : 'Expand', hidden: has ? null : 'true' },
    on: {
      click: () => {
        if (open) ctx.ui.collapsed.add(key); else ctx.ui.collapsed.delete(key);
        ctx.rerender();
      },
    },
  }, has ? (open ? '▾' : '▸') : '');
  const main = h('button', {
    class: 'rowmain',
    type: 'button',
    title,
    data: { fkey: key },
    on: { click: () => ctx.open({ kind, id }) },
  }, cells);
  return h('li', { role: 'treeitem', aria: { expanded: has ? String(open) : null } },
    h('div', { class: ['row', ctx.isSelected(kind, id) && 'selected'], data },
      twist, main),
    open ? h('ul', { role: 'group' }, children) : null);
}

// Arrow keys: up/down move between visible rows, left/right collapse/expand.
function treeKeys(tree) {
  tree.addEventListener('keydown', (e) => {
    const main = e.target.closest && e.target.closest('.rowmain');
    if (!main) return;
    const all = [...tree.querySelectorAll('.rowmain')];
    const i = all.indexOf(main);
    if (e.key === 'ArrowDown' && all[i + 1]) all[i + 1].focus();
    else if (e.key === 'ArrowUp' && all[i - 1]) all[i - 1].focus();
    else if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
      const item = main.closest('[role="treeitem"]');
      const expanded = item.getAttribute('aria-expanded');
      if ((e.key === 'ArrowRight' && expanded === 'false') || (e.key === 'ArrowLeft' && expanded === 'true')) {
        item.querySelector('.twist').click();
      }
    } else return;
    e.preventDefault();
  });
}

// ---------- agents ----------

function subagentRow(ctx, s, bySub) {
  const kids = (bySub.get(s.id) || []).map((k) => subagentRow(ctx, k, bySub));
  const tokens = s.token_usage ? s.token_usage.non_cache_tokens : NaN;
  return row(ctx, {
    key: 'sub:' + s.id,
    kind: 'subagent',
    id: s.id,
    cells: [
      dot(s.status, s.status === 'RUNNING'),
      h('span', { class: 'src' }, 'native'),
      h('span', { class: 'title' }, s.title || s.agent_type || s.id),
      h('span', { class: 'meta' }, label(s.status)),
      Number.isFinite(tokens) ? h('span', { class: 'chip', title: 'Input plus output tokens, cache reads excluded' }, compact(tokens) + ' tok') : null,
    ],
  }, kids);
}

function finishedGroup(ctx, parentKey, list, bySub) {
  const key = 'fin:' + parentKey;
  const open = ctx.ui.showFinished.has(key);
  return h('li', { role: 'treeitem', aria: { expanded: String(open) } },
    h('div', { class: 'row' },
      h('button', {
        class: 'rowmain',
        type: 'button',
        data: { fkey: key },
        on: {
          click: () => {
            if (open) ctx.ui.showFinished.delete(key); else ctx.ui.showFinished.add(key);
            ctx.rerender();
          },
        },
      }, h('span', { class: 'meta' }, (open ? '▾ ' : '▸ ') + list.length + ' finished sub-agent' + (list.length === 1 ? '' : 's')))),
    open ? h('ul', { role: 'group' }, list.map((s) => subagentRow(ctx, s, bySub))) : null);
}

function agentRow(ctx, a, model) {
  const { childAgents, subsByAgent, bySub, mirror, jobCount } = model;
  const kids = (childAgents.get(a.agent_id) || []).map((c) => agentRow(ctx, c, model));
  const subs = subsByAgent.get(a.agent_id) || [];
  const live = subs.filter((s) => !SUB_FINISHED.has(s.status));
  const done = subs.filter((s) => SUB_FINISHED.has(s.status));
  for (const s of live) kids.push(subagentRow(ctx, s, bySub));
  if (done.length) kids.push(finishedGroup(ctx, a.agent_id, done, bySub));

  const fp = a.fingerprint || {};
  const m = mirror.get(a.agent_id);
  const status = a.effective_status || a.status;
  // One state word: a problem status wins; otherwise what the agent says it is doing.
  const word = status !== 'ONLINE' ? label(status) : fp.work_state ? label(fp.work_state) : 'Online';
  const jobs = jobCount.get(a.agent_id) || 0;
  const hidden = m && (m.mirror_status === 'unavailable' || m.mirror_status === 'error');
  return row(ctx, {
    key: 'agent:' + a.agent_id,
    kind: 'agent',
    id: a.agent_id,
    data: { agent: a.agent_id },
    title: [a.cli_harness, a.model && a.model.name].filter(Boolean).join(' · '),
    cells: [
      dot(status, status === 'ONLINE' && fp.work_state === 'WORKING'),
      h('span', { class: 'name mono' }, a.agent_id),
      a.parent_agent_id ? h('span', { class: 'src' }, 'swarm') : null,
      h('span', { class: 'meta' }, word),
      jobs ? h('span', { class: 'meta' }, jobs + (jobs === 1 ? ' job' : ' jobs')) : null,
      hidden ? h('span', { class: 'chip', title: 'Its sub-agents cannot be shown: ' + label(m.mirror_reason) }, 'sub-agents hidden') : null,
    ],
  }, kids);
}

function agentModel(snap) {
  const agents = snap.agents || [];
  const ids = new Set(agents.map((a) => a.agent_id));
  const childAgents = new Map();
  const roots = [];
  for (const a of agents) {
    if (a.parent_agent_id && ids.has(a.parent_agent_id)) push(childAgents, a.parent_agent_id, a);
    else roots.push(a);
  }
  const subs = snap.native_subagents || [];
  const subIds = new Set(subs.map((s) => s.id));
  const subsByAgent = new Map();
  const bySub = new Map();
  for (const s of subs) {
    if (s.parent_subagent_id && subIds.has(s.parent_subagent_id)) push(bySub, s.parent_subagent_id, s);
    else push(subsByAgent, s.parent_agent_id, s);
  }
  const mirror = new Map((snap.mirror_statuses || []).map((m) => [m.agent_id, m]));
  const jobCount = new Map();
  for (const j of snap.jobs || []) {
    if (j.owner_agent_id && !TERMINAL.has(j.status)) jobCount.set(j.owner_agent_id, (jobCount.get(j.owner_agent_id) || 0) + 1);
  }
  return { roots, childAgents, subsByAgent, bySub, mirror, jobCount };
}

function push(map, key, value) {
  const list = map.get(key);
  if (list) list.push(value); else map.set(key, [value]);
}

function agentsPane(ctx, snap) {
  const model = agentModel(snap);
  const tree = h('ul', { class: 'tree', role: 'tree', aria: { label: 'Agents' } },
    model.roots.map((a) => agentRow(ctx, a, model)));
  treeKeys(tree);
  const subs = (snap.native_subagents || []).length;
  return h('section', { class: 'panel' },
    h('header', null, h('h2', null, 'Agents'),
      h('span', { class: 'note' }, (snap.agents || []).length + ' registered, ' + subs + ' sub-agent' + (subs === 1 ? '' : 's') + ' seen')),
    h('div', { class: 'body scroll', data: { scroll: 'agents' } },
      model.roots.length ? tree : h('p', { class: 'empty' }, 'No agents have registered in this swarm.')));
}

// ---------- jobs ----------

function jobRow(ctx, j, kidsOf, visible, openQ) {
  const kids = (kidsOf.get(j.job_id) || []).filter((k) => visible.has(k.job_id))
    .map((k) => jobRow(ctx, k, kidsOf, visible, openQ));
  const deps = j.depends_on_job_ids || [];
  return row(ctx, {
    key: 'job:' + j.job_id,
    kind: 'job',
    id: j.job_id,
    data: { owner: j.owner_agent_id || '' },
    cells: [
      pill(j.status),
      openQ.has(j.job_id) ? pill('OPEN', 'Question') : null,
      h('span', { class: 'title' }, firstLine(j.prompt) || j.job_id),
      j.owner_agent_id ? h('span', { class: 'meta mono' }, j.owner_agent_id) : h('span', { class: 'meta' }, 'unowned'),
      deps.length ? h('span', { class: 'chip', title: deps.join(', ') }, 'depends on ' + deps.length) : null,
    ],
  }, kids);
}

function jobsPane(ctx, snap) {
  const jobs = snap.jobs || [];
  const byId = new Map(jobs.map((j) => [j.job_id, j]));
  const kidsOf = new Map();
  const roots = [];
  for (const j of jobs) {
    if (j.parent_job_id && byId.has(j.parent_job_id)) push(kidsOf, j.parent_job_id, j);
    else roots.push(j);
  }
  const openQ = new Set((snap.questions || []).filter((q) => q.status === 'OPEN').map((q) => q.job_id));

  const filter = ctx.ui.jobFilter;
  const query = ctx.ui.jobQuery.trim().toLowerCase();
  const haystack = (j) => [j.prompt, j.job_id, j.owner_agent_id, j.status, label(j.status), ...(j.intent_tags || [])]
    .join('\n').toLowerCase();
  const wanted = (j) => (filter === 'all'
    || (filter === 'active' && !TERMINAL.has(j.status))
    || (filter === 'attention' && (ATTENTION.has(j.status) || openQ.has(j.job_id))))
    && (!query || haystack(j).includes(query));
  const visible = new Set();
  for (const j of jobs) {
    if (!wanted(j)) continue;
    for (let cur = j; cur && !visible.has(cur.job_id); cur = byId.get(cur.parent_job_id)) visible.add(cur.job_id);
  }

  const shownRoots = roots.filter((j) => visible.has(j.job_id))
    .sort((a, b) => String(b.created_at).localeCompare(String(a.created_at)));
  const tree = h('ul', { class: 'tree', role: 'tree', aria: { label: 'Jobs' } },
    shownRoots.map((j) => jobRow(ctx, j, kidsOf, visible, openQ)));
  treeKeys(tree);

  const setFilter = (value) => { ctx.ui.jobFilter = value; ctx.rerender(); };
  const filterButton = (value, text) => h('button', {
    class: 'btn small',
    type: 'button',
    aria: { pressed: String(filter === value) },
    data: { fkey: 'jobfilter:' + value },
    on: { click: () => setFilter(value) },
  }, text);

  const emptyText = {
    active: 'No job is in progress.',
    attention: 'No job needs attention.',
    all: 'No jobs have been submitted in this swarm.',
  }[filter];

  return h('section', { class: 'panel' },
    h('header', null, h('h2', null, 'Jobs'), h('span', { class: 'grow' }),
      h('input', {
        type: 'search',
        class: 'filter',
        placeholder: 'Filter jobs',
        value: ctx.ui.jobQuery,
        aria: { label: 'Filter jobs' },
        data: { fkey: 'job-query' },
        on: {
          input: (e) => { ctx.ui.jobQuery = e.target.value; if (!e.isComposing) ctx.rerender(); },
          compositionend: () => ctx.rerender(),
        },
      }),
      filterButton('active', 'Active'), filterButton('attention', 'Needs attention'), filterButton('all', 'All')),
    h('div', { class: 'body scroll', data: { scroll: 'jobs' } },
      shownRoots.length ? tree : query ? h('div', { class: 'empty' },
        h('p', null, 'No jobs match "' + ctx.ui.jobQuery.trim() + '".'),
        h('p', null, h('button', { class: 'btn small', type: 'button', data: { fkey: 'job-query-clear' }, on: { click: () => { ctx.ui.jobQuery = ''; ctx.rerender(); } } },
          'Clear filter'))) : h('div', { class: 'empty' },
        h('p', null, emptyText),
        filter !== 'all' && jobs.length
          ? h('p', null, h('button', { class: 'linkish', type: 'button', data: { fkey: 'jobs-showall' }, on: { click: () => setFilter('all') } },
            'Show all ' + jobs.length + ' jobs'))
          : null),
      h('p', { class: 'caption' }, visible.size + ' of ' + jobs.length
        + ' jobs shown. The data holds every unfinished job and the most recent finished ones.')));
}

// Hovering or focusing an agent marks the jobs it owns, and the other way round.
function crossHighlight(root) {
  const clear = () => { for (const r of root.querySelectorAll('.row.hl')) r.classList.remove('hl'); };
  const mark = (e) => {
    const r = e.target.closest && e.target.closest('.row');
    clear();
    if (!r) return;
    const agent = r.dataset.agent;
    const owner = r.dataset.owner;
    for (const other of root.querySelectorAll('.row')) {
      if ((agent && other.dataset.owner === agent) || (owner && other.dataset.agent === owner)) other.classList.add('hl');
    }
  };
  root.addEventListener('mouseover', mark);
  root.addEventListener('focusin', mark);
  root.addEventListener('mouseleave', clear);
  root.addEventListener('focusout', clear);
}

export function renderTopology(ctx, snap) {
  const root = h('div', { class: 'split' }, agentsPane(ctx, snap), jobsPane(ctx, snap));
  crossHighlight(root);
  return root;
}
