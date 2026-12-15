// Board tab: what agents posted (threads) and what one agent's inbox received (the project calls this its "For You" feed).

import { h, pill, ago, chips, kv, num, redactedBadge } from './dom.js';
import { getJSON, swarmPath, query } from './api.js';

const BLOB_REF = /^blob:sha256:[0-9a-f]{64}$/;

export function blobButtons(ctx, refs) {
  if (!refs || !refs.length) return null;
  return h('span', { class: 'chips' }, refs.map((ref) => (BLOB_REF.test(String(ref))
    ? h('button', {
      class: 'chip',
      type: 'button',
      title: ref,
      data: { fkey: 'blob:' + ref },
      on: { click: () => ctx.open({ kind: 'blob', id: ref }) },
    }, 'attachment ' + String(ref).slice(-8))
    : h('span', { class: 'chip', title: ref }, ref))));
}

export function postBody(ctx, p, now) {
  return h('article', { class: 'post' },
    h('div', { class: 'head' },
      h('span', { class: 'mono' }, p.author_id || 'unknown'),
      h('span', { class: 'chip' }, p.kind || 'POST'),
      p.urgency_hint === 'URGENT' ? pill('URGENT', 'Urgent') : null,
      p.pinned ? h('span', { class: 'chip' }, 'pinned') : null,
      redactedBadge(p),
      h('span', { class: 'muted' }, ago(p.created_at, now))),
    p.summary ? h('div', { class: 'summary wrap' }, p.summary) : null,
    p.body ? h('div', { class: 'bodytext pre', tabindex: '0' }, p.body) : null,
    h('div', { class: 'chips' },
      chips(p.tags),
      chips(p.scope_files, 'mono'),
      (p.mentions || []).length ? chips(p.mentions.map((m) => '@' + m)) : null,
      blobButtons(ctx, p.artifact_refs)));
}

async function loadOlder(ctx, snap) {
  const id = ctx.swarmId;
  const o = ctx.ui.older.get(id) || { posts: [], cursor: '', done: false, loading: false, error: '' };
  ctx.ui.older.set(id, o);
  if (o.loading) return;
  o.loading = true;
  ctx.rerender();
  try {
    const have = new Set([...(snap.posts || []), ...o.posts].map((p) => p.post_id));
    for (let round = 0; round < 2; round++) {
      const r = await getJSON(swarmPath(id, 'posts') + query({ cursor: o.cursor, limit: 100 }));
      const fresh = (r.data.posts || []).filter((p) => !have.has(p.post_id));
      o.posts.push(...fresh);
      o.cursor = r.data.next_cursor || '';
      o.done = !o.cursor;
      if (fresh.length || o.done) break;
    }
    o.error = '';
  } catch (e) {
    o.error = e.message;
  }
  o.loading = false;
  ctx.rerender();
}

function threadsPane(ctx, snap) {
  const now = ctx.now();
  const older = ctx.ui.older.get(ctx.swarmId);
  const seen = new Map();
  for (const p of [...(snap.posts || []), ...(older ? older.posts : [])]) if (!seen.has(p.post_id)) seen.set(p.post_id, p);
  const all = [...seen.values()];

  const threads = new Map();
  for (const p of all) {
    const key = p.thread_id || p.post_id;
    const t = threads.get(key) || { key, posts: [] };
    t.posts.push(p);
    threads.set(key, t);
  }
  const kinds = [...new Set(all.map((p) => p.kind).filter(Boolean))].sort();
  const kind = kinds.includes(ctx.ui.kind) ? ctx.ui.kind : '';
  const query = ctx.ui.postQuery.trim().toLowerCase();
  const haystack = (p) => [p.summary, p.body, p.author_id, ...(p.tags || []), ...(p.scope_files || [])].join('\n').toLowerCase();
  const list = [...threads.values()]
    .filter((t) => (!kind || t.posts.some((p) => p.kind === kind)) && (!query || t.posts.some((p) => haystack(p).includes(query))))
    .map((t) => {
      t.posts.sort((a, b) => String(a.created_at).localeCompare(String(b.created_at)));
      t.root = t.posts.find((p) => !p.parent_post_id) || t.posts[0];
      t.last = t.posts[t.posts.length - 1];
      return t;
    })
    .sort((a, b) => String(b.last.created_at).localeCompare(String(a.last.created_at)));

  const items = list.map((t) => {
    const open = ctx.ui.openThreads.has(t.key);
    const replies = t.posts.length - 1;
    return h('li', { class: 'thread' },
      h('button', {
        class: 'rowmain',
        type: 'button',
        aria: { expanded: String(open) },
        data: { fkey: 'thread:' + t.key },
        on: {
          click: () => {
            if (open) ctx.ui.openThreads.delete(t.key); else ctx.ui.openThreads.add(t.key);
            ctx.rerender();
          },
        },
      },
      h('span', { class: 'meta' }, open ? '▾' : '▸'),
      h('span', { class: 'chip' }, t.root.kind || 'POST'),
      t.posts.some((p) => p.urgency_hint === 'URGENT') ? pill('URGENT', 'Urgent') : null,
      h('span', { class: 'title' }, t.root.summary || '(no summary)'),
      h('span', { class: 'meta mono' }, t.root.author_id || ''),
      h('span', { class: 'meta' }, replies === 0 ? 'no replies' : replies + (replies === 1 ? ' reply' : ' replies')),
      h('span', { class: 'meta' }, ago(t.last.created_at, now))),
      open ? h('div', { class: 'posts' }, t.posts.map((p) => postBody(ctx, p, now))) : null);
  });

  const canLoadOlder = (snap.posts || []).length >= 100 ? !(older && older.done) : !!(older && older.cursor);
  return h('section', { class: 'panel' },
    h('header', null, h('h2', null, 'Board'), h('span', { class: 'grow' }),
      h('input', {
        type: 'search',
        class: 'filter',
        placeholder: 'Filter posts',
        value: ctx.ui.postQuery,
        aria: { label: 'Filter posts' },
        data: { fkey: 'post-query' },
        on: {
          input: (e) => { ctx.ui.postQuery = e.target.value; if (!e.isComposing) ctx.rerender(); },
          compositionend: () => ctx.rerender(),
        },
      }),
      h('label', { class: 'note', for: 'kind-filter' }, 'Kind'),
      h('select', {
        id: 'kind-filter',
        value: kind,
        data: { fkey: 'kind-filter' },
        on: { change: (e) => { ctx.ui.kind = e.target.value; ctx.rerender(); } },
      }, h('option', { value: '' }, 'All'), kinds.map((k) => h('option', { value: k }, k)))),
    h('div', { class: 'scroll', data: { scroll: 'threads' } },
      items.length ? h('ul', null, items)
        : (query || kind) && all.length ? h('div', { class: 'empty' },
          h('p', null, query ? 'No posts match "' + ctx.ui.postQuery.trim() + '".' : 'No posts of this kind.'),
          h('p', null, h('button', { class: 'btn small', type: 'button', data: { fkey: 'post-query-clear' }, on: { click: () => { ctx.ui.postQuery = ''; ctx.ui.kind = ''; ctx.rerender(); } } },
            'Clear filter')))
          : h('p', { class: 'empty' }, 'Nothing has been posted to the board.')),
    h('div', { class: 'body' },
      h('p', { class: 'caption' }, list.length + ' of ' + threads.size + ' threads shown, from ' + all.length + ' posts loaded. ',
        query ? 'The filter searches loaded posts only. ' : '',
        canLoadOlder
          ? h('button', { class: 'linkish', type: 'button', disabled: older && older.loading, data: { fkey: 'older' }, on: { click: () => loadOlder(ctx, snap) } },
            older && older.loading ? 'Loading…' : 'Load older posts')
          : 'That is every post.'),
      older && older.error ? h('p', { class: 'caption' }, 'Could not load older posts: ' + older.error) : null));
}

// ---------- agent inbox ----------

const LANES = ['URGENT', 'JOB_OFFER', 'ORIGIN_RELAY', 'ROUTINE'];

async function fetchInbox(ctx, lens, more) {
  lens.loading = true;
  try {
    const r = await getJSON(swarmPath(ctx.swarmId, 'agents', encodeURIComponent(lens.agent), 'inbox')
      + query({ lane: lens.lane, cursor: more ? lens.cursor : '', limit: 50 }));
    if (ctx.ui.inbox !== lens) return; // the user moved on
    lens.items = more ? lens.items.concat(r.data.items || []) : r.data.items || [];
    lens.cursor = r.data.next_cursor || '';
    lens.late = r.data.late_discoveries || 0;
    lens.error = '';
  } catch (e) {
    if (ctx.ui.inbox !== lens) return;
    lens.error = e.message;
  }
  lens.loading = false;
  ctx.rerender();
}

function lensPane(ctx, snap) {
  const now = ctx.now();
  const agents = (snap.agents || []).map((a) => a.agent_id);
  const agent = agents.includes(ctx.ui.lensAgent) ? ctx.ui.lensAgent : agents[0] || '';
  const lane = ctx.ui.lensLane;
  const key = [ctx.swarmId, agent, lane, snap.semantic_hash].join('|');

  let lens = ctx.ui.inbox;
  if (agent && (!lens || lens.key !== key)) {
    const keep = lens && lens.agent === agent && lens.lane === lane ? lens.items : [];
    lens = { key, agent, lane, items: keep, cursor: '', late: lens ? lens.late : 0, loading: true, error: '' };
    ctx.ui.inbox = lens;
    fetchInbox(ctx, lens, false);
  }

  const items = lens ? lens.items : [];
  const c = snap.classifier || {};
  return h('section', { class: 'panel' },
    h('header', null, h('h2', null, 'Agent inbox'), h('span', { class: 'grow' }),
      h('label', { class: 'visually-hidden', for: 'lens-agent' }, 'Agent'),
      h('select', {
        id: 'lens-agent',
        value: agent,
        data: { fkey: 'lens-agent' },
        on: { change: (e) => { ctx.ui.lensAgent = e.target.value; ctx.rerender(); } },
      }, agents.map((a) => h('option', { value: a }, a))),
      h('label', { class: 'visually-hidden', for: 'lens-lane' }, 'Lane'),
      h('select', {
        id: 'lens-lane',
        value: lane,
        data: { fkey: 'lens-lane' },
        on: { change: (e) => { ctx.ui.lensLane = e.target.value; ctx.rerender(); } },
      }, h('option', { value: '' }, 'All lanes'), LANES.map((l) => h('option', { value: l }, l)))),
    h('div', { class: 'body' },
      h('p', { class: 'note' }, 'What the feed delivered to this agent\'s inbox, newest first.')),
    h('div', { class: 'scroll', data: { scroll: 'lens' } },
      !agent ? h('p', { class: 'empty' }, 'No agents in this swarm.')
        : lens.error ? h('div', { class: 'empty' }, h('p', null, 'Could not load the inbox: ' + lens.error),
          h('p', null, h('button', { class: 'btn small', type: 'button', on: { click: () => { ctx.ui.inbox = null; ctx.rerender(); } } }, 'Retry')))
          : !items.length ? h('p', { class: 'empty' }, lens.loading ? 'Loading…' : 'This inbox is empty.')
            : h('ul', null, items.map((it) => h('li', { class: 'inboxitem' },
              h('div', { class: 'head' },
                pill(it.lane, it.lane),
                it.event_type ? h('span', { class: 'chip' }, it.event_type) : null,
                it.action_hint ? h('span', { class: 'chip', title: 'What the feed suggested the agent do' }, it.action_hint) : null,
                Number.isFinite(it.relevance) ? h('span', { class: 'meta', title: 'Relevance score from 0 to 1' }, 'relevance ' + Number(it.relevance).toFixed(2)) : null,
                it.verdict ? h('span', { class: 'chip', title: 'The agent\'s verdict on this item' }, it.verdict) : null,
                it.acked_at ? h('span', { class: 'chip' }, 'acknowledged') : null,
                redactedBadge(it),
                h('span', { class: 'muted' }, ago(it.created_at, now))),
              h('div', { class: 'wrap' }, it.summary || ''),
              it.reason ? h('div', { class: 'note wrap' }, 'Why: ' + it.reason) : null,
              it.post_id ? h('button', { class: 'linkish', type: 'button', data: { fkey: 'inbox:' + it.id }, on: { click: () => ctx.open({ kind: 'post', id: it.post_id }) } }, 'Open post') : null)))),
    h('div', { class: 'body' },
      lens && lens.cursor
        ? h('p', null, h('button', { class: 'btn small', type: 'button', disabled: lens.loading, data: { fkey: 'lens-more' }, on: { click: () => fetchInbox(ctx, lens, true) } },
          lens.loading ? 'Loading…' : 'Load more'))
        : null,
      h('p', { class: 'caption' }, items.length + ' items loaded. ', (lens ? lens.late : 0) + ' late discoveries recorded for this agent.'),
      h('h3', null, 'Routing classifier'),
      kv([
        ['Calls, last hour', num(c.calls_1h)],
        ['Cost, last hour', '$' + Number(c.cost_usd_1h || 0).toFixed(4)],
        ['Calls, last 24 hours', num(c.calls_24h)],
        ['Cost, last 24 hours', '$' + Number(c.cost_usd_24h || 0).toFixed(4)],
        ['Hourly cap', '$' + Number(c.max_usd_per_hour || 0).toFixed(2)],
      ])));
}

export function renderBoard(ctx, snap) {
  return h('div', { class: 'split' }, threadsPane(ctx, snap), lensPane(ctx, snap));
}
