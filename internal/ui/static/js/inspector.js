// The details drawer: agent, sub-agent (with opt-in transcript), job, post, attachment.

import { h, pill, label, ago, abs, dur, ms, num, kv, chips, firstLine, redactedBadge, TERMINAL } from './dom.js';
import { getJSON, getBlobText, downloadBlob, swarmPath, query } from './api.js';
import { postBody, blobButtons } from './board.js';

const KIND_LABEL = { agent: 'Agent', subagent: 'Sub-agent', job: 'Job', post: 'Post', blob: 'Attachment' };
const CACHE_HELP = 'Cumulative tokens across turns (includes per-turn cache reads)';

function section(title, ...nodes) {
  const kids = nodes.flat().filter((n) => n != null && n !== false);
  if (!kids.length) return null;
  return h('section', null, h('h3', null, title), ...kids);
}

function link(ctx, kind, id, text) {
  if (!id) return null;
  return h('button', { class: text ? 'linkish' : 'linkish mono', type: 'button', on: { click: () => ctx.open({ kind, id }) } }, text || id);
}

function box(text, code) {
  return h('div', { class: ['box pre', code && 'code'], tabindex: '0' }, text);
}

function when(iso, now) {
  return iso ? h('span', null, abs(iso), ' (', ago(iso, now), ')') : null;
}

function failed(message, retry) {
  return h('div', null, h('p', { class: 'wrap' }, message),
    retry ? h('p', null, h('button', { class: 'btn small', type: 'button', on: { click: retry } }, 'Retry')) : null);
}

// Remembers the last object seen for the drawer target, so a refresh that drops it does not blank the drawer.
function resolve(d, found) {
  if (found) {
    d.cache = found;
    d.gone = false;
  } else if (d.cache) {
    d.gone = true;
  }
  return d.cache || null;
}

// Fields most people do not need sit behind one toggle. The choice is kept per kind of item while the page is open.
function moreDetails(ctx, d, ...nodes) {
  const extra = nodes.flat().filter((n) => n != null && n !== false);
  if (!extra.length) return [];
  const open = !!ctx.ui.more[d.kind];
  const button = h('p', null, h('button', {
    class: 'btn small',
    type: 'button',
    aria: { expanded: String(open) },
    data: { fkey: 'more-details' },
    on: { click: () => { ctx.ui.more[d.kind] = !open; ctx.rerender(); } },
  }, open ? 'Fewer details' : 'More details'));
  return open ? [button, ...extra] : [button];
}

// ---------- agent ----------

function agentView(ctx, d, snap, now) {
  const a = resolve(d, (snap.agents || []).find((x) => x.agent_id === d.id));
  if (!a) return [h('p', { class: 'note' }, 'This agent is not in the current data.')];
  const fp = a.fingerprint || {};
  const cap = a.capacity || {};
  const role = a.role || {};
  const model = a.model || {};
  const status = a.effective_status || a.status;
  const jobs = (snap.jobs || []).filter((j) => j.owner_agent_id === a.agent_id)
    .sort((x, y) => (TERMINAL.has(x.status) - TERMINAL.has(y.status)) || String(y.created_at).localeCompare(String(x.created_at)));
  const open = jobs.filter((j) => !TERMINAL.has(j.status)).length;
  const m = (snap.mirror_statuses || []).find((x) => x.agent_id === a.agent_id);
  const mirrorText = m ? (m.mirror_status === 'active' ? m.mirror_count + ' sub-agents seen' : label(m.mirror_status) + ': ' + label(m.mirror_reason)) : null;
  return [
    h('div', { class: 'chips' }, pill(status), fp.work_state ? h('span', { class: 'chip' }, label(fp.work_state)) : null, redactedBadge(a)),
    section('Role', role.title ? h('p', { class: 'wrap' }, h('strong', null, role.title)) : null,
      role.description ? h('p', { class: 'wrap' }, role.description) : null, chips(role.tags)),
    section('Now', kv([
      ['Heartbeat', a.heartbeat_stale ? 'stale: none within the lease time' : status === 'ONLINE' ? 'fresh' : null],
      ['Current task', fp.current_task],
      ['Blocked on', fp.blocked_on],
      ['Jobs', cap.max_concurrent_jobs ? open + ' of ' + cap.max_concurrent_jobs : open ? String(open) : null],
      ['Writing', chips(fp.active_write_files, 'mono')],
      ['Reading', chips(fp.active_files, 'mono')],
      ['Sub-agent view', m && m.mirror_status !== 'active' ? mirrorText : null],
    ])),
    section('About', kv([
      ['CLI', a.cli_harness],
      ['Model', [model.provider, model.name].filter(Boolean).join(' / ')],
      ['Parent', link(ctx, 'agent', a.parent_agent_id)],
      ['Registered', when(a.registered_at, now)],
    ])),
    section('Jobs owned (' + jobs.length + ')', jobs.length
      ? h('ul', { class: 'list' }, jobs.slice(0, 30).map((j) => h('li', null, pill(j.status), ' ',
        link(ctx, 'job', j.job_id, firstLine(j.prompt, 80) || j.job_id))))
      : null,
    jobs.length > 30 ? h('p', { class: 'note' }, 'Showing the first 30.') : null),
    ...moreDetails(ctx, d,
      section('Identity', kv([
        ['Profile', a.profile],
        ['Tier', a.agent_tier],
        ['Context window', model.context_window ? num(model.context_window) + ' tokens' : null],
        ['Capabilities', chips(model.capabilities)],
        ['Wake mode', a.wake_mode],
        ['Trust tier', a.trust_tier],
      ])),
      section('Process', kv([
        ['CLI process', a.cli_pid ? String(a.cli_pid) : null],
        ['Sentinel process', a.sentinel_pid ? String(a.sentinel_pid) : null],
        ['Last shutdown', a.shutdown_reason],
        ['Can be resumed', a.has_resume_handle ? 'yes' + (a.session_ref_source ? ' (session recorded from ' + a.session_ref_source + ')' : '') : 'no'],
        ['Sub-agent view', m && m.mirror_status === 'active' ? mirrorText : null],
      ]))),
  ];
}

// ---------- sub-agent and transcript ----------

async function loadTranscript(ctx, d, more) {
  const tr = d.tr || (d.tr = { turns: [], cursor: '', loaded: false, loading: false, error: '', final: false });
  if (tr.loading) return;
  tr.loading = true;
  ctx.rerender();
  try {
    const r = await getJSON(swarmPath(ctx.swarmId, 'subagents', encodeURIComponent(d.id), 'transcript')
      + query({ cursor: more ? tr.cursor : '', limit: 50 }));
    if (ctx.ui.drawer !== d) return;
    tr.turns = more ? tr.turns.concat(r.data.turns || []) : r.data.turns || [];
    tr.cursor = r.data.next_cursor || '';
    tr.skipped = r.data.skipped_oversized_lines || 0;
    tr.loaded = true;
    tr.error = '';
  } catch (e) {
    if (ctx.ui.drawer !== d) return;
    tr.error = e.message;
    tr.final = e.status === 403;
  }
  tr.loading = false;
  ctx.rerender();
}

function toolName(c) {
  if (typeof c === 'string') return c;
  if (c && typeof c === 'object') return String(c.name || c.tool || c.type || JSON.stringify(c)).slice(0, 80);
  return String(c);
}

function transcriptSection(ctx, d, s) {
  if (!ctx.state.caps.transcripts || !s.transcript_available) return null;
  const tr = d.tr;
  if (!tr || (!tr.loaded && !tr.error && !tr.loading)) {
    return section('Raw transcript (hidden)',
      h('p', { class: 'note' }, 'The full conversation of this sub-agent, including prompts and tool output. It stays on the '
        + 'server until you ask for it. Credential redaction is best-effort: treat it as sensitive.'),
      h('p', null, h('button', { class: 'btn', type: 'button', on: { click: () => loadTranscript(ctx, d, false) } }, 'Load & expand raw transcript')));
  }
  const hide = h('button', { class: 'btn small', type: 'button', on: { click: () => { d.tr = null; ctx.rerender(); } } }, 'Hide & clear');
  if (tr.error && !tr.loaded) {
    return section('Raw transcript', failed('Could not load the transcript: ' + tr.error, tr.final ? null : () => loadTranscript(ctx, d, false)), h('p', null, hide));
  }
  if (!tr.loaded) return section('Raw transcript', h('p', { class: 'note' }, 'Loading…'));
  return section('Raw transcript',
    h('p', null, hide, ' ', h('span', { class: 'note' }, tr.turns.length + ' entries loaded'
      + (tr.skipped ? ', ' + tr.skipped + ' oversized lines skipped' : '') + '.')),
    tr.turns.map((t) => h('div', { class: 'turn' },
      h('div', { class: 'head' },
        h('span', null, '#' + t.index),
        h('strong', null, t.role || 'unknown'),
        t.type && t.type !== t.role ? h('span', null, t.type) : null,
        t.model ? h('span', null, t.model) : null,
        t.timestamp ? h('span', null, abs(t.timestamp)) : null,
        t.truncated ? h('span', { class: 'chip' }, 'truncated') : null,
        redactedBadge(t)),
      t.text ? box(t.text, true) : null,
      (t.tool_calls || []).length ? h('div', { class: 'chips' }, t.tool_calls.map((c) => h('span', { class: 'chip mono', title: toolName(c) }, toolName(c)))) : null)),
    tr.error ? h('p', { class: 'note' }, 'Could not load more: ' + tr.error) : null,
    tr.cursor
      ? h('p', null, h('button', { class: 'btn small', type: 'button', disabled: tr.loading, on: { click: () => loadTranscript(ctx, d, true) } },
        tr.loading ? 'Loading…' : 'Load more'))
      : h('p', { class: 'note' }, 'End of transcript.'));
}

function subagentView(ctx, d, snap, now) {
  const s = resolve(d, (snap.native_subagents || []).find((x) => x.id === d.id));
  if (!s) return [h('p', { class: 'note' }, 'This sub-agent is not in the current data.')];
  const u = s.token_usage || {};
  const start = ms(s.started_at);
  const end = s.finished_at ? ms(s.finished_at) : s.status === 'RUNNING' ? now : ms(s.updated_at);
  return [
    h('div', { class: 'chips' }, pill(s.status), h('span', { class: 'chip' }, 'native'), redactedBadge(s)),
    section('Task', s.title ? h('p', { class: 'wrap' }, s.title) : h('p', { class: 'note' }, 'No description recorded.')),
    section('Final summary', s.final_summary ? box(s.final_summary) : null,
      s.final_summary ? h('p', { class: 'note' }, 'The last message of the sub-agent, shortened. Best-effort credential redaction active.') : null),
    section('Facts', kv([
      ['Parent agent', link(ctx, 'agent', s.parent_agent_id)],
      ['Parent sub-agent', link(ctx, 'subagent', s.parent_subagent_id)],
      ['Type', s.agent_type],
      ['Model', s.model],
      ['Started', when(s.started_at, now)],
      ['Finished', when(s.finished_at, now)],
      ['Duration', Number.isFinite(end - start) ? dur(end - start) + (s.status === 'RUNNING' ? ' so far' : '') : null],
    ])),
    section('Tokens', kv([
      ['Input + output', num(u.non_cache_tokens)],
      ['Cumulative', num(u.cumulative_with_cache_reads)],
    ]), h('p', { class: 'note' }, 'Cumulative: ' + CACHE_HELP + '. It is not the size of the context window.')),
    ...moreDetails(ctx, d,
      section('More facts', kv([
        ['CLI', s.cli_harness],
        ['Started as', s.request_shape],
        ['Depth', s.depth ? String(s.depth) : null],
        ['Steps', Number.isFinite(s.step_count) ? num(s.step_count) : null],
        ['Oversized lines skipped', s.skipped_oversized_lines ? num(s.skipped_oversized_lines) : null],
      ])),
      section('Token breakdown', kv([
        ['Input', num(u.input_tokens)],
        ['Output', num(u.output_tokens)],
        ['Cache writes', num(u.cache_creation_tokens)],
        ['Cache reads', num(u.cache_read_tokens)],
      ]))),
    transcriptSection(ctx, d, s),
  ];
}

// ---------- job ----------

async function loadJob(ctx, d, key) {
  d.detailKey = key;
  d.detailLoading = true;
  try {
    const r = await getJSON(swarmPath(ctx.swarmId, 'jobs', encodeURIComponent(d.id)));
    if (ctx.ui.drawer !== d) return;
    d.detail = r.data;
    d.detailError = '';
  } catch (e) {
    if (ctx.ui.drawer !== d) return;
    d.detailError = e.message;
  }
  d.detailLoading = false;
  ctx.rerender();
}

function questionBlock(q, now) {
  return h('div', { class: 'post' },
    h('div', { class: 'head' }, pill(q.status), h('span', { class: 'muted' }, 'asked by ' + (q.asked_by || 'unknown') + ' '), ago(q.created_at, now), redactedBadge(q)),
    h('div', { class: 'wrap' }, q.prompt || ''),
    (q.options || []).length ? h('ol', { class: 'note' }, q.options.map((o, i) => h('li', { class: 'wrap' }, (i + 1) + '. ' + o))) : null,
    q.answer ? h('div', { class: 'wrap' }, h('strong', null, 'Answer: '), q.answer) : null);
}

function jobView(ctx, d, snap, now) {
  const fromSnap = (snap.jobs || []).find((x) => x.job_id === d.id);
  const key = d.id + '|' + snap.semantic_hash;
  if (d.detailKey !== key && !d.detailLoading) loadJob(ctx, d, key);
  const det = d.detail;
  const j = resolve(d, fromSnap || (det && det.job));
  if (!j) {
    return [d.detailError ? failed('Could not load this job: ' + d.detailError, () => { d.detailKey = ''; ctx.rerender(); })
      : h('p', { class: 'note' }, 'Loading…')];
  }
  const out = [
    h('div', { class: 'chips' }, pill(j.status), redactedBadge(j)),
    section('Prompt', box(j.prompt || '')),
    section('Result', j.result_summary ? box(j.result_summary) : null, blobButtons(ctx, j.artifact_refs)),
    section('Facts', kv([
      ['Owner', link(ctx, 'agent', j.owner_agent_id) || 'unowned'],
      ['Submitted by', link(ctx, 'agent', j.origin_agent_id) || j.origin_profile],
      ['Parent job', link(ctx, 'job', j.parent_job_id)],
      ['Depends on', (j.depends_on_job_ids || []).length ? h('span', { class: 'chips' }, j.depends_on_job_ids.map((id) => link(ctx, 'job', id))) : null],
      ['Tags', chips(j.intent_tags)],
      ['Submitted', when(j.created_at, now)],
    ])),
  ];
  const jobList = (list) => (list.length ? h('ul', { class: 'list' }, list.map((x) => h('li', null, pill(x.status), ' ',
    link(ctx, 'job', x.job_id, firstLine(x.prompt, 80) || x.job_id)))) : null);
  if (det) {
    out.push(
      section('Questions', (det.questions || []).map((q) => questionBlock(q, now))),
      section('Child jobs', jobList(det.child_jobs || [])),
      section('Depends on', jobList(det.dependency_jobs || [])),
      section('Events', (det.events || []).length ? h('ul', { class: 'list' }, det.events.map((e) => h('li', null,
        h('span', { class: 'chip' }, e.event_type), ' ', h('span', { class: 'mono' }, e.actor_id || ''), ' ',
        h('span', { class: 'muted' }, ago(e.created_at, now)), redactedBadge(e),
        e.payload_json && e.payload_json !== '{}' ? h('div', { class: 'note pre code' }, e.payload_json) : null))) : null),
      section('Posts about this job', (det.linked_posts || []).length ? h('ul', { class: 'list' }, det.linked_posts.map((p) => h('li', null,
        h('span', { class: 'chip' }, p.kind || 'POST'), ' ',
        h('button', { class: 'linkish', type: 'button', on: { click: () => ctx.open({ kind: 'post', id: p.post_id, cache: p }) } },
          p.summary || p.post_id)))) : null));
  } else {
    out.push(d.detailError
      ? section('History', failed('Could not load the history: ' + d.detailError, () => { d.detailKey = ''; ctx.rerender(); }))
      : section('History', h('p', { class: 'note' }, 'Loading…')));
  }
  out.push(...moreDetails(ctx, d,
    section('More facts', kv([
      ['Root job', j.root_job_id && j.root_job_id !== j.job_id ? link(ctx, 'job', j.root_job_id) : null],
      ['Workspace', j.workspace_mode],
      ['Complexity', j.complexity_hint],
      ['Triage round', j.triage_round ? String(j.triage_round) : null],
      ['Fencing token', j.fencing_token ? String(j.fencing_token) : null],
      ['Tests', j.tests_result],
      ['Handoffs', j.handoff_count ? String(j.handoff_count) : null],
      ['Needs', chips(j.required_capabilities)],
    ])),
    det ? section('Bids', (det.bids || []).length ? h('ul', { class: 'list' }, det.bids.map((b) => h('li', null,
      h('span', { class: 'mono' }, b.agent_id), ' ', h('span', { class: 'chip' }, b.stance || ''),
      Number.isFinite(b.confidence) ? ' confidence ' + Number(b.confidence).toFixed(2) : '',
      b.rationale ? h('div', { class: 'note wrap' }, b.rationale) : null))) : null) : null,
    det ? section('Outcome records', (det.episodes || []).length ? h('ul', { class: 'list' }, det.episodes.map((ep) => h('li', null,
      h('span', { class: 'mono' }, ep.agent_id || ''), ' ', pill(ep.final_status || ''), ' ',
      Number.isFinite(ep.outcome_score) ? 'score ' + Number(ep.outcome_score).toFixed(2) : '',
      ep.tests_result ? ' · tests ' + ep.tests_result : ''))) : null) : null));
  return out;
}

// ---------- post ----------

function postView(ctx, d, snap, now) {
  const older = ctx.ui.older.get(ctx.swarmId);
  const p = resolve(d, (snap.posts || []).find((x) => x.post_id === d.id) || (older && older.posts.find((x) => x.post_id === d.id)));
  if (!p) {
    return [h('p', { class: 'note' }, 'This post is older than the posts loaded so far. Use "Load older posts" on the Board tab, then open it again.')];
  }
  return [
    postBody(ctx, p, now),
    section('Facts', kv([
      ['Thread', p.thread_id ? h('button', {
        class: 'linkish',
        type: 'button',
        on: {
          click: () => {
            ctx.ui.openThreads.add(p.thread_id);
            ctx.ui.kind = '';
            location.hash = '#/swarms/' + encodeURIComponent(ctx.swarmId) + '/board';
            ctx.rerender();
          },
        },
      }, 'Show the whole thread on the Board') : null],
      ['In reply to', link(ctx, 'post', p.parent_post_id)],
      ['Job', link(ctx, 'job', p.job_id)],
      ['Posted', when(p.created_at, now)],
      ['Version', p.version > 1 ? String(p.version) : null],
    ])),
  ];
}

// ---------- attachment ----------

async function loadBlob(ctx, d) {
  d.blob = { loading: true };
  try {
    const r = await getBlobText(ctx.swarmId, d.id);
    if (ctx.ui.drawer !== d) return;
    d.blob = r;
  } catch (e) {
    if (ctx.ui.drawer !== d) return;
    d.blob = { error: e.message, binary: e.status === 415 };
  }
  ctx.rerender();
}

function blobView(ctx, d) {
  if (!d.blob) loadBlob(ctx, d);
  const b = d.blob;
  const download = h('p', null,
    h('button', {
      class: 'btn',
      type: 'button',
      on: {
        click: async () => {
          try {
            await downloadBlob(ctx.swarmId, d.id);
            d.downloadError = '';
          } catch (e) {
            d.downloadError = e.message;
          }
          ctx.rerender();
        },
      },
    }, 'Download original (not redacted)'),
    d.downloadError ? h('span', { class: 'note' }, ' Download failed: ' + d.downloadError) : null);
  if (b.loading) return [h('p', { class: 'note' }, 'Loading…')];
  if (b.binary) return [h('p', null, 'This attachment is a binary file and cannot be previewed.'), download];
  if (b.error) return [failed('Could not load the attachment: ' + b.error, () => { d.blob = null; ctx.rerender(); })];
  return [
    kv([
      ['Size', num(b.size) + ' bytes'],
      ['Preview', b.truncated ? 'shortened to the first 256 KB' : 'complete'],
      ['Redaction', b.redacted ? 'some text was replaced' : 'nothing matched'],
    ]),
    box(b.text, true),
    h('p', { class: 'note' }, 'The preview passes through best-effort credential redaction; the download does not.'),
    download,
  ];
}

// ---------- frame ----------

export function renderDrawer(el, ctx) {
  const d = ctx.ui.drawer;
  const snap = ctx.snap;
  const prev = el.querySelector('.content');
  const scrollTop = prev && el.dataset.target === d.kind + ':' + d.id ? prev.scrollTop : 0;
  const sameTarget = el.dataset.target === d.kind + ':' + d.id;
  const active = document.activeElement;
  const hadFocus = el.contains(active);
  const focusables = () => [...el.querySelectorAll('button, [tabindex]')];
  const focusIndex = hadFocus ? focusables().indexOf(active) : -1;
  const focusSig = hadFocus ? active.tagName + '|' + active.textContent.slice(0, 40) : '';
  const focusKey = hadFocus && active.dataset ? active.dataset.fkey : '';
  el.dataset.target = d.kind + ':' + d.id;

  let body;
  if (!snap) body = [h('p', { class: 'note' }, 'Loading…')];
  else {
    const now = ctx.now();
    if (d.kind === 'agent') body = agentView(ctx, d, snap, now);
    else if (d.kind === 'subagent') body = subagentView(ctx, d, snap, now);
    else if (d.kind === 'job') body = jobView(ctx, d, snap, now);
    else if (d.kind === 'post') body = postView(ctx, d, snap, now);
    else body = blobView(ctx, d);
  }

  const title = h('h2', { tabindex: '-1', class: d.kind === 'agent' || d.kind === 'job' ? 'mono' : null },
    d.kind === 'subagent' && d.cache ? d.cache.title || d.id
      : d.kind === 'post' && d.cache ? d.cache.summary || d.id
        : d.id);
  const content = h('div', { class: 'content' },
    d.gone ? h('p', { class: 'banner s-amber' }, 'This item is no longer in the latest data. Showing what was last seen.') : null,
    body.filter((n) => n != null && n !== false));
  el.replaceChildren(
    h('header', null,
      h('div', { class: 'grow' }, h('div', { class: 'kind' }, KIND_LABEL[d.kind] || 'Details'), title),
      h('button', { class: 'btn small', type: 'button', aria: { label: 'Close details' }, on: { click: () => ctx.close() } }, 'Close')),
    content);
  content.scrollTop = scrollTop;
  if (!hadFocus) return;
  // Same item, refreshed data: keep focus on the control the user was on. New item: focus its heading.
  const sig = (n) => n.tagName + '|' + n.textContent.slice(0, 40);
  const now = focusables();
  const keep = !sameTarget ? null
    : (focusKey && now.find((n) => n.dataset.fkey === focusKey))
      || (now[focusIndex] && sig(now[focusIndex]) === focusSig ? now[focusIndex] : now.find((n) => sig(n) === focusSig));
  (keep || title).focus({ preventScroll: true });
}
