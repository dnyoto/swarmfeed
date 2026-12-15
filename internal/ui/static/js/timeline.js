// Timeline tab: one lane per agent for its jobs and one for its sub-agents, drawn as SVG.

import { h, svg, ms, family, label, firstLine, dur, TERMINAL } from './dom.js';

const LABEL_W = 190;
const ROW_H = 16;
const ROW_GAP = 4;
const LANE_PAD = 7;
const AXIS_H = 24;
const RANGES = [['1', '1 hour'], ['6', '6 hours'], ['24', '24 hours'], ['all', 'All']];

let live = null; // the ctx of the timeline currently on screen, for resize
let resizeTimer = 0;
window.addEventListener('resize', () => {
  clearTimeout(resizeTimer);
  resizeTimer = setTimeout(() => {
    if (live && live.state.route.view === 'workspace' && live.state.route.tab === 'timeline') live.rerender();
  }, 150);
});

function lanesOf(snap, now) {
  const lanes = [];
  const jobsBy = new Map();
  for (const j of snap.jobs || []) {
    const start = ms(j.created_at);
    if (Number.isNaN(start)) continue;
    const end = TERMINAL.has(j.status) ? ms(j.updated_at) : now;
    const key = j.owner_agent_id || '';
    if (!jobsBy.has(key)) jobsBy.set(key, []);
    jobsBy.get(key).push({
      kind: 'job', id: j.job_id, status: j.status, start, end: Number.isNaN(end) ? now : end,
      open: !TERMINAL.has(j.status), text: firstLine(j.prompt, 90) || j.job_id,
    });
  }
  const subsBy = new Map();
  for (const s of snap.native_subagents || []) {
    const start = ms(s.started_at);
    if (Number.isNaN(start)) continue;
    const running = s.status === 'RUNNING';
    let end = ms(s.finished_at);
    if (Number.isNaN(end)) end = running ? now : ms(s.updated_at);
    if (Number.isNaN(end)) end = start;
    if (!subsBy.has(s.parent_agent_id)) subsBy.set(s.parent_agent_id, []);
    subsBy.get(s.parent_agent_id).push({
      kind: 'subagent', id: s.id, status: s.status, start, end, open: running, text: s.title || s.agent_type || s.id,
    });
  }
  const agentIds = (snap.agents || []).map((a) => a.agent_id);
  for (const id of new Set([...agentIds, ...jobsBy.keys(), ...subsBy.keys()])) {
    if (jobsBy.has(id)) lanes.push({ name: id || 'No owner', sub: 'jobs', bars: jobsBy.get(id) });
    if (subsBy.has(id)) lanes.push({ name: id || 'Unknown agent', sub: 'sub-agents', bars: subsBy.get(id) });
  }
  return lanes;
}

// Greedy packing: each bar goes on the first row whose last bar ended before it starts.
function pack(bars) {
  const rows = [];
  for (const b of [...bars].sort((a, c) => a.start - c.start)) {
    let r = rows.findIndex((end) => end <= b.start);
    if (r < 0) {
      r = rows.length;
      rows.push(0);
    }
    rows[r] = b.end;
    b.row = r;
  }
  return Math.max(rows.length, 1);
}

function tickLabel(t, spanMs) {
  const d = new Date(t);
  const hm = d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
  return spanMs > 24 * 3600e3 ? d.toLocaleDateString([], { month: 'short', day: 'numeric' }) + ' ' + hm : hm;
}

export function renderTimeline(ctx, snap) {
  live = ctx;
  const now = ctx.now();
  const all = lanesOf(snap, now);
  const earliest = Math.min(now - 60e3, ...all.flatMap((l) => l.bars.map((b) => b.start)));

  let range = ctx.ui.range;
  if (!range) range = all.some((l) => l.bars.some((b) => b.end >= now - 6 * 3600e3)) ? '6' : 'all';
  const t0 = range === 'all' ? earliest : now - Number(range) * 3600e3;
  const span = Math.max(now - t0, 1000);

  const lanes = all
    .map((l) => ({ ...l, bars: l.bars.filter((b) => b.end >= t0) }))
    .filter((l) => l.bars.length);

  const toolbar = h('div', { class: 'toolbar' },
    h('span', { class: 'note' }, 'Range'),
    RANGES.map(([value, text]) => h('button', {
      class: 'btn small',
      type: 'button',
      aria: { pressed: String(range === value) },
      data: { fkey: 'range:' + value },
      on: { click: () => { ctx.ui.range = value; ctx.rerender(); } },
    }, text)));

  const root = h('section', { class: 'panel' },
    h('header', null, h('h2', null, 'Timeline'), h('span', { class: 'grow' }), toolbar));

  if (!lanes.length) {
    root.append(h('p', { class: 'empty' }, all.length ? 'Nothing happened in this range.' : 'No jobs or sub-agents yet.'));
    return root;
  }

  const hostWidth = document.getElementById('main').clientWidth || 1000;
  const width = Math.max(720, hostWidth - 60);
  const plotW = width - LABEL_W - 10;
  const x = (t) => LABEL_W + ((Math.max(t, t0) - t0) / span) * plotW;

  let y = AXIS_H;
  const nodes = [];
  for (let i = 0; i <= 6; i++) {
    const t = t0 + (span * i) / 6;
    const tx = x(t);
    nodes.push(svg('line', { class: 'tl-grid', x1: tx, x2: tx, y1: AXIS_H - 4, y2: 100000 }));
    nodes.push(svg('text', { class: 'tl-tick', x: tx, y: 12, 'text-anchor': i === 0 ? 'start' : i === 6 ? 'end' : 'middle' },
      i === 6 ? 'now' : tickLabel(t, span)));
  }

  for (const lane of lanes) {
    const rows = pack(lane.bars);
    const laneH = Math.max(LANE_PAD * 2 + rows * ROW_H + (rows - 1) * ROW_GAP, 40);
    nodes.push(svg('rect', { class: 'tl-lane', x: 0, y, width, height: laneH, rx: 4 }));
    const name = lane.name.length > 24 ? lane.name.slice(0, 23) + '…' : lane.name;
    nodes.push(svg('text', { class: 'tl-label', x: 8, y: y + LANE_PAD + 11 }, name));
    nodes.push(svg('text', { class: 'tl-sub', x: 8, y: y + LANE_PAD + 25 }, lane.sub));
    for (const b of lane.bars) {
      const bx = x(b.start);
      const bw = Math.max(x(b.end) - bx, 3);
      const text = label(b.status) + ' · ' + dur(b.end - b.start) + (b.open ? ' so far' : '') + ' · ' + b.text;
      const open = () => ctx.open({ kind: b.kind, id: b.id });
      nodes.push(svg('rect', {
        class: ['tl-bar', family(b.status), b.open && 'open'],
        x: bx, y: y + LANE_PAD + b.row * (ROW_H + ROW_GAP), width: bw, height: ROW_H, rx: 3,
        tabindex: '0', role: 'button', aria: { label: text },
        data: { fkey: 'tl:' + b.kind + ':' + b.id },
        on: {
          click: open,
          keydown: (e) => {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault();
              open();
            }
          },
        },
      }, svg('title', null, text)));
    }
    y += laneH + 6;
  }
  const height = y;
  for (const n of nodes) if (n.getAttribute('y2') === '100000') n.setAttribute('y2', String(height));
  nodes.push(svg('line', { class: 'tl-now', x1: x(now), x2: x(now), y1: AXIS_H - 4, y2: height }));

  root.append(
    h('div', { class: 'body timeline', data: { scroll: 'timeline' } },
      svg('svg', { width, height, viewBox: '0 0 ' + width + ' ' + height, role: 'group', aria: { label: 'Timeline of jobs and sub-agents' } }, nodes)),
    h('div', { class: 'body' },
      h('p', { class: 'caption' }, 'Solid bars have ended; dashed bars are still open and run to now. A job bar spans from when the job was '
        + 'submitted to its last recorded change, so it shows overlap and gaps, not exact working time.')));
  return root;
}
