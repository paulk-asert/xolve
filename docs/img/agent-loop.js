/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * An agent loop beside Apache Doris, looped: each system doing what it's for.
 *
 * Beat: Xolve embeds the reviews and Doris indexes them; a question comes in; the agent searches
 * Doris for what customers say and asks Xolve for exact numbers; a query Xolve can't run comes back
 * refused, with the reason, and the agent rewrites it; the answer rests on the exact count; every
 * step drops into the trace, which goes back to Doris.
 *
 * From the run in DESIGN.md §5zo: the question, the SQL and the counts per region (23 in region 3,
 * then 7, 7, 6, 4, 4, 3, 2) are that run's, checked with pyarrow. Illustrative: 16 dots stand for the
 * 1,500 reviews; the refused query is added to show the loop (in the recorded run every query ran),
 * and its reason is the one Xolve gives for INITCAP (§5zn). Counters count sprites on screen.
 *
 * Storyboard (T = 12 s, 20 fps):
 *   0.3 - 2.0    16 reviews fly (0.6 s each, staggered) from XOLVE's reviews.parquet into DORIS's index
 *   2.2          the question is in the subtitle; a packet flies (0.5 s) into the AGENT
 *   turn k       the agent pulses for 0.5 s; a model square drops into the TRACE
 *   search       a packet flies agent -> DORIS (0.6 s); the 5 nearest reviews light, lines from the query;
 *                5 dots fly back (0.5 s); a tool square drops into the TRACE
 *   refused      a packet flies agent -> XOLVE with INITCAP(...); XOLVE shows the refusal; a red packet
 *                flies back; a red tool square drops into the TRACE
 *   query        the rewritten SQL; 8 bars grow (0.6 s) to the exact counts; the result flies back
 *   answer       the answer flies (0.6 s) to ANSWER and types in; the TRACE totals appear
 *   11.4 - 12    a wipe clears the moving layer; frame 0 is empty again
 */
(() => {
  const { THEME, W, FONTS, veil, mix, mulberry32, clamp01, arc, lerp, text, rect, square, line, frame, tileValues, scene } = window.XK;
  const ACCENT = THEME.accent, OUT = THEME.out, YES = THEME.yes, FAIL = THEME.fail, WARN = THEME.warn;

  const AGENT = { x: 16, y: 118, w: 170, h: 150 };
  const DORIS = { x: 300, y: 66, w: 250, h: 148 };
  const XOLVE = { x: 300, y: 226, w: 250, h: 156 };
  const ANSWER = { x: 570, y: 66, w: 214, h: 148 };
  const TRACE = { x: 570, y: 226, w: 214, h: 156 };
  const COUNTS = [4, 2, 4, 23, 3, 7, 7, 6];          // complaints per region, 0..7
  const N = 16, NEAR = [2, 5, 7, 11, 13];            // the reviews that sit near the question

  // the schedule: [kind, start, ...]
  const TURNS = [2.7, 4.6, 6.4, 8.6];                // the agent's model turns
  const SEARCH = { go: 3.2, back: 3.9 }, REFUSE = { go: 5.1, back: 5.8 }, QUERY = { go: 6.9, bars: 7.5, back: 8.1 };
  const ANSWER_AT = 9.1, TOTALS_AT = 10.0, WIPE_AT = 11.4, WIPE = 0.6, FLY = 0.5, PULSE = 0.5;

  const stats = {};
  let reviews = [], trace = [];

  function precompute() {
    const rnd = mulberry32(5);
    for (let i = 0; i < N; i++) {
      const at = 0.3 + i * 0.07;
      const spot = [DORIS.x + 24 + (i % 8) * 28 + rnd() * 6, DORIS.y + 50 + Math.floor(i / 8) * 40 + rnd() * 16];
      reviews.push({ i, at, spot, from: [XOLVE.x + 60, XOLVE.y + 40], near: NEAR.includes(i), garden: NEAR.includes(i) });
    }
    // the trace: one square per step, in the order they happen
    const add = (t, kind) => trace.push({ t: t + (kind === 'model' ? PULSE : FLY), kind });
    TURNS.forEach(t => add(t, 'model'));
    add(SEARCH.back, 'tool'); add(REFUSE.back, 'refused'); add(QUERY.back, 'tool');
    trace.sort((a, b) => a.t - b.t).forEach((s, k) => { s.k = k; s.cell = [TRACE.x + 18 + k * 22, TRACE.y + 46]; });
    Object.assign(stats, { reviews: N, turns: TURNS.length, trace: trace.length, lastTrace: Math.max(...trace.map(s => s.t + 0.4)) });
  }

  const agentPort = [AGENT.x + AGENT.w, AGENT.y + 60];
  const dorisPort = [DORIS.x, DORIS.y + 74], xolvePort = [XOLVE.x, XOLVE.y + 70];

  /** a packet between two points: flying out, then gone */
  function packet(ctx, from, to, t0, t, color, label, below = false) {
    if (t < t0 || t > t0 + FLY) return false;
    const p = arc(from, to, (t - t0) / FLY);
    square(ctx, p[0], p[1], color, 0.22, 14);
    square(ctx, p[0], p[1], color, 1, 8);
    if (label) text(ctx, label, p[0] + 9, below ? p[1] + 18 : p[1] - 8, FONTS.label, color);
    return true;
  }

  function drawStatic(g) {
    frame(g, 'XOLVE · AN AGENT LOOP BESIDE DORIS', 'Q: Is there a region where complaints about garden products stand out?',
      ['REVIEWS INDEXED', 'MODEL TURNS', 'SEARCHES', 'QUERIES', 'REFUSED', 'TRACE ROWS']);
    rect(g, AGENT.x, AGENT.y, AGENT.w, AGENT.h, mix(THEME.paper, OUT, 0.06), OUT, 6);
    text(g, 'AGENT', AGENT.x + 10, AGENT.y + 18, FONTS.tag, OUT, 'left', '0.14em');
    text(g, 'qwen3:8b · jitLLM', AGENT.x + 10, AGENT.y + 36, FONTS.label, THEME.text);
    text(g, 'tools:', AGENT.x + 10, AGENT.y + 96, FONTS.label, THEME.muted);
    text(g, 'search_reviews → Doris', AGENT.x + 10, AGENT.y + 112, FONTS.label, THEME.text);
    text(g, 'query → Xolve (MCP)', AGENT.x + 10, AGENT.y + 128, FONTS.label, THEME.text);

    rect(g, DORIS.x, DORIS.y, DORIS.w, DORIS.h, THEME.panel, veil(WARN, 0.6), 6);
    text(g, 'DORIS · REVIEWS · HNSW INDEX', DORIS.x + 10, DORIS.y + 18, FONTS.tag, WARN, 'left', '0.14em');
    text(g, 'vector search · serving', DORIS.x + 10, DORIS.y + 34, FONTS.label, THEME.muted);

    rect(g, XOLVE.x, XOLVE.y, XOLVE.w, XOLVE.h, mix(THEME.paper, ACCENT, 0.05), ACCENT, 6);
    text(g, 'XOLVE · MCP SERVER', XOLVE.x + 10, XOLVE.y + 18, FONTS.tag, ACCENT, 'left', '0.14em');
    text(g, 'reviews.parquet · Query.embed', XOLVE.x + 10, XOLVE.y + 34, FONTS.label, THEME.muted);
    // the count axis: 8 regions
    for (let r = 0; r < 8; r++) text(g, String(r), XOLVE.x + 26 + r * 27, XOLVE.y + 148, FONTS.label, THEME.muted, 'center');

    rect(g, ANSWER.x, ANSWER.y, ANSWER.w, ANSWER.h, mix(THEME.paper, YES, 0.06), YES, 6);
    text(g, 'ANSWER', ANSWER.x + 10, ANSWER.y + 18, FONTS.tag, YES, 'left', '0.14em');

    rect(g, TRACE.x, TRACE.y, TRACE.w, TRACE.h, THEME.panel, veil(WARN, 0.6), 6);
    text(g, 'TRACE → DORIS', TRACE.x + 10, TRACE.y + 18, FONTS.tag, WARN, 'left', '0.14em');
    text(g, 'agent_traces · VARIANT', TRACE.x + 10, TRACE.y + 34, FONTS.label, THEME.muted);
    const key = [[OUT, 'model'], [ACCENT, 'tool'], [FAIL, 'refused']];
    key.forEach(([c, s], k) => { square(g, TRACE.x + 16 + k * 66, TRACE.y + 76, c, 1, 7); text(g, s, TRACE.x + 24 + k * 66, TRACE.y + 80, FONTS.label, THEME.muted); });
  }

  function render(ctx, t) {
    const wipeX = t < WIPE_AT ? -Infinity : ((t - WIPE_AT) / WIPE) * (W + 40);
    const shown = x => x > wipeX;
    const n = { indexed: 0, turns: 0, searches: 0, queries: 0, refused: 0, trace: 0 };

    // 1. Xolve embeds the reviews; Doris indexes them
    for (const r of reviews) {
      if (t < r.at) continue;
      const u = clamp01((t - r.at) / 0.6);
      const p = u < 1 ? arc(r.from, r.spot, u) : r.spot;
      if (!shown(p[0])) continue;
      const lit = r.near && t >= SEARCH.go + FLY && t < TOTALS_AT + 1;
      if (u < 1) square(ctx, p[0], p[1], ACCENT, 0.22, 12);
      square(ctx, p[0], p[1], lit ? WARN : (u < 1 ? ACCENT : THEME.row), 1, 7);
      if (u >= 1) n.indexed++;
    }
    // the question's point in the index, and its nearest reviews
    if (t >= SEARCH.go + FLY && t < SEARCH.back + FLY && shown(DORIS.x)) {
      const q = [DORIS.x + 150, DORIS.y + 92];
      for (const r of reviews) if (r.near) line(ctx, q[0], q[1], r.spot[0], r.spot[1], veil(WARN, 0.6), 1, [2, 3]);
      square(ctx, q[0], q[1], OUT, 1, 8);
      text(ctx, 'nearest 5', DORIS.x + 10, DORIS.y + 140, FONTS.label, WARN);
    }

    // 2. the question arrives
    if (t >= 2.2 && t < 2.2 + FLY && shown(AGENT.x)) packet(ctx, [AGENT.x + 20, 52], [AGENT.x + 60, AGENT.y + 60], 2.2, t, THEME.ink)

    // 3. the agent's turns
    for (const t0 of TURNS) {
      if (t >= t0 && shown(AGENT.x)) n.turns++;
      if (t >= t0 && t < t0 + PULSE && shown(AGENT.x)) {
        const u = (t - t0) / PULSE;
        rect(ctx, AGENT.x + 10, AGENT.y + 50, Math.round((AGENT.w - 20) * u), 8, veil(OUT, 0.5), null, 2);
        text(ctx, `turn ${TURNS.indexOf(t0) + 1}`, AGENT.x + 10, AGENT.y + 76, FONTS.label, OUT);
      }
    }

    // 4. search_reviews: to Doris and back
    if (shown(agentPort[0])) {
      if (packet(ctx, agentPort, dorisPort, SEARCH.go, t, OUT, "search('leaking')")) n.searches = 1;
      if (t >= SEARCH.go + FLY) n.searches = 1;
      if (t >= SEARCH.back && t < SEARCH.back + FLY) {
        NEAR.forEach((i, k) => { const p = arc(reviews[i].spot, [agentPort[0] - 10 - k * 9, agentPort[1] + 12], (t - SEARCH.back) / FLY); square(ctx, p[0], p[1], WARN, 1, 6); });
      }
    }

    // 5. a query Xolve refuses, with the reason
    // the font makes '<=' one glyph (a ligature): each part is drawn on its own, so the SQL reads as written
    const sqlAt = (x, y, s, c) => {
      const parts = s.split('<=');
      if (parts.length === 1) { text(ctx, s, x, y, FONTS.label, c); return; }
      ctx.font = `${FONTS.label}, monospace`;
      ctx.letterSpacing = '0em';
      const left = parts[0] + '<';
      text(ctx, left, x, y, FONTS.label, c);
      text(ctx, '=' + parts[1], x + ctx.measureText(left).width, y, FONTS.label, c);
    };
    if (shown(XOLVE.x)) {
      if (packet(ctx, agentPort, xolvePort, REFUSE.go, t, OUT, 'query')) n.queries = Math.max(n.queries, 1);
      if (t >= REFUSE.go + FLY) n.queries = Math.max(n.queries, 1);
      if (t >= REFUSE.go + FLY && t < QUERY.go + FLY) {
        sqlAt(XOLVE.x + 10, XOLVE.y + 56, "...WHERE INITCAP(category)='Garden'", THEME.text);
        if (t >= REFUSE.go + FLY + 0.2) {
          rect(ctx, XOLVE.x + 8, XOLVE.y + 66, XOLVE.w - 16, 40, mix(THEME.paper, FAIL, 0.12), FAIL, 3);
          sqlAt(XOLVE.x + 14, XOLVE.y + 82, "Xolve can't run this: INITCAP", FAIL);
          sqlAt(XOLVE.x + 14, XOLVE.y + 98, 'has no Xolve kernel equivalent', FAIL);
        }
      }
      if (t >= REFUSE.back) n.refused = 1;
      packet(ctx, xolvePort, agentPort, REFUSE.back, t, FAIL, 'refused: why', true);
    }

    // 6. the rewritten query: exact counts
    if (shown(XOLVE.x)) {
      if (packet(ctx, agentPort, xolvePort, QUERY.go, t, OUT, 'query')) n.queries = 2;
      if (t >= QUERY.go + FLY) n.queries = 2;
      if (t >= QUERY.go + FLY) {
        sqlAt(XOLVE.x + 10, XOLVE.y + 56, "COUNT(*) ... category = 'garden'", THEME.text);
        sqlAt(XOLVE.x + 10, XOLVE.y + 70, 'AND stars <= 2 GROUP BY region', THEME.text);
      }
      if (t >= QUERY.bars) {
        const u = clamp01((t - QUERY.bars) / 0.6);
        COUNTS.forEach((c, r) => {
          const h = Math.round(c * 2 * u), x = XOLVE.x + 19 + r * 27;
          rect(ctx, x, XOLVE.y + 136 - h, 14, h, r === 3 ? ACCENT : veil(ACCENT, 0.45), null, 1);
          if (u >= 1) text(ctx, String(c), x + 7, XOLVE.y + 132 - h, FONTS.label, r === 3 ? ACCENT : THEME.muted, 'center');
        });
      }
      packet(ctx, xolvePort, agentPort, QUERY.back, t, ACCENT, 'region 3: 23', true);
    }

    // 7. the answer
    if (shown(ANSWER.x)) {
      packet(ctx, agentPort, [ANSWER.x + 20, ANSWER.y + 50], ANSWER_AT - FLY, t, YES);
      if (t >= ANSWER_AT) {
        const lines = ['Region 3: 23 garden complaints,', 'the most (next: 7, from SQL).', 'Reviews: leaking hoses,', 'split at the connector.'];
        const chars = Math.floor((t - ANSWER_AT) * 70);
        let used = 0;
        lines.forEach((s, k) => {
          const show = s.slice(0, Math.max(0, chars - used)); used += s.length;
          if (show) text(ctx, show, ANSWER.x + 10, ANSWER.y + 44 + k * 18, FONTS.label, k < 2 ? THEME.ink : THEME.text);
        });
      }
    }

    // 8. the trace, back to Doris
    for (const s of trace) {
      if (t < s.t || !shown(s.cell[0])) continue;
      const u = clamp01((t - s.t) / 0.4);
      const p = u < 1 ? lerp([s.cell[0], TRACE.y + 6], s.cell, u) : s.cell;
      square(ctx, p[0], p[1], s.kind === 'model' ? OUT : s.kind === 'refused' ? FAIL : ACCENT, 1, 10);
      n.trace++;
    }
    if (t >= TOTALS_AT && shown(TRACE.x)) {
      text(ctx, 'Doris, over the trace:', TRACE.x + 10, TRACE.y + 108, FONTS.label, THEME.text);
      text(ctx, `${n.turns} model turns · ${n.searches} search`, TRACE.x + 10, TRACE.y + 124, FONTS.label, THEME.ink);
      text(ctx, `${n.queries} queries · ${n.refused} refused`, TRACE.x + 10, TRACE.y + 140, FONTS.label, n.refused ? FAIL : THEME.ink);
    }

    tileValues(ctx, [n.indexed, n.turns, n.searches, n.queries, n.refused, n.trace],
      [ACCENT, OUT, WARN, ACCENT, FAIL, THEME.ink], (W - 32 - 50) / 6 | 0);
  }

  scene({
    precompute, drawStatic, render, stats, keyColors: [],
    problems() {
      const out = [];
      if (stats.lastTrace > TOTALS_AT) out.push(`the last trace row lands at ${stats.lastTrace.toFixed(2)} s, after the totals`);
      if (TRACE.x + 18 + (stats.trace - 1) * 22 > TRACE.x + TRACE.w - 10) out.push('the trace overflows its panel');
      if (ANSWER_AT + 2 > WIPE_AT) out.push('the answer has no time to be read');
      return out;
    },
  });
})();
