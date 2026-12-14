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
 * Retrieve, then judge: one query from many rows down to a few answers, looped.
 *
 *   Query.parquet('docs').filter("lang == 'en'")
 *        .project(id: 'id', score: Vectors.cosine('emb', query)).topK(8, 'score')
 *        .semanticFilter(column: 'text', model: new JitLlmJudge(gguf), 'Is it about delivery?')
 *
 * Beat: the cheap work comes first and decides what the model sees. Rows stream through one fused
 * kernel (filter, then the cosine score against the query vector); the best 8 go to a top-k heap; the
 * judge (jitLLM on the same GPU) prefills the question once and scores every survivor as a branch of
 * one call, P(yes) from the next-token logits, against the threshold; the yes rows are the answers.
 *
 * Illustrative: 3 row groups of 20 rows, which rows pass the filter, their scores and their P(yes)
 * are invented; the mechanism is DESIGN.md §5z (vector search) and §5za (semantic filters, the jitLLM
 * judge). Counters count sprites on screen.
 *
 * Storyboard (T = 12 s, 20 fps):
 *   0.4 + 1.6b   batch b (0..2): 20 rows fly (0.5 s) from row group b to the kernel's mouth, 4 x 5,
 *                then slide right at 120 px/s
 *                - filter gate (x 210): rows that fail drop (0.45 s) into the "filtered out" tray
 *                - score gate (x 300): a score bar appears beside the row and travels with it
 *                - out of the kernel (x 404): the row flies (0.5 s) to its cell in SCORED
 *   7.0 - 7.6    the best 8 fly to the TOP 8 heap, best first; the rest of SCORED fades
 *   7.7 - 8.2    the judge's shared prefix fills: the question, prefilled once (one model call)
 *   8.3 - 9.0    every branch's P(yes) gauge grows at once (one batched call), against the 0.5 line
 *   9.1 - 9.6    P(yes) >= 0.5 turns green and flies (0.5 s) to ANSWERS
 *   11.4 - 12    a wipe clears the moving layer; frame 0 is empty again
 */
(() => {
  const { THEME, W, FONTS, veil, mix, mulberry32, clamp01, arc, text, rect, square, line, frame, tileValues, scene } = window.XK;
  const ROW = THEME.row, DROPPED = THEME.dropped, ACCENT = THEME.accent, OUT = THEME.out, YES = THEME.yes;

  const RG = { x: 16, w: 104, y0: 96, pitch: 40, h: 30 };
  const KERNEL = { x: 136, y: 96, w: 268, h: 234 };
  const GATE_F = 210, GATE_S = 300, EXIT = 404, SPEED = 120, LANE0 = 150, LANE = 14;
  const TRAY = { x: 152, y: 282, cols: 12, rows: 3 };
  const SCORED = { x: 416, y: 116, cols: 3, rows: 12, cw: 40, ch: 13 };
  const HEAP = { x: 556, y: 116, pitch: 18 };
  const GAUGE = { x: 672, w: 80 };
  const PREFIX = { x: 556, y: 268, w: 228, h: 22 };
  const ANSWERS = { x: 556, y: 302, w: 228, h: 82 };
  const BATCH_AT = 0.4, BATCH_GAP = 1.6, FLY = 0.5, DROP = 0.45, TO_CELL = 0.5;
  const TOPK_AT = 7.0, TOPK_FLY = 0.6, PREFIX_AT = 7.7, PREFIX_DUR = 0.5, GAUGE_AT = 8.3, GAUGE_DUR = 0.7;
  const DECIDE_AT = 9.1, KEEP_FLY = 0.5, WIPE_AT = 11.4, WIPE = 0.6;
  // P(yes) for the 8 best, by rank: three over the line
  const PYES = [0.97, 0.12, 0.88, 0.35, 0.06, 0.71, 0.44, 0.18];

  const stats = {};
  let rows = [], best = [];

  function precompute() {
    const rnd = mulberry32(11);
    const drops = [], scored = [];
    for (let b = 0; b < 3; b++) {
      const t0 = BATCH_AT + b * BATCH_GAP, move = t0 + FLY;
      for (let c = 0; c < 4; c++) for (let r = 0; r < 5; r++) {
        const i = rows.length;
        const h = { i, b, t0, move, x0: 172 - c * 10, y: LANE0 + r * LANE, pass: (i * 7) % 5 < 3, score: 0.12 + rnd() * 0.85 };
        h.at = x => h.move + (x - h.x0) / SPEED;
        if (h.pass) { h.exitAt = h.at(EXIT); scored.push(h); } else { h.dropAt = h.at(GATE_F); drops.push(h); }
        rows.push(h);
      }
    }
    drops.sort((a, b) => a.dropAt - b.dropAt).forEach((h, k) => { h.cell = [TRAY.x + (k % TRAY.cols) * 8 + 3, TRAY.y + Math.floor(k / TRAY.cols) * 8 + 3]; });
    scored.sort((a, b) => a.exitAt - b.exitAt).forEach((h, k) => { h.cell = [SCORED.x + (k % SCORED.cols) * SCORED.cw + 3, SCORED.y + Math.floor(k / SCORED.cols) * SCORED.ch + 3]; });
    best = [...scored].sort((a, b) => b.score - a.score).slice(0, 8);
    best.forEach((h, k) => { h.rank = k; h.p = PYES[k]; h.slot = [HEAP.x + 3, HEAP.y + k * HEAP.pitch + 3]; });
    const kept = best.filter(h => h.p >= 0.5);
    kept.forEach((h, k) => { h.answer = [ANSWERS.x + 16 + k * 72, ANSWERS.y + 44]; });
    Object.assign(stats, { rows: rows.length, filtered: drops.length, scored: scored.length, kept: kept.length,
      lastCell: Math.max(...scored.map(h => h.exitAt + TO_CELL)), lastDrop: Math.max(...drops.map(h => h.dropAt + DROP)) });
  }

  /** where a row is at t, and how it looks */
  function rowAt(h, t) {
    if (t < h.t0) return null;
    const lane = [h.x0, h.y];
    if (t < h.move) return { x: arc([RG.x + RG.w, RG.y0 + h.b * RG.pitch + RG.h / 2], lane, (t - h.t0) / FLY), c: ROW, fly: true };
    if (!h.pass) {
      if (t < h.dropAt) return { x: [h.x0 + SPEED * (t - h.move), h.y], c: ROW, fly: true };
      if (t < h.dropAt + DROP) return { x: arc([GATE_F, h.y], h.cell, (t - h.dropAt) / DROP), c: DROPPED, fly: true, ph: 'falling' };
      return { x: h.cell, c: DROPPED, ph: 'filtered' };
    }
    // scored in the kernel: the row takes the accent; its bar shows once it is out (they'd overlap in the block)
    const scoredNow = t >= h.at(GATE_S);
    if (t < h.exitAt) return { x: [h.x0 + SPEED * (t - h.move), h.y], c: scoredNow ? ACCENT : ROW, fly: true, ph: scoredNow ? 'scored' : null };
    if (t < h.exitAt + TO_CELL) return { x: arc([EXIT, h.y], h.cell, (t - h.exitAt) / TO_CELL), c: ROW, fly: true, bar: true, ph: 'scored' };
    if (h.rank === undefined) return { x: h.cell, c: t >= TOPK_AT ? DROPPED : ROW, bar: true, faded: t >= TOPK_AT, ph: 'scored' };
    if (t < TOPK_AT) return { x: h.cell, c: ROW, bar: true, ph: 'scored' };
    if (t < TOPK_AT + TOPK_FLY) return { x: arc(h.cell, h.slot, (t - TOPK_AT) / TOPK_FLY), c: ROW, fly: true, bar: true, ph: 'heap' };
    return { x: h.slot, c: ROW, bar: true, ph: 'heap', judged: t >= GAUGE_AT };
  }

  /** a kept row's answer: a copy flying from its heap slot (the heap keeps its 8) */
  function answerAt(h, t) {
    if (!h.answer || t < DECIDE_AT + 0.1) return null;
    if (t < DECIDE_AT + 0.1 + KEEP_FLY) return { x: arc(h.slot, h.answer, (t - DECIDE_AT - 0.1) / KEEP_FLY), fly: true };
    return { x: h.answer, landed: true };
  }

  function drawStatic(g) {
    frame(g, 'XOLVE · RETRIEVE, THEN JUDGE', "filter(lang == 'en') · cosine(emb, query) · topK(8) · semanticFilter('about delivery?')",
      ['ROWS READ', 'FILTERED OUT', 'SCORED', 'TOP K', 'ANSWERS', 'MODEL CALLS']);
    text(g, 'DOCS.PARQUET', RG.x, 82, FONTS.tag, THEME.muted, 'left', '0.14em');
    for (let i = 0; i < 3; i++) {
      const y = RG.y0 + i * RG.pitch;
      rect(g, RG.x, y, RG.w, RG.h, THEME.panel, veil(ACCENT, 0.25));
      text(g, `rg${i}`, RG.x + 8, y + 19, FONTS.label, THEME.ink);
      text(g, '20 rows', RG.x + 40, y + 19, FONTS.label, THEME.text);
    }
    // the query vector, its 8 dimensions
    text(g, 'query', 140, 74, FONTS.label, THEME.text);
    for (let j = 0; j < 8; j++) square(g, 186 + j * 9, 70, mix(THEME.paper, ACCENT, 0.35 + 0.08 * j), 1, 7);
    rect(g, KERNEL.x, KERNEL.y, KERNEL.w, KERNEL.h, mix(THEME.paper, ACCENT, 0.05), ACCENT, 6);
    text(g, 'FUSED KERNEL · CPU or GPU', KERNEL.x + 10, KERNEL.y + 16, FONTS.tag, ACCENT, 'left', '0.14em');
    line(g, GATE_F + 0.5, 140, GATE_F + 0.5, 216, veil(ACCENT, 0.5), 1, [3, 4]);
    line(g, GATE_S + 0.5, 140, GATE_S + 0.5, 216, veil(ACCENT, 0.5), 1, [3, 4]);
    text(g, "lang == 'en'", GATE_F, 132, FONTS.label, ACCENT, 'center');
    text(g, 'cosine(emb, q)', GATE_S + 14, 132, FONTS.label, ACCENT, 'center');
    text(g, 'filtered out', TRAY.x, 322, FONTS.label, THEME.muted);
    text(g, 'SCORED', SCORED.x, 106, FONTS.tag, THEME.muted, 'left', '0.14em');
    text(g, 'TOP 8', HEAP.x, 106, FONTS.tag, ACCENT, 'left', '0.14em');
    text(g, 'JUDGE · jitLLM', GAUGE.x - 8, 106, FONTS.tag, OUT, 'left', '0.14em');
    for (let k = 0; k < 8; k++) {
      const y = HEAP.y + k * HEAP.pitch;
      line(g, 600, y + 3.5, GAUGE.x - 6, y + 3.5, veil(THEME.muted, 0.35), 1, [2, 3]);
      rect(g, GAUGE.x, y, GAUGE.w, 7, THEME.panel, null, 2);
    }
    line(g, GAUGE.x + GAUGE.w / 2 + 0.5, 112, GAUGE.x + GAUGE.w / 2 + 0.5, 258, veil(OUT, 0.7), 1, [3, 3]);
    text(g, '0.5', GAUGE.x + GAUGE.w / 2, 266, FONTS.label, OUT, 'center');
    rect(g, PREFIX.x, PREFIX.y + 8, PREFIX.w - 46, PREFIX.h - 6, THEME.panel, veil(OUT, 0.5), 3);
    rect(g, ANSWERS.x, ANSWERS.y, ANSWERS.w, ANSWERS.h, mix(THEME.paper, YES, 0.06), YES, 6);
    text(g, 'ANSWERS · P(YES) >= 0.5', ANSWERS.x + 10, ANSWERS.y + 18, FONTS.tag, YES, 'left', '0.14em');
  }

  function render(ctx, t) {
    const wipeX = t < WIPE_AT ? -Infinity : ((t - WIPE_AT) / WIPE) * (W + 40);
    const shown = x => x > wipeX;
    const counts = { read: 0, filtered: 0, scored: 0, heap: 0, answer: 0 };
    for (const h of rows) {
      const s = rowAt(h, t);
      if (!s || !shown(s.x[0])) continue;
      counts.read++;
      if (s.ph === 'filtered' || s.ph === 'falling') counts.filtered++;
      if (s.ph === 'scored' || s.ph === 'heap') counts.scored++;
      if (s.ph === 'heap') counts.heap++;
      if (s.fly) square(ctx, s.x[0], s.x[1], s.c, 0.22, 10);
      square(ctx, s.x[0], s.x[1], s.c, 1);
      if (s.bar) {
        ctx.globalAlpha = s.faded ? 0.5 : 1;
        ctx.fillStyle = s.faded ? DROPPED : ACCENT;
        ctx.fillRect(Math.round(s.x[0] + 6), Math.round(s.x[1] - 2), Math.max(2, Math.round(h.score * 26)), 4);
        ctx.globalAlpha = 1;
      }
      // the judge's gauge for this branch: P(yes) growing during the batched call
      if (s.ph === 'heap' && s.judged && shown(GAUGE.x)) {
        const u = clamp01((t - GAUGE_AT) / GAUGE_DUR);
        const yes = t >= DECIDE_AT && h.p >= 0.5;
        ctx.fillStyle = t >= DECIDE_AT ? (yes ? YES : DROPPED) : OUT;
        ctx.fillRect(GAUGE.x, HEAP.y + h.rank * HEAP.pitch, Math.round(GAUGE.w * h.p * u), 7);
        if (u >= 1) text(ctx, h.p.toFixed(2), 784, HEAP.y + h.rank * HEAP.pitch + 8, FONTS.label, yes ? YES : THEME.text, 'right');
      }
    }
    for (const h of best) {
      const a = answerAt(h, t);
      if (!a || !shown(a.x[0])) continue;
      counts.answer++;
      if (a.fly) square(ctx, a.x[0], a.x[1], YES, 0.22, 10);
      square(ctx, a.x[0], a.x[1], YES, 1, 8);
      if (a.landed) text(ctx, `P ${h.p.toFixed(2)}`, a.x[0] + 10, a.x[1] + 4, FONTS.label, YES);
    }
    // the shared prefix: the question, prefilled once for every branch
    let calls = 0;
    if (t >= PREFIX_AT && shown(PREFIX.x)) {
      calls = 1;
      const u = clamp01((t - PREFIX_AT) / PREFIX_DUR);
      ctx.fillStyle = veil(OUT, 0.35);
      ctx.fillRect(PREFIX.x + 1, PREFIX.y + 9, Math.round((PREFIX.w - 48) * u), PREFIX.h - 8);
      text(ctx, 'question · prefilled once', PREFIX.x + 6, PREFIX.y + 22, FONTS.label, THEME.ink);
      text(ctx, '1 call', PREFIX.x + PREFIX.w, PREFIX.y + 22, FONTS.label, OUT, 'right');
    }
    if (counts.answer === stats.kept && t < WIPE_AT) {
      text(ctx, `${counts.answer} of ${stats.rows} rows · the model saw ${best.length}`, ANSWERS.x + 10, ANSWERS.y + 72, FONTS.label, THEME.text);
    }
    tileValues(ctx, [counts.read, counts.filtered, counts.scored, counts.heap, counts.answer, calls],
      [THEME.ink, THEME.muted, ACCENT, ACCENT, YES, OUT], (W - 32 - 50) / 6 | 0);
  }

  scene({
    precompute, drawStatic, render, stats, keyColors: [],
    problems() {
      const out = [];
      if (stats.filtered > TRAY.cols * TRAY.rows) out.push(`${stats.filtered} filtered rows overflow the tray`);
      if (stats.scored > SCORED.cols * SCORED.rows) out.push(`${stats.scored} scored rows overflow SCORED`);
      if (stats.lastCell > TOPK_AT) out.push(`the last row lands at ${stats.lastCell.toFixed(2)} s, after the top-k`);
      if (stats.lastDrop > TOPK_AT) out.push(`the last drop lands at ${stats.lastDrop.toFixed(2)} s, after the top-k`);
      if (best.length !== 8) out.push(`a top 8 of ${best.length}`);
      return out;
    },
  });
})();
