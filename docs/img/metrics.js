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
 * The same question, two ways: an agent works out "revenue" in SQL of its own, or asks for the metric an
 * Apache Ossie model defines. Both are answered exactly; only the second is the question asked.
 *
 * From the runs in DESIGN.md §5zzb (qwen3:8b through Xolve's MCP server, over the 4M-row sales files): the
 * question, the SQL (it ends ORDER BY revenue DESC LIMIT 3), the metric, its definition and synonyms in
 * xolve-ossie/examples/sales.ossie.yaml, and the two figures for region 3, 477.6M and 63.4M, the second as
 * pyarrow has it. Illustrative: 28 dots stand for the 4M sales, one in seven of them books, as in the data.
 * The model's format isn't shown: the specification is still changing.
 *
 * Storyboard (T = 12 s, 20 fps):
 *   0.2 - 1.2    the sales appear in both lanes
 *   1.4          the question flies (0.5 s) to both agents
 *   SQL lane     2.1 the agent thinks; 2.6 its SQL types in; 3.7 it flies to Xolve; 4.2 every dot is counted;
 *                4.9 the answer flies back
 *   metric lane  5.3 the agent thinks; 5.8 it looks in the model, whose definition lights; 6.5 the request types
 *                in; 7.3 it flies to Xolve; 7.8 only the books are counted; 8.5 the answer flies back
 *   9.2          under each answer, what it is an answer to
 *   11.4 - 12    a wipe clears the moving layer; frame 0 is empty again
 */
(() => {
  const { THEME, W, FONTS, veil, mix, clamp01, arc, text, rect, square, frame, tileValues, scene } = window.XK;
  const ACCENT = THEME.accent, OUT = THEME.out, YES = THEME.yes, WARN = THEME.warn;

  const Y1 = 62, Y2 = 228, LH = 156;
  const AGENT = { x: 16, w: 142 }, ASK = { x: 178, w: 254 }, DATA = { x: 452, w: 156 }, ANSWER = { x: 628, w: 156 };
  const COLS = 7, ROWS = 4, N = COLS * ROWS, BOOKS = [3, 8, 19, 22];
  const ASKED = 1.4, WIPE_AT = 11.4, WIPE = 0.6, FLY = 0.5, PULSE = 0.5, VERDICT = 9.2;
  const SQL = { think: 2.1, type: 2.6, go: 3.7, count: 4.2, back: 4.9 };
  const METRIC = { think: 5.3, look: 5.8, type: 6.5, go: 7.3, count: 7.8, back: 8.5 };

  const dot = (i, y) => [DATA.x + 18 + (i % COLS) * 20, y + 54 + Math.floor(i / COLS) * 19];
  const stats = { dots: N, books: BOOKS.length };

  function packet(ctx, from, to, t0, t, color, label) {
    if (t < t0 || t > t0 + FLY) return;
    const p = arc(from, to, (t - t0) / FLY);
    square(ctx, p[0], p[1], color, 0.22, 14);
    square(ctx, p[0], p[1], color, 1, 8);
    if (label) text(ctx, label, p[0] + 9, p[1] - 8, FONTS.label, color);
  }

  function lane(g, y, title, color) {
    rect(g, AGENT.x, y, AGENT.w, LH, mix(THEME.paper, OUT, 0.06), OUT, 6);
    text(g, 'AGENT', AGENT.x + 10, y + 18, FONTS.tag, OUT, 'left', '0.14em');
    text(g, 'qwen3:8b · one run', AGENT.x + 10, y + 36, FONTS.label, THEME.text);
    text(g, 'tools:', AGENT.x + 10, y + 100, FONTS.label, THEME.muted);
    rect(g, ASK.x, y, ASK.w, LH, THEME.panel, veil(color, 0.6), 6);
    text(g, title, ASK.x + 10, y + 18, FONTS.tag, color, 'left', '0.14em');
    rect(g, DATA.x, y, DATA.w, LH, mix(THEME.paper, ACCENT, 0.05), ACCENT, 6);
    text(g, 'XOLVE · SALES', DATA.x + 10, y + 18, FONTS.tag, ACCENT, 'left', '0.14em');
    text(g, '7 categories', DATA.x + 10, y + 34, FONTS.label, THEME.muted);
    square(g, DATA.x + 14, y + 138, WARN, 1, 7);
    text(g, 'books', DATA.x + 23, y + 142, FONTS.label, THEME.muted);
    rect(g, DATA.x + 72, y + 133, 11, 11, null, ACCENT, 2, 1.5);
    text(g, 'counted', DATA.x + 88, y + 142, FONTS.label, THEME.muted);
    rect(g, ANSWER.x, y, ANSWER.w, LH, mix(THEME.paper, color, 0.06), color, 6);
    text(g, 'ANSWER', ANSWER.x + 10, y + 18, FONTS.tag, color, 'left', '0.14em');
  }

  function drawStatic(g) {
    frame(g, 'XOLVE · THE SAME QUESTION, TWO WAYS', 'Q: Which three regions had the most revenue from books?',
      ['SALES SHOWN', 'COUNTED BY THE SQL', 'COUNTED BY THE METRIC', 'OF THEM BOOKS']);
    lane(g, Y1, 'ITS OWN SQL', WARN);
    text(g, 'query (SQL)', AGENT.x + 10, Y1 + 116, FONTS.label, THEME.text);
    lane(g, Y2, "THE MODEL'S METRIC (OSSIE)", YES);
    text(g, 'list_metrics', AGENT.x + 10, Y2 + 116, FONTS.label, THEME.text);
    text(g, 'query_metrics', AGENT.x + 10, Y2 + 132, FONTS.label, THEME.text);
    rect(g, ASK.x + 8, Y2 + 26, ASK.w - 16, 58, THEME.paper, veil(YES, 0.45), 4);
    definition(g, THEME.muted);
  }

  /** what the model says the metric is: there from the start, lit when the agent reads it */
  function definition(g, color) {
    text(g, 'net_revenue', ASK.x + 16, Y2 + 42, FONTS.label, color);
    text(g, 'also: revenue, sales, turnover', ASK.x + 16, Y2 + 58, FONTS.label, color);
    text(g, 'SUM(price * qty * (1 - tax))', ASK.x + 16, Y2 + 74, FONTS.label, color);
  }

  /** lines typed in from t0, [text, colour] each */
  function typed(ctx, lines, x, y, t0, t) {
    let left = Math.floor((t - t0) * 95);
    lines.forEach(([s, color], k) => {
      const show = s.slice(0, Math.max(0, left));
      left -= s.length;
      if (show) text(ctx, show, x, y + k * 16, FONTS.label, color);
    });
  }

  function think(ctx, y, t0, t) {
    if (t < t0 || t >= t0 + PULSE) return;
    rect(ctx, AGENT.x + 10, y + 50, Math.round((AGENT.w - 20) * (t - t0) / PULSE), 8, veil(OUT, 0.5), null, 2);
  }

  /** the sales of one lane; gives how many are there, how many counted, and how many of those are books */
  function sales(ctx, y, at, only, t, shown) {
    const n = { there: 0, counted: 0, books: 0 };
    for (let i = 0; i < N; i++) {
      const p = dot(i, y), book = BOOKS.includes(i), from = 0.2 + i * 0.035;
      if (t < from || !shown(p[0])) continue;
      n.there++;
      const reached = t >= at + (i / N) * 0.5, counts = reached && (!only || book);
      square(ctx, p[0], p[1], reached && !counts ? THEME.dropped : book ? WARN : THEME.row, 1, 7);
      if (counts) {
        rect(ctx, p[0] - 6.5, p[1] - 6.5, 13, 13, null, ACCENT, 2, 1.5);
        n.counted++;
        if (book) n.books++;
      }
    }
    return n;
  }

  function answer(ctx, y, t0, t, figure, color, verdict) {
    if (t < t0 + FLY) return;
    text(ctx, 'region 3', ANSWER.x + 10, y + 46, FONTS.label, THEME.text);
    text(ctx, figure, ANSWER.x + 10, y + 70, FONTS.val, THEME.ink);
    typed(ctx, verdict.map((s, k) => [s, k === 0 ? THEME.ink : color]), ANSWER.x + 10, y + 100, VERDICT, t);
  }

  function render(ctx, t) {
    const wipeX = t < WIPE_AT ? -Infinity : ((t - WIPE_AT) / WIPE) * (W + 40);
    const shown = x => x > wipeX;
    const out = y => [AGENT.x + AGENT.w, y + 54], ask = y => [ASK.x + ASK.w - 6, y + 112], data = y => [DATA.x + 8, y + 84];

    // 1. the sales, counted or not
    const a = sales(ctx, Y1, SQL.count, false, t, shown), b = sales(ctx, Y2, METRIC.count, true, t, shown);

    // 2. the question, to both
    if (shown(AGENT.x)) for (const y of [Y1, Y2]) packet(ctx, [AGENT.x + 60, 50], [AGENT.x + 60, y + 70], ASKED, t, THEME.ink);

    // 3. SQL of its own: revenue as it guesses, and the books forgotten
    if (shown(ASK.x)) {
      think(ctx, Y1, SQL.think, t);
      if (t >= SQL.type) {
        typed(ctx, [['SELECT region,', THEME.text], ['  SUM(price * qty) AS revenue', THEME.text], ['FROM sales', THEME.text], ['GROUP BY region ...', THEME.text]],
          ASK.x + 12, Y1 + 46, SQL.type, t);
      }
      if (t >= SQL.back) text(ctx, 'no WHERE: the books are forgotten', ASK.x + 12, Y1 + 136, FONTS.label, WARN);
    }
    if (shown(DATA.x)) {
      packet(ctx, ask(Y1), data(Y1), SQL.go, t, OUT);
      packet(ctx, [DATA.x + DATA.w - 8, Y1 + 84], [ANSWER.x + 16, Y1 + 66], SQL.back, t, ACCENT);
    }

    // 4. the metric: looked up, its definition used
    if (shown(ASK.x)) {
      think(ctx, Y2, METRIC.think, t);
      packet(ctx, out(Y2), [ASK.x + 14, Y2 + 54], METRIC.look, t, OUT);
      if (t >= METRIC.look + FLY) {
        rect(ctx, ASK.x + 8, Y2 + 26, ASK.w - 16, 58, mix(THEME.paper, YES, 0.14), YES, 4, 1.5);
        definition(ctx, THEME.ink);
      }
      if (t >= METRIC.type) {
        typed(ctx, [['metric  net_revenue', THEME.text], ['by      region, category', THEME.text], ["where   category = 'books'", THEME.text]],
          ASK.x + 12, Y2 + 106, METRIC.type, t);
      }
    }
    if (shown(DATA.x)) {
      packet(ctx, ask(Y2), data(Y2), METRIC.go, t, OUT);
      packet(ctx, [DATA.x + DATA.w - 8, Y2 + 84], [ANSWER.x + 16, Y2 + 66], METRIC.back, t, ACCENT);
    }

    // 5. the answers, and what each is an answer to
    if (shown(ANSWER.x)) {
      answer(ctx, Y1, SQL.back, t, '$477.6M', WARN, ['Exact, for what was', 'sent: every category,', 'and tax left in.']);
      answer(ctx, Y2, METRIC.back, t, '$63.4M', YES, ['Exact, for what was', 'asked: books, with', 'revenue as defined.']);
    }

    tileValues(ctx, [a.there, a.counted, b.counted, b.books], [THEME.ink, WARN, YES, WARN], (W - 32 - 30) / 4 | 0);
  }

  scene({
    drawStatic, render, stats, keyColors: [],
    problems() {
      const out = [];
      if (SQL.back + FLY > METRIC.think + 0.2) out.push('the metric lane starts before the SQL lane has answered');
      if (METRIC.back + FLY > VERDICT) out.push('the verdict comes before the second answer');
      if (VERDICT + 1.5 > WIPE_AT) out.push('the verdict has no time to be read');
      if (dot(N - 1, Y1)[1] + 8 > Y1 + 130) out.push('the sales run into the key');
      return out;
    },
  });
})();
