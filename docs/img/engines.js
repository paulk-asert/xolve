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
 * One engine under many: each engine's plan node, translated into Xolve's expressions where Xolve
 * gives that engine's answer, and kept by the engine, with the reason, where it can't. Looped.
 *
 * Beat: the same brick under Spark, Calcite, Wayang, Sedona, Spring AI and LangChain4j. A node from
 * one of them comes down to the translator; if Xolve can reproduce the engine's semantics it becomes
 * Xolve IR and lands in the one fused kernel (CPU or GPU) beside the others; if not, it goes back up
 * to its engine with the reason, as the decision logs say it.
 *
 * Illustrative: the order and pairing of events; each translation and refusal is a real one, from the
 * tests (DESIGN.md §5e Spark and its joins, §5h Calcite, §5g Wayang, §5y Sedona and spatial, §5z
 * Spring AI and LangChain4j). Counters count sprites on screen.
 *
 * Storyboard (T = 12 s, 20 fps), event k (0..7) from 0.4 + 1.3k, each 1.3 s:
 *   0.00 - 0.40  the node's chip drops from its engine's card to the translator
 *   0.40 - 0.55  translated: the chip turns into its IR; refused: the translator flashes
 *   0.55 - 0.95  translated: the IR chip flies to its place in the kernel (it stays); refused: the chip
 *                goes back up to its card, and the reason shows under the card until the next event
 *   11.4 - 12    a wipe clears the moving layer
 */
(() => {
  const { THEME, W, FONTS, veil, mix, clamp01, arc, lerp, text, rect, line, frame, tileValues, scene } = window.XK;
  const ACCENT = THEME.accent, WARN = THEME.warn;
  const AMBER = window.XOLVE_THEME === 'dark' ? '#fbbf24' : '#b45309';
  const ENGINES = [
    { name: 'Spark SQL', color: THEME.sources[1] },
    { name: 'Calcite SQL', color: THEME.sources[0] },
    { name: 'Wayang', color: THEME.out },
    { name: 'Sedona', color: THEME.sources[2] },
    { name: 'Spring AI', color: THEME.sources[3] },
    { name: 'LangChain4j', color: AMBER },
  ];
  const EVENTS = [
    { e: 0, node: 'BroadcastHashJoinExec', ir: 'JoinMatch · JoinValue' },
    { e: 1, node: 'WHERE price > 20.1', ir: 'Cmp(>, price, 20.1)' },
    { e: 3, node: 'ST_Contains(g, ST_Point(x, y))', ir: 'SpatialRelate(within)' },
    { e: 0, node: 'FULL OUTER JOIN', refused: 'a FULL join' },
    { e: 2, node: 'SpatialFilterOperator', ir: 'SpatialRelate(intersects)' },
    { e: 4, node: 'similaritySearch(q, filter)', ir: 'Cmp · cosine(emb, q)' },
    { e: 3, node: "ST_GeomFromWKT('LINESTRING')", refused: 'not a POINT or POLYGON' },
    { e: 5, node: "isNotIn('tag', ...)", ir: 'IsNull OR Cmp(!=)' },
  ];
  const START = 0.4, GAP = 1.3, DROP = 0.4, TURN = 0.15, FLY = 0.4, WIPE_AT = 11.4, WIPE = 0.6;
  const CARD = { y: 66, h: 34, w: 118, gap: 12 };
  const GATE = { x: 230, y: 160, w: 340, h: 34 };
  const KERNEL = { x: 40, y: 236, w: 720, h: 146 };
  const cardX = i => 16 + i * (CARD.w + CARD.gap);
  const cardMid = i => [cardX(i) + CARD.w / 2, CARD.y + CARD.h];
  const stats = {};

  function precompute() {
    let n = 0;
    EVENTS.forEach((ev, k) => {
      ev.at = START + k * GAP;
      if (!ev.refused) { ev.slot = n++; ev.home = [KERNEL.x + 16 + (ev.slot % 3) * 236 + 110, KERNEL.y + 62 + Math.floor(ev.slot / 3) * 40]; }
    });
    Object.assign(stats, { translated: n, refused: EVENTS.length - n, last: START + (EVENTS.length - 1) * GAP + DROP + TURN + FLY });
  }

  function chip(ctx, label, c, center, bold, alpha = 1) {
    ctx.font = `${FONTS.label}, monospace`;
    const w = ctx.measureText(label).width + 16;
    center = [Math.max(10 + w / 2, Math.min(W - 10 - w / 2, center[0])), center[1]];   // inside the frame
    ctx.globalAlpha = alpha;
    rect(ctx, center[0] - w / 2, center[1] - 11, w, 22, mix(THEME.paper, c, 0.14), c, 5, bold ? 2 : 1);
    text(ctx, label, center[0], center[1] + 4, FONTS.label, THEME.ink, 'center');
    ctx.globalAlpha = 1;
  }

  function drawStatic(g) {
    frame(g, 'XOLVE · ONE ENGINE UNDER MANY', "each engine's node: translated where Xolve gives the engine's answer, else kept, with the reason",
      ['TRANSLATED', 'IN THE KERNEL', 'KEPT BY ITS ENGINE']);
    ENGINES.forEach((en, i) => {
      rect(g, cardX(i), CARD.y, CARD.w, CARD.h, mix(THEME.paper, en.color, 0.1), en.color, 5);
      text(g, en.name, cardX(i) + CARD.w / 2, CARD.y + 21, FONTS.banner, THEME.ink, 'center');
    });
    rect(g, GATE.x, GATE.y, GATE.w, GATE.h, THEME.panel, ACCENT, 6);
    text(g, 'TRANSLATE · or refuse, with the reason', GATE.x + GATE.w / 2, GATE.y + 21, FONTS.tag, ACCENT, 'center', '0.08em');
    rect(g, KERNEL.x, KERNEL.y, KERNEL.w, KERNEL.h, mix(THEME.paper, ACCENT, 0.05), ACCENT, 8, 2);
    text(g, 'XOLVE IR → ONE FUSED KERNEL · CPU or GPU', KERNEL.x + 14, KERNEL.y + 20, FONTS.tag, ACCENT, 'left', '0.14em');
  }

  function render(ctx, t) {
    const wipeX = t < WIPE_AT ? -Infinity : ((t - WIPE_AT) / WIPE) * (W + 40);
    const shown = x => x > wipeX;
    const gate = [GATE.x + GATE.w / 2, GATE.y + GATE.h / 2];
    let translated = 0, inKernel = 0, kept = 0;
    EVENTS.forEach((ev, k) => {
      const en = ENGINES[ev.e];
      const u = t - ev.at;
      if (u < 0) return;
      const next = k + 1 < EVENTS.length ? EVENTS[k + 1].at : WIPE_AT;
      if (ev.refused) {
        // down to the gate, a flash, back up; then the reason under the card until the next event
        if (u < DROP) { const p = arc(cardMid(ev.e), gate, u / DROP); if (shown(p[0])) chip(ctx, ev.node, en.color, p); return; }
        if (u < DROP + TURN) {
          if (shown(gate[0])) { rect(ctx, GATE.x - 2, GATE.y - 2, GATE.w + 4, GATE.h + 4, null, WARN, 8, 2); chip(ctx, ev.node, en.color, gate); }
          return;
        }
        if (u < DROP + TURN + FLY) { const p = arc(gate, cardMid(ev.e), (u - DROP - TURN) / FLY); if (shown(p[0])) chip(ctx, ev.node, en.color, p); return; }
        if (t < next && shown(cardX(ev.e))) {
          kept++;
          text(ctx, 'kept by its engine:', cardX(ev.e), CARD.y + CARD.h + 18, FONTS.label, WARN);
          text(ctx, ev.refused, cardX(ev.e), CARD.y + CARD.h + 33, FONTS.label, WARN);
        }
        return;
      }
      if (u < DROP) { const p = arc(cardMid(ev.e), gate, u / DROP); if (shown(p[0])) chip(ctx, ev.node, en.color, p); return; }
      if (!shown(ev.home[0] - 110)) return;
      translated++;
      if (u < DROP + TURN) {
        rect(ctx, GATE.x - 2, GATE.y - 2, GATE.w + 4, GATE.h + 4, null, ACCENT, 8, 2);
        chip(ctx, ev.ir, en.color, gate, true);
        return;
      }
      if (u < DROP + TURN + FLY) { chip(ctx, ev.ir, en.color, lerp(gate, ev.home, clamp01((u - DROP - TURN) / FLY)), true); return; }
      inKernel++;
      chip(ctx, ev.ir, en.color, ev.home, false);
      if (u < DROP + TURN + FLY + 0.3) rect(ctx, KERNEL.x - 2, KERNEL.y - 2, KERNEL.w + 4, KERNEL.h + 4, null, veil(ACCENT, 0.6), 9, 2);
    });
    tileValues(ctx, [translated, inKernel, kept], [ACCENT, ACCENT, WARN], (W - 32 - 20) / 3 | 0);
  }

  scene({
    precompute, drawStatic, render, stats, keyColors: [AMBER],
    problems() {
      const out = [];
      if (stats.last > WIPE_AT) out.push(`the last event ends at ${stats.last.toFixed(2)} s, after the wipe starts`);
      if (stats.translated > 6) out.push(`${stats.translated} translated: more than the kernel's 6 places`);
      return out;
    },
  });
})();
