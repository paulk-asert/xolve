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
 * How a point gets its answer: a spatial filter, looped.
 *
 *   Query.parquet('places').filter(Spatial.within('x', 'y', 'POLYGON ((...), (hole...))'))
 *
 * Beat: the row groups' x and y statistics rule most of them out before any point is read; in the
 * rest, each point casts a ray to the right and counts the edges it crosses, ring by ring, as JTS
 * does: odd for the shell and even for the hole is inside, a point on an edge touches, a point in the
 * hole is outside. The kernel does every point the same way, then the counts.
 *
 * Illustrative: the polygon, the 6 row groups and the points are invented; the rules are Xolve's
 * Shape.locate / the generated kernel's (DESIGN.md §5y) and the pruning ParquetPruning's (§5w).
 * Point location below is the same per-ring ray crossing, so every colour on screen is the answer
 * Xolve gives. Counters count sprites on screen.
 *
 * Storyboard (T = 12 s, 20 fps):
 *   0.3 - 1.0    the polygon (shell, then hole) draws in; its bounding box dashes in
 *   1.2 - 2.0    6 row-group strips appear with their points; a sweep marks the 2 that miss the box skipped
 *   2.3 + 0.62k  sample point k (0..11): a ray to the right, the crossings flash (shell, then hole), the
 *                counts and the verdict appear beside the point, which takes its colour
 *   9.9 - 10.4   every other point in the read strips takes its colour at once: "the same, in a kernel"
 *   11.4 - 12    a wipe clears the moving layer
 */
(() => {
  const { THEME, W, FONTS, veil, mix, mulberry32, clamp01, text, rect, square, line, frame, tileValues, scene } = window.XK;
  const ACCENT = THEME.accent, IN = THEME.sources[0], TOUCH = THEME.warn, OUTC = THEME.dropped, MUTED = THEME.muted;

  // the plane: data coordinates 0..10 on both axes, drawn in PLANE
  const PLANE = { x: 40, y: 70, w: 460, h: 300 };
  const X = v => PLANE.x + (v / 10) * PLANE.w, Y = v => PLANE.y + PLANE.h - (v / 10) * PLANE.h;
  const SHELL = [[3, 1.5], [8.2, 1.5], [8.2, 8.5], [5.6, 5.5], [3, 8.5], [3, 1.5]];
  const HOLE = [[4.5, 3], [6.5, 3], [6.5, 4.5], [4.5, 4.5], [4.5, 3]];
  const BOX = [3, 1.5, 8.2, 8.5];
  const STRIPS = 6;                                            // row groups, by x (the points are sorted by x)
  const SAMPLE_AT = 2.3, SAMPLE_GAP = 0.62, RAY = 0.25, REST_AT = 9.9, WIPE_AT = 11.4, WIPE = 0.6;
  const PANEL_X = 520;

  const stats = {};
  let points = [], samples = [];

  /** a ring's crossings to the right of (x, y), and whether (x, y) is on it: Shape.ring's rules, with the crossing xs */
  function ring(r, x, y) {
    const xs = [];
    for (let i = 1; i < r.length; i++) {
      const [x1, y1] = r[i - 1], [x2, y2] = r[i];
      if (x1 < x && x2 < x) continue;
      if (x === x2 && y === y2) return { boundary: true, xs };
      if (y1 === y && y2 === y) { if (Math.min(x1, x2) <= x && x <= Math.max(x1, x2)) return { boundary: true, xs }; continue; }
      if ((y1 > y && y2 <= y) || (y2 > y && y1 <= y)) {
        const det = (x2 - x1) * (y - y1) - (y2 - y1) * (x - x1);
        if (det === 0) return { boundary: true, xs };
        let o = det > 0 ? 1 : -1;
        if (y2 < y1) o = -o;
        if (o > 0) xs.push(x1 + ((y - y1) * (x2 - x1)) / (y2 - y1));
      }
    }
    return { boundary: false, xs };
  }
  function locate(x, y) {
    const s = ring(SHELL, x, y), h = ring(HOLE, x, y);
    let where;
    if (s.boundary) where = 'touches';
    else if (s.xs.length % 2 === 0) where = 'outside';
    else if (h.boundary) where = 'touches';
    else where = h.xs.length % 2 === 1 ? 'outside' : 'inside';
    return { where, shell: s, hole: h };
  }
  const colour = w => (w === 'inside' ? IN : w === 'touches' ? TOUCH : OUTC);

  function precompute() {
    const rnd = mulberry32(5);
    for (let i = 0; i < 180; i++) {
      const x = +(rnd() * 10).toFixed(2), y = +(rnd() * 10).toFixed(2);
      points.push({ x, y, strip: Math.min(STRIPS - 1, Math.floor(x / (10 / STRIPS))) });
    }
    // the samples: a few of each kind, two exactly on the boundary (an edge, a vertex), one in the hole
    const chosen = [[4, 6], [6, 2.5], [5.5, 3.75], [8.2, 5], [3.5, 9], [7.5, 7.5], [5.6, 5.5], [5, 7.5], [4, 2.25], [6, 4], [7, 2], [3, 5]];
    chosen.forEach(([x, y], k) => {
      const p = { x, y, strip: Math.min(STRIPS - 1, Math.floor(x / (10 / STRIPS))), sample: k, at: SAMPLE_AT + k * SAMPLE_GAP };
      p.loc = locate(x, y);
      samples.push(p);
    });
    points.forEach(p => { p.loc = locate(p.x, p.y); });
    const read = s => (s + 1) * (10 / STRIPS) >= BOX[0] && s * (10 / STRIPS) <= BOX[2];
    points.forEach(p => { p.read = read(p.strip); });
    samples.forEach(p => { p.read = read(p.strip); });
    Object.assign(stats, { points: points.length, readStrips: [...Array(STRIPS).keys()].filter(read).length,
      sampleKinds: [...new Set(samples.map(p => p.loc.where))], unreadSamples: samples.filter(p => !p.read).length });
  }

  function path(g, ring, color, width, fill) {
    g.beginPath();
    ring.forEach(([x, y], i) => (i ? g.lineTo(X(x), Y(y)) : g.moveTo(X(x), Y(y))));
    if (fill) { g.fillStyle = fill; g.fill(); }
    g.strokeStyle = color; g.lineWidth = width; g.stroke();
  }

  function drawStatic(g) {
    frame(g, 'XOLVE · HOW A POINT GETS ITS ANSWER', "filter(Spatial.within('x', 'y', 'POLYGON ((...), (hole))'))",
      ['ROW GROUPS READ', 'POINTS TESTED', 'INSIDE', 'TOUCHING', 'OUTSIDE']);
    rect(g, PLANE.x, PLANE.y, PLANE.w, PLANE.h, null, veil(MUTED, 0.4), 2);
    text(g, 'x', PLANE.x + PLANE.w + 8, PLANE.y + PLANE.h + 4, FONTS.label, MUTED);
    text(g, 'y', PLANE.x - 4, PLANE.y - 6, FONTS.label, MUTED, 'center');
    text(g, 'RAY CASTING · AS JTS DOES IT', PANEL_X, 78, FONTS.tag, ACCENT, 'left', '0.14em');
    const rules = ['a ray from the point to the right', 'count the edges it crosses, ring by ring',
                   'shell odd, hole even: inside', 'on an edge or a vertex: touches', 'in the hole: outside'];
    rules.forEach((r, i) => text(g, r, PANEL_X, 100 + i * 17, FONTS.label, THEME.text));
    square(g, PANEL_X + 4, 200, IN, 1, 8); text(g, 'inside', PANEL_X + 14, 204, FONTS.label, THEME.text);
    square(g, PANEL_X + 84, 200, TOUCH, 1, 8); text(g, 'touches', PANEL_X + 94, 204, FONTS.label, THEME.text);
    square(g, PANEL_X + 168, 200, OUTC, 1, 8); text(g, 'outside', PANEL_X + 178, 204, FONTS.label, THEME.text);
  }

  function render(ctx, t) {
    const wipeX = t < WIPE_AT ? -Infinity : ((t - WIPE_AT) / WIPE) * (W + 40);
    const shown = x => x > wipeX;
    const sw = PLANE.w / STRIPS;
    // row groups: strips of the plane, the ones missing the box skipped
    let readGroups = 0;
    if (t >= 1.2 && shown(PLANE.x)) {
      for (let s = 0; s < STRIPS; s++) {
        const x = PLANE.x + s * sw;
        if (!shown(x)) continue;
        const swept = t >= 1.6 + 0.07 * s;
        const read = (s + 1) * (10 / STRIPS) >= BOX[0] && s * (10 / STRIPS) <= BOX[2];
        if (swept && !read) {
          ctx.fillStyle = veil(MUTED, 0.12); ctx.fillRect(x + 1, PLANE.y + 1, sw - 2, PLANE.h - 2);
          text(ctx, 'skipped', x + sw / 2, PLANE.y + PLANE.h - 8, FONTS.label, MUTED, 'center');
        } else if (swept) readGroups++;
        line(ctx, x + 0.5, PLANE.y, x + 0.5, PLANE.y + PLANE.h, veil(MUTED, 0.35), 1, [2, 4]);
        text(ctx, `rg${s}`, x + sw / 2, PLANE.y + 14, FONTS.label, swept && !read ? MUTED : THEME.text, 'center');
      }
    }
    // the polygon, its bounding box
    if (t >= 0.3 && shown(X(3))) {
      ctx.globalAlpha = clamp01((t - 0.3) / 0.4);
      path(ctx, SHELL, ACCENT, 2, mix(THEME.paper, ACCENT, 0.07));
      if (t >= 0.6) path(ctx, HOLE, ACCENT, 2, THEME.paper);
      ctx.globalAlpha = 1;
      if (t >= 0.8) {
        ctx.setLineDash([4, 4]); ctx.strokeStyle = veil(ACCENT, 0.6); ctx.lineWidth = 1;
        ctx.strokeRect(X(BOX[0]) + 0.5, Y(BOX[3]) + 0.5, X(BOX[2]) - X(BOX[0]), Y(BOX[1]) - Y(BOX[3]));
        ctx.setLineDash([]);
        text(ctx, 'bounding box', X(BOX[0]), Y(BOX[3]) - 5, FONTS.label, ACCENT);
      }
    }
    // points: grey until their answer, which the samples get one by one and the rest at once
    const counts = { tested: 0, inside: 0, touches: 0, outside: 0 };
    const all = [...points, ...samples];
    if (t >= 1.2) for (const p of all) {
      if (!shown(X(p.x))) continue;
      const decided = p.read && (p.sample !== undefined ? t >= p.at + RAY : t >= REST_AT);
      if (decided) { counts.tested++; counts[p.loc.where]++; }
      const c = decided ? colour(p.loc.where) : (p.read || t < 1.6 + 0.07 * p.strip ? THEME.row : veil(MUTED, 0.25));
      square(ctx, X(p.x), Y(p.y), c, 1, p.sample !== undefined ? 7 : 4);
    }
    // the current sample's ray, crossings and verdict
    const k = Math.floor((t - SAMPLE_AT) / SAMPLE_GAP);
    if (k >= 0 && k < samples.length) {
      const p = samples[k], u = clamp01((t - p.at) / RAY);
      if (shown(X(p.x))) {
        const x0 = X(p.x), y0 = Y(p.y), x1 = x0 + (PLANE.x + PLANE.w - x0) * u;
        line(ctx, x0, y0, x1, y0, THEME.ink, 1.5);
        square(ctx, x0, y0, colour(p.loc.where), 0.25, 14);
        const marks = [...p.loc.shell.xs.map(x => [x, ACCENT]), ...p.loc.hole.xs.map(x => [x, THEME.out])];
        marks.forEach(([x, c]) => { if (X(x) <= x1) { ctx.strokeStyle = c; ctx.lineWidth = 2; ctx.beginPath(); ctx.arc(X(x), y0, 4, 0, Math.PI * 2); ctx.stroke(); } });
        if (u >= 1) {
          const l = p.loc;
          const said = l.where === 'touches' ? 'on the boundary: touches'
            : `shell ${l.shell.xs.length}, hole ${l.hole.xs.length}: ${l.where}`;
          text(ctx, `(${p.x}, ${p.y})`, PANEL_X, 248, FONTS.banner, THEME.ink);
          text(ctx, said, PANEL_X, 268, FONTS.banner, colour(l.where) === OUTC ? THEME.text : colour(l.where));
        }
      }
    }
    if (t >= REST_AT && t < WIPE_AT) {
      text(ctx, 'every other point: the same rules,', PANEL_X, 248, FONTS.label, THEME.text);
      text(ctx, 'in the kernel, at once', PANEL_X, 264, FONTS.label, THEME.text);
    }
    tileValues(ctx, [`${readGroups}/${STRIPS}`, counts.tested, counts.inside, counts.touches, counts.outside],
      [THEME.ink, THEME.ink, IN, TOUCH, MUTED], (W - 32 - 40) / 5 | 0);
  }

  scene({
    precompute, drawStatic, render, stats,
    problems() {
      const out = [];
      ['inside', 'outside', 'touches'].forEach(w => { if (!stats.sampleKinds.includes(w)) out.push(`no sample ${w}`); });
      if (stats.unreadSamples) out.push(`${stats.unreadSamples} sample(s) in skipped row groups`);
      if (SAMPLE_AT + samples.length * SAMPLE_GAP > REST_AT) out.push('the samples run into the rest');
      return out;
    },
  });
})();
