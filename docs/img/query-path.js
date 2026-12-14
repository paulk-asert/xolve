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
 * One run of a star-schema query through Xolve, looped:
 *
 *   SELECT region, SUM(price * weight), COUNT(*) FROM sales JOIN regions USING (region)
 *   WHERE qty > 3 AND weight > 0.5 GROUP BY region
 *
 * Beat: the dimension is filtered once and laid out as a join table; the footers rule out row groups
 * before any is read; each surviving row group's batch goes through ONE generated kernel that filters,
 * probes the join table and aggregates, on the CPU or the GPU; a handful of result rows come out.
 *
 * Illustrative: 6 row groups of 24 rows, which two are skipped, and every row's region and qty are
 * invented (a seeded PRNG); the mechanism (pushdown to the build side, footer pruning, the fused
 * filter + probe + aggregate) is the one DESIGN.md §5u, §5w and §5h describe.
 *
 * Rendered with the animated-flow-gif skill's scripts (github.com/jamescarr/animated-flow-gif, MIT,
 * commit 4a352b3; Node 22+ and Chrome; the fonts come from Google Fonts):
 *
 *   for t in '' -dark; do
 *     node <skill>/scripts/render_gif.mjs docs/img/query-path$t.html docs/img/query-path$t.gif
 *     node <skill>/scripts/gif_stills.mjs docs/img/query-path$t.gif 200 --dir /tmp/stills$t   # query-path$t-still.png
 *   done
 *
 * query-path.html (light) and query-path-dark.html set window.QUERY_PATH_THEME and load this file.
 *
 * Storyboard (T = 12 s, 20 fps):
 *   0.4 - 1.6   build: regions rows appear above the kernel; weight <= 0.5 (or NULL) stays behind,
 *               muted; the rest fly (0.6 s, ease) into their key's slot of the join table
 *   1.7 - 2.4   prune: a sweep down the footers; rg1 and rg4 (max qty <= 3) turn muted, "skipped"
 *   2.6 + 1.1k  batch k (k = 0..3, row groups 0, 2, 3, 5): 24 rows fly (0.6 s) from the row group to
 *               the kernel's mouth as a 4 x 6 block, then slide right at 130 px/s
 *               - filter gate (x 330): qty <= 3 drops (0.5 s) into the "filtered out" tray
 *               - probe gate (x 420): no slot for the key drops into the "no match" tray; a match
 *                 takes its region's colour and flies (0.5 s) into that region's bin
 *   9.3 - 9.9   result rows appear, one per bin, counts read from the bins
 *   11.4 - 12   a wipe clears the moving layer; frame 0 is empty again
 */
(() => {
  // light for GitHub's light pages, dark for its dark ones (#0d1117); the page sets window.QUERY_PATH_THEME
  const THEMES = {
    light: {
      paper: '#ffffff', panel: '#f1f5f9', ink: '#0f172a', text: '#334155', muted: '#64748b',
      accent: '#0f766e',         // the teal of docs/img/xolve-overview.svg
      batch: '#0f766e',          // the kernel
      out: '#a21caf',            // results
      fail: '#dc2626',           // not drawn: nothing here is an error
      sources: ['#2563eb', '#ea580c', '#16a34a', '#db2777'],   // regions 2, 3, 5, 6
      row: '#475569', dropped: '#cbd5e1',                      // rows before the join, rows dropped
      mono: '"JetBrains Mono"', caps: '"Share Tech Mono"',
    },
    dark: {
      paper: '#0d1117', panel: '#161b22', ink: '#e6edf3', text: '#c9d1d9', muted: '#8b949e',
      accent: '#2dd4bf', batch: '#2dd4bf', out: '#e879f9', fail: '#f87171',
      sources: ['#60a5fa', '#fb923c', '#4ade80', '#f472b6'],
      row: '#a7b1bf', dropped: '#3a4350',
      mono: '"JetBrains Mono"', caps: '"Share Tech Mono"',
    },
  };
  const THEME = THEMES[window.QUERY_PATH_THEME || 'light'];
  const ROW = THEME.row, DROPPED = THEME.dropped;

  const W = 800, H = 450, FPS = 20, T = 12, FRAMES = T * FPS;

  // ---------- layout ----------
  const RG = { x: 16, w: 136, y0: 118, pitch: 36, h: 28 };
  const BOX = { x: 250, y: 120, w: 322, h: 210 };
  const GATE_F = 330, GATE_P = 420;
  const ENTRY = 262, LANE0 = 200, LANE = 10, SPEED = 130;
  const SLOT0 = 384, SLOT_Y = 152;                             // join table slot k at SLOT0 + 10k
  const STRIP = { x: 384, y: 92 };                             // regions.parquet rows, key k at x + 10k
  const BIN = { x: 481, y0: 172, pitch: 36, cols: 8, rows: 3 };
  const TRAY_F = { x: 293, y: 345, cols: 10, rows: 3 };
  const TRAY_P = { x: 383, y: 345, cols: 12, rows: 4 };
  const RES = { x: 596, y: 172, pitch: 30 };
  const HUD_X = [16, 146, 276, 406, 536, 666];

  // ---------- timing ----------
  const BUILD_AT = 0.4, BUILD_CHECK = 0.9, BUILD_FLY = 0.6;
  const PRUNE_AT = 1.7, PRUNE_DUR = 0.7;
  const BATCH_AT = 2.6, BATCH_GAP = 1.1, FLY_IN = 0.6, DROP = 0.5, TO_BIN = 0.5;
  const RESULT_AT = 9.3, WIPE_AT = 11.4, WIPE = 0.6;

  // ---------- the illustrative data ----------
  const REGIONS = [                                           // the dimension: key, weight
    { key: 0, weight: 0.0 }, { key: 1, weight: 0.4 }, { key: 2, weight: 0.8 }, { key: 3, weight: 1.2 },
    { key: 4, weight: null }, { key: 5, weight: 2.0 }, { key: 6, weight: 2.4 },
  ];
  const JOINED = [2, 3, 5, 6];                                // weight > 0.5: the join table's keys
  const COLOR = Object.fromEntries(JOINED.map((k, i) => [k, THEME.sources[i]]));
  const GROUPS = [                                            // footers: qty min - max
    { lo: 1, hi: 20 }, { lo: 0, hi: 3 }, { lo: 2, hi: 18 }, { lo: 4, hi: 25 }, { lo: 0, hi: 2 }, { lo: 1, hi: 16 },
  ];
  const READ = GROUPS.map((g, i) => i).filter(i => GROUPS[i].hi > 3);

  const FONTS = {
    label: `500 11px ${THEME.mono}`,
    code: `12px ${THEME.mono}`,
    tag: `11px ${THEME.caps}`,
    title: `12px ${THEME.caps}`,
    val: `600 18px ${THEME.mono}`,
    banner: `600 13px ${THEME.mono}`,
  };
  const GLYPHS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 ·:.-<>=/*(),[]_';

  const { paper: PAPER, panel: PANEL, ink: INK, text: MAIN, muted: MUTED, accent: ACCENT, batch: KERNEL, out: OUT } = THEME;
  const rgb = hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16));
  const mix = (a, b, t) => '#' + rgb(a).map((v, i) => Math.round(v + (rgb(b)[i] - v) * t).toString(16).padStart(2, '0')).join('');
  const veil = (hex, alpha) => `rgba(${rgb(hex).join(',')},${alpha})`;
  const RULE = veil(ACCENT, 0.25), GRID = veil(ACCENT, 0.05), BOX_FILL = mix(PAPER, KERNEL, 0.05);

  const cv = document.getElementById('stage');
  const ctx = cv.getContext('2d');
  document.documentElement.style.background = PAPER;
  const stats = {};
  let dims = [], rows = [], staticLayer = null;

  function mulberry32(seed) {
    return () => {
      seed |= 0; seed = (seed + 0x6D2B79F5) | 0;
      let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }
  const ease = u => (u < 0.5 ? 2 * u * u : 1 - Math.pow(-2 * u + 2, 2) / 2);
  const clamp01 = u => Math.max(0, Math.min(1, u));
  function bez(p0, c1, c2, p3, u) {
    const v = 1 - u, a = v * v * v, b = 3 * v * v * u, c = 3 * v * u * u, d = u * u * u;
    return [a * p0[0] + b * c1[0] + c * c2[0] + d * p3[0], a * p0[1] + b * c1[1] + c * c2[1] + d * p3[1]];
  }
  const arc = (p, q, u) => bez(p, [p[0] + (q[0] - p[0]) * 0.5, p[1]], [p[0] + (q[0] - p[0]) * 0.5, q[1]], q, ease(clamp01(u)));
  const gridCell = (g, i) => [g.x + (i % g.cols) * 8 + 3, g.y + Math.floor(i / g.cols) * 8 + 3];
  const binCell = (k, i) => [BIN.x + (i % BIN.cols) * 8 + 3, BIN.y0 + JOINED.indexOf(k) * BIN.pitch + Math.floor(i / BIN.cols) * 8 + 3];
  const rgMid = i => [RG.x + RG.w, RG.y0 + i * RG.pitch + RG.h / 2];

  // ---------- schedule ----------
  function precompute() {
    const rand = mulberry32(7);
    dims = REGIONS.map(r => ({
      ...r, pass: r.weight !== null && r.weight > 0.5,
      home: [STRIP.x + r.key * 10, STRIP.y], slot: [SLOT0 + r.key * 10, SLOT_Y],
    }));
    const drops = { f: [], p: [] }, bins = Object.fromEntries(JOINED.map(k => [k, []]));
    READ.forEach((g, b) => {
      const t0 = BATCH_AT + b * BATCH_GAP, move = t0 + FLY_IN;
      for (let c = 0; c < 4; c++) for (let r = 0; r < 6; r++) {
        const region = Math.floor(rand() * 8);                // sales have region 7; the dimension doesn't
        const qty = Math.floor(rand() * (GROUPS[g].hi + 1));
        const h = { g, b, region, qty, t0, move, x0: ENTRY - c * 10, y: LANE0 + r * LANE };
        h.at = x => move + (x - h.x0) / SPEED;                // when the row reaches x
        if (qty <= 3) { h.end = 'f'; h.dropAt = h.at(GATE_F); drops.f.push(h); }
        else if (!JOINED.includes(region)) { h.end = 'p'; h.dropAt = h.at(GATE_P); drops.p.push(h); }
        else { h.end = 'bin'; h.binAt = h.at(GATE_P); bins[region].push(h); }
        rows.push(h);
      }
    });
    const byTime = key => (a, b) => a[key] - b[key] || a.y - b.y;
    drops.f.sort(byTime('dropAt')).forEach((h, i) => { h.cell = gridCell(TRAY_F, i); });
    drops.p.sort(byTime('dropAt')).forEach((h, i) => { h.cell = gridCell(TRAY_P, i); });
    JOINED.forEach(k => bins[k].sort(byTime('binAt')).forEach((h, i) => { h.cell = binCell(k, i); }));
    Object.assign(stats, {
      rows: rows.length, filtered: drops.f.length, noMatch: drops.p.length,
      perRegion: Object.fromEntries(JOINED.map(k => [k, bins[k].length])),
      lastBin: Math.max(...rows.filter(h => h.end === 'bin').map(h => h.binAt + TO_BIN)),
      lastDrop: Math.max(...rows.filter(h => h.end !== 'bin').map(h => h.dropAt + DROP)),
    });
  }

  // ---------- states ----------
  function dimAt(d, t) {
    if (t < BUILD_AT) return null;
    if (t < BUILD_CHECK || !d.pass) return { x: d.home[0], y: d.home[1], c: t < BUILD_CHECK ? ROW : DROPPED, fly: false };
    const u = (t - BUILD_CHECK) / BUILD_FLY;
    if (u < 1) { const p = arc(d.home, d.slot, u); return { x: p[0], y: p[1], c: COLOR[d.key], fly: true }; }
    return { x: d.slot[0], y: d.slot[1], c: COLOR[d.key], fly: false };
  }

  function rowAt(h, t) {
    if (t < h.t0) return null;
    if (t < h.move) {
      const p = arc(rgMid(h.g), [h.x0, h.y], (t - h.t0) / FLY_IN);
      return { ph: 'in', x: p[0], y: p[1], c: ROW, fly: true };
    }
    const turn = h.end === 'bin' ? h.binAt : h.dropAt;
    if (t < turn) return { ph: 'kernel', x: h.x0 + SPEED * (t - h.move), y: h.y, c: ROW, fly: true };
    const from = [h.end === 'f' ? GATE_F : GATE_P, h.y];
    const dur = h.end === 'bin' ? TO_BIN : DROP;
    const color = h.end === 'bin' ? COLOR[h.region] : DROPPED;
    const ph = h.end === 'bin' ? 'bin' : h.end;
    if (t < turn + dur) { const p = arc(from, h.cell, (t - turn) / dur); return { ph, x: p[0], y: p[1], c: color, fly: true }; }
    return { ph, x: h.cell[0], y: h.cell[1], c: color, fly: false };
  }

  // ---------- drawing ----------
  function text(g, s, x, y, font, color, align = 'left', spacing = '0em') {
    g.font = `${font}, monospace`; g.fillStyle = color; g.textAlign = align; g.letterSpacing = spacing; g.fillText(s, x, y);
  }
  function square(x, y, color, alpha, size = 6) {
    ctx.globalAlpha = alpha; ctx.fillStyle = color;
    ctx.fillRect(Math.round(x - size / 2), Math.round(y - size / 2), size, size);
  }
  function rect(g, x, y, w, h, fill, stroke, r = 4) {
    g.beginPath(); g.roundRect(x, y, w, h, r);
    if (fill) { g.fillStyle = fill; g.fill(); }
    if (stroke) { g.strokeStyle = stroke; g.lineWidth = 1; g.stroke(); }
  }

  function drawStatic(g) {
    g.fillStyle = PAPER; g.fillRect(0, 0, W, H);
    g.strokeStyle = GRID; g.lineWidth = 1; g.beginPath();
    for (let x = 0; x <= W; x += 24) { g.moveTo(x + 0.5, 0); g.lineTo(x + 0.5, H); }
    for (let y = 0; y <= H; y += 24) { g.moveTo(0, y + 0.5); g.lineTo(W, y + 0.5); }
    g.stroke();

    text(g, 'XOLVE · ONE QUERY, ONE FUSED KERNEL', 16, 24, FONTS.title, ACCENT, 'left', '0.17em');
    text(g, 'sales JOIN regions · WHERE qty > 3 AND weight > 0.5 · GROUP BY region', 16, 48, FONTS.code, MAIN);

    // the probe side's files
    text(g, 'SALES.PARQUET · FOOTERS', RG.x, 106, FONTS.tag, MUTED, 'left', '0.14em');
    GROUPS.forEach((grp, i) => {
      const y = RG.y0 + i * RG.pitch;
      rect(g, RG.x, y, RG.w, RG.h, PANEL, RULE);
      text(g, `rg${i}`, RG.x + 8, y + 18, FONTS.label, INK);
      text(g, `qty ${grp.lo}-${grp.hi}`, RG.x + 40, y + 18, FONTS.label, MAIN);
    });

    // the build side
    text(g, 'REGIONS', STRIP.x - 12, STRIP.y + 4, FONTS.tag, MUTED, 'right', '0.14em');
    text(g, 'weight > 0.5', STRIP.x + 76, STRIP.y + 4, FONTS.label, MAIN);

    // the kernel
    rect(g, BOX.x, BOX.y, BOX.w, BOX.h, BOX_FILL, KERNEL, 6);
    text(g, 'FUSED KERNEL', BOX.x + 10, BOX.y + 18, FONTS.tag, KERNEL, 'left', '0.14em');
    text(g, 'CPU or GPU', BOX.x + 10, BOX.y + 34, FONTS.label, MAIN);
    text(g, 'join table', SLOT0 - 4, SLOT_Y - 10, FONTS.label, MAIN);
    for (let k = 0; k < 8; k++) {
      g.strokeStyle = RULE; g.lineWidth = 1; g.strokeRect(SLOT0 + k * 10 - 4.5, SLOT_Y - 4.5, 9, 9);
    }
    g.setLineDash([3, 4]); g.strokeStyle = veil(KERNEL, 0.5);
    for (const x of [GATE_F, GATE_P]) { g.beginPath(); g.moveTo(x + 0.5, 176); g.lineTo(x + 0.5, 300); g.stroke(); }
    g.setLineDash([]);
    text(g, 'qty > 3', GATE_F, BOX.y + BOX.h - 10, FONTS.label, KERNEL, 'center');
    text(g, 'probe', GATE_P, BOX.y + BOX.h - 10, FONTS.label, KERNEL, 'center');
    text(g, 'sum by region', BIN.x + 32, BOX.y + BOX.h - 10, FONTS.label, KERNEL, 'center');
    JOINED.forEach((k, i) => {
      const y = BIN.y0 + i * BIN.pitch;
      g.strokeStyle = veil(COLOR[k], 0.5); g.strokeRect(BIN.x - 2.5, y - 2.5, BIN.cols * 8 + 3, BIN.rows * 8 + 3);
      text(g, String(k), BIN.x + BIN.cols * 8 + 12, y + 15, FONTS.label, COLOR[k]);
    });

    // trays under the gates
    text(g, 'filtered out', TRAY_F.x + 40, 386, FONTS.label, MUTED, 'center');
    text(g, 'no match', TRAY_P.x + 48, 386, FONTS.label, MUTED, 'center');

    // results
    text(g, 'RESULT ROWS', RES.x, BOX.y + 18, FONTS.tag, OUT, 'left', '0.14em');
    text(g, 'region   n', RES.x, BOX.y + 38, FONTS.label, MUTED);

    ['ROW GROUPS', 'ROWS READ', 'FILTERED', 'NO MATCH', 'AGGREGATED', 'RESULT'].forEach((label, i) => {
      rect(g, HUD_X[i], 396, 118, 44, PANEL, RULE);
      text(g, label, HUD_X[i] + 10, 412, FONTS.tag, MUTED, 'left', '0.14em');
    });
  }

  function render(i) {
    const t = ((i % FRAMES) + FRAMES) % FRAMES / FPS;
    ctx.globalAlpha = 1;
    ctx.drawImage(staticLayer, 0, 0);
    const wipeX = t < WIPE_AT ? -Infinity : ((t - WIPE_AT) / WIPE) * (W + 40);
    const shown = x => x > wipeX;

    // footers: the sweep, then skipped or read
    const sweep = (t - PRUNE_AT) / PRUNE_DUR;
    let readSoFar = 0;
    GROUPS.forEach((grp, g) => {
      const y = RG.y0 + g * RG.pitch;
      const checked = sweep >= (g + 1) / GROUPS.length;
      const b = READ.indexOf(g);
      if (!shown(RG.x + RG.w)) return;
      if (checked && b < 0) {
        rect(ctx, RG.x, y, RG.w, RG.h, PAPER, DROPPED);
        text(ctx, `rg${g}`, RG.x + 8, y + 18, FONTS.label, MUTED);
        text(ctx, 'skipped', RG.x + 40, y + 18, FONTS.label, MUTED);
        ctx.strokeStyle = MUTED; ctx.lineWidth = 1; ctx.beginPath(); ctx.moveTo(RG.x + 6, y + 14.5); ctx.lineTo(RG.x + 30, y + 14.5); ctx.stroke();
      } else if (b >= 0 && t >= BATCH_AT + b * BATCH_GAP) {
        readSoFar++;
        const since = t - (BATCH_AT + b * BATCH_GAP);
        ctx.lineWidth = since < 0.4 ? 2 : 1; ctx.strokeStyle = ACCENT;
        ctx.beginPath(); ctx.roundRect(RG.x, y, RG.w, RG.h, 4); ctx.stroke();
        text(ctx, 'read', RG.x + RG.w - 8, y + 18, FONTS.label, ACCENT, 'right');
      }
    });
    if (sweep >= 0 && sweep < 1) {
      const y = RG.y0 + sweep * GROUPS.length * RG.pitch;
      ctx.strokeStyle = ACCENT; ctx.lineWidth = 2; ctx.beginPath(); ctx.moveTo(RG.x - 4, y); ctx.lineTo(RG.x + RG.w + 4, y); ctx.stroke();
    }

    // sprites
    const counts = { in: 0, kernel: 0, f: 0, p: 0, bin: 0 };
    const cells = [], flying = [];
    for (const d of dims) {
      const s = dimAt(d, t);
      if (s && shown(s.x)) (s.fly ? flying : cells).push(s);
    }
    for (const h of rows) {
      const s = rowAt(h, t);
      if (!s || !shown(s.x)) continue;
      counts[s.ph]++;
      (s.fly ? flying : cells).push(s);
    }
    for (const s of cells) square(s.x, s.y, s.c, 1);
    for (const s of flying) { square(s.x, s.y, s.c, 0.22, 10); square(s.x, s.y, s.c, 1); }
    ctx.globalAlpha = 1;

    // gates flash as rows cross them
    for (const [x, key] of [[GATE_F, 'f'], [GATE_P, 'p']]) {
      if (rows.some(h => { const at = key === 'f' ? h.at(GATE_F) : h.at(GATE_P); return t >= at && t < at + 0.15 && (key === 'f' || h.end !== 'f'); })) {
        ctx.strokeStyle = KERNEL; ctx.lineWidth = 2; ctx.beginPath(); ctx.moveTo(x, 176); ctx.lineTo(x, 300); ctx.stroke();
      }
    }

    // result rows, read from the bins
    let resultRows = 0;
    JOINED.forEach((k, i) => {
      const at = RESULT_AT + i * 0.15;
      if (t < at || !shown(RES.x)) return;
      resultRows++;
      const y = RES.y + 12 + i * RES.pitch;
      if (t < at + 0.4) { ctx.strokeStyle = COLOR[k]; ctx.lineWidth = 2; ctx.strokeRect(BIN.x - 2.5, BIN.y0 + i * BIN.pitch - 2.5, BIN.cols * 8 + 3, BIN.rows * 8 + 3); }
      text(ctx, String(k), RES.x + 22, y, FONTS.banner, COLOR[k], 'right');
      // the bin's count when the result was taken (the wipe clears the bins before the results)
      text(ctx, String(stats.perRegion[k]), RES.x + 80, y, FONTS.banner, INK, 'right');
    });
    if (resultRows === JOINED.length && t < WIPE_AT) {
      text(ctx, `${resultRows} rows from ${READ.length} batches`, RES.x, RES.y + 12 + 4 * RES.pitch, FONTS.label, OUT);
      text(ctx, 'one kernel', RES.x, RES.y + 28 + 4 * RES.pitch, FONTS.label, OUT);
    }

    const rowsRead = counts.in + counts.kernel + counts.f + counts.p + counts.bin;
    [[`${readSoFar}/${GROUPS.length}`, INK], [rowsRead, INK], [counts.f, MUTED], [counts.p, MUTED], [counts.bin, KERNEL], [resultRows, OUT]]
      .forEach(([v, c], k) => text(ctx, String(v), HUD_X[k] + 10, 433, FONTS.val, c));
  }

  const ready = (async () => {
    await Promise.all(Object.values(FONTS).map(font => document.fonts.load(font, GLYPHS)));
    await document.fonts.ready;
    precompute();
    staticLayer = document.createElement('canvas');
    staticLayer.width = W; staticLayer.height = H;
    drawStatic(staticLayer.getContext('2d'));
    if (!navigator.webdriver) {
      const loop = () => { render(Math.floor((performance.now() / 1000) * FPS)); requestAnimationFrame(loop); };
      requestAnimationFrame(loop);
    }
  })();

  window.scene = {
    meta: {
      width: W, height: H, fps: FPS, frames: FRAMES,
      fonts: Object.values(FONTS),
      keyColors: [...new Set([PAPER, INK, MAIN, MUTED, ACCENT, OUT, ROW, DROPPED, PANEL, ...THEME.sources])],
    },
    ready,
    frame(i) { render(i); return cv.toDataURL('image/png'); },
    stats,
    problems() {
      const out = [];
      if (stats.filtered > TRAY_F.cols * TRAY_F.rows) out.push(`${stats.filtered} filtered rows overflow the tray`);
      if (stats.noMatch > TRAY_P.cols * TRAY_P.rows) out.push(`${stats.noMatch} unmatched rows overflow the tray`);
      for (const [k, n] of Object.entries(stats.perRegion)) if (n > BIN.cols * BIN.rows) out.push(`region ${k}: ${n} rows overflow its bin`);
      for (const k of JOINED) if (rows.filter(h => h.end === 'bin' && h.region === k).length !== stats.perRegion[k]) out.push(`region ${k}: the result disagrees with its bin`);
      if (stats.lastBin > RESULT_AT) out.push(`the last row reaches its bin at ${stats.lastBin.toFixed(2)} s, after the result shows`);
      if (stats.lastDrop > RESULT_AT) out.push(`the last drop lands at ${stats.lastDrop.toFixed(2)} s, after the result shows`);
      if (BATCH_AT + (READ.length - 1) * BATCH_GAP + FLY_IN > WIPE_AT) out.push('a batch is still arriving at the wipe');
      if (!stats.filtered || !stats.noMatch) out.push('every gate should drop something');
      return out;
    },
  };
})();
