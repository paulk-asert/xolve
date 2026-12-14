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
 * What Xolve's animated figures share: the light and dark themes (GitHub's pages), fonts, drawing
 * helpers and the scene contract the animated-flow-gif skill's renderer reads (window.scene). A scene
 * page sets window.XOLVE_THEME ('light' or 'dark'), loads this, then its own script, which calls
 * XK.scene({...}) with its drawing.
 *
 * Rendered with the skill's scripts (github.com/jamescarr/animated-flow-gif, MIT, commit 4a352b3;
 * Node 22+ and Chrome; fonts from Google Fonts), for each figure f and t in '' and -dark:
 *   node <skill>/scripts/render_gif.mjs docs/img/$f$t.html docs/img/$f$t.gif
 *   node <skill>/scripts/gif_stills.mjs docs/img/$f$t.gif <frame> --dir /tmp/s$t     # $f$t-still.png
 *
 * The rules each scene keeps: a frame is a pure function of t; every item lives less than the loop;
 * every number on screen counts sprites on screen; no gradients or shadows; nothing under 11 px.
 */
(() => {
  const THEMES = {
    light: {
      paper: '#ffffff', panel: '#f1f5f9', ink: '#0f172a', text: '#334155', muted: '#64748b',
      accent: '#0f766e', out: '#a21caf', warn: '#ea580c', fail: '#dc2626',
      sources: ['#2563eb', '#ea580c', '#16a34a', '#db2777'],
      row: '#475569', dropped: '#cbd5e1', yes: '#16a34a',
      mono: '"JetBrains Mono"', caps: '"Share Tech Mono"',
    },
    dark: {
      paper: '#0d1117', panel: '#161b22', ink: '#e6edf3', text: '#c9d1d9', muted: '#8b949e',
      accent: '#2dd4bf', out: '#e879f9', warn: '#fb923c', fail: '#f87171',
      sources: ['#60a5fa', '#fb923c', '#4ade80', '#f472b6'],
      row: '#a7b1bf', dropped: '#3a4350', yes: '#4ade80',
      mono: '"JetBrains Mono"', caps: '"Share Tech Mono"',
    },
  };
  const THEME = THEMES[window.XOLVE_THEME || 'light'];
  const W = 800, H = 450, FPS = 20, T = 12, FRAMES = T * FPS;
  const FONTS = {
    label: `500 11px ${THEME.mono}`,
    code: `12px ${THEME.mono}`,
    tag: `11px ${THEME.caps}`,
    title: `12px ${THEME.caps}`,
    val: `600 18px ${THEME.mono}`,
    banner: `600 13px ${THEME.mono}`,
  };
  const GLYPHS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 ·:.-<>=/*(),[]_\'"!?+%#→'

  const rgb = hex => [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16));
  const mix = (a, b, t) => '#' + rgb(a).map((v, i) => Math.round(v + (rgb(b)[i] - v) * t).toString(16).padStart(2, '0')).join('');
  const veil = (hex, alpha) => `rgba(${rgb(hex).join(',')},${alpha})`;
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
  const mod = (a, n) => ((a % n) + n) % n;
  function bez(p0, c1, c2, p3, u) {
    const v = 1 - u, a = v * v * v, b = 3 * v * v * u, c = 3 * v * u * u, d = u * u * u;
    return [a * p0[0] + b * c1[0] + c * c2[0] + d * p3[0], a * p0[1] + b * c1[1] + c * c2[1] + d * p3[1]];
  }
  /** from p to q along an S curve, u in [0, 1], eased */
  const arc = (p, q, u) => bez(p, [p[0] + (q[0] - p[0]) * 0.5, p[1]], [p[0] + (q[0] - p[0]) * 0.5, q[1]], q, ease(clamp01(u)));
  const lerp = (p, q, u) => [p[0] + (q[0] - p[0]) * u, p[1] + (q[1] - p[1]) * u];

  function text(g, s, x, y, font, color, align = 'left', spacing = '0em') {
    g.font = `${font}, monospace`; g.fillStyle = color; g.textAlign = align; g.letterSpacing = spacing; g.fillText(s, x, y);
  }
  function rect(g, x, y, w, h, fill, stroke, r = 4, width = 1) {
    g.beginPath(); g.roundRect(x, y, w, h, r);
    if (fill) { g.fillStyle = fill; g.fill(); }
    if (stroke) { g.strokeStyle = stroke; g.lineWidth = width; g.stroke(); }
  }
  function square(g, x, y, color, alpha = 1, size = 6) {
    g.globalAlpha = alpha; g.fillStyle = color;
    g.fillRect(Math.round(x - size / 2), Math.round(y - size / 2), size, size);
    g.globalAlpha = 1;
  }
  function line(g, x1, y1, x2, y2, color, width = 1, dash = null) {
    g.strokeStyle = color; g.lineWidth = width; g.setLineDash(dash || []);
    g.beginPath(); g.moveTo(x1, y1); g.lineTo(x2, y2); g.stroke(); g.setLineDash([]);
  }
  /** the grid, the title and the HUD tiles every figure has */
  function frame(g, title, subtitle, tiles) {
    g.fillStyle = THEME.paper; g.fillRect(0, 0, W, H);
    g.strokeStyle = veil(THEME.accent, 0.05); g.lineWidth = 1; g.beginPath();
    for (let x = 0; x <= W; x += 24) { g.moveTo(x + 0.5, 0); g.lineTo(x + 0.5, H); }
    for (let y = 0; y <= H; y += 24) { g.moveTo(0, y + 0.5); g.lineTo(W, y + 0.5); }
    g.stroke();
    text(g, title, 16, 24, FONTS.title, THEME.accent, 'left', '0.17em');
    if (subtitle) text(g, subtitle, 16, 46, FONTS.code, THEME.text);
    const w = Math.floor((W - 32 - (tiles.length - 1) * 10) / tiles.length);
    tiles.forEach((label, i) => {
      rect(g, 16 + i * (w + 10), 396, w, 44, THEME.panel, veil(THEME.accent, 0.25));
      text(g, label, 26 + i * (w + 10), 412, FONTS.tag, THEME.muted, 'left', '0.14em');
    });
    return w;
  }
  function tileValues(g, values, colors, w) {
    values.forEach((v, i) => text(g, String(v), 26 + i * (w + 10), 433, FONTS.val, colors[i] || THEME.ink));
  }

  /** def: { precompute(), drawStatic(g), render(ctx, t), problems() -> [], stats, keyColors: [] } */
  function scene(def) {
    const cv = document.getElementById('stage');
    const ctx = cv.getContext('2d');
    document.documentElement.style.background = THEME.paper;
    let staticLayer = null;
    const render = i => {
      const t = mod(i, FRAMES) / FPS;
      ctx.globalAlpha = 1;
      ctx.drawImage(staticLayer, 0, 0);
      def.render(ctx, t);
    };
    const ready = (async () => {
      await Promise.all(Object.values(FONTS).map(font => document.fonts.load(font, GLYPHS)));
      await document.fonts.ready;
      if (def.precompute) def.precompute();
      staticLayer = document.createElement('canvas');
      staticLayer.width = W; staticLayer.height = H;
      def.drawStatic(staticLayer.getContext('2d'));
      if (!navigator.webdriver) {
        const loop = () => { render(Math.floor((performance.now() / 1000) * FPS)); requestAnimationFrame(loop); };
        requestAnimationFrame(loop);
      }
    })();
    const base = [THEME.paper, THEME.ink, THEME.text, THEME.muted, THEME.accent, THEME.out, THEME.panel, THEME.row, THEME.dropped, THEME.yes, THEME.warn];
    window.scene = {
      meta: {
        width: W, height: H, fps: FPS, frames: FRAMES, fonts: Object.values(FONTS),
        keyColors: [...new Set([...base, ...THEME.sources, ...(def.keyColors || [])].map(c => c.toLowerCase()))].slice(0, 32),
      },
      ready,
      frame(i) { render(i); return cv.toDataURL('image/png'); },
      stats: def.stats || {},
      problems() { return def.problems ? def.problems() : []; },
    };
  }

  window.XK = { THEME, W, H, FPS, T, FRAMES, FONTS, mix, veil, mulberry32, ease, clamp01, mod, bez, arc, lerp,
                text, rect, square, line, frame, tileValues, scene };
})();
