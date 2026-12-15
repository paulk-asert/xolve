# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Generates xolve-overview.svg, or with --dark the version for dark pages (GitHub's #0d1117):
#   python3 docs/img/make-overview.py docs/img/xolve-overview.svg
#   python3 docs/img/make-overview.py docs/img/xolve-overview-dark.svg --dark
# Solid shapes are built in this repo; dashed ones are on the roadmap (DESIGN.md section 8).
import sys

out = sys.argv[1]
DARK = '--dark' in sys.argv[2:]


def c(light, dark):
    return dark if DARK else light


def mix(a, b, t):
    pa, pb = [int(a[i:i + 2], 16) for i in (1, 3, 5)], [int(b[i:i + 2], 16) for i in (1, 3, 5)]
    return '#' + ''.join(f'{round(x + (y - x) * t):02x}' for x, y in zip(pa, pb))


BG = c('#ffffff', '#0d1117')        # the page, and the inside of chips and dashed shapes
INK = c('#1f2937', '#e6edf3')       # column titles
TEXT = c('#334155', '#c9d1d9')      # legend
MUTED = c('#64748b', '#8b949e')
bw, bh, d = 196, 56, 16          # brick width, height, depth offset
gap = 18                          # vertical gap between bricks
step = bw + 40                    # column pitch
x0 = 40
XOLVE = ('#0f766e', '#14b8a6', '#0b5952')   # front, top, side

# name, colours, bricks top to bottom (None = the Xolve brick), roadmap?, note under the name, extra dashed brick above
columns = [
    ('Apache Spark', ('#ea580c', '#fb923c', '#b84509'), ['SPARK SQL · KYUUBI', 'CATALYST', 'GLUTEN · OWN RULE', None, 'EXECUTORS · CELEBORN'], False,
     None, None),
    ('Apache Flink', ('#be185d', '#f472b6', '#8c1145'), ['FLINK SQL', 'CALCITE PLANNER', 'ACCELERATOR SPI', None, 'TASK MANAGERS'], False, None, None),
    ('Apache Beam', ('#b45309', '#f59e0b', '#7c3a06'), ['BEAM SQL', 'BEAM PLANNER', 'XOLVE TABLE / READ', None, 'FLINK · SPARK · DIRECT'], False,
     None, None),
    ('Apache Wayang', ('#7c3aed', '#a78bfa', '#5b21b6'), ['WAYANG PLAN', 'COST OPTIMIZER', 'EXECUTION STAGE', None, 'JAVA STREAMS'], False, None, None),
    ('Xolve SQL', ('#2563eb', '#60a5fa', '#1d4ed8'), ['SQL · KYUUBI JDBC', 'APACHE CALCITE', 'XOLVE QUERY', None, 'JVM'], False, None, None),
    ('Apache Groovy', ('#4d7c0f', '#84cc16', '#365a0b'), ['GROOVY DSL/DAG', 'SIMPLIFIER', 'FUSED PIPELINE', None, 'JVM'], False, None,
     None),
    ('Python', ('#475569', '#94a3b8', '#334155'), ['APACHE HAMILTON', 'PYARROW', 'ARROW FLIGHT', None, 'FLIGHT SERVICE'], False, None, None),
    # agents reach Xolve through its MCP server (DESIGN.md 5zn), as in the agent loop beside Doris (5zo)
    ('AI agents', ('#c026d3', '#e879f9', '#86198f'), ['AGENT · JITLLM', 'MCP TOOLS', 'XOLVE SQL', None, 'MCP SERVER'], False, None, None),
]

n = len(columns)
dots_w = 4 * 22 + 10
content_w = (n - 1) * step + bw + d + dots_w
W = x0 * 2 + content_w

y = 30
svg = []


def text(x, y, s, size=14, weight=700, fill='#ffffff', anchor='middle', extra=''):
    return f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-size="{size}" font-weight="{weight}" fill="{fill}"{extra}>{s}</text>'


def brick(x, y, colors, label, dashed=False, big=False):
    front, top, side = colors
    s = []
    pts_top = f'{x},{y} {x+d},{y-d*0.6} {x+bw+d},{y-d*0.6} {x+bw},{y}'
    pts_side = f'{x+bw},{y} {x+bw+d},{y-d*0.6} {x+bw+d},{y+bh-d*0.6} {x+bw},{y+bh}'
    if dashed:
        line = c(front, top)
        dash = f'fill="{BG}" stroke="{line}" stroke-width="1.6" stroke-dasharray="6 4"'
        s.append(f'<polygon points="{pts_top}" {dash}/>')
        s.append(f'<polygon points="{pts_side}" {dash}/>')
        s.append(f'<rect x="{x}" y="{y}" width="{bw}" height="{bh}" {dash}/>')
        fill = line
    else:
        s.append(f'<polygon points="{pts_top}" fill="{top}"/>')
        s.append(f'<polygon points="{pts_side}" fill="{side}"/>')
        s.append(f'<rect x="{x}" y="{y}" width="{bw}" height="{bh}" fill="{front}"/>')
        fill = '#ffffff'
    # as large as fits the brick: 17 for most labels, smaller for the longest
    size = 23 if big else min(17.0, (bw - 14) / (len(label) * 0.68))
    s.append(text(x + bw / 2, y + bh / 2 + size * 0.36, label, size, 800 if big else 700, fill, extra=' letter-spacing="0.5"'))
    return '\n'.join(s)


CHIP = 21                         # chip text, and the row each chip takes
ROW = CHIP + 24
LEFT = 290                        # where chips start: the band's title is to the left


def chip_w(label, size=CHIP):
    return 22 + sum((0.71 if c.isupper() else 0.55) * size for c in label)


def band(y, title, chips, fill, stroke, ink):
    """a full-width band with a title on the left and chips: (label, dashed), in rows as many as they need;
    in the dark, a tint of the stroke colour on the page, with text a light shade of it. Returns the SVG and its height."""
    if DARK:
        fill, ink = mix(BG, stroke, 0.16), mix(stroke, '#ffffff', 0.6)
    rows, cx = [[]], x0 + LEFT
    for chip in chips:
        label, dashed, plain = chip[0], chip[1], len(chip) > 2
        w = chip_w(label) - (10 if plain else 0)
        if rows[-1] and cx + w > x0 + content_w - 12:
            rows.append([])
            cx = x0 + LEFT
        rows[-1].append((cx, w, label, dashed, plain))
        cx += w + 14
        if plain:
            # a band's sentence has its line to itself: the chips start on the next
            rows.append([])
            cx = x0 + LEFT
    h = 16 + len(rows) * ROW - 6
    s = [f'<rect x="{x0}" y="{y}" width="{content_w}" height="{h}" rx="8" fill="{fill}" stroke="{stroke}" stroke-width="1.5"/>',
         text(x0 + 18, y + 8 + (ROW - 6) / 2 + 6, title, 18, 800, ink, 'start')]
    for r, row in enumerate(rows):
        ry = y + 8 + r * ROW
        for cx, w, label, dashed, plain in row:
            if plain:
                s.append(text(cx, ry + (ROW - 6) / 2 + CHIP * 0.36, label, CHIP, 600, ink, 'start'))
                continue
            style = f'fill="{BG}" stroke="{stroke}" stroke-width="1.4"' + (' stroke-dasharray="6 4"' if dashed else '')
            s.append(f'<rect x="{cx}" y="{ry}" width="{w}" height="{ROW - 6}" rx="6" {style}/>')
            s.append(text(cx + w / 2, ry + (ROW - 6) / 2 + CHIP * 0.36, label, CHIP, 700 if not dashed else 600, ink))
    return '\n'.join(s), h


# ---- above every stack
b, bh_ = band(y, 'YOUR APPLICATIONS', [('APACHE SUPERSET: dashboards over Arrow Flight SQL', False),
                                             ('NOTEBOOKS: Jupyter (groovy-jupyter)', False),
                                             ('AGENTS: Spring AI · Embabel · Apache Burr', False),
                                             ('APACHE PINOT · DRUID: serving', False)],
                '#f8fafc', '#64748b', '#334155')
svg.append(b)
y += bh_ + 12
# a semantic layer the applications and agents ask, which asks the engines (DESIGN.md section 8)
b, bh_ = band(y, 'SEMANTIC LAYER', [('APACHE OSSIE (incubating): one definition of each metric, for BI and AI agents (spike)', False)],
                '#fffbeb', '#d97706', '#92400e')
svg.append(b)
y += bh_ + 12
b, bh_ = band(y, 'ORCHESTRATION', [('APACHE AIRFLOW (Java SDK): schedules whole jobs', False),
                                         ('APACHE DOLPHINSCHEDULER: Shell tasks', False),
                                         ('APACHE HOP: a Xolve query transform', False)],
                '#e0f2fe', '#0284c7', '#075985')
svg.append(b)
y += bh_ + 62

# ---- the stacks
extra_y = y + 34                  # the optional dashed brick above a column
top_y = (extra_y + bh + gap + 6) if any(col[5] for col in columns) else extra_y + 10   # room above only for an extra brick
for i, (name, colors, layers, roadmap, note, extra) in enumerate(columns):
    x = x0 + i * step + (dots_w if i == n - 1 else 0)
    title_fill = MUTED if roadmap else INK
    svg.append(text(x + bw / 2 + d / 2, y + 6, name + (' (roadmap)' if roadmap else ''), 21, 700, title_fill))
    if note:
        nw = sum(8.0 if c.isupper() else 6.6 for c in note) + 18
        svg.append(f'<rect x="{x + bw/2 + d/2 - nw/2}" y="{y + 14}" width="{nw}" height="22" rx="5" fill="{BG}" '
                   f'stroke="{colors[0]}" stroke-width="1.2" stroke-dasharray="5 3"/>')
        svg.append(text(x + bw / 2 + d / 2, y + 30, note, 12, 600, colors[0]))
    if extra:
        svg.append(brick(x, extra_y, colors, extra))
    for j, label in enumerate(layers):
        by = top_y + j * (bh + gap)
        if label is None:
            svg.append(brick(x, by, XOLVE, 'Xolve', big=True))
        else:
            svg.append(brick(x, by, colors, label, dashed=roadmap))

xolve_y = top_y + 3 * (bh + gap)
# centred in the gap between the last two columns: from the side face of the one before to the next one's front
gap_left, gap_right = x0 + (n - 2) * step + bw + d, x0 + (n - 1) * step + dots_w
dots_x = (gap_left + gap_right) / 2 - 1.5 * 22
for k in range(4):
    svg.append(f'<circle cx="{dots_x + k * 22}" cy="{xolve_y + bh / 2}" r="7" fill="#5eead4"/>')
y = top_y + 5 * (bh + gap) + 14

# ---- under every Xolve brick
TEAL_LINE, TEAL_INK = c('#0f766e', '#14b8a6'), c('#0f5f59', '#5eead4')
b, bh_ = band(y, 'UNDER EVERY XOLVE BRICK', [('Arrow columns shared with TornadoVM · generated Groovy kernels · GPU or CPU', False, True),
                                           ('APACHE DATASKETCHES', False), ('ARROW C DATA via FFM', False),
                                           ('PEER: DATAFUSION (Java)', False), ('PEER: VELOX', True)],
              '#f0fdfa', '#0f766e', '#0f5f59')
svg.append(b)
y += bh_ + 12
# ---- models run inside Xolve's step: analytics and AI in one query (DESIGN.md 5o, 5c)
b, bh_ = band(y, 'MODELS IN THE QUERY', [('NEURAL NET in the fused kernel: fraud scoring, same model in every engine', False),
                                                ('JITNN: k-means on the GPU', False),
                                                ('VECTOR SEARCH · AI_FILTER · JITLLM JUDGE', False),
                                                ('JITLLM: EMBEDDINGS · Query.embed', False)],
                '#fdf4ff', '#a21caf', '#701a75')
svg.append(b)
y += bh_ + 12
b, bh_ = band(y, 'STORAGE', [('APACHE PARQUET', False), ('APACHE ORC', False), ('APACHE ICEBERG · POLARIS · KAFKA', False), ('APACHE PAIMON tables', False),
                                   ('APACHE FLUSS log tables', False), ('APACHE IGNITE', False), ('APACHE OPENDAL: S3 · GCS · Azure', False)],
                '#fafaf9', '#78716c', '#44403c')
svg.append(b)
y += bh_ + 44

# ---- legend and wordmark
lx = x0
svg.append(f'<rect x="{lx}" y="{y - 14}" width="34" height="20" fill="#0f766e"/>')
svg.append(text(lx + 44, y + 1, 'built in this repo', 17, 600, TEXT, 'start'))
svg.append(f'<rect x="{lx + 220}" y="{y - 14}" width="34" height="20" fill="{BG}" stroke="{TEAL_LINE}" stroke-width="1.6" stroke-dasharray="6 4"/>')
svg.append(text(lx + 264, y + 1, 'roadmap', 17, 600, TEXT, 'start'))
wx = x0 + content_w - 400
svg.append(f'<g transform="translate({wx},{y + 4})">'
           f'<circle cx="26" cy="-12" r="22" fill="none" stroke="{TEAL_LINE}" stroke-width="3"/>'
           f'<circle cx="26" cy="-12" r="9" fill="#14b8a6"/>'
           f'<ellipse cx="26" cy="-12" rx="34" ry="12" fill="none" stroke="{TEAL_LINE}" stroke-width="2" transform="rotate(-30 26 -12)"/>'
           f'<text x="70" y="0" font-size="44" font-weight="800" fill="{c("#0f3d3a", "#e6edf3")}">Xolve</text>'
           f'<text x="200" y="-6" font-size="15" fill="{c("#475569", MUTED)}">a JVM-native composable</text>'
           f'<text x="200" y="12" font-size="15" fill="{c("#475569", MUTED)}">execution engine</text></g>')
H = y + 40

head = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W:.0f}" height="{H:.0f}" viewBox="0 0 {W:.0f} {H:.0f}" font-family="Helvetica, Arial, sans-serif">',
        f'<rect width="{W:.0f}" height="{H:.0f}" fill="{BG}"/>']
open(out, 'w').write('\n'.join(head + svg + ['</svg>']))
print('written', out, f'{W:.0f}x{H:.0f}')
