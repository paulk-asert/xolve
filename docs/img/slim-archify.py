#!/usr/bin/env python3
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

"""Takes out of an SVG exported by archify what our diagrams don't need: the font (JetBrains Mono; the
reader's own monospace font is used instead) and the notices for that font and for brand icons, which we don't use.

To redraw a diagram (who-runs, inside-spark, modules, dashboard-query, catalog-keys or sql-agent), change its .json here, and with Archify
3.3.5 (github.com/tt-a1i/archify, tag v3.3.5; nothing to install but Node):

    node archify/bin/archify.mjs export-svg TYPE docs/img/NAME.json /tmp/NAME --theme both
    python3 docs/img/slim-archify.py /tmp/NAME-light.svg docs/img/NAME.svg
    python3 docs/img/slim-archify.py /tmp/NAME-dark.svg docs/img/NAME-dark.svg

TYPE is the .json's diagram_type.
"""
import re
import sys

CREDIT = '''<!-- Drawn with Archify (https://github.com/tt-a1i/archify), whose styles are in here: Apache License 2.0,
     Copyright (c) 2026 tt-a1i (Archify), Copyright (c) 2025 Cocoon AI -->'''

source, target = sys.argv[1:]
svg = open(source, encoding='utf-8').read()
if 'data-brand' in svg:
    sys.exit('it has brand icons, whose notices have to stay')
svg = re.sub(r'\s*<metadata\b.*?</metadata>', '', svg, flags=re.S)
svg = re.sub(r'/\*.*?\*/', '', svg, flags=re.S)                       # the font's licence, with the font
svg = re.sub(r'\s*@font-face\s*\{[^}]*\}', '', svg)
svg = re.sub(r'\n\s*\n+', '\n', svg)
svg = svg.replace("'JetBrains Mono', ", '')
svg = re.sub(r'(<svg\b[^>]*>)', r'\1\n' + CREDIT, svg, count=1)
for left in ('@font-face', 'base64', 'JetBrains', '<script'):
    if left in svg:
        sys.exit(f'{left} is still in it: archify\'s output has changed')
open(target, 'w', encoding='utf-8').write(svg)
