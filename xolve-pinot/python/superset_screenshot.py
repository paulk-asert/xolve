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

"""A screenshot of a Superset dashboard, for the docs: logs in, opens the dashboard, waits for its
charts, saves a PNG. Uses the installed Google Chrome, headless (Playwright's channel='chrome', so no
browser download). The password comes from SUPERSET_PASSWORD, not the command line.

    SUPERSET_PASSWORD=... uv run --with playwright python superset_screenshot.py \\
        http://127.0.0.1:8088 xolve-demo pinot-fraud ../../docs/img/pinot-superset-dashboard.png
"""
import os
import sys

from playwright.sync_api import sync_playwright

base, user, dashboard, out = sys.argv[1:5]
with sync_playwright() as p:
    browser = p.chromium.launch(channel='chrome', headless=True)
    page = browser.new_page(viewport={'width': 1600, 'height': 1000}, device_scale_factor=2)
    page.goto(f'{base}/login/')
    page.fill('input#username', user)
    page.fill('input#password', os.environ['SUPERSET_PASSWORD'])
    page.keyboard.press('Enter')
    page.wait_for_url(lambda url: '/login' not in url, timeout=30000)
    page.goto(f'{base}/superset/dashboard/{dashboard}/?standalone=1')
    page.wait_for_load_state('networkidle')
    page.wait_for_function("document.querySelectorAll('.dashboard-chart').length >= 4", timeout=60000)
    page.wait_for_timeout(4000)    # let the charts finish drawing
    page.screenshot(path=out, full_page=True)
    browser.close()
print(f'wrote {out}')
