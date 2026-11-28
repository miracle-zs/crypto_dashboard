import json
import re
import shutil
import subprocess

import pytest
from bs4 import BeautifulSoup

from app.static_assets import PROJECT_ROOT

ROUTES = [
    ("/", "/static/js/index-dashboard.js"),
    ("/live-monitor", "/static/js/live-monitor.js"),
    ("/leaderboard", "/static/js/leaderboard.js"),
    ("/crash-risk", "/static/js/crash-risk.js"),
    ("/metrics", "/static/js/metrics.js"),
    ("/logs", "/static/js/logs.js"),
]


@pytest.mark.parametrize(("path", "expected_page_js"), ROUTES)
def test_rendered_html_landmarks_a11y_and_csp_invariants(client, path, expected_page_js):
    resp = client.get(path)
    assert resp.status_code == 200
    html = resp.text
    soup = BeautifulSoup(html, "html.parser")

    # Landmark & accessibility invariants
    skip_link = soup.find("a", href="#main-content")
    assert skip_link is not None
    assert soup.find(id="main-content") is not None

    nav = soup.find("nav", attrs={"aria-label": "主导航"})
    assert nav is not None
    active_links = nav.find_all("a", attrs={"aria-current": "page"})
    assert len(active_links) == 1
    assert active_links[0].get("href") == path

    theme_btn = soup.find(id="btn-theme-toggle")
    assert theme_btn is not None
    assert theme_btn.get("aria-label")

    assert soup.find(id="last-updated") is not None

    toast_container = soup.find(id="toast-container")
    assert toast_container is not None
    assert toast_container.get("role") == "region"
    assert toast_container.get("aria-live") == "polite"

    # Strict CSP invariants: no inline <script>, no <style>, no inline on* handlers
    scripts = soup.find_all("script")
    assert scripts
    for script in scripts:
        src = script.get("src")
        assert src, f"Found inline <script> without src on {path}"
        assert not (script.string and script.string.strip()), f"Found non-empty inline script body on {path}"

    assert soup.find_all("style") == [], f"Found <style> tag on {path}"

    for el in soup.find_all(True):
        for attr_name in el.attrs:
            assert not re.fullmatch(r"on\w+", attr_name, re.IGNORECASE), (
                f"Found inline event handler attribute {attr_name!r} on {path}"
            )

    # Asset ordering & loading strategy
    head = soup.head
    assert head is not None
    stylesheets = [
        link.get("href", "")
        for link in head.find_all("link", rel="stylesheet")
    ]
    tailwind_idx = next((i for i, href in enumerate(stylesheets) if "tailwind.css?v=" in href), -1)
    dark_idx = next((i for i, href in enumerate(stylesheets) if "dark-unified.css?v=" in href), -1)
    assert tailwind_idx != -1, f"Missing versioned tailwind.css on {path}"
    assert dark_idx != -1, f"Missing versioned dark-unified.css on {path}"
    assert tailwind_idx < dark_idx
    assert html.index("tailwind.css?v=") < html.index("dark-unified.css?v=")

    theme_init_scripts = [
        s for s in head.find_all("script") if s.get("src", "").startswith("/static/js/theme-init.js?v=")
    ]
    assert len(theme_init_scripts) == 1
    assert "defer" not in theme_init_scripts[0].attrs
    assert "async" not in theme_init_scripts[0].attrs

    common_scripts = [
        s for s in scripts if s.get("src", "").startswith("/static/js/common.js?v=")
    ]
    assert len(common_scripts) == 1
    assert "defer" in common_scripts[0].attrs

    page_scripts = [
        s for s in scripts if s.get("src", "").startswith(f"{expected_page_js}?v=")
    ]
    assert len(page_scripts) == 1
    assert "defer" in page_scripts[0].attrs


def test_index_page_stage1_to_3_fixes(client):
    resp = client.get("/")
    assert resp.status_code == 200
    soup = BeautifulSoup(resp.text, "html.parser")

    dialog = soup.find("dialog", id="targetModal")
    assert dialog is not None
    labelledby = dialog.get("aria-labelledby")
    assert labelledby
    assert dialog.find(id=labelledby) is not None
    assert dialog.get("aria-modal") == "true"

    role_buttons = soup.find_all(attrs={"role": "button"})
    for rb in role_buttons:
        assert rb.find("button") is None


def test_live_monitor_page_stage1_to_3_fixes(client):
    resp = client.get("/live-monitor")
    assert resp.status_code == 200
    soup = BeautifulSoup(resp.text, "html.parser")

    main = soup.find(id="main-content")
    assert main is not None
    assert main.get("data-noon-loss-check-time")
    assert main.get("data-noon-review-time")

    health_ring = soup.find(id="health-ring")
    assert health_ring is not None
    health_svg = health_ring.find_parent("svg")
    assert health_svg is not None
    assert health_svg.get("viewbox") == "0 0 128 128"
    assert 'viewBox="0 0 128 128"' in resp.text
    assert health_svg.get("aria-hidden") == "true"

    assert soup.find(id="daily-review-history-cards") is not None

    daily_target = soup.find(id="equity-daily-target")
    assert daily_target is not None
    assert "text-black" not in (daily_target.get("class") or [])


def test_leaderboard_page_stage1_to_3_fixes(client):
    resp = client.get("/leaderboard")
    assert resp.status_code == 200
    html = resp.text
    soup = BeautifulSoup(html, "html.parser")

    assert "7D REBOUND TOP 10" in html
    assert "14D REBOUND TOP 10" not in html
    assert len(soup.find_all(attrs={"role": "tablist"})) >= 1
    assert len(soup.find_all(attrs={"role": "tab"})) >= 1
    assert len(soup.find_all(attrs={"role": "tabpanel"})) >= 1
    assert "top bar" not in html.lower()


def test_crash_risk_page_stage1_to_3_fixes(client):
    resp = client.get("/crash-risk")
    assert resp.status_code == 200
    soup = BeautifulSoup(resp.text, "html.parser")

    assert soup.find(id="crash-risk-cards") is not None
    assert soup.find(id="btn-theme-toggle") is not None


def test_metrics_page_stage1_to_3_fixes(client):
    resp = client.get("/metrics")
    assert resp.status_code == 200
    html = resp.text

    assert "AUTHORIZED PERSONNEL ONLY" not in html
    assert "14D 反弹榜" not in html
    assert '\\"true\\"' not in html


def test_logs_page_stage1_to_3_fixes(client):
    resp = client.get("/logs")
    assert resp.status_code == 200
    soup = BeautifulSoup(resp.text, "html.parser")

    level_filter = soup.find(id="levelFilter")
    assert level_filter is not None
    option_values = [opt.get("value") for opt in level_filter.find_all("option")]
    assert "DEBUG" in option_values
    assert soup.find(id="logErrorBanner") is not None


def test_common_js_runtime_in_node_sandbox():
    node_bin = shutil.which("node")
    if node_bin is None:
        pytest.skip("node executable not available")

    js_script = r"""
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');

function createMockElement(tagName) {
    const attrs = {};
    const children = [];
    return {
        tagName: String(tagName).toUpperCase(),
        className: '',
        textContent: '',
        style: {},
        children,
        attrs,
        setAttribute(k, v) { attrs[k] = String(v); },
        getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
        appendChild(child) { children.push(child); return child; },
        querySelectorAll() { return []; },
        remove() {},
    };
}

const toastContainer = createMockElement('div');
const scheduledTimeouts = [];
const sandbox = {
    console: { warn: () => {}, log: () => {}, error: () => {} },
    localStorage: { getItem: () => null, setItem: () => {} },
    sessionStorage: { getItem: () => null, setItem: () => {}, removeItem: () => {} },
    setTimeout(fn, delay) {
        scheduledTimeouts.push(delay);
        return scheduledTimeouts.length;
    },
    clearTimeout() {},
    document: {
        getElementById(id) {
            return id === 'toast-container' ? toastContainer : null;
        },
        createElement(tag) {
            return createMockElement(tag);
        },
        querySelector() { return null; },
        documentElement: { classList: { toggle() {} } },
        body: { classList: { toggle() {} } },
    },
};
sandbox.window = sandbox;
sandbox.globalThis = sandbox;

const code = fs.readFileSync('static/js/common.js', 'utf8');
vm.runInNewContext(code, sandbox, { filename: 'static/js/common.js' });

// 1. escapeHtml escapes all 5 special HTML characters
const escaped = sandbox.window.escapeHtml("<script>'\"&");
assert.strictEqual(escaped, '&lt;script&gt;&#39;&quot;&amp;');

// 2. formatUsd and formatPct return '--' for null / undefined / NaN
for (const invalid of [null, undefined, NaN]) {
    assert.strictEqual(sandbox.window.formatUsd(invalid), '--');
    assert.strictEqual(sandbox.window.formatPct(invalid), '--');
}
assert.strictEqual(sandbox.window.formatUsd(1234.5), '$1,234.50');
assert.strictEqual(sandbox.window.formatPct(12.345, 2, true), '+12.35%');

// 3. showToast does not recurse infinitely in window scope
sandbox.window.showToast('hello world', 'info');
sandbox.window.showToast('boom', 'error');
assert.strictEqual(toastContainer.children.length, 2);
assert.strictEqual(toastContainer.children[0].getAttribute('role'), 'status');
assert.strictEqual(toastContainer.children[1].getAttribute('role'), 'alert');
assert.strictEqual(toastContainer.children[0].children[1].textContent, 'hello world');
assert.strictEqual(toastContainer.children[1].children[1].textContent, 'boom');

process.stdout.write(JSON.stringify({
    escaped,
    toastCount: toastContainer.children.length,
    scheduledTimeouts,
}));
"""
    proc = subprocess.run(
        [node_bin, "-e", js_script],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Node sandbox check failed:\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
    payload = json.loads(proc.stdout)
    assert payload["escaped"] == "&lt;script&gt;&#39;&quot;&amp;"
    assert payload["toastCount"] == 2
