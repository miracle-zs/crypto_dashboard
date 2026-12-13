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
    nav_links = nav.find_all("a", class_="nav-link")
    assert len(nav_links) == 6
    for link in nav_links:
        assert link.find("i", attrs={"data-lucide": True}) is not None
        assert link.get_text(strip=True)
    active_links = nav.find_all("a", attrs={"aria-current": "page"})
    assert len(active_links) == 1
    assert active_links[0].get("href") == path

    help_btns = soup.select("button.help-tip-btn[popovertarget]")
    for btn in help_btns:
        target_id = btn.get("popovertarget")
        assert target_id
        assert btn.get("aria-label")
        assert btn.get("aria-expanded") == "false"
        pop = soup.find(id=target_id)
        assert pop is not None
        assert pop.get("popover") == "auto"
        assert pop.get("role") == "tooltip"

    if path == "/live-monitor":
        chart_script = soup.find(id="apexcharts-script")
        assert chart_script.has_attr("async") and chart_script["fetchpriority"] == "low"
        fetch_preloads = soup.select('link[rel="preload"][as="fetch"][crossorigin]')
        assert {link["href"] for link in fetch_preloads} == {
            "/api/balance-history?time_range=1d",
            "/api/open-positions",
        }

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

    chart_script = soup.find(id="apexcharts-script")
    assert chart_script.has_attr("async")
    assert chart_script["fetchpriority"] == "low"
    fetch_preloads = soup.select('link[rel="preload"][as="fetch"][crossorigin]')
    assert {link["href"] for link in fetch_preloads} == {"/api/dashboard/bootstrap"}

    dialog = soup.find("dialog", id="targetModal")
    assert dialog is not None
    labelledby = dialog.get("aria-labelledby")
    assert labelledby
    assert dialog.find(id=labelledby) is not None
    assert dialog.get("aria-modal") == "true"

    target_form = dialog.find("form")
    assert target_form is not None
    assert target_form.has_attr("novalidate")
    save_btn = dialog.find(id="btn-save-target-modal")
    assert save_btn is not None
    assert save_btn.get("type") == "submit"
    assert "btn-primary" in (save_btn.get("class") or [])
    assert save_btn.get_text(strip=True) == "保存月度目标"
    target_input = dialog.find(id="targetInput")
    assert target_input is not None
    assert target_input.get("aria-describedby") == "targetInput-hint"
    assert dialog.find(id="targetInput-hint") is not None
    assert dialog.find(id="targetInput-error") is not None
    assert len(soup.select("button.help-tip-btn[popovertarget]")) >= 5

    for bar_id in ("monthly-progress-bar", "bar-winrate"):
        bar = soup.find(id=bar_id)
        assert bar is not None
        assert bar.get("role") == "progressbar"
        assert bar.get("aria-valuemin") == "0"
        assert bar.get("aria-valuemax") == "100"
        assert bar.get("aria-valuenow") == "0"
        assert bar.get("aria-label")

    role_buttons = soup.find_all(attrs={"role": "button"})
    for rb in role_buttons:
        assert rb.find("button") is None

    assert soup.find(id="trade-filter-symbol") is not None
    outcome_group = soup.find(id="trade-filter-outcome")
    assert outcome_group is not None
    assert [btn.get("data-trade-outcome") for btn in outcome_group.find_all("button")] == ["all", "win", "loss"]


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

    bar_dd = soup.find(id="bar-dd")
    assert bar_dd is not None
    assert bar_dd.get("role") == "progressbar"
    assert bar_dd.get("aria-valuemin") == "0"
    assert bar_dd.get("aria-valuemax") == "100"
    assert bar_dd.get("aria-valuenow") == "0"
    assert bar_dd.get("aria-label")

    # Risk triage strip & sortable/filterable open positions invariants
    triage_bar = soup.find(id="risk-triage-bar")
    assert triage_bar is not None
    assert triage_bar.select_one("span.triage-metric") is not None
    assert len(triage_bar.select("button.triage-chip")) == 3
    watch_label = soup.find("label", attrs={"for": "watch-symbol-input"})
    assert watch_label is not None
    assert "sr-only" not in (watch_label.get("class") or [])
    assert soup.find(id="watch-symbol-error") is not None
    watch_add_btn = soup.find(id="watch-add-btn")
    assert watch_add_btn is not None
    assert watch_add_btn.get_text(strip=True) == "加入观察"
    assert len(soup.select("button.help-tip-btn[popovertarget]")) >= 9
    filter_bar = soup.find(id="positions-filter-bar")
    assert filter_bar is not None
    filter_modes = [btn.get("data-pos-filter") for btn in filter_bar.find_all("button")]
    assert filter_modes == ["all", "losing", "stale", "exclude_lt"]

    pos_table = soup.find("table", id="open-positions-table")
    assert pos_table is not None
    sorted_headers = pos_table.find_all("th", attrs={"aria-sort": True})
    assert len(sorted_headers) == 1
    assert sorted_headers[0].get("data-sort-key") == "entry_time"
    assert sorted_headers[0].get("aria-sort") == "descending"
    sort_buttons = pos_table.find_all("button", attrs={"command": "--sort"})
    assert len(sort_buttons) == 5
    for btn in sort_buttons:
        assert btn.get("commandfor") == "open-positions-table"
    sort_status = soup.find(id="open-positions-sort-status")
    assert sort_status is not None
    assert sort_status.get("role") == "status"


def test_leaderboard_page_stage1_to_3_fixes(client):
    resp = client.get("/leaderboard")
    assert resp.status_code == 200
    html = resp.text
    soup = BeautifulSoup(html, "html.parser")

    assert "7D REBOUND TOP 10" in html
    assert "30D REBOUND TOP 10" in html
    assert "60D REBOUND TOP 10" in html
    assert "365D REBOUND TOP 10" in html
    assert "14D REBOUND TOP 10" not in html
    assert soup.find(id="metrics-history-chart-wrap") is not None
    assert soup.find(id="metrics-history-chart") is not None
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
    assert soup.find(id="crash-risk-watch-btn") is not None
    method_p = soup.select_one(".method-shell p")
    assert method_p is not None
    assert "max-w-[65ch]" in (method_p.get("class") or [])


def test_trades_api_symbol_and_outcome_filtering(client):
    import pandas as pd
    from app.database import Database

    sample_df = pd.DataFrame(
        [
            {
                "No": 1,
                "Date": "2026-11-25",
                "Entry_Time": "2026-11-25 10:00:00",
                "Exit_Time": "2026-11-25 12:00:00",
                "Holding_Time": "2h 0m",
                "Symbol": "BTCUSDT",
                "Side": "SHORT",
                "Price_Change_Pct": -5.0,
                "Entry_Amount": 3000.0,
                "Entry_Price": 100000.0,
                "Exit_Price": 95000.0,
                "Qty": 0.03,
                "Fees": 2.0,
                "PNL_Net": 148.0,
                "Close_Type": "TP",
                "Return_Rate": "+4.93%",
                "Open_Price": 100000.0,
                "PNL_Before_Fees": 150.0,
                "Entry_Order_ID": 101,
                "Exit_Order_ID": "201",
            },
            {
                "No": 2,
                "Date": "2026-11-26",
                "Entry_Time": "2026-11-26 10:00:00",
                "Exit_Time": "2026-11-26 13:00:00",
                "Holding_Time": "3h 0m",
                "Symbol": "BTCUSDT",
                "Side": "SHORT",
                "Price_Change_Pct": 3.0,
                "Entry_Amount": 3000.0,
                "Entry_Price": 96000.0,
                "Exit_Price": 98880.0,
                "Qty": 0.031,
                "Fees": 2.0,
                "PNL_Net": -92.0,
                "Close_Type": "SL",
                "Return_Rate": "-3.07%",
                "Open_Price": 96000.0,
                "PNL_Before_Fees": -90.0,
                "Entry_Order_ID": 102,
                "Exit_Order_ID": "202",
            },
            {
                "No": 3,
                "Date": "2026-11-27",
                "Entry_Time": "2026-11-27 09:00:00",
                "Exit_Time": "2026-11-27 11:00:00",
                "Holding_Time": "2h 0m",
                "Symbol": "ETHUSDT",
                "Side": "SHORT",
                "Price_Change_Pct": -4.0,
                "Entry_Amount": 3000.0,
                "Entry_Price": 3500.0,
                "Exit_Price": 3360.0,
                "Qty": 0.85,
                "Fees": 1.5,
                "PNL_Net": 117.5,
                "Close_Type": "TP",
                "Return_Rate": "+3.92%",
                "Open_Price": 3500.0,
                "PNL_Before_Fees": 119.0,
                "Entry_Order_ID": 103,
                "Exit_Order_ID": "203",
            },
        ]
    )
    empty_aggregates = client.get("/api/trades-aggregates")
    assert empty_aggregates.json()["duration_points"] == []
    assert client.get("/api/daily-stats").json() == []
    Database().save_trades(sample_df)
    aggregates = client.get("/api/trades-aggregates", headers={"If-None-Match": empty_aggregates.headers["etag"]})
    assert len(aggregates.json()["duration_points"]) == 3
    assert len(client.get("/api/daily-stats").json()) == 3

    resp_all = client.get("/api/trades?limit=10&offset=0")
    assert resp_all.status_code == 200
    assert resp_all.headers.get("x-total-count") == "3"
    assert len(resp_all.json()) == 3

    bootstrap_resp = client.get("/api/dashboard/bootstrap")
    assert bootstrap_resp.status_code == 200
    bootstrap_data = bootstrap_resp.json()
    assert bootstrap_data["trades_total"] == 3
    assert len(bootstrap_data["trades"]) == 3
    assert bootstrap_data["summary"]["total_trades"] == 3
    assert "etag" in bootstrap_resp.headers
    bootstrap_304 = client.get(
        "/api/dashboard/bootstrap",
        headers={"If-None-Match": bootstrap_resp.headers["etag"]},
    )
    assert bootstrap_304.status_code == 304

    resp_btc = client.get("/api/trades?limit=10&offset=0&symbol=btc")
    assert resp_btc.status_code == 200
    assert resp_btc.headers.get("x-total-count") == "2"
    assert [row["symbol"] for row in resp_btc.json()] == ["BTCUSDT", "BTCUSDT"]

    resp_win = client.get("/api/trades?limit=10&offset=0&outcome=win")
    assert resp_win.status_code == 200
    assert resp_win.headers.get("x-total-count") == "2"
    assert all(row["pnl_net"] > 0 for row in resp_win.json())

    resp_btc_loss = client.get("/api/trades?limit=10&offset=0&symbol=BTC&outcome=loss")
    assert resp_btc_loss.status_code == 200
    assert resp_btc_loss.headers.get("x-total-count") == "1"
    rows = resp_btc_loss.json()
    assert len(rows) == 1
    assert rows[0]["symbol"] == "BTCUSDT"
    assert rows[0]["pnl_net"] < 0

    url = "/api/trades?limit=10&offset=0"
    assert resp_all.headers["content-encoding"] == "gzip"
    plain = client.get(url, headers={"Accept-Encoding": "identity"})
    assert "content-encoding" not in plain.headers
    assert plain.content == resp_all.content
    headers = {"If-None-Match": resp_all.headers["etag"]}
    unchanged = client.get(url, headers=headers)
    assert unchanged.status_code == 304
    assert unchanged.content == b""
    sample_df.loc[0, "PNL_Net"] = 50.0
    Database().save_trades(sample_df)
    updated = client.get(url, headers=headers)
    assert updated.status_code == 200
    assert updated.headers["x-total-count"] == "3"
    assert updated.json()[0]["pnl_net"] == 50.0


def test_metrics_page_stage1_to_3_fixes(client, monkeypatch):
    monkeypatch.setenv("NOON_REVIEW_HOUR", "22")
    monkeypatch.setenv("NOON_REVIEW_MINUTE", "15")
    resp = client.get("/metrics")
    assert resp.status_code == 200
    html = resp.text

    assert "AUTHORIZED PERSONNEL ONLY" not in html
    assert "14D 反弹榜" not in html
    assert '\\"true\\"' not in html
    assert "22:15 // Overnight Check" in html
    assert "单笔最大亏损 (Max Single Loss)" in html
    soup = BeautifulSoup(html, "html.parser")
    for sec_id in ("sec-trades", "sec-setups", "sec-monitor", "sec-sop", "sec-averaging"):
        sec = soup.find(id=sec_id)
        assert sec is not None
        assert sec.get("tabindex") == "-1"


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

// 4. A matching validator has no JSON body. An empty window is still a real update.
sandbox.Headers = Headers;
sandbox.fetch = async (url, options) => {
    assert.strictEqual(options.headers.get('If-None-Match'), 'W/"balance"');
    return { status: 304, ok: false };
};
(async () => {
    const url = '/api/balance-history?time_range=1d';
    const options = { ifNoneMatch: 'W/"balance"', timeoutMs: 0 };
    assert.strictEqual(await sandbox.fetchJson(url, options), undefined);
    sandbox.fetch = async () => ({ status: 200, ok: true, json: async () => [] });
    assert.deepStrictEqual(await sandbox.fetchJson(url, options), []);
    process.stdout.write(JSON.stringify({ escaped, toastCount: toastContainer.children.length, scheduledTimeouts }));
})().catch(error => {
    console.error(error);
    process.exitCode = 1;
});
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


def test_built_css_invariants_and_rebound_7d_copy():
    css_text = (PROJECT_ROOT / "static/css/tailwind.css").read_text(encoding="utf-8")
    cyber_idx = css_text.find(".cyber-panel")
    assert cyber_idx != -1
    for util in (".border-t-2", ".border-blue-500", ".border-t-red-500"):
        util_idx = css_text.find(util)
        assert util_idx != -1, f"Missing {util} in tailwind.css"
        assert cyber_idx < util_idx, f"{util} should appear after .cyber-panel cascade layer"

    assert ":not([hidden=until-found])" in css_text or ':not([hidden="until-found"])' in css_text
    assert ".doc-card:hover" not in css_text
    assert ".help-tip-popover" in css_text
    assert ".btn-danger-ghost" in css_text

    charts_src = (PROJECT_ROOT / "static/src/index-dashboard/charts.js").read_text(encoding="utf-8")
    assert "curve: 'straight'" in charts_src
    assert "{ name: '开单金额', type: 'column', data: totalAmounts }" in charts_src

    rebound_src = (PROJECT_ROOT / "app/services/rebound_service.py").read_text(encoding="utf-8")
    assert "（7D）" in rebound_src
    assert "（14D）" not in rebound_src


def test_built_assets_match_fresh_esbuild_and_tailwind(tmp_path):
    node_bin = shutil.which("node")
    tailwind_bin = PROJECT_ROOT / "node_modules/.bin/tailwindcss"
    if node_bin is None or not tailwind_bin.is_file():
        pytest.skip("node or local tailwindcss binary not available")

    out_css = tmp_path / "tailwind.css"
    css_proc = subprocess.run(
        [
            str(tailwind_bin),
            "--config",
            "tailwind.config.cjs",
            "--input",
            "static/css/tailwind.input.css",
            "--output",
            str(out_css),
            "--minify",
        ],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert css_proc.returncode == 0, css_proc.stderr
    assert out_css.read_text(encoding="utf-8") == (PROJECT_ROOT / "static/css/tailwind.css").read_text(encoding="utf-8")

    js_entries = [
        "common.js",
        "theme-init.js",
        "index-dashboard.js",
        "live-monitor.js",
        "leaderboard.js",
        "crash-risk.js",
        "logs.js",
        "metrics.js",
    ]
    out_js_dir = tmp_path / "js"
    out_js_dir.mkdir()
    build_script = f"""
import {{ build }} from 'esbuild';
await build({{
  entryPoints: {json.dumps([f"static/src/{name}" for name in js_entries])},
  outdir: {json.dumps(str(out_js_dir))},
  bundle: true,
  minify: true,
  format: 'iife',
  platform: 'browser',
  target: ['es2018'],
  legalComments: 'none',
}});
"""
    js_proc = subprocess.run(
        [node_bin, "--input-type=module", "-e", build_script],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert js_proc.returncode == 0, js_proc.stderr
    for name in js_entries:
        assert (out_js_dir / name).read_text(encoding="utf-8") == (PROJECT_ROOT / "static/js" / name).read_text(encoding="utf-8"), (
            f"Built bundle static/js/{name} is out of sync with static/src/{name}"
        )


def test_secondary_page_bundles_in_node_sandbox():
    node_bin = shutil.which("node")
    if node_bin is None:
        pytest.skip("node executable not available")

    js_script = r"""
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');

function makeMockElement(id = '', tag = 'div') {
    const attrs = {};
    const listeners = {};
    const classes = new Set();
    const el = {
        id,
        tagName: tag.toUpperCase(),
        value: '',
        checked: false,
        disabled: false,
        scrollTop: 99,
        textContent: '',
        innerText: '',
        children: [],
        childNodes: [],
        dataset: {},
        style: {},
        attrs,
        listeners,
        classList: {
            add: (...c) => c.forEach(x => classes.add(x)),
            remove: (...c) => c.forEach(x => classes.delete(x)),
            toggle: (c, f) => {
                const next = f === undefined ? !classes.has(c) : Boolean(f);
                if (next) classes.add(c); else classes.delete(c);
                return next;
            },
            contains: c => classes.has(c),
        },
        get className() { return Array.from(classes).join(' '); },
        set className(v) { classes.clear(); String(v).split(/\s+/).filter(Boolean).forEach(x => classes.add(x)); },
        set innerHTML(v) { this._innerHTML = String(v); },
        get innerHTML() { return this._innerHTML || ''; },
        get firstChild() { return this.children[0] || null; },
        setAttribute(k, v) { attrs[k] = String(v); },
        getAttribute(k) { return Object.prototype.hasOwnProperty.call(attrs, k) ? attrs[k] : null; },
        removeAttribute(k) { delete attrs[k]; },
        addEventListener(type, fn) { (listeners[type] = listeners[type] || []).push(fn); },
        dispatchEvent(ev) { (listeners[ev.type] || []).forEach(fn => fn(ev)); },
        appendChild(child) {
            if (child && child._children) {
                child._children.forEach(c => this.children.push(c));
            } else {
                this.children.push(child);
            }
            return child;
        },
        removeChild(child) {
            const idx = this.children.indexOf(child);
            if (idx >= 0) this.children.splice(idx, 1);
        },
        querySelector() { return null; },
        querySelectorAll() { return []; },
        focus() {},
        scrollIntoView() {},
        remove() {},
    };
    return el;
}

function makeFragment() {
    const _children = [];
    return {
        _children,
        appendChild(c) { _children.push(c); return c; },
    };
}

// ------------------------------------------------------------------
// 1. metrics.js: initializes #last-updated cleanly
// ------------------------------------------------------------------
{
    const lastUpdated = makeMockElement('last-updated');
    lastUpdated.textContent = '--';
    const sandbox = {
        console,
        document: {
            body: makeMockElement('body', 'body'),
            getElementById: (id) => (id === 'last-updated' ? lastUpdated : null),
            querySelector: () => null,
        },
        initThemeToggle: () => {},
    };
    sandbox.window = sandbox;
    vm.runInNewContext(fs.readFileSync('static/js/metrics.js', 'utf8'), sandbox, { filename: 'static/js/metrics.js' });
    assert.strictEqual(lastUpdated.textContent, '量化准则 v1');
}

// ------------------------------------------------------------------
// 2. leaderboard.js: null/"" rank & change handling + resize preservation
// ------------------------------------------------------------------
async function runLeaderboardChecks() {
    const ids = [
        'btn-refresh', 'status-text', 'last-updated', 'metric-top', 'metric-date', 'metric-time',
        'gainers-title', 'losers-title', 'leaderboard-body', 'leaderboard-cards',
        'losers-body', 'losers-cards', 'losers-hit-summary', 'losers-hit-symbols',
        'metric2-summary', 'metric2-hit-symbols', 'metric2-sample-note', 'metric2-continuation-pool',
        'metric2-body', 'metric2-cards', 'metric3-summary', 'metric3-sample-note',
        'metric3-dist-label', 'metric3-dist-neg', 'metric3-dist-mid', 'metric3-dist-pos',
        'metric3-body', 'metric3-cards', 'metrics-history-body', 'metrics-history-cards',
        'metrics-history-chart-wrap', 'metrics-history-chart', 'metrics-history-legend',
        'snapshot-date', 'btn-mobile-gainers', 'btn-mobile-losers', 'panel-gainers', 'panel-losers',
        'metric-panel-m2', 'metric-panel-m3', 'metric-panel-history',
        'rebound-panel-7', 'rebound-panel-30', 'rebound-panel-60', 'rebound-panel-365',
    ];
    for (const d of [7, 30, 60, 365]) {
        ids.push(`rebound-${d}-summary`, `rebound-${d}-window`, `rebound-${d}-body`, `rebound-${d}-cards`);
    }
    const els = Object.fromEntries(ids.map(id => [id, makeMockElement(id)]));
    let desktopFlag = true;
    let resizeCb = null;
    const sandbox = {
        console: { log: () => {}, warn: () => {}, error: () => {} },
        setTimeout: (fn) => { fn(); return 1; },
        clearTimeout: () => {},
        AbortController: global.AbortController,
        Promise, Array, Object, Number, String, JSON, encodeURIComponent,
        escapeHtml: s => String(s ?? ''),
        initThemeToggle: () => {},
        isDesktopViewport: () => desktopFlag,
        watchDesktopViewport: (cb) => { resizeCb = cb; },
        setupTablistKeyboard: () => {},
        fetchJson: async (url) => {
            if (url.startsWith('/api/leaderboard/dates')) return { dates: ['2026-11-28'] };
            if (url.startsWith('/api/leaderboard/metrics-history')) return {
                rows: [
                    { snapshot_date: '2026-11-27', m1_prob_pct: 40, m2_prob_pct: 30, m3_lt_neg10_pct: 20, m3_gt_pos10_pct: 10, m3_eval_count: 10 },
                    { snapshot_date: '2026-11-28', m1_prob_pct: 50, m2_prob_pct: 25, m3_lt_neg10_pct: 35, m3_gt_pos10_pct: 15, m3_eval_count: 10 },
                ],
            };
            if (url.startsWith('/api/rebound-7d')) return { ok: false, message: '暂无7D反弹快照' };
            if (url.startsWith('/api/rebound-')) return { ok: true, rows: [], snapshot_date: '2026-11-28', snapshot_time: '2026-11-28 07:00' };
            return {
                ok: true,
                top: 10,
                snapshot_date: '2026-11-28',
                snapshot_time: '2026-11-28 07:00',
                window_start_utc: '2026-11-27 00:00',
                rows: [{ symbol: 'NULLCOIN', change: null, drawdown_from_7d_high_pct: '', volume: 1000 }],
                losers_rows: [{ symbol: 'EMPTYCOIN', change: '', volume: 500 }],
                next_day_drop_metric: { continuation_pool: [] },
                change_48h_metric: { details: [] },
            };
        },
        document: {
            getElementById: id => els[id] || null,
            querySelector: () => null,
            querySelectorAll: () => [],
            createElement: tag => makeMockElement('', tag),
            createDocumentFragment: makeFragment,
        },
    };
    sandbox.window = sandbox;
    vm.runInNewContext(fs.readFileSync('static/js/leaderboard.js', 'utf8'), sandbox, { filename: 'static/js/leaderboard.js' });
    await new Promise(r => setTimeout(r, 30));

    // null / "" change and drawdown must use rank-flat and '--', not rank-up/rank-down or 0%
    const gainerRowHtml = els['leaderboard-body'].children[0].innerHTML;
    assert.strictEqual(gainerRowHtml.includes('rank-flat'), true);
    assert.strictEqual(gainerRowHtml.includes('rank-up'), false);
    assert.strictEqual(gainerRowHtml.includes('rank-down'), false);
    assert.strictEqual(gainerRowHtml.includes('--'), true);

    // Native SVG 30D trend chart renders when >= 2 history rows exist
    assert.strictEqual(els['metrics-history-chart'].innerHTML.includes('<svg'), true);
    assert.strictEqual(els['metrics-history-chart-wrap'].classList.contains('hidden'), false);

    // Resize across 768px preserves rendered rows and rebound empty states in mobile container
    desktopFlag = false;
    resizeCb(false);
    assert.strictEqual(els['leaderboard-cards'].children.length, 1);
    assert.strictEqual(els['leaderboard-cards'].children[0].innerHTML.includes('NULLCOIN'), true);
    assert.strictEqual(els['rebound-7-cards'].innerHTML.includes('暂无7D反弹快照'), true);
}

// ------------------------------------------------------------------
// 3. crash-risk.js: refresh error preserves prior state + uses as_of timestamp
// ------------------------------------------------------------------
async function runCrashRiskChecks() {
    const ids = [
        'crash-risk-as-of', 'crash-risk-source', 'crash-risk-window', 'refresh-btn',
        'crash-risk-refresh-state', 'summary-total', 'summary-unknown', 'summary-high',
        'summary-warning', 'summary-watch', 'crash-risk-body', 'crash-risk-cards',
        'crash-risk-empty', 'crash-risk-empty-title', 'crash-risk-empty-body',
        'crash-risk-detail-rank', 'crash-risk-detail-title', 'crash-risk-detail-stage',
        'crash-risk-detail-score', 'crash-risk-detail-drivers-count', 'crash-risk-detail-source-pill',
        'crash-risk-detail-drivers', 'crash-risk-detail-components', 'crash-risk-detail-source',
        'crash-risk-detail-asof',
    ];
    const els = Object.fromEntries(ids.map(id => [id, makeMockElement(id)]));
    const tableShell = makeMockElement('table-shell');
    const updatedTimestamps = [];
    const toasts = [];
    let shouldFailRefresh = false;

    const sandbox = {
        console: { log: () => {}, warn: () => {}, error: () => {} },
        setTimeout, clearTimeout,
        AbortController: global.AbortController,
        Promise, Array, Object, Number, String, Math, Intl, JSON,
        innerWidth: 1280,
        escapeHtml: s => String(s ?? ''),
        initThemeToggle: () => {},
        isDesktopViewport: () => true,
        watchDesktopViewport: () => {},
        updateLastUpdated: (ts) => updatedTimestamps.push(ts),
        showToast: (m, t) => toasts.push({ m, t }),
        fetchJson: async () => ({
            as_of: '2026-11-28 12:34 UTC+8',
            summary: { total: 1, high_risk: 1, warning: 0, watch: 0, unknown: 0 },
            source_snapshot: { source: 'leaderboard', snapshot_date: '2026-11-28' },
            rows: [{ symbol: 'RISKUSDT', risk_score: 82, stage: '高危', drivers: ['OI surge'], component_scores: { oi_divergence: 82 } }],
        }),
        adminFetch: async () => {
            if (shouldFailRefresh) {
                return { ok: false, status: 503, json: async () => ({ detail: 'upstream busy' }) };
            }
            return { ok: true, json: async () => ({}) };
        },
        document: {
            getElementById: id => els[id] || null,
            querySelector: sel => (sel === '.table-shell' ? tableShell : null),
            querySelectorAll: () => [],
            createElement: tag => makeMockElement('', tag),
            createDocumentFragment: makeFragment,
        },
    };
    sandbox.window = sandbox;
    vm.runInNewContext(fs.readFileSync('static/js/crash-risk.js', 'utf8'), sandbox, { filename: 'static/js/crash-risk.js' });
    await new Promise(r => setTimeout(r, 20));

    assert.strictEqual(updatedTimestamps[0], '2026-11-28 12:34 UTC+8');
    assert.strictEqual(els['crash-risk-body'].children.length, 1);
    assert.strictEqual(els['crash-risk-detail-components'].children[0].textContent.includes('OI 背离'), true);

    // Trigger refresh failure -> existing table row & detail must stay intact
    shouldFailRefresh = true;
    els['refresh-btn'].dispatchEvent({ type: 'click' });
    await new Promise(r => setTimeout(r, 20));
    assert.strictEqual(els['crash-risk-body'].children.length, 1);
    assert.strictEqual(els['crash-risk-detail-title'].textContent, 'RISKUSDT');
    assert.strictEqual(els['crash-risk-body'].children[0].innerHTML.includes('crash-row-cue'), true);
    assert.strictEqual(els['crash-risk-refresh-state'].children[1].textContent, '刷新失败');
    assert.strictEqual(toasts.some(t => t.m.includes('upstream busy')), true);
}

// ------------------------------------------------------------------
// 4. logs.js: Follow scrollTop=0, multi-line traceback grouping, exponential backoff
// ------------------------------------------------------------------
async function runLogsChecks() {
    const els = {
        levelFilter: makeMockElement('levelFilter', 'select'),
        searchInput: makeMockElement('searchInput', 'input'),
        logContainer: makeMockElement('logContainer', 'div'),
        'log-count': makeMockElement('log-count', 'span'),
        autoScrollLogs: makeMockElement('autoScrollLogs', 'input'),
        autoRefresh: makeMockElement('autoRefresh', 'input'),
        refreshIndicator: makeMockElement('refreshIndicator', 'span'),
        logErrorBanner: makeMockElement('logErrorBanner', 'div'),
        'btn-clear-logs-filter': makeMockElement('btn-clear-logs-filter', 'button'),
        'btn-fetch-logs': makeMockElement('btn-fetch-logs', 'button'),
    };
    els.levelFilter.value = 'all';
    els.autoScrollLogs.checked = true;
    els.autoRefresh.checked = true;

    const scheduledDelays = [];
    const timerCallbacks = [];
    let failLogs = false;

    const sandbox = {
        console: { log: () => {}, warn: () => {}, error: () => {} },
        setTimeout: (fn, delay) => { scheduledDelays.push(delay); timerCallbacks.push(fn); return scheduledDelays.length; },
        clearTimeout: () => {},
        AbortController: global.AbortController,
        Promise, Array, Object, Number, String, JSON,
        escapeHtml: s => String(s ?? ''),
        debounce: fn => fn,
        updateLastUpdated: () => {},
        initThemeToggle: () => {},
        fetchJson: async () => {
            if (failLogs) throw new Error('logs offline');
            return {
                logs: [
                    '2026-11-28 10:00:02 | INFO | ok',
                    '    ValueError: bad payload',
                    'Traceback (most recent call last):',
                    '2026-11-28 10:00:01 | ERROR | boom',
                ],
            };
        },
        document: {
            hidden: false,
            body: makeMockElement('body', 'body'),
            getElementById: id => els[id] || null,
            querySelector: () => null,
            addEventListener: () => {},
            createElement: tag => makeMockElement('', tag),
        },
    };
    sandbox.window = sandbox;
    vm.runInNewContext(fs.readFileSync('static/js/logs.js', 'utf8'), sandbox, { filename: 'static/js/logs.js' });
    await new Promise(r => setTimeout(r, 20));

    // Follow scrollTop resets to 0 (newest-first)
    assert.strictEqual(els.logContainer.scrollTop, 0);

    // Filtering by ERROR + ValueError keeps parent ERROR entry + Traceback + ValueError together
    els.levelFilter.value = 'ERROR';
    els.searchInput.value = 'ValueError';
    els.levelFilter.dispatchEvent({ type: 'change' });
    assert.strictEqual(els.logContainer.innerHTML.includes('boom'), true);
    assert.strictEqual(els.logContainer.innerHTML.includes('Traceback'), true);
    assert.strictEqual(els.logContainer.innerHTML.includes('ValueError: bad payload'), true);
    assert.strictEqual(els.logContainer.innerHTML.includes('whitespace-pre-wrap'), true);

    // Exponential backoff 5s -> 10s -> 20s and pause after 3 consecutive failures
    scheduledDelays.length = 0;
    failLogs = true;
    timerCallbacks[timerCallbacks.length - 1](); // failure 1 -> 10000ms
    await new Promise(r => setTimeout(r, 15));
    timerCallbacks[timerCallbacks.length - 1](); // failure 2 -> 20000ms
    await new Promise(r => setTimeout(r, 15));
    const countBeforeThird = scheduledDelays.length;
    timerCallbacks[timerCallbacks.length - 1](); // failure 3 -> paused, no new timer
    await new Promise(r => setTimeout(r, 15));
    assert.deepStrictEqual(scheduledDelays, [10000, 20000]);
    assert.strictEqual(scheduledDelays.length, countBeforeThird);
    assert.strictEqual(els.refreshIndicator.classList.contains('bg-red-500'), true);
}

Promise.all([runLeaderboardChecks(), runCrashRiskChecks(), runLogsChecks()])
    .then(() => {
        process.stdout.write('SECONDARY_JS_SANDBOX_OK');
    })
    .catch((err) => {
        console.error(err);
        process.exit(1);
    });
"""
    proc = subprocess.run(
        [node_bin, "-e", js_script],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Secondary JS sandbox failed:\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
    assert proc.stdout == "SECONDARY_JS_SANDBOX_OK"
