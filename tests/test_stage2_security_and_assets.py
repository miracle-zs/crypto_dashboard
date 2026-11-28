import hashlib
import re

import pytest

from app import static_assets
from app.static_assets import PROJECT_ROOT, get_templates, static_asset_url


def test_static_asset_url_uses_deterministic_sha256_hash():
    target = PROJECT_ROOT / "static" / "dark-unified.css"
    expected_hash = hashlib.sha256(target.read_bytes()).hexdigest()[:12]

    first = static_asset_url("/static/dark-unified.css")
    second = static_asset_url("static/dark-unified.css")

    assert first == second
    assert first == f"/static/dark-unified.css?v={expected_hash}"
    assert re.fullmatch(r"/static/dark-unified\.css\?v=[0-9a-f]{12}", first)


def test_static_asset_url_omits_version_for_missing_file_without_v0():
    missing = static_asset_url("/static/does-not-exist-stage2.js")

    assert missing == "/static/does-not-exist-stage2.js"
    assert "?v=0" not in missing
    assert "?v=" not in missing


def test_static_asset_url_updates_when_content_changes(monkeypatch, tmp_path):
    static_dir = tmp_path / "static"
    static_dir.mkdir()
    sample = static_dir / "sample.js"
    sample.write_text("console.log('v1');", encoding="utf-8")

    monkeypatch.setattr(static_assets, "PROJECT_ROOT", tmp_path)
    static_assets._hash_static_asset.cache_clear()

    url_v1 = static_asset_url("/static/sample.js")
    assert re.fullmatch(r"/static/sample\.js\?v=[0-9a-f]{12}", url_v1)

    sample.write_text("console.log('v2');", encoding="utf-8")
    static_assets._hash_static_asset.cache_clear()

    url_v2 = static_asset_url("/static/sample.js")
    assert re.fullmatch(r"/static/sample\.js\?v=[0-9a-f]{12}", url_v2)
    assert url_v2 != url_v1


def test_get_templates_anchored_to_project_root():
    templates = get_templates()
    assert templates is get_templates()
    assert str(PROJECT_ROOT / "templates") in templates.env.loader.searchpath


def test_static_cache_headers_for_versioned_unversioned_and_missing(client):
    versioned_url = static_asset_url("/static/dark-unified.css")
    versioned_resp = client.get(versioned_url)
    assert versioned_resp.status_code == 200
    assert versioned_resp.headers["cache-control"] == "public, max-age=86400, immutable"

    font_resp = client.get("/static/fonts/barlow-latin-400-normal.woff2")
    assert font_resp.status_code == 200
    assert font_resp.headers["cache-control"] == "public, max-age=3600"
    assert "immutable" not in font_resp.headers["cache-control"]

    v0_resp = client.get("/static/dark-unified.css?v=0")
    assert v0_resp.status_code == 200
    assert v0_resp.headers["cache-control"] == "public, max-age=3600"
    assert "immutable" not in v0_resp.headers["cache-control"]

    missing_resp = client.get("/static/does-not-exist.js")
    assert missing_resp.status_code == 404
    assert "immutable" not in missing_resp.headers.get("cache-control", "")


def test_gzip_middleware_compresses_large_static_assets(client):
    resp = client.get(
        "/static/vendor/apexcharts.min.js",
        headers={"Accept-Encoding": "gzip"},
    )
    assert resp.status_code == 200
    assert resp.headers.get("content-encoding") == "gzip"
    assert "Accept-Encoding" in resp.headers.get("vary", "")


@pytest.mark.parametrize(
    "path",
    [
        "/",
        "/live-monitor",
        "/leaderboard",
        "/crash-risk",
        "/metrics",
        "/logs",
        "/static/dark-unified.css",
    ],
)
def test_security_headers_present_on_html_and_static_responses(client, path):
    resp = client.get(path)
    assert resp.status_code == 200
    assert resp.headers["x-content-type-options"] == "nosniff"
    assert resp.headers["x-frame-options"] == "DENY"
    assert resp.headers["referrer-policy"] == "strict-origin-when-cross-origin"
    csp = resp.headers["content-security-policy"]
    assert "script-src 'self'" in csp
    assert "default-src 'self'" in csp
    assert "frame-ancestors 'none'" in csp
    assert "object-src 'none'" in csp


@pytest.mark.parametrize(
    ("path", "expected_page_js", "expect_apexcharts"),
    [
        ("/", "/static/js/index-dashboard.js", True),
        ("/live-monitor", "/static/js/live-monitor.js", True),
        ("/leaderboard", "/static/js/leaderboard.js", False),
        ("/crash-risk", "/static/js/crash-risk.js", False),
        ("/metrics", "/static/js/metrics.js", False),
        ("/logs", "/static/js/logs.js", False),
    ],
)
def test_html_routes_provide_unified_asset_context(client, monkeypatch, path, expected_page_js, expect_apexcharts):
    captured = {}
    templates = get_templates()
    original_template_response = templates.TemplateResponse

    def spy_template_response(request, name, context=None, *args, **kwargs):
        captured["name"] = name
        captured["context"] = dict(context or {})
        return original_template_response(request, name, context, *args, **kwargs)

    monkeypatch.setattr(templates, "TemplateResponse", spy_template_response)
    resp = client.get(path)
    assert resp.status_code == 200

    ctx = captured["context"]
    for key in (
        "tailwind_css_url",
        "dark_css_url",
        "theme_init_js_url",
        "lucide_js_url",
        "common_js_url",
        "page_js_url",
    ):
        assert key in ctx
        assert not ctx[key].endswith("?v=0")

    assert ctx["page_js_url"].startswith(expected_page_js)
    if expect_apexcharts:
        assert ctx["apexcharts_js_url"].startswith("/static/vendor/apexcharts.min.js?v=")
    else:
        assert "apexcharts_js_url" not in ctx
    if path == "/leaderboard":
        assert ctx["leaderboard_css_url"] == ctx["dark_css_url"]
        assert ctx["leaderboard_js_url"] == ctx["page_js_url"]

