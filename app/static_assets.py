import hashlib
from functools import lru_cache
from pathlib import Path

from fastapi.templating import Jinja2Templates

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@lru_cache(maxsize=1)
def get_templates() -> Jinja2Templates:
    """Return a shared Jinja2Templates instance anchored to PROJECT_ROOT."""
    return Jinja2Templates(directory=str(PROJECT_ROOT / "templates"))


@lru_cache(maxsize=256)
def _hash_static_asset(
    project_root: Path,
    normalized_path: str,
    mtime_ns: int = 0,
    file_size: int = 0,
) -> str:
    root_resolved = project_root.resolve()
    file_path = (root_resolved / normalized_path.lstrip("/")).resolve()
    if not file_path.is_relative_to(root_resolved) or not file_path.is_file():
        return normalized_path
    digest = hashlib.sha256(file_path.read_bytes()).hexdigest()[:12]
    return f"{normalized_path}?v={digest}"


def static_asset_url(path: str) -> str:
    """Return a content-hashed static asset URL, or the bare path if missing."""
    normalized = path if path.startswith("/") else f"/{path}"
    root_resolved = PROJECT_ROOT.resolve()
    file_path = (root_resolved / normalized.lstrip("/")).resolve()
    if not file_path.is_relative_to(root_resolved) or not file_path.is_file():
        return normalized
    stat = file_path.stat()
    return _hash_static_asset(PROJECT_ROOT, normalized, stat.st_mtime_ns, stat.st_size)


def page_asset_context(page_js_path: str, *, include_apexcharts: bool = False) -> dict[str, str]:
    """Build the standardized asset URL context shared across HTML routes."""
    context = {
        "tailwind_css_url": static_asset_url("/static/css/tailwind.css"),
        "dark_css_url": static_asset_url("/static/dark-unified.css"),
        "theme_init_js_url": static_asset_url("/static/js/theme-init.js"),
        "lucide_js_url": static_asset_url("/static/vendor/lucide.min.js"),
        "common_js_url": static_asset_url("/static/js/common.js"),
        "page_js_url": static_asset_url(page_js_path),
    }
    if include_apexcharts:
        context["apexcharts_js_url"] = static_asset_url("/static/vendor/apexcharts.min.js")
    return context
