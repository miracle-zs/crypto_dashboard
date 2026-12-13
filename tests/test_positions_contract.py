def test_positions_service_exists():
    from app.services.positions_service import PositionsService

    assert hasattr(PositionsService, "build_open_positions_response")


def test_open_positions_contract_shape(client):
    r = client.get("/api/open-positions")
    assert r.status_code == 200
    body = r.json()
    assert "as_of" in body
    assert "price_as_of" in body
    assert "stale" in body
    assert "positions" in body
    assert "summary" in body


def test_open_positions_page_has_no_binance_dependency():
    from app.main import app

    all_routes = list(app.routes)
    for r in app.routes:
        if hasattr(r, "original_router") and hasattr(r.original_router, "routes"):
            all_routes.extend(r.original_router.routes)
        elif hasattr(r, "routes"):
            all_routes.extend(r.routes)

    route = next(route for route in all_routes if getattr(route, "path", None) == "/api/open-positions")
    dependency_names = {
        getattr(dependency.call, "__name__", "")
        for dependency in getattr(route, "dependant", None) and getattr(route.dependant, "dependencies", []) or []
    }

    assert "get_public_rest" not in dependency_names


def test_open_positions_resets_client_when_since_version_exceeds_server_version(client):
    first = client.get("/api/open-positions")
    assert first.status_code == 200
    current_version = first.json()["version"]

    stale_client = client.get(f"/api/open-positions?since_version={current_version + 10}")
    assert stale_client.status_code == 200
    body = stale_client.json()
    assert body["incremental"] is True
    assert body["changed"] is True
    assert body["version"] == current_version

    up_to_date = client.get(f"/api/open-positions?since_version={current_version}")
    assert up_to_date.status_code == 200
    assert up_to_date.json()["changed"] is False


def test_incremental_version_tracks_positions_and_summary_only():
    from app.services.positions_service import PositionsService

    service = PositionsService()
    first = {"positions": [{"symbol": "BTC", "qty": 2}], "summary": {"count": 1}, "as_of": "a"}
    version = service._get_or_bump_version(first)
    refreshed = {"positions": [{"qty": 2, "symbol": "BTC"}], "summary": {"count": 1}, "as_of": "b"}
    assert service._get_or_bump_version(refreshed) == version
    assert service._get_or_bump_version({**refreshed, "summary": {"count": 2}}) == version + 1
