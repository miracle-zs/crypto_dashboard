from typing import Dict, List, Optional, Tuple

from app.services.trade_api_gateway import convert_asset_amount_to_usdt


def _normalize_extra_loss_income_types(extra_loss_income_types: Optional[set[str]]) -> set[str]:
    return {item.strip().upper() for item in (extra_loss_income_types or set()) if item}


def _build_tracked_cost_types(extra_loss_income_types: Optional[set[str]]) -> set[str]:
    extra_types = _normalize_extra_loss_income_types(extra_loss_income_types)
    return {"COMMISSION", *(extra_types - {"FUNDING_FEE"})}


def _income_amount_to_usdt(
    record: Dict,
    *,
    client,
    price_cache: Dict[tuple[str, int], float],
    asset_index_map: Optional[Dict[str, Dict]],
) -> tuple[float, Optional[Dict[str, Dict]]]:
    raw_amount = float(record.get("income", 0.0))
    asset = str(record.get("asset") or "USDT").upper()
    if asset == "USDT" or raw_amount == 0.0 or client is None:
        return raw_amount, asset_index_map
    converted, _, _, loaded_map = convert_asset_amount_to_usdt(
        client=client,
        asset=asset,
        raw_amount=raw_amount,
        event_time_ms=int(record["time"]),
        apply_collateral_buffer=False,
        price_cache=price_cache,
        asset_index_map=asset_index_map,
    )
    return converted, (loaded_map or asset_index_map)


def summarize_income_records(
    records: List[Dict],
    extra_loss_income_types: Optional[set[str]] = None,
    *,
    client=None,
) -> Tuple[List[str], Dict[str, float]]:
    symbols = set()
    fee_totals: Dict[str, float] = {}
    tracked_cost_types = _build_tracked_cost_types(extra_loss_income_types)
    price_cache: Dict[tuple[str, int], float] = {}
    asset_index_map: Optional[Dict[str, Dict]] = None

    for record in records:
        symbol = record.get("symbol")
        if not symbol:
            continue
        symbols.add(symbol)
        income_type = str(record.get("incomeType") or "").upper()
        if income_type in tracked_cost_types:
            amount, asset_index_map = _income_amount_to_usdt(
                record,
                client=client,
                price_cache=price_cache,
                asset_index_map=asset_index_map,
            )
            fee_totals[symbol] = fee_totals.get(symbol, 0.0) + amount

    return list(symbols), fee_totals


def summarize_income_records_with_ranges(
    records: List[Dict],
    extra_loss_income_types: Optional[set[str]] = None,
    *,
    client=None,
) -> Tuple[List[str], Dict[str, float], Dict[str, tuple[int, int]]]:
    symbols, fee_totals = summarize_income_records(
        records,
        extra_loss_income_types=extra_loss_income_types,
        client=client,
    )
    activity_ranges: Dict[str, tuple[int, int]] = {}
    for record in records:
        symbol = record.get("symbol")
        if not symbol:
            continue
        try:
            event_time = int(record.get("time"))
        except (TypeError, ValueError):
            continue
        current = activity_ranges.get(symbol)
        if current is None:
            activity_ranges[symbol] = (event_time, event_time)
        else:
            activity_ranges[symbol] = (min(current[0], event_time), max(current[1], event_time))
    return symbols, fee_totals, activity_ranges


def aggregate_fee_totals_by_symbol(
    records: List[Dict],
    extra_loss_income_types: Optional[set[str]] = None,
    *,
    client=None,
) -> Dict[str, float]:
    tracked_cost_types = _build_tracked_cost_types(extra_loss_income_types)
    fee_totals: Dict[str, float] = {}
    price_cache: Dict[tuple[str, int], float] = {}
    asset_index_map: Optional[Dict[str, Dict]] = None

    for record in records:
        symbol = record.get("symbol")
        if not symbol:
            continue
        income_type = str(record.get("incomeType") or "").upper()
        if income_type not in tracked_cost_types:
            continue
        amount, asset_index_map = _income_amount_to_usdt(
            record,
            client=client,
            price_cache=price_cache,
            asset_index_map=asset_index_map,
        )
        fee_totals[symbol] = fee_totals.get(symbol, 0.0) + amount

    return fee_totals
