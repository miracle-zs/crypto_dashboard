import time
from typing import Dict, List, Optional

from app.logger import logger
from app.models import TransferIncome


def fetch_income_history(
    *,
    client,
    since: int,
    until: int,
    income_type: Optional[str] = None,
    fail_on_error: bool = False,
) -> List[Dict]:
    endpoint = "/fapi/v1/income"
    records: List[Dict] = []
    seen_keys = set()
    max_iterations = 10000  # Safety limit to prevent infinite loops
    iterations = 0
    current_since = since
    page = 1

    while iterations < max_iterations:
        iterations += 1
        params = {
            "startTime": current_since,
            "endTime": until,
            "limit": 1000,
        }
        if page > 1:
            params["page"] = page
        if income_type:
            params["incomeType"] = income_type
        batch = client.signed_get(endpoint, params)
        if batch is None:
            if fail_on_error:
                raise RuntimeError(
                    f"income request failed, window=[{current_since},{until}], income_type={income_type or 'ALL'}"
                )
            break
        if not batch:
            break

        # Deduplicate by (incomeType, tranId) to handle same-timestamp and different incomeType records
        new_records = []
        for record in batch:
            tran_id = record.get("tranId")
            if tran_id is not None:
                key = (record.get("incomeType"), str(tran_id))
                if key not in seen_keys:
                    seen_keys.add(key)
                    new_records.append(record)
            else:
                new_records.append(record)

        records.extend(new_records)
        if len(batch) < 1000:
            break

        try:
            last_time = max(int(r.get("time", current_since)) for r in batch)
        except (ValueError, TypeError):
            break
        if last_time < current_since:
            break
        if last_time == current_since:
            if not new_records and page > 1:
                break
            page += 1
        else:
            current_since = last_time
            page = 1
        time.sleep(0.2)

    if iterations >= max_iterations:
        logger.warning(
            f"Income history hit max iterations ({max_iterations}), "
            f"may have incomplete data"
        )

    return records


def fetch_account_balance(*, client) -> Optional[Dict[str, float]]:
    # v3 endpoint returns same top-level balance fields with better performance
    endpoint = "/fapi/v3/account"
    account_info = client.signed_get(endpoint)
    if account_info:
        return {
            "margin_balance": float(account_info.get("totalMarginBalance", 0)),
            "wallet_balance": float(account_info.get("totalWalletBalance", 0)),
        }
    logger.warning("Could not retrieve account balance.")
    return None


def fetch_all_orders(
    *,
    client,
    symbol: str,
    limit: int = 1000,
    start_time: int = None,
    end_time: int = None,
    fail_on_error: bool = False,
) -> List[Dict]:
    endpoint = "/fapi/v1/allOrders"
    params = {
        "symbol": symbol,
        "limit": limit,
    }

    if start_time is None and end_time is None:
        result = client.signed_get(endpoint, params)
        if result is None:
            if fail_on_error:
                raise RuntimeError(f"allOrders request failed for {symbol}")
            logger.warning(f"API request failed for {symbol}")
        elif isinstance(result, list) and len(result) == 0:
            logger.debug(f"No orders in time range for {symbol}")
        return result if result else []

    if start_time is None and end_time is not None:
        start_time = end_time - (7 * 24 * 60 * 60 * 1000) + 1
    if end_time is None and start_time is not None:
        end_time = int(time.time() * 1000)

    max_window_ms = (7 * 24 * 60 * 60 * 1000) - 1
    current_start = start_time
    all_orders: List[Dict] = []
    seen_order_ids = set()

    while current_start <= end_time:
        current_end = min(end_time, current_start + max_window_ms)
        window_start = current_start
        next_order_id = None

        while True:
            params = {
                "symbol": symbol,
                "limit": limit,
                "startTime": window_start,
                "endTime": current_end,
            }
            if next_order_id is not None:
                params["orderId"] = next_order_id

            batch = client.signed_get(endpoint, params)
            if batch is None:
                if fail_on_error:
                    raise RuntimeError(f"allOrders request failed for {symbol}, window=[{window_start},{current_end}]")
                batch = []
            if not batch:
                break

            for order in batch:
                order_id = order.get("orderId")
                if order_id in seen_order_ids:
                    continue
                seen_order_ids.add(order_id)
                all_orders.append(order)

            if len(batch) < limit:
                break

            last_order_id = batch[-1].get("orderId")
            if last_order_id is None:
                break
            candidate_order_id = int(last_order_id) + 1
            if next_order_id is not None and candidate_order_id <= next_order_id:
                break
            next_order_id = candidate_order_id

        current_start = current_end + 1

    if not all_orders:
        logger.debug(f"No orders in time range for {symbol}")

    return all_orders


def fetch_user_trades(
    *,
    client,
    symbol: str,
    limit: int = 1000,
    start_time: int = None,
    end_time: int = None,
    from_trade_id: int = None,
    fail_on_error: bool = False,
) -> List[Dict]:
    """Fetch account trades for one active symbol and deduplicate by trade ID."""
    endpoint = "/fapi/v1/userTrades"
    base_params = {"symbol": symbol, "limit": int(limit)}
    if start_time is None and end_time is None:
        if from_trade_id is not None:
            base_params["fromId"] = int(from_trade_id)
        result = client.signed_get(endpoint, base_params)
        if result is None:
            if fail_on_error:
                raise RuntimeError(f"userTrades request failed for {symbol}")
            return []
        seen = set()
        output = []
        for trade in result or []:
            trade_id = trade.get("id")
            if trade_id is not None and trade_id in seen:
                continue
            if trade_id is not None:
                seen.add(trade_id)
            output.append(trade)
        return output

    if start_time is None:
        start_time = max(0, int(end_time) - (7 * 24 * 60 * 60 * 1000) + 1)
    if end_time is None:
        end_time = int(time.time() * 1000)

    max_window_ms = (7 * 24 * 60 * 60 * 1000) - 1
    current_start = int(start_time)
    until = int(end_time)
    seen_trade_ids = set()
    trades: List[Dict] = []
    while current_start <= until:
        current_end = min(until, current_start + max_window_ms)
        next_trade_id = None
        while True:
            if next_trade_id is None:
                params = {
                    **base_params,
                    "startTime": current_start,
                    "endTime": current_end,
                }
            else:
                # Binance forbids combining fromId with startTime/endTime.
                params = {**base_params, "fromId": next_trade_id}
            batch = client.signed_get(endpoint, params)
            if batch is None:
                if fail_on_error:
                    raise RuntimeError(
                        f"userTrades request failed for {symbol}, window=[{current_start},{current_end}]"
                    )
                break
            for trade in batch or []:
                try:
                    trade_time = int(trade.get("time"))
                except (TypeError, ValueError):
                    trade_time = current_start
                if trade_time < current_start or trade_time > current_end:
                    continue
                trade_id = trade.get("id")
                if trade_id is not None and trade_id in seen_trade_ids:
                    continue
                if trade_id is not None:
                    seen_trade_ids.add(trade_id)
                trades.append(trade)
            if not batch or len(batch) < int(limit):
                break
            last_trade_id = batch[-1].get("id")
            if last_trade_id is None:
                break
            candidate_trade_id = int(last_trade_id) + 1
            if next_trade_id is not None and candidate_trade_id <= next_trade_id:
                break
            next_trade_id = candidate_trade_id
            try:
                if int(batch[-1].get("time")) > current_end:
                    break
            except (TypeError, ValueError):
                pass
        current_start = current_end + 1
    return trades


def fetch_real_positions(*, client) -> Optional[Dict[str, float]]:
    # v3 endpoint returns positions with open orders/positions only, better performance
    endpoint = "/fapi/v3/positionRisk"
    try:
        positions = client.signed_get(endpoint)
        if positions is None:
            logger.warning("PositionRisk request failed, returning None")
            return None

        real_pos = {}
        mark_prices = {}
        for position in positions:
            amt = float(position.get("positionAmt", 0))
            symbol = position.get("symbol")
            raw_mp = position.get("markPrice")
            if symbol and raw_mp is not None:
                try:
                    mp = float(raw_mp)
                    if mp > 0:
                        mark_prices[symbol] = mp
                except (TypeError, ValueError):
                    pass
            if abs(amt) > 0 and symbol:
                pos_side = position.get("positionSide")
                if pos_side and pos_side in ("LONG", "SHORT"):
                    key = (symbol, pos_side)
                else:
                    key = symbol
                real_pos[key] = amt
        active_risk_list = [p for p in positions if abs(float(p.get("positionAmt", 0))) > 0]
        risk_map = {}
        symbol_counts = {}
        for p in active_risk_list:
            s = p.get("symbol")
            ps = p.get("positionSide")
            if s and ps in ("LONG", "SHORT"):
                risk_map[(s, ps)] = p
            if s:
                symbol_counts[s] = symbol_counts.get(s, 0) + 1
                if s not in risk_map:
                    risk_map[s] = p
        # 在双向持仓（Hedge Mode）下同一币种同时有 LONG 与 SHORT 时，移除单币种索引避免串仓
        for s, count in symbol_counts.items():
            if count > 1 and s in risk_map:
                risk_map.pop(s, None)
        # An empty successful response is authoritative too; clear the previous risk rows.
        setattr(client, "_latest_position_risk", active_risk_list)
        setattr(client, "_latest_position_risk_map", risk_map)
        if mark_prices:
            try:
                from app.services.market_price_service import MarketPriceService
                MarketPriceService.set_cached_prices(mark_prices)
            except Exception:
                pass

        return real_pos
    except Exception as exc:
        logger.error(f"Failed to fetch position risk: {exc}")
        return None


def fetch_klines(
    *,
    client,
    symbol: str,
    interval: str,
    start_time: int,
    limit: int = 1,
) -> List:
    """Fetch kline/candlestick data from Binance Futures."""
    endpoint = "/fapi/v1/klines"
    params = {
        "symbol": symbol,
        "interval": interval,
        "startTime": start_time,
        "limit": limit,
    }
    result = client.public_get(endpoint, params)
    return result or []


def fetch_exchange_info(*, client) -> dict:
    """Fetch exchange info from Binance Futures."""
    endpoint = "/fapi/v1/exchangeInfo"
    result = client.public_get(endpoint)
    return result or {}


def fetch_all_symbols(*, client, exchange_info: Optional[dict] = None) -> List[str]:
    """Fetch all USDT perpetual contract symbols."""
    info = exchange_info if exchange_info is not None else fetch_exchange_info(client=client)
    if not info or "symbols" not in info:
        return []

    symbols = []
    for s in info.get("symbols", []):
        if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") in ("USDT", "USDC"):
            symbol = s.get("symbol")
            if symbol:
                symbols.append(symbol)
    return symbols


def convert_asset_amount_to_usdt(
    *,
    client,
    asset: str,
    raw_amount: float,
    event_time_ms: int,
    apply_collateral_buffer: bool = False,
    price_cache: Optional[Dict[tuple[str, int], float]] = None,
    asset_index_map: Optional[Dict[str, Dict]] = None,
) -> tuple[float, float, float, Dict[str, Dict]]:
    """Convert a non-USDT asset amount to USDT using historical 1m klines (or assetIndex for stablecoins)."""
    normalized_asset = str(asset or "USDT").upper()
    index_map = asset_index_map
    if normalized_asset == "USDT" or raw_amount == 0.0:
        return raw_amount, 1.0, 1.0, index_map if index_map is not None else {}

    minute_start = (int(event_time_ms) // 60_000) * 60_000
    cache_key = (normalized_asset, minute_start)
    price = price_cache.get(cache_key) if price_cache is not None else None

    def _load_asset_index() -> Dict[str, Dict]:
        nonlocal index_map
        if index_map is None:
            raw_indexes = client.public_get("/fapi/v1/assetIndex") or []
            index_map = {
                str(item["symbol"]).upper(): item
                for item in raw_indexes
                if isinstance(item, dict) and item.get("symbol")
            }
        return index_map

    if price is None:
        if normalized_asset in ("USDC", "FDUSD", "BUSD", "TUSD"):
            idx_map = _load_asset_index()
            idx_item = idx_map.get(f"{normalized_asset}USD")
            if idx_item and idx_item.get("index"):
                price = float(idx_item["index"])
            else:
                price = 1.0
        else:
            klines = fetch_klines(
                client=client,
                symbol=f"{normalized_asset}USDT",
                interval="1m",
                start_time=minute_start,
                limit=1,
            )
            if klines and len(klines[0]) >= 5:
                price = float(klines[0][4])
            else:
                ticker = client.public_get("/fapi/v1/ticker/price", {"symbol": f"{normalized_asset}USDT"})
                if ticker and "price" in ticker:
                    price = float(ticker["price"])
                else:
                    idx_map = _load_asset_index()
                    idx_item = idx_map.get(f"{normalized_asset}USD")
                    if idx_item and idx_item.get("index"):
                        price = float(idx_item["index"])
                    else:
                        raise RuntimeError(
                            f"Unable to fetch USDT price for transfer asset {normalized_asset} at {event_time_ms}"
                        )
        if price <= 0:
            raise RuntimeError(
                f"Invalid USDT price {price} for transfer asset {normalized_asset} at {event_time_ms}"
            )
        if price_cache is not None:
            price_cache[cache_key] = price

    collateral_factor = 1.0
    if apply_collateral_buffer:
        idx_map = _load_asset_index()
        idx_item = idx_map.get(f"{normalized_asset}USD")
        if idx_item is not None:
            if raw_amount >= 0:
                collateral_factor = 1.0 - float(idx_item["bidBuffer"])
            else:
                collateral_factor = 1.0 + float(idx_item["askBuffer"])

    return raw_amount * price * collateral_factor, price, collateral_factor, index_map if index_map is not None else {}


def fetch_transfer_income_records(
    *,
    client,
    start_time: int,
    end_time: Optional[int] = None,
    sync_repo=None,
) -> list[TransferIncome]:
    """Fetch TRANSFER income records from Binance Futures."""
    if start_time is None:
        return []

    now_ms = int(time.time() * 1000)
    until = int(end_time if end_time is not None else now_ms)
    if start_time > until:
        return []

    records = fetch_income_history(
        client=client,
        since=int(start_time),
        until=until,
        income_type="TRANSFER",
    )
    if not records:
        return []

    if sync_repo is not None and hasattr(sync_repo, "save_income_facts"):
        try:
            sync_repo.save_income_facts(records)
        except Exception as exc:
            logger.warning(f"Failed to persist transfer income facts: {exc}")

    normalized: list[TransferIncome] = []
    seen = set()
    asset_index_map: Optional[Dict[str, Dict]] = None
    price_cache: Dict[tuple[str, int], float] = {}

    for record in records:
        income_type = str(record.get("incomeType") or "").upper()
        if income_type != "TRANSFER":
            continue

        try:
            event_time_ms = int(record.get("time"))
            raw_amount = float(record.get("income", 0.0))
        except (TypeError, ValueError):
            continue

        asset = str(record.get("asset") or "USDT").upper()
        tran_id = str(record.get("tranId") or "").strip()
        info = str(record.get("info") or "").strip()
        symbol = str(record.get("symbol") or "").strip().upper()
        source_uid = (
            f"TRANSFER:{tran_id}"
            if tran_id
            else f"TRANSFER:{event_time_ms}:{asset}:{raw_amount:.8f}:{symbol}:{info}"
        )
        if source_uid in seen:
            continue
        seen.add(source_uid)

        base_desc = f"Binance income {income_type}{f' ({info})' if info else ''}".strip()
        if asset == "USDT" or raw_amount == 0.0:
            amount = raw_amount
            description = base_desc
        else:
            amount, price, collateral_factor, loaded_index_map = convert_asset_amount_to_usdt(
                client=client,
                asset=asset,
                raw_amount=raw_amount,
                event_time_ms=event_time_ms,
                apply_collateral_buffer=True,
                price_cache=price_cache,
                asset_index_map=asset_index_map,
            )
            asset_index_map = loaded_index_map or asset_index_map
            description = (
                f"{base_desc} [raw={raw_amount:g} {asset} @ {price:.4f} * {collateral_factor:.4f} = {amount:.4f} USDT]"
            )

        normalized.append({
            "amount": amount,
            "event_time_ms": event_time_ms,
            "asset": asset,
            "income_type": income_type,
            "source_uid": source_uid,
            "description": description,
        })

    normalized.sort(key=lambda x: x["event_time_ms"])
    return normalized
