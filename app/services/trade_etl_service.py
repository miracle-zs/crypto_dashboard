from collections import deque
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timezone, timedelta
from typing import Dict, List, Optional

import pandas as pd

from app.logger import logger
from app.services.trade_api_gateway import convert_asset_amount_to_usdt
from app.services.trade_income_aggregation import summarize_income_records
from app.core.trade_position_utils import (
    build_open_position_output,
    consume_fifo_entries,
    position_to_trade_row,
    trim_entries_to_target_qty,
)
from app.core.trade_matching import match_orders_to_positions as match_orders_to_positions_core
from app.core.trade_dataframe_utils import merge_same_entry_positions
from app.services.trade_price_service import calc_utc_day_start

UTC8 = timezone(timedelta(hours=8))


def build_trades_dataframe(
    all_positions: List[Dict],
    open_price_cache: Dict[tuple[str, int], Optional[float]],
) -> pd.DataFrame:
    trades_data = []
    for idx, pos in enumerate(all_positions, 1):
        try:
            trades_data.append(
                position_to_trade_row(
                    pos=pos,
                    idx=idx,
                    open_price_cache=open_price_cache,
                    utc8=UTC8,
                    get_utc_day_start=calc_utc_day_start,
                )
            )
            if idx % 20 == 0:
                logger.info(f"Processed {idx}/{len(all_positions)} positions...")
        except Exception as e:
            logger.error(f"Parse position failed: {e}")
    return pd.DataFrame(trades_data)


def extract_symbol_closed_positions(
    processor,
    *,
    symbol: str,
    since: int,
    until: int,
    use_time_filter: bool = True,
    fee_totals_by_symbol: Optional[Dict[str, float]] = None,
    order_cursor: Optional[Dict] = None,
    trade_cursor: Optional[Dict] = None,
    cursor_overlap_minutes: int = 30,
    return_cursor_update: bool = False,
):
    started_at = time.perf_counter()
    worker_client = processor._create_worker_client()
    sync_repo = getattr(processor, "sync_repo", None)

    effective_since = int(since)
    cursor_times = []
    for cursor in (order_cursor, trade_cursor):
        if cursor and cursor.get("last_time_ms") is not None:
            cursor_times.append(int(cursor["last_time_ms"]))
    if cursor_times:
        overlap_ms = max(10, int(cursor_overlap_minutes)) * 60 * 1000
        effective_since = max(int(since), min(cursor_times) - overlap_ms)

    if use_time_filter:
        orders = processor.get_all_orders(
            symbol,
            limit=1000,
            start_time=effective_since,
            end_time=until,
            client=worker_client,
            fail_on_error=True,
        )
    else:
        orders = processor.get_all_orders(
            symbol,
            limit=1000,
            start_time=None,
            end_time=None,
            client=worker_client,
            fail_on_error=True,
        )

    trades = []
    if return_cursor_update:
        trades = processor.get_user_trades(
            symbol,
            limit=1000,
            start_time=effective_since if use_time_filter else None,
            end_time=until if use_time_filter else None,
            client=worker_client,
            fail_on_error=True,
        )

    cursor_update = {"orders": None, "trades": None}
    if orders:
        order_ids = [int(row["orderId"]) for row in orders if row.get("orderId") is not None]
        order_times = [int(row["updateTime"]) for row in orders if row.get("updateTime") is not None]
        cursor_update["orders"] = {
            "last_id": max(order_ids) if order_ids else None,
            "last_time_ms": max(order_times) if order_times else None,
        }
    if trades:
        trade_ids = [int(row["id"]) for row in trades if row.get("id") is not None]
        trade_times = [int(row["time"]) for row in trades if row.get("time") is not None]
        cursor_update["trades"] = {
            "last_id": max(trade_ids) if trade_ids else None,
            "last_time_ms": max(trade_times) if trade_times else None,
        }
        if sync_repo is not None and hasattr(sync_repo, "save_execution_facts"):
            try:
                sync_repo.save_execution_facts(trades)
            except Exception as exc:
                logger.warning(f"Failed to persist execution facts for {symbol}: {exc}")

    if not orders:
        result = ([], time.perf_counter() - started_at)
        return (*result, cursor_update) if return_cursor_update else result

    closed_order_ids: set[int] = set()
    for t in trades:
        oid = t.get("orderId")
        if oid is None:
            continue
        try:
            if abs(float(t.get("realizedPnl") or 0.0)) > 1e-8:
                closed_order_ids.add(int(oid))
        except (TypeError, ValueError):
            continue

    def _needs_prior_context(orders_list: List[Dict]) -> bool:
        long_net = 0.0
        short_net = 0.0
        both_net = 0.0
        has_trade_pnl_info = bool(trades)
        for o in sorted(orders_list, key=lambda x: x.get("updateTime", 0)):
            qty = float(o.get("executedQty", 0.0))
            if qty <= 0:
                continue
            ps = str(o.get("positionSide") or "BOTH").upper()
            side = str(o.get("side", "") or "").upper()
            is_close = bool(o.get("reduceOnly", False)) or bool(o.get("closePosition", False))
            oid_raw = o.get("orderId")
            try:
                order_realized_close = oid_raw is not None and int(oid_raw) in closed_order_ids
            except (TypeError, ValueError):
                order_realized_close = False

            if ps == "LONG":
                if side == "BUY":
                    long_net += qty
                elif side == "SELL":
                    long_net -= qty
                    if long_net < -0.0001:
                        return True
            elif ps == "SHORT":
                if side == "SELL":
                    short_net += qty
                elif side == "BUY":
                    short_net -= qty
                    if short_net < -0.0001:
                        return True
            elif ps == "BOTH":
                if side == "BUY":
                    if (is_close or order_realized_close) and both_net >= -0.0001:
                        return True
                    both_net += qty
                elif side == "SELL":
                    if (is_close or order_realized_close) and both_net <= 0.0001:
                        return True
                    both_net -= qty
                    if not has_trade_pnl_info and both_net < -0.0001:
                        return True
        return False

    if effective_since > since and _needs_prior_context(orders):
        earlier_orders = processor.get_all_orders(
            symbol,
            limit=1000,
            start_time=since,
            end_time=effective_since,
            client=worker_client,
            fail_on_error=True,
        )
        if return_cursor_update:
            earlier_trades = processor.get_user_trades(
                symbol,
                limit=1000,
                start_time=since,
                end_time=effective_since,
                client=worker_client,
                fail_on_error=True,
            )
            if earlier_trades:
                seen_trade_ids = {t.get("id") for t in trades if t.get("id") is not None}
                extra_trades = []
                for t in earlier_trades:
                    tid = t.get("id")
                    if tid is None or tid not in seen_trade_ids:
                        if tid is not None:
                            seen_trade_ids.add(tid)
                        extra_trades.append(t)
                if extra_trades:
                    trades = extra_trades + trades
                    if sync_repo is not None and hasattr(sync_repo, "save_execution_facts"):
                        try:
                            sync_repo.save_execution_facts(extra_trades)
                        except Exception as exc:
                            logger.warning(f"Failed to persist earlier execution facts for {symbol}: {exc}")
        if earlier_orders:
            seen_ids = set()
            combined = []
            for o in earlier_orders + orders:
                oid = o.get("orderId")
                if oid is not None:
                    if oid not in seen_ids:
                        seen_ids.add(oid)
                        combined.append(o)
                else:
                    combined.append(o)
            orders = combined

    filled_orders = [
        order
        for order in orders
        if float(order["executedQty"]) > 0
    ]
    if len(filled_orders) < 1:
        result = ([], time.perf_counter() - started_at)
        return (*result, cursor_update) if return_cursor_update else result
    filled_orders.sort(key=lambda item: item["updateTime"])

    order_fees = {}
    fee_price_cache: Dict[tuple[str, int], float] = {}
    fee_asset_index_map: Optional[Dict[str, Dict]] = None
    fee_client = worker_client or getattr(processor, "client", None)
    if trades:
        for t in trades:
            oid = t.get("orderId")
            comm = t.get("commission")
            if oid is not None and comm is not None:
                try:
                    raw_comm = float(comm)
                except (TypeError, ValueError):
                    continue
                comm_asset = str(t.get("commissionAsset") or "USDT").upper()
                if comm_asset != "USDT" and raw_comm != 0.0:
                    if fee_client is None:
                        raise RuntimeError(f"Missing API client to convert {comm_asset} commission for {symbol}")
                    converted_comm, _, _, loaded_map = convert_asset_amount_to_usdt(
                        client=fee_client,
                        asset=comm_asset,
                        raw_amount=raw_comm,
                        event_time_ms=int(t.get("time") or until),
                        apply_collateral_buffer=False,
                        price_cache=fee_price_cache,
                        asset_index_map=fee_asset_index_map,
                    )
                    fee_asset_index_map = loaded_map or fee_asset_index_map
                else:
                    converted_comm = raw_comm
                # Normalize Binance userTrades commission (+fee / -rebate) to signed income convention (-fee / +rebate)
                order_fees[int(oid)] = order_fees.get(int(oid), 0.0) - converted_comm
    elif sync_repo is not None and hasattr(sync_repo, "get_execution_facts"):
        try:
            facts = sync_repo.get_execution_facts(symbol=symbol, since_ms=effective_since, until_ms=until)
            for f in facts:
                oid = f.get("order_id")
                comm = f.get("commission")
                if oid is not None and comm is not None:
                    try:
                        raw_comm = float(comm)
                    except (TypeError, ValueError):
                        continue
                    comm_asset = str(f.get("commission_asset") or "USDT").upper()
                    if comm_asset != "USDT" and raw_comm != 0.0:
                        if fee_client is None:
                            raise RuntimeError(f"Missing API client to convert {comm_asset} commission for {symbol}")
                        converted_comm, _, _, loaded_map = convert_asset_amount_to_usdt(
                            client=fee_client,
                            asset=comm_asset,
                            raw_amount=raw_comm,
                            event_time_ms=int(f.get("time_ms") or until),
                            apply_collateral_buffer=False,
                            price_cache=fee_price_cache,
                            asset_index_map=fee_asset_index_map,
                        )
                        fee_asset_index_map = loaded_map or fee_asset_index_map
                    else:
                        converted_comm = raw_comm
                    order_fees[int(oid)] = order_fees.get(int(oid), 0.0) - converted_comm
        except Exception as exc:
            logger.debug(f"Failed to load execution facts for {symbol}: {exc}")

    if order_fees:
        fees_map = order_fees
    elif fee_totals_by_symbol is not None:
        symbol_total_fees = fee_totals_by_symbol.get(symbol, 0.0)
        fees_map = {0: symbol_total_fees} if symbol_total_fees != 0 else {}
    else:
        fees_map = processor.get_fees_for_symbol(symbol, since, until, client=worker_client)

    initial_lots = []
    if sync_repo is not None and hasattr(sync_repo, "get_open_lots"):
        try:
            initial_lots = sync_repo.get_open_lots(symbol=symbol)
        except Exception as exc:
            logger.debug(f"Failed to load open lots for {symbol}: {exc}")

    active_order_cursor = order_cursor
    if active_order_cursor is None and sync_repo is not None and hasattr(sync_repo, "get_sync_cursor"):
        try:
            active_order_cursor = sync_repo.get_sync_cursor("orders", symbol)
        except Exception:
            active_order_cursor = None

    orders_for_matching = filled_orders
    should_save_open_lots = True
    if initial_lots and filled_orders:
        earliest_order_time = min(int(o.get("updateTime", 0)) for o in filled_orders)
        earliest_lot_time = min(int(l.get("time_ms", 0)) for l in initial_lots)
        if earliest_lot_time >= earliest_order_time:
            # All persisted open_lots fall inside the current fetched window; rebuild cleanly from orders.
            initial_lots = []
        elif any(int(l.get("time_ms", 0)) >= earliest_order_time for l in initial_lots):
            logger.info(
                f"[{symbol}] 订单起始时间 ({earliest_order_time}) 早于或重叠已存 open_lots，"
                "基于历史订单流重新撮合构建"
            )
            initial_lots = [l for l in initial_lots if int(l.get("time_ms", 0)) < earliest_order_time]

        if initial_lots and active_order_cursor and active_order_cursor.get("last_time_ms") is not None:
            cursor_time_ms = int(active_order_cursor["last_time_ms"])
            cursor_order_id = active_order_cursor.get("last_id")

            def _is_after_order_cursor(order_row: Dict) -> bool:
                order_time = int(order_row.get("updateTime", 0))
                if order_time > cursor_time_ms:
                    return True
                if order_time < cursor_time_ms:
                    return False
                if cursor_order_id is not None and order_row.get("orderId") is not None:
                    return int(order_row["orderId"]) > int(cursor_order_id)
                return False

            # Avoid double-consuming persisted open_lots with orders already processed up to cursor.
            # Also deduct prior open-lot quantities when a partially filled order crosses the cursor
            # with a higher cumulative executedQty.
            prior_lot_qty_by_oid: Dict[int, float] = {}
            for lot in initial_lots:
                raw_lot_oid = lot.get("order_id")
                if raw_lot_oid is None:
                    continue
                try:
                    lot_oid = int(raw_lot_oid)
                except (TypeError, ValueError):
                    continue
                lot_qty = float(lot.get("qty", lot.get("remaining_qty", 0.0)))
                if lot_qty > 0:
                    prior_lot_qty_by_oid[lot_oid] = prior_lot_qty_by_oid.get(lot_oid, 0.0) + lot_qty

            adjusted_orders = []
            for o in filled_orders:
                if not _is_after_order_cursor(o):
                    continue
                raw_oid = o.get("orderId")
                try:
                    oid = int(raw_oid) if raw_oid is not None else None
                except (TypeError, ValueError):
                    oid = None
                if oid is not None and oid in prior_lot_qty_by_oid:
                    cum_qty = float(o["executedQty"])
                    prev_qty = prior_lot_qty_by_oid[oid]
                    delta_qty = cum_qty - prev_qty
                    if delta_qty <= 1e-9:
                        continue
                    logger.info(
                        f"[{symbol}] 部分成交订单跨游标去重: order_id={oid}, "
                        f"cumulative={cum_qty}, prior_lot={prev_qty}, delta={delta_qty}"
                    )
                    if oid in fees_map and cum_qty > 0:
                        fees_map[oid] = float(fees_map[oid]) * (delta_qty / cum_qty)
                    adjusted_orders.append({**o, "executedQty": str(delta_qty)})
                else:
                    adjusted_orders.append(o)
            orders_for_matching = adjusted_orders
        elif initial_lots and not return_cursor_update:
            # Validation/full run over a partial history window without cursor advance must not mutate open_lots.
            should_save_open_lots = False

    match_fn = getattr(processor, "match_orders_to_positions", match_orders_to_positions_core)
    try:
        matching_res = match_fn(
            orders_for_matching,
            symbol,
            fees_map,
            presorted=True,
            initial_open_lots=initial_lots,
            return_open_lots=True,
        )
    except TypeError:
        matching_res = match_fn(
            orders_for_matching,
            symbol,
            fees_map,
            presorted=True,
        )

    if isinstance(matching_res, tuple) and len(matching_res) == 2:
        positions, updated_lots = matching_res
        if should_save_open_lots and sync_repo is not None and hasattr(sync_repo, "save_open_lots"):
            try:
                sync_repo.save_open_lots(symbol=symbol, lots=updated_lots)
            except Exception as exc:
                logger.warning(f"Failed to save open lots for {symbol}: {exc}")
    else:
        positions = matching_res

    if cursor_times:
        min_cursor = min(cursor_times)
        overlap_ms = max(10, int(cursor_overlap_minutes)) * 60 * 1000
        cutoff_ms = min_cursor - overlap_ms
        positions = [p for p in positions if p.get("exit_time", 0) >= cutoff_ms]

    result = (positions, time.perf_counter() - started_at)
    return (*result, cursor_update) if return_cursor_update else result


def _prefetch_fee_totals(
    processor,
    *,
    since: int,
    until: int,
    prefetched_fee_totals: Optional[Dict[str, float]],
) -> Dict[str, float]:
    fee_prefetch_started = time.perf_counter()
    fee_totals_by_symbol = (
        prefetched_fee_totals
        if prefetched_fee_totals is not None
        else processor.get_fee_totals_by_symbol(since=since, until=until)
    )
    fee_prefetch_elapsed = time.perf_counter() - fee_prefetch_started
    logger.info(f"Income fee cache: symbols={len(fee_totals_by_symbol)}, elapsed={fee_prefetch_elapsed:.2f}s")
    return fee_totals_by_symbol


def _log_closed_etl_stats(
    *,
    success_count: int,
    failure_count: int,
    worker_count: int,
    symbol_timings: List[tuple[str, float, int]],
):
    if symbol_timings:
        slowest = sorted(symbol_timings, key=lambda item: item[1], reverse=True)[:5]
        slowest_str = ", ".join(f"{symbol}:{elapsed:.2f}s/{count}" for symbol, elapsed, count in slowest)
        logger.info(
            f"Closed ETL stats: success={success_count}, failed={failure_count}, "
            f"workers={worker_count}, slowest=[{slowest_str}]"
        )
    else:
        logger.info(f"Closed ETL stats: success={success_count}, failed={failure_count}, workers={worker_count}")


def _collect_positions_for_symbols(
    processor,
    *,
    symbols: List[str],
    since: int,
    until: int,
    use_time_filter: bool,
    symbol_since_map: Optional[Dict[str, int]],
    symbol_until_map: Optional[Dict[str, int]],
    fee_totals_by_symbol: Dict[str, float],
    worker_count: int,
    order_cursors: Optional[Dict[str, Dict]] = None,
    trade_cursors: Optional[Dict[str, Dict]] = None,
    cursor_overlap_minutes: int = 30,
    return_cursor_updates: bool = False,
):
    all_positions: List[Dict] = []
    success_count = 0
    failure_count = 0
    symbol_timings: List[tuple[str, float, int]] = []
    success_symbols: List[str] = []
    failure_symbols: Dict[str, str] = {}
    cursor_updates: Dict[str, Dict] = {}

    def _extract(symbol: str, symbol_since: int, symbol_until: int):
        kwargs = {
            "symbol": symbol,
            "since": symbol_since,
            "until": symbol_until,
            "use_time_filter": use_time_filter,
            "fee_totals_by_symbol": fee_totals_by_symbol,
        }
        if return_cursor_updates:
            kwargs.update(
                {
                    "order_cursor": (order_cursors or {}).get(symbol),
                    "trade_cursor": (trade_cursors or {}).get(symbol),
                    "cursor_overlap_minutes": cursor_overlap_minutes,
                    "return_cursor_update": True,
                }
            )
        extract_symbol_fn = getattr(processor, "_extract_symbol_closed_positions", None)
        if extract_symbol_fn is not None:
            return extract_symbol_fn(**kwargs)
        return extract_symbol_closed_positions(processor, **kwargs)

    def _unpack(result):
        if return_cursor_updates:
            positions, elapsed, cursor_update = result
            return positions, elapsed, cursor_update
        positions, elapsed = result
        return positions, elapsed, None

    if worker_count == 1:
        for idx, symbol in enumerate(symbols, 1):
            logger.info(f"[{idx}/{len(symbols)}] Processing {symbol}...")
            try:
                symbol_since = symbol_since_map.get(symbol, since) if symbol_since_map else since
                symbol_until = symbol_until_map.get(symbol, until) if symbol_until_map else until
                positions, elapsed, cursor_update = _unpack(
                    _extract(symbol, symbol_since, symbol_until)
                )
                if cursor_update:
                    cursor_updates[symbol] = cursor_update
                symbol_timings.append((symbol, elapsed, len(positions)))
                success_count += 1
                success_symbols.append(symbol)
                if positions:
                    all_positions.extend(positions)
                    logger.debug(f"Found {len(positions)} closed positions for {symbol}")
            except Exception as exc:
                failure_count += 1
                failure_symbols[symbol] = str(exc)
                logger.error(f"Processing {symbol} failed: {exc}")
    else:
        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            future_map = {
                executor.submit(
                    _extract,
                    symbol,
                    symbol_since_map.get(symbol, since) if symbol_since_map else since,
                    symbol_until_map.get(symbol, until) if symbol_until_map else until,
                ): symbol
                for symbol in symbols
            }

            for idx, future in enumerate(as_completed(future_map), 1):
                symbol = future_map[future]
                try:
                    positions, elapsed, cursor_update = _unpack(future.result())
                    if cursor_update:
                        cursor_updates[symbol] = cursor_update
                    symbol_timings.append((symbol, elapsed, len(positions)))
                    success_count += 1
                    success_symbols.append(symbol)
                    if positions:
                        all_positions.extend(positions)
                        logger.debug(f"Found {len(positions)} closed positions for {symbol}")
                    logger.info(f"[{idx}/{len(symbols)}] Processed {symbol}")
                except Exception as exc:
                    failure_count += 1
                    failure_symbols[symbol] = str(exc)
                    logger.error(f"[{idx}/{len(symbols)}] Processing {symbol} failed: {exc}")

    return (
        all_positions,
        success_symbols,
        failure_symbols,
        success_count,
        failure_count,
        symbol_timings,
        cursor_updates,
    )


def _prefetch_open_prices(
    processor,
    *,
    all_positions: List[Dict],
) -> tuple[Dict[tuple[str, int], Optional[float]], float]:
    price_prefetch_started = time.perf_counter()
    day_start_fn = getattr(processor, "get_utc_day_start", calc_utc_day_start)
    price_keys = sorted({(pos["symbol"], day_start_fn(pos["entry_time"])) for pos in all_positions})
    open_price_cache: Dict[tuple[str, int], Optional[float]] = {}
    price_timings: List[tuple[str, float, bool]] = []
    daily_kline_repo = getattr(processor, "daily_kline_repo", None)
    if daily_kline_repo is not None and price_keys:
        symbols = sorted({symbol for symbol, _day_start in price_keys})
        local_view = daily_kline_repo.load(
            symbols,
            since_open_time=min(day_start for _symbol, day_start in price_keys),
        )
        for symbol, day_start_ms in price_keys:
            row = next(
                (
                    item
                    for item in local_view.get(symbol, [])
                    if int(item.get("open_time", -1)) == int(day_start_ms)
                ),
                None,
            )
            if row is not None:
                try:
                    open_price_cache[(symbol, day_start_ms)] = float(row["open"])
                except (KeyError, TypeError, ValueError):
                    pass

    missing_price_keys = [key for key in price_keys if key not in open_price_cache]
    price_worker_count = processor._resolve_workers(
        len(missing_price_keys),
        max_workers=processor.max_price_workers,
    )

    if price_worker_count == 1:
        for symbol, day_start_ms in missing_price_keys:
            fetched_symbol, fetched_day_start, price, elapsed = processor._fetch_open_price_for_key(
                symbol=symbol,
                utc_day_start_ms=day_start_ms,
            )
            open_price_cache[(fetched_symbol, fetched_day_start)] = price
            price_timings.append((fetched_symbol, elapsed, price is not None))
    elif price_worker_count > 1:
        with ThreadPoolExecutor(max_workers=price_worker_count) as executor:
            future_map = {
                executor.submit(processor._fetch_open_price_for_key, symbol, day_start_ms): (symbol, day_start_ms)
                for symbol, day_start_ms in missing_price_keys
            }
            for future in as_completed(future_map):
                symbol, day_start_ms = future_map[future]
                try:
                    fetched_symbol, fetched_day_start, price, elapsed = future.result()
                    open_price_cache[(fetched_symbol, fetched_day_start)] = price
                    price_timings.append((fetched_symbol, elapsed, price is not None))
                except Exception:
                    open_price_cache[(symbol, day_start_ms)] = None
                    price_timings.append((symbol, 0.0, False))

    price_prefetch_elapsed = time.perf_counter() - price_prefetch_started
    if price_keys:
        hit_count = sum(1 for _symbol, _elapsed, ok in price_timings if ok)
        slowest_price = sorted(price_timings, key=lambda item: item[1], reverse=True)[:5]
        slowest_price_str = ", ".join(f"{symbol}:{elapsed:.2f}s" for symbol, elapsed, _ok in slowest_price)
        logger.info(
            f"Open price cache: keys={len(price_keys)}, local_hits={len(price_keys) - len(missing_price_keys)}, "
            f"rest_hits={hit_count}, workers={price_worker_count}, "
            f"elapsed={price_prefetch_elapsed:.2f}s, slowest=[{slowest_price_str}]"
        )

    return open_price_cache, price_prefetch_elapsed


def analyze_orders(
    processor,
    *,
    since: int,
    until: int,
    traded_symbols: Optional[List[str]] = None,
    use_time_filter: bool = True,
    symbol_since_map: Optional[Dict[str, int]] = None,
    symbol_until_map: Optional[Dict[str, int]] = None,
    prefetched_fee_totals: Optional[Dict[str, float]] = None,
    return_symbol_status: bool = False,
    order_cursors: Optional[Dict[str, Dict]] = None,
    trade_cursors: Optional[Dict[str, Dict]] = None,
    cursor_overlap_minutes: int = 30,
    return_cursor_updates: bool = False,
):
    local_prefetched_fee_totals = prefetched_fee_totals
    if traded_symbols is None:
        income_records = processor._fetch_income_history(since=since, until=until)
        traded_symbols, local_prefetched_fee_totals = summarize_income_records(
            income_records,
            extra_loss_income_types=getattr(processor, "extra_loss_income_types", None),
        )
        logger.info(f"Income prefetch: records={len(income_records)}, symbols={len(traded_symbols)}")

    if not traded_symbols:
        logger.warning("No trading history found in the specified period")
        empty_df = pd.DataFrame()
        if return_symbol_status:
            if return_cursor_updates:
                return empty_df, [], {}, {}
            return empty_df, [], {}
        return empty_df

    symbols = sorted(set(traded_symbols))
    logger.info(f"Analyzing {len(symbols)} symbols...")

    worker_count = processor._resolve_workers(len(symbols))
    logger.info(f"ETL worker count: {worker_count}")
    fee_totals_by_symbol = _prefetch_fee_totals(
        processor,
        since=since,
        until=until,
        prefetched_fee_totals=local_prefetched_fee_totals,
    )
    (
        all_positions,
        success_symbols,
        failure_symbols,
        success_count,
        failure_count,
        symbol_timings,
        cursor_updates,
    ) = _collect_positions_for_symbols(
        processor,
        symbols=symbols,
        since=since,
        until=until,
        use_time_filter=use_time_filter,
        symbol_since_map=symbol_since_map,
        symbol_until_map=symbol_until_map,
        fee_totals_by_symbol=fee_totals_by_symbol,
        worker_count=worker_count,
        order_cursors=order_cursors,
        trade_cursors=trade_cursors,
        cursor_overlap_minutes=cursor_overlap_minutes,
        return_cursor_updates=return_cursor_updates,
    )
    _log_closed_etl_stats(
        success_count=success_count,
        failure_count=failure_count,
        worker_count=worker_count,
        symbol_timings=symbol_timings,
    )

    logger.info(f"Found {len(all_positions)} closed positions total")

    if not all_positions:
        logger.warning("No closed positions found")
        empty_df = pd.DataFrame()
        if return_symbol_status:
            if return_cursor_updates:
                return empty_df, success_symbols, failure_symbols, cursor_updates
            return empty_df, success_symbols, failure_symbols
        return empty_df

    open_price_cache, price_prefetch_elapsed = _prefetch_open_prices(processor, all_positions=all_positions)

    transform_started = time.perf_counter()
    if hasattr(processor, "_build_trades_dataframe"):
        df = processor._build_trades_dataframe(all_positions=all_positions, open_price_cache=open_price_cache)
    else:
        df = build_trades_dataframe(all_positions=all_positions, open_price_cache=open_price_cache)
    df = df.sort_values("Entry_Time", ascending=True)

    logger.info(f"Successfully parsed {len(df)} positions")
    logger.info("Post-processing: Merging positions with same entry time...")
    merge_fn = getattr(processor, "merge_same_entry_positions", merge_same_entry_positions)
    df = merge_fn(df)
    logger.info(f"After merging: {len(df)} positions")
    transform_elapsed = time.perf_counter() - transform_started
    logger.info(
        f"Closed ETL transform stats: prefetch={price_prefetch_elapsed:.2f}s, transform={transform_elapsed:.2f}s"
    )

    if return_symbol_status:
        if return_cursor_updates:
            return df, success_symbols, failure_symbols, cursor_updates
        return df, success_symbols, failure_symbols
    return df


def _build_incomplete_open_position(
    processor,
    *,
    symbol: str,
    real_net_qty: float,
) -> List[Dict]:
    base = symbol[:-4] if symbol.endswith("USDT") else symbol
    side_str = "LONG" if real_net_qty > 0 else "SHORT"
    entry_price = None
    raw_risk = getattr(processor, "_latest_position_risk_map", {})
    risk_info = raw_risk.get((symbol, side_str)) or raw_risk.get(symbol)
    if risk_info:
        try:
            candidate_price = float(risk_info.get("entryPrice"))
            entry_price = candidate_price if candidate_price > 0 else None
        except (ValueError, TypeError):
            pass
    entry_amount = entry_price * abs(real_net_qty) if entry_price is not None else None
    return [
        {
            "date": None,
            "symbol": base,
            "side": side_str,
            "entry_time": None,
            "entry_price": entry_price,
            "qty": abs(real_net_qty),
            "entry_amount": entry_amount,
            "order_id": 0,
            "is_incomplete": True,
        }
    ]


def extract_open_positions_for_symbol(
    processor,
    *,
    symbol: str,
    real_net_qty: float,
    since: int,
    until: int,
) -> tuple[List[Dict], float]:
    started_at = time.perf_counter()
    worker_client = processor._create_worker_client()
    orders = processor.get_all_orders(
        symbol,
        limit=1000,
        start_time=since,
        end_time=until,
        client=worker_client,
        fail_on_error=True,
    )
    if not orders:
        if abs(real_net_qty) > 0.0001:
            return _build_incomplete_open_position(
                processor,
                symbol=symbol,
                real_net_qty=real_net_qty,
            ), time.perf_counter() - started_at

        return [], time.perf_counter() - started_at

    filled_orders = [order for order in orders if float(order["executedQty"]) > 0 and order["updateTime"] >= since]
    long_entries = []
    short_entries = []
    one_way_entries = deque()

    for order in sorted(filled_orders, key=lambda item: item["updateTime"]):
        side = order["side"]
        position_side = order["positionSide"]
        qty = float(order["executedQty"])
        price = float(order["avgPrice"])
        order_time = order["updateTime"]
        order_id = order["orderId"]

        if position_side == "BOTH":
            incoming_side = "LONG" if side == "BUY" else "SHORT"
            closing_side = "SHORT" if incoming_side == "LONG" else "LONG"
            remaining = qty
            while remaining > 0 and one_way_entries and one_way_entries[0]["side"] == closing_side:
                entry = one_way_entries[0]
                close_qty = min(remaining, entry["qty"])
                entry["qty"] -= close_qty
                remaining -= close_qty
                if entry["qty"] <= 0.0001:
                    one_way_entries.popleft()
            if remaining > 0:
                one_way_entries.append(
                    {
                        "side": incoming_side,
                        "price": price,
                        "qty": remaining,
                        "time": order_time,
                        "order_id": order_id,
                    }
                )
            continue

        if position_side == "LONG" and side == "BUY":
            long_entries.append({"price": price, "qty": qty, "time": order_time, "order_id": order_id})
        elif position_side == "LONG" and side == "SELL":
            consume_fifo_entries(long_entries, qty)

        if position_side == "SHORT" and side == "SELL":
            short_entries.append({"price": price, "qty": qty, "time": order_time, "order_id": order_id})
        elif position_side == "SHORT" and side == "BUY":
            consume_fifo_entries(short_entries, qty)

    final_entries = []
    if real_net_qty > 0:
        if one_way_entries:
            long_entries = sorted(
                long_entries + [entry for entry in one_way_entries if entry["side"] == "LONG"],
                key=lambda item: item["time"],
            )
        calculated_qty = sum(entry["qty"] for entry in long_entries)
        if abs(calculated_qty - real_net_qty) > 0.0001:
            logger.warning(f"{symbol} Qty Mismatch: Real={real_net_qty}, Calc={calculated_qty}. Adjusting to Real.")
            if calculated_qty > real_net_qty:
                trim_entries_to_target_qty(long_entries, real_net_qty)
        final_entries = long_entries
    elif real_net_qty < 0:
        if one_way_entries:
            short_entries = sorted(
                short_entries + [entry for entry in one_way_entries if entry["side"] == "SHORT"],
                key=lambda item: item["time"],
            )
        abs_real_qty = abs(real_net_qty)
        calculated_qty = sum(entry["qty"] for entry in short_entries)
        if abs(calculated_qty - abs_real_qty) > 0.0001:
            logger.warning(f"{symbol} Qty Mismatch: Real={real_net_qty}, Calc=-{calculated_qty}. Adjusting to Real.")
            if calculated_qty > abs_real_qty:
                trim_entries_to_target_qty(short_entries, abs_real_qty)
        final_entries = short_entries

    side_str = "LONG" if real_net_qty > 0 else "SHORT"
    tz = getattr(processor, "UTC8", UTC8)
    output = build_open_position_output(symbol, side_str, final_entries, utc8=tz)
    missing_qty = abs(real_net_qty) - sum(item["qty"] for item in output)
    if output and missing_qty > 0.0001:
        output.append({
            "date": None,
            "symbol": symbol[:-4] if symbol.endswith("USDT") else symbol,
            "side": side_str,
            "entry_time": None,
            "entry_price": None,
            "qty": missing_qty,
            "entry_amount": None,
            "order_id": 0,
            "is_incomplete": True,
        })
    if not output and abs(real_net_qty) > 0.0001:
        output = _build_incomplete_open_position(
            processor,
            symbol=symbol,
            real_net_qty=real_net_qty,
        )
    return output, time.perf_counter() - started_at



def get_open_positions(
    processor,
    *,
    since: int,
    until: int,
    traded_symbols: Optional[List[str]] = None,
) -> Optional[List[Dict]]:
    real_positions_map = processor.get_real_positions()
    if real_positions_map is None:
        logger.warning("Skip open positions refresh because PositionRisk failed")
        return None

    # Support both string keys (e.g. 'BTCUSDT') and tuple keys (e.g. ('BTCUSDT', 'LONG'))
    active_items = []
    for key, amt in real_positions_map.items():
        if abs(amt) > 0:
            sym = key[0] if isinstance(key, tuple) else key
            active_items.append((sym, amt))

    known_syms = {item[0] for item in active_items}
    for sym in (traded_symbols or []):
        if sym not in known_syms:
            amt = real_positions_map.get(sym, 0.0)
            if abs(amt) > 0:
                active_items.append((sym, amt))
                known_syms.add(sym)

    if not active_items:
        return []

    active_items.sort(key=lambda x: x[0])

    open_positions_workers = getattr(
        processor,
        "max_open_positions_workers",
        getattr(processor, "max_etl_workers", 1),
    )
    worker_count = processor._resolve_workers(len(active_items), max_workers=open_positions_workers)
    open_positions: List[Dict] = []
    success_count = 0
    failure_count = 0
    symbol_timings: List[tuple[str, float, int]] = []

    extract_open_fn = getattr(processor, "_extract_open_positions_for_symbol", None)
    if extract_open_fn is None:
        extract_open_fn = lambda symbol, real_net_qty, since, until: extract_open_positions_for_symbol(
            processor,
            symbol=symbol,
            real_net_qty=real_net_qty,
            since=since,
            until=until,
        )

    if worker_count == 1:
        for symbol, amt in active_items:
            try:
                positions, elapsed = extract_open_fn(
                    symbol=symbol,
                    real_net_qty=amt,
                    since=since,
                    until=until,
                )
                symbol_timings.append((symbol, elapsed, len(positions)))
                success_count += 1
                open_positions.extend(positions)
            except Exception as exc:
                failure_count += 1
                logger.error(f"Failed to extract open positions for {symbol}: {exc}")
        if symbol_timings:
            slowest = sorted(symbol_timings, key=lambda item: item[1], reverse=True)[:5]
            slowest_str = ", ".join(f"{symbol}:{elapsed:.2f}s/{count}" for symbol, elapsed, count in slowest)
            logger.info(
                f"Open ETL stats: success={success_count}, failed={failure_count}, "
                f"workers={worker_count}, slowest=[{slowest_str}]"
            )
        return None if failure_count else open_positions

    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        future_map = {
            executor.submit(
                extract_open_fn,
                symbol=symbol,
                real_net_qty=amt,
                since=since,
                until=until,
            ): symbol
            for symbol, amt in active_items
        }
        for future in as_completed(future_map):
            symbol = future_map[future]
            try:
                positions, elapsed = future.result()
                symbol_timings.append((symbol, elapsed, len(positions)))
                success_count += 1
                open_positions.extend(positions)
            except Exception as exc:
                failure_count += 1
                logger.error(f"Failed to extract open positions for {symbol}: {exc}")

    if symbol_timings:
        slowest = sorted(symbol_timings, key=lambda item: item[1], reverse=True)[:5]
        slowest_str = ", ".join(f"{symbol}:{elapsed:.2f}s/{count}" for symbol, elapsed, count in slowest)
        logger.info(
            f"Open ETL stats: success={success_count}, failed={failure_count}, "
            f"workers={worker_count}, slowest=[{slowest_str}]"
        )
    return None if failure_count else open_positions
