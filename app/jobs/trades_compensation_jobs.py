from contextlib import nullcontext
from datetime import datetime, timedelta
import time
from zoneinfo import ZoneInfo

from app.binance_client import BinanceFuturesRestClient
from app.core.job_runtime import JobCategory, try_enter_slot
from app.logger import logger

UTC8 = ZoneInfo("Asia/Shanghai")


def _filter_supported_symbols(scheduler, symbols: list[str]) -> tuple[list[str], list[str]]:
    if not symbols:
        return [], []
    try:
        supported = {str(item or "").upper() for item in (scheduler.processor.get_all_symbols() or []) if item}
    except Exception as exc:
        logger.warning(f"拉取交易对列表失败，跳过补偿symbol过滤: {exc}")
        return symbols, []

    filtered = [symbol for symbol in symbols if symbol in supported]
    dropped = [symbol for symbol in symbols if symbol not in supported]
    return filtered, dropped


def request_trades_compensation_job(
    scheduler,
    symbols: list[str],
    *,
    reason: str = "open_positions_change",
    symbol_since_ms: dict[str, int] | None = None,
):
    if not scheduler.enable_triggered_trades_compensation:
        return
    normalized = sorted({scheduler._normalize_futures_symbol(symbol) for symbol in symbols if symbol})
    if not normalized:
        return

    normalized_since_map = {}
    if symbol_since_ms:
        for raw_symbol, raw_since in symbol_since_ms.items():
            if not raw_symbol or raw_since is None:
                continue
            symbol = scheduler._normalize_futures_symbol(raw_symbol)
            previous = normalized_since_map.get(symbol)
            normalized_since_map[symbol] = int(raw_since) if previous is None else min(int(raw_since), previous)

    lock = getattr(scheduler, "_compensation_lock", None) or nullcontext()
    with lock:
        for symbol in normalized:
            fallback_since = int(datetime.now(UTC8).timestamp() * 1000) - int(
                scheduler.trades_compensation_lookback_minutes
            ) * 60 * 1000
            requested_since = int(normalized_since_map[symbol]) if symbol in normalized_since_map else fallback_since
            previous = scheduler._pending_compensation_since_ms.get(symbol)
            scheduler._pending_compensation_since_ms[symbol] = (
                requested_since if previous is None else min(previous, requested_since)
            )

    scheduler.scheduler.add_job(
        func=scheduler._run_pending_trades_compensation,
        trigger="date",
        id="sync_trades_compensation_pending",
        replace_existing=True,
    )
    logger.info(
        "已安排触发式补偿同步: "
        f"symbols={len(normalized)}, reason={reason}, pending_total={len(scheduler._pending_compensation_since_ms)}"
    )


def _restore_pending_compensation(
    scheduler, symbol_since_ms: dict[str, int] | None, delay_seconds: float = 15.0
):
    if not symbol_since_ms:
        return
    lock = getattr(scheduler, "_compensation_lock", None) or nullcontext()
    with lock:
        for sym, since_val in symbol_since_ms.items():
            prev = scheduler._pending_compensation_since_ms.get(sym)
            scheduler._pending_compensation_since_ms[sym] = (
                since_val if prev is None else min(prev, since_val)
            )
    try:
        run_date = datetime.now(UTC8) + timedelta(seconds=delay_seconds)
        scheduler.scheduler.add_job(
            func=scheduler._run_pending_trades_compensation,
            trigger="date",
            run_date=run_date,
            id="sync_trades_compensation_pending",
            replace_existing=True,
        )
    except Exception as exc:
        logger.warning(f"重新安排待补偿任务失败: {exc}")


def run_pending_trades_compensation_job(scheduler):
    lock = getattr(scheduler, "_compensation_lock", None) or nullcontext()
    with lock:
        symbols = sorted(scheduler._pending_compensation_since_ms.keys())
        if not symbols:
            return True
        symbol_since_ms = dict(scheduler._pending_compensation_since_ms)
        scheduler._pending_compensation_since_ms.clear()
    return scheduler.sync_trades_compensation(symbols=symbols, reason="triggered", symbol_since_ms=symbol_since_ms)


def sync_trades_compensation_job(
    scheduler,
    *,
    symbols: list[str],
    reason: str = "triggered",
    symbol_since_ms: dict[str, int] | None = None,
):
    if not scheduler.processor:
        logger.warning("无法执行交易补偿同步: API密钥未配置")
        return True
    if scheduler._is_api_cooldown_active(source="交易补偿同步"):
        if symbol_since_ms:
            cooldown_remaining = BinanceFuturesRestClient.cooldown_remaining_seconds()
            delay = max(cooldown_remaining + 2, 10.0)
            _restore_pending_compensation(scheduler, symbol_since_ms, delay_seconds=delay)
        return False
    if not try_enter_slot(scheduler, source="交易补偿同步", category=JobCategory.HEAVY):
        if symbol_since_ms:
            _restore_pending_compensation(scheduler, symbol_since_ms, delay_seconds=15.0)
        return False

    started_at = time.perf_counter()
    since = 0
    until = 0
    success_symbols = []
    failure_symbols = {}
    try:
        filtered_symbols, dropped_symbols = _filter_supported_symbols(scheduler, symbols)
        if dropped_symbols:
            logger.warning(
                "触发式补偿跳过不支持symbol: "
                f"dropped={len(dropped_symbols)}, symbols={dropped_symbols}"
            )
        if not filtered_symbols:
            logger.info("触发式补偿跳过: 无有效symbol")
            scheduler.sync_repo.log_sync_run(
                run_type="trades_compensation",
                mode="triggered",
                status="skipped",
                symbol_count=0,
                rows_count=0,
                trades_saved=0,
                open_saved=0,
                elapsed_ms=int((time.perf_counter() - started_at) * 1000),
                error_message="unsupported_symbols",
            )
            return True

        until = int(datetime.now(UTC8).timestamp() * 1000)
        fallback_since = max(0, until - int(scheduler.trades_compensation_lookback_minutes) * 60 * 1000)
        logger.info(
            "开始触发式补偿同步... "
            f"reason={reason}, symbols={len(filtered_symbols)}, "
            f"lookback_minutes={scheduler.trades_compensation_lookback_minutes}, "
            f"window={scheduler._format_window_with_ms(fallback_since, until)}"
        )

        watermarks = scheduler.sync_repo.get_symbol_sync_watermarks(filtered_symbols)
        overlap_ms = int(scheduler.symbol_sync_overlap_minutes) * 60 * 1000
        # Binance /fapi/v1/allOrders rejects windows older than 90 days (code -4166).
        min_allowed_since = max(0, until - 89 * 24 * 60 * 60 * 1000)
        symbol_since_map = {}
        for symbol in filtered_symbols:
            requested_since = (
                int(symbol_since_ms[symbol])
                if symbol_since_ms and symbol in symbol_since_ms and symbol_since_ms[symbol] is not None
                else fallback_since
            )
            symbol_watermark = watermarks.get(symbol)
            if symbol_watermark is not None:
                watermark_since = int(symbol_watermark) - overlap_ms
                requested_since = min(requested_since, watermark_since)
            if requested_since < min_allowed_since:
                logger.warning(
                    f"补偿起始时间超出币安90天窗口，自动截断: symbol={symbol}, "
                    f"requested={requested_since}, clamped={min_allowed_since}"
                )
                requested_since = min_allowed_since
            symbol_since_map[symbol] = max(0, requested_since)

        since = min(symbol_since_map.values()) if symbol_since_map else fallback_since
        order_cursors = (
            scheduler.sync_repo.get_sync_cursors("orders", filtered_symbols)
            if hasattr(scheduler.sync_repo, "get_sync_cursors")
            else {}
        )
        trade_cursors = (
            scheduler.sync_repo.get_sync_cursors("trades", filtered_symbols)
            if hasattr(scheduler.sync_repo, "get_sync_cursors")
            else {}
        )
        result = scheduler.processor.analyze_orders(
            since=since,
            until=until,
            traded_symbols=filtered_symbols,
            use_time_filter=scheduler.use_time_filter,
            symbol_since_map=symbol_since_map,
            return_symbol_status=True,
            order_cursors=order_cursors,
            trade_cursors=trade_cursors,
            cursor_overlap_minutes=scheduler.symbol_sync_overlap_minutes,
            return_cursor_updates=True,
        )
        if not isinstance(result, (tuple, list)) or len(result) not in (3, 4):
            raise RuntimeError(f"analyze_orders返回结构异常: type={type(result)}, value={result}")
        if len(result) == 4:
            df, success_symbols, failure_symbols, cursor_updates = result
        else:
            df, success_symbols, failure_symbols = result
            cursor_updates = None

        persist_kwargs = {
            "df": df,
            "force_full": False,
            "success_symbols": success_symbols,
            "failure_symbols": failure_symbols,
            "until": until,
        }
        if cursor_updates:
            persist_kwargs["cursor_updates"] = cursor_updates
        save_elapsed, trades_saved = scheduler._persist_closed_trades_and_watermarks(**persist_kwargs)
        elapsed = time.perf_counter() - started_at
        failed_count = len(failure_symbols)
        run_status = "success" if not failed_count else "partial" if success_symbols else "error"
        error_message = None if not failed_count else f"{run_status}: failed={failed_count}"
        if trades_saved > 0 and hasattr(scheduler.sync_repo, "update_sync_status"):
            scheduler.sync_repo.update_sync_status(
                status="idle" if run_status == "success" else run_status,
                error_message=error_message,
            )
        scheduler.sync_repo.log_sync_run(
            run_type="trades_compensation",
            mode="triggered",
            status=run_status,
            symbol_count=len(filtered_symbols),
            rows_count=len(df),
            trades_saved=trades_saved,
            open_saved=0,
            elapsed_ms=int(elapsed * 1000),
            error_message=error_message,
        )
        logger.info(
            "触发式补偿同步完成: "
            f"symbols={len(filtered_symbols)}, rows={len(df)}, saved={trades_saved}, "
            f"save_elapsed={save_elapsed:.2f}s, total_elapsed={elapsed:.2f}s"
        )
        return not failure_symbols
    except Exception as exc:
        elapsed = time.perf_counter() - started_at
        scheduler.sync_repo.log_sync_run(
            run_type="trades_compensation",
            mode="triggered",
            status="error",
            symbol_count=len(symbols),
            rows_count=0,
            trades_saved=0,
            open_saved=0,
            elapsed_ms=int(elapsed * 1000),
            error_message=str(exc),
        )
        logger.error(
            "触发式补偿同步失败: "
            f"{exc}, symbols={symbols}, window={scheduler._format_window_with_ms(since, until) if until else 'n/a'}"
        )
        if success_symbols:
            scheduler.sync_repo.update_symbol_sync_success_batch(symbols=success_symbols, end_ms=until)
        if failure_symbols:
            scheduler.sync_repo.update_symbol_sync_failure_batch(failures=failure_symbols, end_ms=until)
        return False
    finally:
        scheduler._release_api_job_slot()
