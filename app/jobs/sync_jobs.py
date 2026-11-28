import time
from datetime import datetime
from zoneinfo import ZoneInfo

from app.core.job_runtime import JobCategory, try_enter_slot
from app.logger import logger

UTC8 = ZoneInfo("Asia/Shanghai")
DAY_MS = 24 * 60 * 60 * 1000


def _retry_incomplete_open_positions(scheduler, rows, *, since: int, until: int):
    """Retry only incomplete symbol/side groups with the configured full history window."""
    if not rows:
        return rows

    full_lookback_days = int(getattr(scheduler, "open_positions_full_lookback_days", 60))
    full_since = max(0, until - full_lookback_days * DAY_MS)
    if full_since >= since:
        return rows

    extract_one = getattr(scheduler.processor, "_extract_open_positions_for_symbol", None)
    normalize_symbol = getattr(scheduler, "_normalize_futures_symbol", None)
    if not callable(extract_one) or not callable(normalize_symbol):
        return rows

    groups = {
        (str(row.get("symbol") or "").upper(), str(row.get("side") or "").upper())
        for row in rows
        if row.get("is_incomplete") and row.get("symbol") and row.get("side")
    }
    if not groups:
        return rows

    resolved_rows = list(rows)
    for symbol, side in sorted(groups):
        group_rows = [
            row
            for row in resolved_rows
            if str(row.get("symbol") or "").upper() == symbol
            and str(row.get("side") or "").upper() == side
        ]
        target_qty = sum(abs(float(row.get("qty") or 0)) for row in group_rows)
        if target_qty <= 0:
            continue

        signed_qty = target_qty if side == "LONG" else -target_qty
        full_symbol = normalize_symbol(symbol)
        try:
            rebuilt_rows, _elapsed = extract_one(
                symbol=full_symbol,
                real_net_qty=signed_qty,
                since=full_since,
                until=until,
            )
        except Exception as exc:
            logger.warning(
                f"扩大历史窗口重建未平仓明细失败，保留当前记录: {symbol} {side}: {exc}"
            )
            continue

        if not rebuilt_rows:
            continue
        rebuilt_qty = sum(abs(float(row.get("qty") or 0)) for row in rebuilt_rows)
        if abs(rebuilt_qty - target_qty) > 0.0001:
            continue

        old_incomplete_qty = sum(
            abs(float(row.get("qty") or 0)) for row in group_rows if row.get("is_incomplete")
        )
        new_incomplete_qty = sum(
            abs(float(row.get("qty") or 0)) for row in rebuilt_rows if row.get("is_incomplete")
        )
        if new_incomplete_qty + 0.0001 >= old_incomplete_qty:
            continue

        resolved_rows = [
            row
            for row in resolved_rows
            if not (
                str(row.get("symbol") or "").upper() == symbol
                and str(row.get("side") or "").upper() == side
            )
        ]
        resolved_rows.extend(rebuilt_rows)
        logger.info(
            f"未平仓明细已用 {full_lookback_days} 天历史补齐: {symbol} {side}"
        )

    return resolved_rows


def run_sync_trades_incremental(scheduler):
    return scheduler.sync_trades_incremental()


def run_sync_open_positions(
    scheduler,
    *,
    lookback_days: int | None = None,
    mode: str = "incremental",
):
    """独立同步未平仓订单，避免与闭仓ETL耦合"""
    previous_open_rows = []
    if getattr(scheduler, "enable_triggered_trades_compensation", False):
        try:
            previous_open_rows = scheduler.sync_repo.get_open_positions()
        except Exception as exc:
            logger.warning(f"读取旧未平仓快照失败，跳过触发式补偿检测: {exc}")

    if not scheduler.processor:
        logger.warning("无法同步未平仓: API密钥未配置")
        return
    if scheduler._is_api_cooldown_active(source="未平仓同步"):
        return
    if not try_enter_slot(scheduler, source="未平仓同步", category=JobCategory.LIGHT):
        return

    started_at = time.perf_counter()
    try:
        resolved_lookback_days = int(
            lookback_days if lookback_days is not None else scheduler.open_positions_lookback_days
        )
        until = int(datetime.now(UTC8).timestamp() * 1000)
        open_since = max(0, until - resolved_lookback_days * 24 * 60 * 60 * 1000)
        logger.info(
            "开始同步未平仓订单... "
            f"lookback_days={resolved_lookback_days}, "
            f"window={scheduler._format_window_with_ms(open_since, until)}"
        )
        open_positions = scheduler.processor.get_open_positions(open_since, until, traded_symbols=None)
        if open_positions is None:
            logger.warning("未平仓同步跳过：PositionRisk请求失败，保留数据库现有持仓")
            scheduler.sync_repo.log_sync_run(
                run_type="open_positions_sync",
                mode=mode,
                status="skipped",
                symbol_count=0,
                rows_count=0,
                trades_saved=0,
                open_saved=0,
                elapsed_ms=int((time.perf_counter() - started_at) * 1000),
                error_message="position_risk_failed",
            )
            return
        open_positions = _retry_incomplete_open_positions(
            scheduler,
            open_positions,
            since=open_since,
            until=until,
        )
        if open_positions:
            open_count = scheduler.sync_repo.save_open_positions(open_positions)
            logger.info(f"保存 {open_count} 条未平仓订单")
            scheduler.check_same_symbol_reentry_alert()
            scheduler.check_open_positions_profit_alert(threshold_pct=scheduler.profit_alert_threshold_pct)
        else:
            open_count = 0
            scheduler.sync_repo.save_open_positions([])
            logger.info("当前无未平仓订单")

        raw_risk_positions = getattr(scheduler.processor, "_latest_position_risk", None)
        if raw_risk_positions is not None:
            snapshot_time = datetime.now(UTC8).strftime("%Y-%m-%d %H:%M:%S")
            try:
                scheduler.sync_repo.save_position_snapshots(snapshot_time, raw_risk_positions)
            except Exception as exc:
                logger.warning(f"保存持仓权威快照失败: {exc}")


        if getattr(scheduler, "enable_triggered_trades_compensation", False):
            def _open_tracking_key(row: dict):
                symbol = str(row.get("symbol") or "").upper()
                if not symbol:
                    return None
                raw_order_id = row.get("order_id")
                try:
                    order_id = int(raw_order_id) if raw_order_id is not None else 0
                except (TypeError, ValueError):
                    order_id = 0
                if order_id > 0:
                    return ("ORDER", symbol, order_id)
                side = str(row.get("side") or "").upper()
                return ("INCOMPLETE", symbol, side)

            previous_keys = set()
            previous_entry_time_by_key = {}
            for row in previous_open_rows:
                key = _open_tracking_key(row)
                if key is None:
                    continue
                previous_keys.add(key)
                entry_time_text = str(row.get("entry_time") or "")
                try:
                    entry_dt = datetime.strptime(entry_time_text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC8)
                    entry_ms = int(entry_dt.timestamp() * 1000)
                    prev_ms = previous_entry_time_by_key.get(key)
                    previous_entry_time_by_key[key] = entry_ms if prev_ms is None else min(prev_ms, entry_ms)
                except Exception:
                    continue
            current_keys = {
                key
                for row in (open_positions or [])
                if (key := _open_tracking_key(row)) is not None
            }
            closed_keys = previous_keys - current_keys
            closed_symbols = sorted({key[1] for key in closed_keys})
            closed_symbol_since_ms = {}
            for key in closed_keys:
                symbol = key[1]
                since_ms = previous_entry_time_by_key.get(key)
                if since_ms is None:
                    continue
                overlap_ms = int(getattr(scheduler, "symbol_sync_overlap_minutes", 0) or 0) * 60 * 1000
                since_ms = max(0, since_ms - overlap_ms)
                previous_since = closed_symbol_since_ms.get(symbol)
                closed_symbol_since_ms[symbol] = since_ms if previous_since is None else min(previous_since, since_ms)
            if closed_symbols:
                scheduler.request_trades_compensation(
                    closed_symbols,
                    reason="open_position_closed",
                    symbol_since_ms=closed_symbol_since_ms,
                )

        elapsed = time.perf_counter() - started_at
        logger.info(f"未平仓同步完成: elapsed={elapsed:.2f}s")
        scheduler.sync_repo.log_sync_run(
            run_type="open_positions_sync",
            mode=mode,
            status="success",
            symbol_count=0,
            rows_count=open_count,
            trades_saved=0,
            open_saved=open_count,
            elapsed_ms=int(elapsed * 1000),
        )
    except Exception as exc:
        logger.error(f"未平仓同步失败: {exc}")
        scheduler.sync_repo.log_sync_run(
            run_type="open_positions_sync",
            mode=mode,
            status="error",
            symbol_count=0,
            rows_count=0,
            trades_saved=0,
            open_saved=0,
            elapsed_ms=int((time.perf_counter() - started_at) * 1000),
            error_message=str(exc),
        )
    finally:
        scheduler._release_api_job_slot()
