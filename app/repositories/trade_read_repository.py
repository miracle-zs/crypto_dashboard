import sqlite3
from datetime import datetime, timedelta, timezone

from pydantic import TypeAdapter, ValidationError

from app.repositories.trade_aggregates_query import fetch_trade_aggregates
from app.repositories.open_positions_query import fetch_open_position_symbols, fetch_open_positions


EQUITY_CURVE = TypeAdapter(list[float])


class TradeReadRepository:
    def __init__(self, db):
        self.db = db

    def get_funding_summary(self):
        with self.db.read_cursor() as cursor:
            row = cursor.execute(
                """
                SELECT SUM(income) AS amount, COUNT(*) AS record_count,
                       MIN(time_ms) AS first_record_ms, MAX(time_ms) AS last_record_ms
                FROM income_facts
                WHERE venue = ? AND income_type = ? AND asset = ?
                """,
                ("binance_futures", "FUNDING_FEE", "USDT"),
            ).fetchone()
            return {"asset": "USDT", **dict(row)}

    def get_trade_summary(self):
        with self.db.read_cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    id,
                    total_pnl,
                    total_fees,
                    win_rate,
                    win_count,
                    loss_count,
                    total_trades,
                    equity_curve,
                    current_streak,
                    best_win_streak,
                    worst_loss_streak,
                    max_single_loss,
                    max_drawdown,
                    profit_factor,
                    kelly_criterion,
                    sqn,
                    expected_value,
                    risk_reward_ratio,
                    updated_at
                FROM trade_summary
                WHERE id = 1
                """
            )
            row = cursor.fetchone()

        if not row:
            return None
        data = dict(row)
        data.pop("id", None)
        data.pop("updated_at", None)
        if data["equity_curve"] is None:
            return None
        try:
            data["equity_curve"] = EQUITY_CURVE.validate_json(data["equity_curve"])
        except ValidationError:
            # A damaged projection is a cache miss. The service rebuilds it from trades.
            return None
        max_single_loss = data.get("max_single_loss")
        max_drawdown = data.get("max_drawdown")
        data["max_single_loss"] = float(max_single_loss) if max_single_loss is not None else None
        data["max_drawdown"] = float(max_drawdown) if max_drawdown is not None else None
        return data

    def get_statistics(self):
        with self.db.read_cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    (SELECT COUNT(*) FROM trades) AS total_trades,
                    (SELECT MIN(entry_time) FROM trades) AS earliest_trade,
                    (SELECT MAX(entry_time) FROM trades) AS latest_trade,
                    (SELECT COUNT(*) FROM (
                        SELECT DISTINCT symbol FROM trades WHERE symbol IS NOT NULL
                    )) AS unique_symbols
                """
            )
            row = cursor.fetchone()

        return {
            "total_trades": int(row["total_trades"] or 0) if row else 0,
            "earliest_trade": row["earliest_trade"] if row else None,
            "latest_trade": row["latest_trade"] if row else None,
            "unique_symbols": int(row["unique_symbols"] or 0) if row else 0,
        }

    def get_cached_total_trades(self):
        with self.db.read_cursor() as cursor:
            cursor.execute("SELECT total_trades FROM sync_status WHERE id = 1")
            row = cursor.fetchone()
        if not row or row["total_trades"] is None:
            return None
        return int(row["total_trades"])

    @staticmethod
    def _build_trade_filter_sql(symbol=None, outcome=None):
        clauses = []
        params = []
        if symbol is not None:
            normalized = str(symbol).strip().upper()
            if normalized:
                escaped = normalized.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                clauses.append("UPPER(symbol) LIKE ? ESCAPE '\\'")
                params.append(f"%{escaped}%")
        if outcome == "win":
            clauses.append("pnl_net > 0")
        elif outcome == "loss":
            clauses.append("pnl_net < 0")
        where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
        return where_sql, params

    def count_trades(self, symbol: str = None, outcome: str = None) -> int:
        where_sql, params = self._build_trade_filter_sql(symbol=symbol, outcome=outcome)
        with self.db.read_cursor() as cursor:
            row = cursor.execute(f"SELECT COUNT(*) AS cnt FROM trades{where_sql}", params).fetchone()
            return int(row["cnt"] or 0) if row else 0

    def get_all_trades(
        self, limit: int | None = None, offset: int = 0,
        symbol: str | None = None, outcome: str | None = None,
    ) -> list[dict[str, object]]:
        where_sql, filter_params = self._build_trade_filter_sql(symbol=symbol, outcome=outcome)
        with self.db.read_cursor() as cursor:
            base_select = """
                SELECT no, date, entry_time, exit_time, holding_time, symbol, side,
                       price_change_pct, entry_amount, entry_price, exit_price, qty,
                       fees, pnl_net, close_type, return_rate, open_price,
                       pnl_before_fees, entry_order_id, exit_order_id
            """
            params = list(filter_params)
            if limit is not None:
                query = f"""
                    SELECT *
                    FROM (
                        {base_select}
                        FROM trades
                        {where_sql}
                        ORDER BY entry_time DESC
                        LIMIT ?
                    """
                params.append(int(limit))
                if offset > 0:
                    query += " OFFSET ?"
                    params.append(int(offset))
                query += """
                    ) recent
                    ORDER BY entry_time ASC
                """
            elif offset > 0:
                query = f"{base_select} FROM trades{where_sql} ORDER BY entry_time ASC LIMIT -1 OFFSET ?"
                params.append(int(offset))
            else:
                query = f"{base_select} FROM trades{where_sql} ORDER BY entry_time ASC"

            # Read by column position instead of looking up every name in every sqlite3.Row.
            cursor.row_factory = None
            cursor.execute(query, params)
            columns = tuple(column[0] for column in cursor.description)
            return [dict(zip(columns, row, strict=True)) for row in cursor]

    def get_open_positions(self):
        return fetch_open_positions(self.db)

    def get_open_position_symbols(self):
        return fetch_open_position_symbols(self.db)

    def get_balance_history(self, **kwargs):
        start_time = kwargs.get("start_time")
        end_time = kwargs.get("end_time")
        limit = kwargs.get("limit")
        max_points = kwargs.get("max_points", 1000)

        with self.db.read_cursor() as cursor:
            where_clauses = ["1=1"]
            params = []

            if start_time:
                where_clauses.append("timestamp >= ?")
                params.append(
                    start_time.strftime("%Y-%m-%d %H:%M:%S")
                    if hasattr(start_time, "strftime")
                    else str(start_time).replace("T", " ")
                )
            if end_time:
                where_clauses.append("timestamp <= ?")
                params.append(
                    end_time.strftime("%Y-%m-%d %H:%M:%S")
                    if hasattr(end_time, "strftime")
                    else str(end_time).replace("T", " ")
                )

            where_sql = " AND ".join(where_clauses)

            # Check total count to decide if SQL downsampling is needed
            if max_points and max_points > 0 and not limit:
                cursor.execute(f"SELECT COUNT(*) FROM balance_history WHERE {where_sql}", tuple(params))
                total_count = cursor.fetchone()[0] or 0

                if total_count > max_points * 1.5:
                    step = max(1, round(total_count / max_points))
                    # Scan only the timestamp index. Fetch balances for sampled IDs
                    # in chronological order, including the final point.
                    cursor.row_factory = None
                    cursor.execute(
                        f"SELECT id FROM balance_history WHERE {where_sql} ORDER BY timestamp, id",
                        params,
                    )
                    ids = [
                        row_id for i, (row_id,) in enumerate(cursor)
                        if i % step == 0 or i == total_count - 1
                    ]
                    cursor.row_factory = sqlite3.Row
                    placeholders = ",".join("?" for _ in ids)
                    cursor.execute(
                        f"SELECT timestamp, balance, wallet_balance FROM balance_history "
                        f"WHERE id IN ({placeholders}) ORDER BY timestamp, id",
                        ids,
                    )
                    rows = cursor.fetchall()
                    return [dict(row) for row in rows]

            query = f"SELECT timestamp, balance, wallet_balance FROM balance_history WHERE {where_sql}"
            query += " ORDER BY timestamp DESC"
            if limit:
                query += " LIMIT ?"
                params.append(limit)

            cursor.execute(query, params)
            rows = cursor.fetchall()
            return [dict(row) for row in reversed(rows)]

    def get_transfer_timeline(self):
        with self.db.read_cursor() as cursor:
            cursor.execute(
                """
                SELECT timestamp, amount
                FROM transfers
                WHERE (type != 'auto') OR (source_uid IS NOT NULL)
                ORDER BY timestamp ASC
                """
            )
            rows = cursor.fetchall()
            return [dict(row) for row in rows]

    def get_daily_stats(self):
        with self.db.read_cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    date,
                    SUM(trade_count) as trade_count,
                    SUM(closed_trade_count) as closed_trade_count,
                    SUM(open_position_count) as open_position_count,
                    SUM(total_amount) as total_amount,
                    SUM(total_pnl) as total_pnl,
                    SUM(win_count) as win_count,
                    SUM(loss_count) as loss_count
                FROM (
                    SELECT
                        COALESCE(NULLIF(REPLACE(SUBSTR(entry_time, 1, 10), '-', ''), ''), date) as date,
                        COUNT(*) as trade_count,
                        COUNT(*) as closed_trade_count,
                        0 as open_position_count,
                        SUM(entry_amount) as total_amount,
                        SUM(pnl_net) as total_pnl,
                        SUM(CASE WHEN pnl_net > 0 THEN 1 ELSE 0 END) as win_count,
                        SUM(CASE WHEN pnl_net < 0 THEN 1 ELSE 0 END) as loss_count
                    FROM trades
                    GROUP BY COALESCE(NULLIF(REPLACE(SUBSTR(entry_time, 1, 10), '-', ''), ''), date)
                    UNION ALL
                    SELECT
                        date,
                        COUNT(*) as trade_count,
                        0 as closed_trade_count,
                        COUNT(*) as open_position_count,
                        SUM(entry_amount) as total_amount,
                        0 as total_pnl,
                        0 as win_count,
                        0 as loss_count
                    FROM open_positions
                    WHERE date IS NOT NULL
                    GROUP BY date
                )
                GROUP BY date
                ORDER BY date DESC
                """
            )
            rows = cursor.fetchall()

        results = []
        for row in rows:
            trade_count = row["trade_count"]
            closed_trade_count = row["closed_trade_count"]
            win_count = row["win_count"]
            win_rate = (win_count / closed_trade_count * 100) if closed_trade_count > 0 else None
            results.append(
                {
                    "date": row["date"],
                    "trade_count": trade_count,
                    "closed_trade_count": closed_trade_count,
                    "open_position_count": row["open_position_count"],
                    "total_amount": float(row["total_amount"] or 0),
                    "total_pnl": float(row["total_pnl"] or 0),
                    "win_count": win_count,
                    "loss_count": row["loss_count"],
                    "win_rate": round(win_rate, 2) if win_rate is not None else None,
                }
            )
        return results

    def get_monthly_target(self):
        with self.db.read_cursor() as cursor:
            cursor.execute("SELECT monthly_target FROM user_settings WHERE id = 1")
            row = cursor.fetchone()
            return row["monthly_target"] if row else 30000

    def get_monthly_pnl(self):
        with self.db.read_cursor() as cursor:
            utc8 = timezone(timedelta(hours=8))
            now = datetime.now(utc8)
            month_start = now.strftime("%Y%m01")
            cursor.execute(
                """
                SELECT COALESCE(SUM(pnl_net), 0) as monthly_pnl
                FROM trades
                WHERE date >= ?
                """,
                (month_start,),
            )
            row = cursor.fetchone()
            return float(row["monthly_pnl"]) if row else 0.0

    def get_trade_aggregates(self, window: str = "all"):
        return fetch_trade_aggregates(self.db, window=window)
