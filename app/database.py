"""
数据库持久化层 - 使用SQLite存储交易数据
"""
import os
import sqlite3
import threading
import weakref
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pandas as pd

from app.logger import logger
from app.core.database_schema import init_database_schema
from app.core.read_model import get_read_model


class _Reader:
    """One read-only handle per thread, released on thread or database teardown."""

    def __init__(self, path: str):
        # Database teardown can close the handle from a different thread.
        self.connection = sqlite3.connect(
            Path(path).resolve().as_uri() + "?mode=ro", uri=True, check_same_thread=False
        )
        weakref.finalize(self, self.connection.close)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA temp_store=MEMORY")
        self.connection.execute("PRAGMA cache_size=-16000")
        self.connection.execute("PRAGMA busy_timeout=5000")


class Database:
    """SQLite数据库管理类"""
    _init_lock = threading.Lock()
    _initialized_db_paths = set()

    def __init__(self, db_path: str = None):
        if db_path is None:
            # 默认数据库路径
            project_root = Path(__file__).parent.parent
            db_path = project_root / "data" / "trades.db"

        self.db_path = str(db_path)
        self._readers = threading.local()

        # 确保数据目录存在
        dir_name = os.path.dirname(self.db_path)
        if dir_name:
            os.makedirs(dir_name, exist_ok=True)

        # 初始化数据库（同一路径仅执行一次）
        self._init_database_once()

    def _db_identity(self) -> str:
        return str(Path(self.db_path).expanduser().resolve())

    def _init_database_once(self):
        identity = self._db_identity()
        if identity in self._initialized_db_paths:
            return
        with self._init_lock:
            if identity in self._initialized_db_paths:
                return
            self._init_database()
            self._initialized_db_paths.add(identity)

    def _get_connection(self):
        """获取数据库连接"""
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row  # 支持字典访问
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA temp_store=MEMORY;")
        conn.execute("PRAGMA cache_size=-16000;")
        return conn

    @contextmanager
    def read_cursor(self) -> Iterator[sqlite3.Cursor]:
        """Reuse SQLite statements on the owning thread. End each read at cursor close."""
        if not hasattr(self._readers, "reader"):
            self._readers.reader = _Reader(self.db_path)
        cursor = self._readers.reader.connection.cursor()
        try:
            yield cursor
        finally:
            cursor.close()

    def _init_database(self):
        """初始化数据库表结构"""
        conn = self._get_connection()
        try:
            init_database_schema(conn, logger)
        finally:
            conn.close()

    def save_trades(self, df: pd.DataFrame, overwrite: bool = False) -> int:
        """
        保存交易数据到数据库

        Args:
            df: 交易数据DataFrame
            overwrite: 是否覆盖模式（先删除该时间段内的所有记录，再插入）

        Returns:
            int: 新增或更新的记录数
        """
        if df.empty:
            return 0

        conn = self._get_connection()
        try:
            cursor = conn.cursor()

            if overwrite and {'Symbol', 'Entry_Time'}.issubset(df.columns):
                delete_windows = []
                for symbol, group in df.groupby('Symbol'):
                    min_time = group['Entry_Time'].min()
                    max_time = group['Entry_Time'].max()
                    delete_windows.append((str(symbol), min_time, max_time))
                logger.info(f"覆盖模式: 按币种替换 {len(delete_windows)} 个时间窗口")
                cursor.executemany(
                    "DELETE FROM trades WHERE symbol = ? AND entry_time >= ? AND entry_time <= ?",
                    delete_windows,
                )

            upsert_rows = []
            for row in df.itertuples(index=False):
                upsert_rows.append(
                    (
                        int(row.No),
                        row.Date,
                        row.Entry_Time,
                        row.Exit_Time,
                        row.Holding_Time,
                        row.Symbol,
                        row.Side,
                        float(row.Price_Change_Pct),
                        float(row.Entry_Amount),
                        float(row.Entry_Price),
                        float(row.Exit_Price),
                        float(row.Qty),
                        float(row.Fees),
                        float(row.PNL_Net),
                        row.Close_Type,
                        row.Return_Rate,
                        float(row.Open_Price),
                        float(row.PNL_Before_Fees),
                        int(row.Entry_Order_ID),
                        str(row.Exit_Order_ID),
                    )
                )

            if not overwrite and upsert_rows:
                key_pairs = sorted({(row[5], row[18]) for row in upsert_rows if int(row[18]) > 0})
                existing_by_entry = {}
                for chunk_start in range(0, len(key_pairs), 400):
                    pair_chunk = key_pairs[chunk_start:chunk_start + 400]
                    pair_placeholders = ",".join(["(?, ?)"] * len(pair_chunk))
                    pair_params = []
                    for sym_val, oid_val in pair_chunk:
                        pair_params.extend([sym_val, oid_val])
                    cursor.execute(
                        f"""
                        SELECT id, symbol, entry_order_id, exit_order_id
                        FROM trades
                        WHERE (symbol, entry_order_id) IN ({pair_placeholders})
                        """,
                        tuple(pair_params),
                    )
                    for existing_row in cursor.fetchall():
                        existing_by_entry.setdefault(
                            (existing_row["symbol"], int(existing_row["entry_order_id"])),
                            [],
                        ).append((int(existing_row["id"]), str(existing_row["exit_order_id"] or "")))

                stale_partial_ids = []
                filtered_upsert_rows = []
                for row in upsert_rows:
                    sym_val = row[5]
                    entry_oid = int(row[18])
                    exit_oid = str(row[19])
                    if entry_oid <= 0:
                        filtered_upsert_rows.append(row)
                        continue
                    incoming_tokens = {tok.strip() for tok in exit_oid.split(",") if tok.strip()}
                    existing_list = existing_by_entry.get((sym_val, entry_oid), [])
                    covered_by_merged = False
                    for existing_id, existing_exit in existing_list:
                        if existing_exit == exit_oid:
                            continue
                        existing_tokens = {tok.strip() for tok in existing_exit.split(",") if tok.strip()}
                        if not existing_tokens or not incoming_tokens:
                            continue
                        if existing_tokens.issubset(incoming_tokens):
                            stale_partial_ids.append(existing_id)
                        elif incoming_tokens < existing_tokens:
                            covered_by_merged = True
                            break
                    if not covered_by_merged:
                        filtered_upsert_rows.append(row)

                for chunk_start in range(0, len(stale_partial_ids), 400):
                    id_chunk = stale_partial_ids[chunk_start:chunk_start + 400]
                    id_placeholders = ",".join(["?"] * len(id_chunk))
                    cursor.execute(
                        f"DELETE FROM trades WHERE id IN ({id_placeholders})",
                        tuple(id_chunk),
                    )
                upsert_rows = filtered_upsert_rows

            if not upsert_rows:
                conn.commit()
                model = get_read_model()
                model.invalidate(prefix="trades:")
                model.invalidate(prefix="dashboard:bootstrap:")
                return 0

            cursor.executemany(
                """
                INSERT INTO trades (
                    no, date, entry_time, exit_time, holding_time, symbol, side,
                    price_change_pct, entry_amount, entry_price, exit_price, qty,
                    fees, pnl_net, close_type, return_rate, open_price,
                    pnl_before_fees, entry_order_id, exit_order_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, entry_order_id, exit_order_id) DO UPDATE SET
                    no = excluded.no,
                    date = excluded.date,
                    entry_time = excluded.entry_time,
                    exit_time = excluded.exit_time,
                    holding_time = excluded.holding_time,
                    side = excluded.side,
                    price_change_pct = excluded.price_change_pct,
                    entry_amount = excluded.entry_amount,
                    entry_price = excluded.entry_price,
                    exit_price = excluded.exit_price,
                    qty = excluded.qty,
                    fees = excluded.fees,
                    pnl_net = excluded.pnl_net,
                    close_type = excluded.close_type,
                    return_rate = excluded.return_rate,
                    open_price = excluded.open_price,
                    pnl_before_fees = excluded.pnl_before_fees,
                    updated_at = CURRENT_TIMESTAMP
                """,
                upsert_rows,
            )

            conn.commit()
            model = get_read_model()
            model.invalidate(prefix="trades:")
            model.invalidate(prefix="dashboard:bootstrap:")
            logger.info(f"数据库操作完成: 批量写入 {len(upsert_rows)} 条")
            return len(upsert_rows)
        finally:
            conn.close()
