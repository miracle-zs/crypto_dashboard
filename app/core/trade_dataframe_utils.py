from datetime import datetime

import pandas as pd

from app.core.trade_position_utils import format_holding_time_cn


def merge_same_entry_positions(df: pd.DataFrame) -> pd.DataFrame:
    """Merge partial exits of the same entry order, preserving FIFO exit order."""
    if df.empty:
        return df

    keys = ["Symbol", "Side", "Entry_Order_ID"]
    if not df.duplicated(keys).any():
        # Match groupby key order before the final sort, including same-second entries.
        merged_df = df.sort_values(keys)
    else:
        groups = df.groupby(keys, dropna=False).indices
        rows = df.to_dict("records")
        qty = df["Qty"].fillna(0).to_numpy()
        entry_values = (df["Entry_Price"] * df["Qty"]).fillna(0).to_numpy()
        exit_values = (df["Exit_Price"] * df["Qty"]).fillna(0).to_numpy()
        net = df["PNL_Net"].fillna(0).to_numpy()
        fees = df["Fees"].fillna(0).to_numpy()
        gross = df["PNL_Before_Fees"].fillna(0).to_numpy()
        merged_data = []
        for indices in groups.values():
            row = rows[indices[0]]
            merged_data.append(row)
            if len(indices) == 1:
                continue

            parts = [rows[i] for i in indices]
            total_qty = qty[indices].sum()
            entry_price = entry_values[indices].sum() / total_qty
            entry_amount = round(entry_price * total_qty, 2)
            pnl = round(net[indices].sum(), 2)
            rate = pnl / entry_amount * 100 if entry_amount else 0
            liquidation = any(part["Close_Type"] == "爆仓" for part in parts)
            # position_to_trade_row emits fixed-width local timestamps, sortable as strings.
            entry = min(part["Entry_Time"] for part in parts)
            exit_time = max(part["Exit_Time"] for part in parts)
            duration = datetime.fromisoformat(exit_time) - datetime.fromisoformat(entry)
            row.update({
                "Date": exit_time[:10].replace("-", ""),
                "Entry_Time": entry,
                "Exit_Time": exit_time,
                "Holding_Time": format_holding_time_cn(duration.total_seconds()),
                "Entry_Amount": entry_amount,
                "Entry_Price": entry_price,
                "Exit_Price": exit_values[indices].sum() / total_qty,
                "Qty": total_qty,
                "Fees": round(fees[indices].sum(), 2),
                "PNL_Net": pnl,
                "Close_Type": "爆仓" if liquidation else ("止盈" if pnl > 0 else "止损"),
                "Return_Rate": f"{rate:.2f}%",
                "PNL_Before_Fees": round(gross[indices].sum(), 2),
                "Exit_Order_ID": ",".join(dict.fromkeys(str(part["Exit_Order_ID"]) for part in parts)),
            })
        merged_df = pd.DataFrame(merged_data)

    merged_df = merged_df.sort_values("Entry_Time", ascending=True).reset_index(drop=True)
    merged_df["No"] = range(1, len(merged_df) + 1)
    return merged_df
