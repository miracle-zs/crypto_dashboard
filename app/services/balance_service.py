from datetime import datetime, timedelta

from app.models import BalanceHistoryItem
from app.repositories import TradeRepository

UTC_EPOCH = datetime(1970, 1, 1)
MILLISECOND = timedelta(milliseconds=1)


class BalanceService:
    def build_balance_history_response(self, *, db, start_time: datetime, end_time: datetime) -> list[BalanceHistoryItem]:
        trade_repo = TradeRepository(db)
        history_data = trade_repo.get_balance_history(
            start_time=start_time,
            end_time=end_time.isoformat(sep=" "),
            max_points=1000,
        )
        if not history_data:
            return []

        transfers = trade_repo.get_transfer_timeline()

        sorted_transfers = []
        for t in transfers:
            try:
                t_dt = datetime.fromisoformat(t["timestamp"]).replace(tzinfo=None)
                sorted_transfers.append((t_dt, float(t["amount"])))
            except (TypeError, ValueError):
                continue
        sorted_transfers.sort(key=lambda x: x[0])

        transformed_data: list[BalanceHistoryItem] = []
        transfer_idx = 0
        current_net_deposits = 0.0
        total_transfers = len(sorted_transfers)

        first_utc_dt = datetime.fromisoformat(history_data[0]["timestamp"]).replace(tzinfo=None)
        while transfer_idx < total_transfers and sorted_transfers[transfer_idx][0] <= first_utc_dt:
            current_net_deposits += sorted_transfers[transfer_idx][1]
            transfer_idx += 1
        baseline_net_deposits = current_net_deposits

        # SQLite stores UTC wall times. The repository has already sampled the window.
        for item in history_data:
            timestamp = datetime.fromisoformat(item["timestamp"])
            current_ts = (timestamp - UTC_EPOCH) // MILLISECOND
            point_transfer_amount = 0.0
            point_transfer_count = 0

            while transfer_idx < total_transfers and sorted_transfers[transfer_idx][0] <= timestamp:
                transfer_amount = sorted_transfers[transfer_idx][1]
                current_net_deposits += transfer_amount
                point_transfer_amount += transfer_amount
                point_transfer_count += 1
                transfer_idx += 1

            net_transfer_in_range = current_net_deposits - baseline_net_deposits
            cumulative_val = item["balance"] - net_transfer_in_range

            transformed_data.append(
                {
                    "time": current_ts,
                    "value": item["balance"],
                    "cumulative_equity": cumulative_val,
                    "transfer_amount": point_transfer_amount if point_transfer_count > 0 else None,
                    "transfer_count": point_transfer_count if point_transfer_count > 0 else None,
                }
            )

        return transformed_data
