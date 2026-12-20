from collections import deque
from typing import Dict, List, Optional, Tuple, Union


def is_liquidation_order(order: Dict) -> bool:
    client_order_id = str(order.get("clientOrderId") or "").lower()
    order_type = str(order.get("type") or "").upper()
    return (
        client_order_id.startswith("autoclose-")
        or "adl_autoclose" in client_order_id
        or order_type == "LIQUIDATION"
    )


def match_position_side(
    orders: List[Dict],
    symbol: str,
    side: str,
    initial_open_lots: Optional[List[Dict]] = None,
    return_open_lots: bool = False,
) -> Union[List[Dict], Tuple[List[Dict], List[Dict]]]:
    """Match entry and exit orders for one position side."""
    positions = []
    open_positions = deque()

    if initial_open_lots:
        for lot in initial_open_lots:
            rem_qty = float(lot.get("remaining_qty", lot.get("qty", 0.0)))
            if rem_qty > 0.0001:
                open_positions.append(
                    {
                        "price": float(lot["price"]),
                        "qty": rem_qty,
                        "time": int(lot.get("time_ms", lot.get("time", 0))),
                        "order_id": lot.get("order_id"),
                        "fee_rate": float(lot.get("fee_rate", 0.0)),
                        "symbol": symbol,
                        "position_side": side,
                        "side": side,
                    }
                )

    for order in orders:
        if order["type"] == "entry":
            open_positions.append(
                {
                    "price": order["price"],
                    "qty": order["qty"],
                    "time": order["time"],
                    "order_id": order["order_id"],
                    "fee_rate": order.get("fee_rate", 0.0),
                    "symbol": symbol,
                    "position_side": side,
                    "side": side,
                }
            )
        elif order["type"] == "exit" and open_positions:
            exit_qty_remaining = order["qty"]
            exit_fee_rate = order.get("fee_rate", 0.0)

            while exit_qty_remaining > 0 and open_positions:
                entry = open_positions[0]
                if int(order["time"]) < int(entry["time"]):
                    # 因果律约束：平仓订单时间不得早于开仓进场时间
                    break

                close_qty = min(exit_qty_remaining, entry["qty"])

                if side == "LONG":
                    pnl_before_fees = (order["price"] - entry["price"]) * close_qty
                else:  # SHORT
                    pnl_before_fees = (entry["price"] - order["price"]) * close_qty

                time_held = order["time"] - entry["time"]
                weight = close_qty * time_held
                entry_fee_rate = entry.get("fee_rate", 0.0)
                matched_fee = entry_fee_rate * close_qty + exit_fee_rate * close_qty

                positions.append(
                    {
                        "symbol": symbol,
                        "side": side,
                        "entry_price": entry["price"],
                        "exit_price": order["price"],
                        "entry_time": entry["time"],
                        "exit_time": order["time"],
                        "qty": close_qty,
                        "pnl_before_fees": pnl_before_fees,
                        "weight": weight,
                        "entry_order_id": entry["order_id"],
                        "exit_order_id": order["order_id"],
                        "is_liquidation": bool(order.get("is_liquidation", False)),
                        "explicit_fee": matched_fee,
                    }
                )

                entry["qty"] -= close_qty
                exit_qty_remaining -= close_qty
                if entry["qty"] <= 0.0001:
                    open_positions.popleft()

    remaining_lots = [
        {
            "symbol": symbol,
            "position_side": side,
            "side": side,
            "order_id": p["order_id"],
            "price": p["price"],
            "qty": p["qty"],
            "remaining_qty": p["qty"],
            "time_ms": p["time"],
            "fee_rate": p.get("fee_rate", 0.0),
        }
        for p in open_positions
        if p["qty"] > 0.0001
    ]

    if return_open_lots:
        return positions, remaining_lots
    return positions


def match_one_way_orders(
    orders: List[Dict],
    symbol: str,
    initial_open_lots: Optional[List[Dict]] = None,
    return_open_lots: bool = False,
) -> Union[List[Dict], Tuple[List[Dict], List[Dict]]]:
    """Match positionSide=BOTH orders by tracking the signed net position."""
    positions = []
    open_entries = deque()

    if initial_open_lots:
        for lot in initial_open_lots:
            rem_qty = float(lot.get("remaining_qty", lot.get("qty", 0.0)))
            if rem_qty > 0.0001:
                open_entries.append(
                    {
                        "side": str(lot.get("side", "")).upper(),
                        "price": float(lot["price"]),
                        "qty": rem_qty,
                        "time": int(lot.get("time_ms", lot.get("time", 0))),
                        "order_id": lot.get("order_id"),
                        "fee_rate": float(lot.get("fee_rate", 0.0)),
                        "symbol": symbol,
                        "position_side": "BOTH",
                    }
                )

    for order in orders:
        order_side = order["side"]
        incoming_side = "LONG" if order_side == "BUY" else "SHORT"
        closing_side = "SHORT" if incoming_side == "LONG" else "LONG"
        remaining = order["qty"]
        order_fee_rate = order.get("fee_rate", 0.0)

        while remaining > 0 and open_entries and open_entries[0]["side"] == closing_side:
            entry = open_entries[0]
            if int(order["time"]) < int(entry["time"]):
                # 因果律约束：平仓/反向订单时间不得早于开仓进场时间
                break
            close_qty = min(remaining, entry["qty"])
            if closing_side == "LONG":
                pnl_before_fees = (order["price"] - entry["price"]) * close_qty
            else:
                pnl_before_fees = (entry["price"] - order["price"]) * close_qty

            time_held = order["time"] - entry["time"]
            entry_fee_rate = entry.get("fee_rate", 0.0)
            matched_fee = entry_fee_rate * close_qty + order_fee_rate * close_qty

            positions.append(
                {
                    "symbol": symbol,
                    "side": closing_side,
                    "entry_price": entry["price"],
                    "exit_price": order["price"],
                    "entry_time": entry["time"],
                    "exit_time": order["time"],
                    "qty": close_qty,
                    "pnl_before_fees": pnl_before_fees,
                    "weight": close_qty * time_held,
                    "entry_order_id": entry["order_id"],
                    "exit_order_id": order["order_id"],
                    "is_liquidation": bool(order.get("is_liquidation", False)),
                    "explicit_fee": matched_fee,
                }
            )
            entry["qty"] -= close_qty
            remaining -= close_qty
            if entry["qty"] <= 0.0001:
                open_entries.popleft()

        if remaining > 0:
            # 单向持仓模式不变量：如果队列中已有相反方向的持仓未被全部平掉，
            # 说明此剩余订单为因果律受限的历史订单，不能作为反向新仓追加进队列造成多空混杂
            if not open_entries or open_entries[0]["side"] == incoming_side:
                open_entries.append(
                    {
                        "side": incoming_side,
                        "price": order["price"],
                        "qty": remaining,
                        "time": order["time"],
                        "order_id": order["order_id"],
                        "fee_rate": order_fee_rate,
                        "symbol": symbol,
                        "position_side": "BOTH",
                    }
                )

    remaining_lots = [
        {
            "symbol": symbol,
            "position_side": "BOTH",
            "side": e["side"],
            "order_id": e["order_id"],
            "price": e["price"],
            "qty": e["qty"],
            "remaining_qty": e["qty"],
            "time_ms": e["time"],
            "fee_rate": e.get("fee_rate", 0.0),
        }
        for e in open_entries
        if e["qty"] > 0.0001
    ]

    if return_open_lots:
        return positions, remaining_lots
    return positions


def match_orders_to_positions(
    orders: List[Dict],
    symbol: str,
    fees_map: Optional[Dict[int, float]] = None,
    presorted: bool = False,
    initial_open_lots: Optional[List[Dict]] = None,
    return_open_lots: bool = False,
) -> Union[List[Dict], Tuple[List[Dict], List[Dict]]]:
    """Match orders to closed positions (handles partial fills)."""
    if fees_map is None:
        fees_map = {}

    total_fees = sum(fees_map.values())
    long_positions = []
    short_positions = []
    one_way_orders = []

    has_explicit_fees = False
    for o in orders:
        if o.get("commission") is not None or o.get("fee") is not None:
            has_explicit_fees = True
            break
        oid = o.get("orderId") if o.get("orderId") is not None else o.get("order_id")
        otime = o.get("updateTime") if o.get("updateTime") is not None else o.get("time")
        if oid is not None and oid in fees_map and oid != 0:
            has_explicit_fees = True
            break
        if otime is not None and otime in fees_map:
            has_explicit_fees = True
            break

    if not has_explicit_fees and initial_open_lots:
        for lot in initial_open_lots:
            if float(lot.get("fee_rate", 0.0)) != 0.0:
                has_explicit_fees = True
                break

    # Pre-compute total qty per timestamp for orders falling back to fees_map[otime]
    # so multiple orders executing in the same millisecond share that fee instead of duplicating it.
    qty_by_time_fallback: Dict[int, float] = {}
    for o in orders:
        oqty = float(o.get("executedQty", 0.0) or 0.0)
        if oqty <= 0:
            continue
        if o.get("commission") is not None or o.get("fee") is not None:
            continue
        oid = o.get("orderId") if o.get("orderId") is not None else o.get("order_id")
        if oid is not None and oid in fees_map and oid != 0:
            continue
        otime = o.get("updateTime") if o.get("updateTime") is not None else o.get("time")
        if otime is not None and otime in fees_map:
            qty_by_time_fallback[otime] = qty_by_time_fallback.get(otime, 0.0) + oqty

    used_fee_keys = set()

    def _get_order_fee_rate(o: Dict, executed_qty: float) -> float:
        if executed_qty <= 0:
            return 0.0
        if o.get("commission") is not None:
            return -float(o["commission"]) / executed_qty
        if o.get("fee") is not None:
            return float(o["fee"]) / executed_qty
        oid = o.get("orderId") if o.get("orderId") is not None else o.get("order_id")
        otime = o.get("updateTime") if o.get("updateTime") is not None else o.get("time")
        if oid is not None and oid in fees_map and oid != 0:
            used_fee_keys.add(oid)
            return float(fees_map[oid]) / executed_qty
        if otime is not None and otime in fees_map:
            used_fee_keys.add(otime)
            shared_qty = qty_by_time_fallback.get(otime, executed_qty)
            return float(fees_map[otime]) / shared_qty if shared_qty > 0 else 0.0
        return 0.0

    iterable_orders = orders if presorted else sorted(orders, key=lambda x: x["updateTime"])
    for order in iterable_orders:
        if float(order["executedQty"]) <= 0:
            continue

        side = order["side"]
        position_side = order["positionSide"]
        qty = float(order["executedQty"])
        price = float(order["avgPrice"])
        order_time = order["updateTime"]
        liquidation = is_liquidation_order(order)
        fee_rate = _get_order_fee_rate(order, qty)

        order_id = order.get("orderId") if order.get("orderId") is not None else order.get("order_id")

        if position_side == "BOTH":
            one_way_orders.append(
                {
                    "side": side,
                    "price": price,
                    "qty": qty,
                    "time": order_time,
                    "order_id": order_id,
                    "is_liquidation": liquidation,
                    "fee_rate": fee_rate,
                }
            )
            continue

        if position_side == "LONG" and side == "BUY":
            long_positions.append(
                {
                    "type": "entry",
                    "price": price,
                    "qty": qty,
                    "time": order_time,
                    "order_id": order_id,
                    "fee_rate": fee_rate,
                }
            )
        elif position_side == "LONG" and side == "SELL":
            long_positions.append(
                {
                    "type": "exit",
                    "price": price,
                    "qty": qty,
                    "time": order_time,
                    "order_id": order_id,
                    "is_liquidation": liquidation,
                    "fee_rate": fee_rate,
                }
            )

        if position_side == "SHORT" and side == "SELL":
            short_positions.append(
                {
                    "type": "entry",
                    "price": price,
                    "qty": qty,
                    "time": order_time,
                    "order_id": order_id,
                    "fee_rate": fee_rate,
                }
            )
        elif position_side == "SHORT" and side == "BUY":
            short_positions.append(
                {
                    "type": "exit",
                    "price": price,
                    "qty": qty,
                    "time": order_time,
                    "order_id": order_id,
                    "is_liquidation": liquidation,
                    "fee_rate": fee_rate,
                }
            )

    long_lots_init = [l for l in (initial_open_lots or []) if str(l.get("position_side", "")).upper() == "LONG"]
    short_lots_init = [l for l in (initial_open_lots or []) if str(l.get("position_side", "")).upper() == "SHORT"]
    one_way_lots_init = [l for l in (initial_open_lots or []) if str(l.get("position_side", "BOTH")).upper() in ("BOTH", "")]

    long_positions_matched, long_remaining_lots = match_position_side(
        long_positions, symbol, "LONG", initial_open_lots=long_lots_init, return_open_lots=True
    )
    short_positions_matched, short_remaining_lots = match_position_side(
        short_positions, symbol, "SHORT", initial_open_lots=short_lots_init, return_open_lots=True
    )
    one_way_positions_matched, one_way_remaining_lots = match_one_way_orders(
        one_way_orders, symbol, initial_open_lots=one_way_lots_init, return_open_lots=True
    )

    all_positions = (
        long_positions_matched
        + short_positions_matched
        + one_way_positions_matched
    )
    all_open_lots = (
        long_remaining_lots
        + short_remaining_lots
        + one_way_remaining_lots
    )

    if has_explicit_fees:
        residual_fees = sum(v for k, v in fees_map.items() if k not in used_fee_keys)
        positions_missing_explicit = [p for p in all_positions if p.get("explicit_fee", 0.0) == 0.0]
        targets = positions_missing_explicit if positions_missing_explicit else all_positions
        extra_by_idx: Dict[int, float] = {}
        if residual_fees != 0 and targets:
            total_weight = sum(pos["weight"] for pos in targets)
            if total_weight > 0:
                for pos in targets:
                    extra_by_idx[id(pos)] = (pos["weight"] / total_weight) * residual_fees
            else:
                total_qty = sum(pos["qty"] for pos in targets)
                for pos in targets:
                    extra_by_idx[id(pos)] = (pos["qty"] / total_qty) * residual_fees if total_qty > 0 else 0.0
        for pos in all_positions:
            pos["fees"] = pos.get("explicit_fee", 0.0) + extra_by_idx.get(id(pos), 0.0)
            pos["pnl"] = pos["pnl_before_fees"] + pos["fees"]
            pos.pop("explicit_fee", None)
    elif all_positions:
        total_weight = sum(pos["weight"] for pos in all_positions)
        if total_weight > 0 and total_fees != 0:
            for pos in all_positions:
                fee_allocation = (pos["weight"] / total_weight) * total_fees
                pos["fees"] = fee_allocation
                pos["pnl"] = pos["pnl_before_fees"] + fee_allocation
                pos.pop("explicit_fee", None)
        elif total_fees != 0:
            total_qty = sum(pos["qty"] for pos in all_positions)
            for pos in all_positions:
                fee_allocation = (pos["qty"] / total_qty) * total_fees if total_qty > 0 else 0.0
                pos["fees"] = fee_allocation
                pos["pnl"] = pos["pnl_before_fees"] + fee_allocation
                pos.pop("explicit_fee", None)
        else:
            for pos in all_positions:
                pos["fees"] = 0.0
                pos["pnl"] = pos["pnl_before_fees"]
                pos.pop("explicit_fee", None)

    if return_open_lots:
        return all_positions, all_open_lots
    return all_positions
