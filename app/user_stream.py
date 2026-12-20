"""
Binance USD-M Futures User Data Stream listener with auto-reconnection.
"""
from __future__ import annotations

import json
import os
import threading
import time
from typing import Optional

import requests
import websocket

from app.database import Database
from app.logger import logger
from app.repositories import TradeRepository


class BinanceUserDataStream:
    """Listen to Binance user data stream with resilient auto-reconnect and persist key events."""

    def __init__(
        self,
        api_key: str,
        db: Database,
        rest_base_url: Optional[str] = None,
        ws_base_url: Optional[str] = None,
        reconnect_delay_seconds: float = 2.0,
        max_reconnect_delay_seconds: float = 60.0,
        processor=None,
    ):
        self.api_key = api_key
        self.db = db
        self.processor = processor
        self.trade_repo = TradeRepository(self.db)
        self.rest_base_url = rest_base_url or os.getenv("BINANCE_FAPI_BASE_URL", "https://fapi.binance.com")
        self.ws_base_url = ws_base_url or os.getenv("BINANCE_FAPI_WS_BASE_URL", "wss://fstream.binance.com")

        self.reconnect_delay_seconds = float(reconnect_delay_seconds)
        self.max_reconnect_delay_seconds = float(max_reconnect_delay_seconds)

        self.listen_key: Optional[str] = None
        self._running = False
        self._is_connected = False
        self._connected_at_ms: int = 0
        self._last_heartbeat_time_ms: int = 0
        self._last_event_time_ms: int = 0
        self._position_pnl_map: dict[tuple[str, str], float] = {}
        self._position_cache_ready = processor is None
        self._multi_asset_account = False
        self._last_snapshot_retry_ts: float = 0.0
        self._ws_app: Optional[websocket.WebSocketApp] = None
        self._supervisor_thread: Optional[threading.Thread] = None
        self._keepalive_thread: Optional[threading.Thread] = None

    @property
    def is_connected(self) -> bool:
        return self._is_connected and self._running

    @property
    def connected_at_ms(self) -> int:
        return self._connected_at_ms

    @property
    def last_heartbeat_time_ms(self) -> int:
        return self._last_heartbeat_time_ms

    @property
    def last_event_time_ms(self) -> int:
        return self._last_event_time_ms

    def start(self):
        if self._running:
            return
        self._running = True

        self._supervisor_thread = threading.Thread(
            target=self._run_supervisor, daemon=True, name="user-stream-supervisor"
        )
        self._supervisor_thread.start()

        self._keepalive_thread = threading.Thread(
            target=self._keepalive_loop, daemon=True, name="user-stream-keepalive"
        )
        self._keepalive_thread.start()
        logger.info("User data stream supervisor started")

    def stop(self):
        if not self._running:
            return
        self._running = False
        self._is_connected = False

        if self._ws_app:
            try:
                self._ws_app.close()
            except Exception as exc:
                logger.warning(f"Failed to close user stream websocket: {exc}")

        # Delete listenKey on stop to release server-side resources
        if self.listen_key:
            self._delete_listen_key(self.listen_key)
            self.listen_key = None

        logger.info("User data stream stopped")

    def _create_listen_key(self) -> bool:
        url = f"{self.rest_base_url}/fapi/v1/listenKey"
        try:
            response = requests.post(url, headers={"X-MBX-APIKEY": self.api_key}, timeout=10)
            response.raise_for_status()
            data = response.json()
            self.listen_key = data.get("listenKey")
            if not self.listen_key:
                logger.warning("listenKey missing in Binance response")
                return False
            logger.info("Obtained Binance user stream listenKey")
            return True
        except Exception as exc:
            logger.warning(f"Failed to create listenKey: {exc}")
            return False

    def _delete_listen_key(self, key: str):
        url = f"{self.rest_base_url}/fapi/v1/listenKey"
        try:
            requests.delete(url, headers={"X-MBX-APIKEY": self.api_key}, params={"listenKey": key}, timeout=5)
        except Exception:
            pass

    def _keepalive_loop(self):
        # Keepalive every 25 minutes (Binance listenKey expires in 60 minutes)
        keepalive_interval = 25 * 60
        while self._running:
            time.sleep(keepalive_interval)
            if not self._running or not self.listen_key:
                continue

            try:
                url = f"{self.rest_base_url}/fapi/v1/listenKey"
                response = requests.put(
                    url,
                    headers={"X-MBX-APIKEY": self.api_key},
                    params={"listenKey": self.listen_key},
                    timeout=10,
                )
                response.raise_for_status()
                logger.debug("listenKey keepalive success")
            except requests.exceptions.HTTPError as exc:
                status_code = exc.response.status_code if exc.response is not None else None
                logger.warning(f"listenKey keepalive HTTP error: {status_code}, invalidating key")
                # Invalid listenKey; close current WS so supervisor reconnects with fresh key
                self.listen_key = None
                if self._ws_app:
                    try:
                        self._ws_app.close()
                    except Exception:
                        pass
            except Exception as exc:
                logger.warning(f"listenKey keepalive failed: {exc}")

    def _run_supervisor(self):
        backoff = self.reconnect_delay_seconds
        while self._running:
            try:
                if not self.listen_key:
                    if not self._create_listen_key():
                        logger.warning(f"Failed to create listenKey, retrying in {backoff:.1f}s...")
                        time.sleep(backoff)
                        backoff = min(self.max_reconnect_delay_seconds, backoff * 2)
                        continue

                ws_url = f"{self.ws_base_url}/ws/{self.listen_key}"
                logger.info(f"Connecting user data stream to {self.ws_base_url}/ws/...")

                ws_kwargs = {
                    "url": ws_url,
                    "on_open": self._on_open,
                    "on_message": self._on_message,
                    "on_error": self._on_error,
                    "on_close": self._on_close,
                }
                import inspect
                try:
                    sig = inspect.signature(websocket.WebSocketApp.__init__)
                    if "on_ping" in sig.parameters or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
                        ws_kwargs["on_ping"] = self._on_ping
                    if "on_pong" in sig.parameters or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()):
                        ws_kwargs["on_pong"] = self._on_pong
                except Exception:
                    pass

                self._ws_app = websocket.WebSocketApp(**ws_kwargs)

                conn_started_at = time.time()
                self._ws_app.run_forever(ping_interval=20, ping_timeout=10)
                if time.time() - conn_started_at > 5.0:
                    backoff = self.reconnect_delay_seconds
            except Exception as exc:
                logger.error(f"User stream exception in supervisor loop: {exc}")
            finally:
                self._is_connected = False
                if self.processor is not None:
                    self._position_cache_ready = False

            if not self._running:
                break

            logger.warning(
                f"User data stream connection lost. Reconnecting in {backoff:.1f}s..."
            )
            # Invalidate old key so a fresh one is acquired upon reconnect
            self.listen_key = None
            time.sleep(backoff)
            backoff = min(self.max_reconnect_delay_seconds, backoff * 2)

    def _on_open(self, _ws):
        now_ms = int(time.time() * 1000)
        self._is_connected = True
        self._connected_at_ms = now_ms
        self._last_heartbeat_time_ms = now_ms
        if self.processor is not None and not self._refresh_position_pnl_snapshot():
            logger.warning("User stream 未取得完整持仓快照，暂不写入增量余额记录")
        logger.info("User data stream WebSocket connection established")

    def _refresh_position_pnl_snapshot(self) -> bool:
        """Seed incremental ACCOUNT_UPDATE state from Binance's full position snapshot."""
        if self.processor is None:
            self._position_cache_ready = True
            return True

        self._position_cache_ready = False
        try:
            positions = self.processor.get_real_positions()
            if positions is None:
                return False
            risk_positions = getattr(self.processor, "_latest_position_risk", None)
            if risk_positions is None:
                return False

            pnl_by_position = {}
            meta_by_position = {}
            for position in risk_positions:
                symbol = str(position.get("symbol") or "").upper()
                if not symbol:
                    raise ValueError("positionRisk 缺少 symbol")
                qty = float(position["positionAmt"])
                if abs(qty) < 1e-6:
                    continue
                if not symbol.endswith("USDT"):
                    self._multi_asset_account = True
                side = str(position.get("positionSide") or "BOTH").upper()
                if side not in ("BOTH", "LONG", "SHORT"):
                    raise ValueError(f"positionRisk 持仓方向无效: {symbol} {side}")
                pnl_by_position[(symbol, side)] = float(position["unRealizedProfit"])
                try:
                    ep = float(position.get("entryPrice", 0.0))
                    if ep > 0:
                        meta_by_position[(symbol, side)] = {"entry_price": ep, "qty": qty}
                except (ValueError, TypeError):
                    pass

            self._position_pnl_map = pnl_by_position
            self._position_meta = meta_by_position
            self._last_unrealized_pnl = sum(pnl_by_position.values())
            self._position_cache_ready = True
            return True
        except Exception as exc:
            logger.warning(f"User stream 持仓快照同步失败: {exc}")
            return False

    def _on_ping(self, _ws, message):
        self._last_heartbeat_time_ms = int(time.time() * 1000)

    def _on_pong(self, _ws, message):
        self._last_heartbeat_time_ms = int(time.time() * 1000)

    def _on_message(self, _ws, message: str):
        try:
            payload = json.loads(message)
        except json.JSONDecodeError:
            logger.debug("Ignoring non-JSON user stream message")
            return

        event_type = payload.get("e", "UNKNOWN")
        event_time = payload.get("E") or int(time.time() * 1000)
        self._last_event_time_ms = event_time

        try:
            self.trade_repo.save_ws_event(event_type, event_time, payload)
        except Exception as exc:
            logger.warning(f"Failed to save ws event: {exc}")

        if event_type == "ACCOUNT_UPDATE":
            self._handle_account_update(payload)

    def _handle_account_update(self, payload: dict):
        if not self._position_cache_ready:
            now = time.time()
            if self.processor is not None and (now - self._last_snapshot_retry_ts >= 30.0):
                self._last_snapshot_retry_ts = now
                self._refresh_position_pnl_snapshot()
            if not self._position_cache_ready:
                return
        account_info = payload.get("a", {})
        balances = account_info.get("B", [])
        positions = account_info.get("P", [])

        has_non_usdt_balance = any(
            str(b.get("a") or "").upper() not in ("", "USDT")
            and (abs(float(b.get("wb", 0) or 0)) > 1e-9 or abs(float(b.get("cw", 0) or 0)) > 1e-9)
            for b in balances
        )
        has_non_usdt_position = any(
            (str(p.get("ma") or "").upper() not in ("", "USDT"))
            or (bool(p.get("s")) and not str(p.get("s")).upper().endswith("USDT"))
            for p in positions
        )
        if has_non_usdt_balance or has_non_usdt_position:
            self._multi_asset_account = True

        if getattr(self, "_multi_asset_account", False):
            get_balance = getattr(self.processor, "get_account_balance", None)
            if callable(get_balance):
                balance_info = get_balance()
                if balance_info:
                    self.trade_repo.save_balance_history(
                        balance=balance_info["margin_balance"],
                        wallet_balance=balance_info["wallet_balance"],
                    )
                    logger.info(
                        "User stream multi-asset balance synced via REST: "
                        f"{balance_info['margin_balance']:.2f} USDT (Wallet: {balance_info['wallet_balance']:.2f})"
                    )
                else:
                    logger.warning("Skipping multi-asset WS balance update: REST account balance returned None")
            else:
                logger.warning("Skipping multi-asset WS balance update: processor.get_account_balance unavailable")
            return

        usdt = None
        for balance in balances:
            if balance.get("a") == "USDT":
                usdt = balance
                break

        if not usdt:
            return

        try:
            wallet_balance = float(usdt.get("wb", 0))
            cross_wallet = float(usdt.get("cw", wallet_balance))
        except (TypeError, ValueError):
            return

        closed_known_position = False
        updated_positions = set()
        if positions:
            for p in positions:
                sym = str(p.get("s", "")).upper()
                ps = str(p.get("ps") or p.get("positionSide") or "BOTH").upper()
                if p.get("ma") == "USDT" or sym.endswith("USDT"):
                    try:
                        qty = float(p["pa"])
                        up = float(p.get("up", 0.0))
                        if abs(qty) < 1e-6:
                            closed_known_position = closed_known_position or (sym, ps) in self._position_pnl_map
                            self._position_pnl_map.pop((sym, ps), None)
                            if hasattr(self, "_position_meta"):
                                self._position_meta.pop((sym, ps), None)
                        else:
                            self._position_pnl_map[(sym, ps)] = up
                            updated_positions.add((sym, ps))
                            if not hasattr(self, "_position_meta"):
                                self._position_meta = {}
                            ep = float(p.get("ep", 0.0))
                            if ep > 0:
                                self._position_meta[(sym, ps)] = {"entry_price": ep, "qty": qty}
                    except (KeyError, ValueError, TypeError):
                        pass

        # 校正未在此次增量事件中更新的其他仓位的陈旧未实现盈亏，避免多仓时保证金余额跳变
        if self._position_pnl_map and len(self._position_pnl_map) > len(updated_positions):
            try:
                from app.services.market_price_service import MarketPriceService
                meta_map = getattr(self, "_position_meta", {})
                for (sym, ps), meta in meta_map.items():
                    if (sym, ps) in self._position_pnl_map and (sym, ps) not in updated_positions:
                        mp, _ = MarketPriceService.get_symbol_cached_price(sym)
                        if mp and mp > 0:
                            ep = meta.get("entry_price", 0.0)
                            qty = meta.get("qty", 0.0)
                            if ep > 0 and abs(qty) > 1e-6:
                                if ps == "SHORT" or (ps == "BOTH" and qty < 0):
                                    self._position_pnl_map[(sym, ps)] = (ep - mp) * abs(qty)
                                else:
                                    self._position_pnl_map[(sym, ps)] = (mp - ep) * abs(qty)
            except Exception:
                pass

        if self._position_pnl_map:
            total_up = sum(self._position_pnl_map.values())
            self._last_unrealized_pnl = total_up
            margin_balance = wallet_balance + total_up
        elif closed_known_position:
            self._last_unrealized_pnl = 0.0
            margin_balance = wallet_balance
        elif hasattr(self, "_last_unrealized_pnl"):
            margin_balance = wallet_balance + self._last_unrealized_pnl
        else:
            margin_balance = cross_wallet

        # Persist as balance history snapshot
        try:
            self.trade_repo.save_balance_history(balance=margin_balance, wallet_balance=wallet_balance)
            logger.info(f"User stream balance updated: {margin_balance:.2f} USDT (Wallet: {wallet_balance:.2f}, Cross: {cross_wallet:.2f})")
        except Exception as exc:
            logger.warning(f"Failed to persist balance history from user stream: {exc}")


    def _on_error(self, _ws, error):
        logger.warning(f"User stream websocket error: {error}")

    def _on_close(self, _ws, status_code, msg):
        self._is_connected = False
        if self.processor is not None:
            self._position_cache_ready = False
        logger.warning(f"User stream websocket closed: status={status_code}, msg={msg}")
