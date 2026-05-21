#!/usr/bin/env python3
"""
Lighter Liquidation Detection Backend
Monitors top markets via WebSocket and sends liquidation alerts to Telegram.
"""

import asyncio
import json
import time
import contextlib
from datetime import datetime
from typing import Dict, Any, List, Optional, Set
import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException
from telegram import Bot
from telegram.error import TelegramError
from loguru import logger

from config import Config
from market_syncer import fetch_markets


class LiquidationDetector:
    """Main liquidation detection backend."""
    
    def __init__(self):
        self.config = Config()
        self.bot = Bot(token=self.config.TELEGRAM_BOT_TOKEN)
        self.websocket = None
        self.is_running = False
        self.reconnect_attempts = 0
        self.liquidation_count = 0
        self.trade_count = 0
        self.last_status_time = time.time()
        self.status_interval = self.config.STATUS_UPDATE_INTERVAL  # Show status every 5 minutes
        self.last_message_time = time.time()  # Track last message received for health monitoring
        self.connection_start_time = time.time()  # Track connection lifetime
        self.max_connection_lifetime = self.config.MAX_CONNECTION_LIFETIME  # Configurable max connection lifetime
        
        # Dynamic market tracking (populated from API)
        self.market_names: Dict[int, str] = {}
        self.subscribed_markets: Set[int] = set()
        
        # Setup logging
        logger.remove()
        logger.add(
            "logs/liquidation_detector.log",
            rotation="1 day",
            retention="7 days",
            level=self.config.LOG_LEVEL
        )
        logger.add(
            lambda msg: print(msg, end=""),
            level=self.config.LOG_LEVEL
        )
    
    async def start(self):
        """Start the liquidation detection service."""
        logger.info("🚀 Starting Lighter Liquidation Detection Backend")
        logger.info(f"📱 Telegram Channel: {self.config.TELEGRAM_CHANNEL_ID}")
        
        if not self.config.validate():
            logger.error("❌ Configuration validation failed")
            return
        
        # Fetch markets from API at startup
        try:
            self.market_names = await fetch_markets()
            logger.info(f"📊 Loaded {len(self.market_names)} markets from API")
        except Exception as e:
            logger.error(f"❌ Failed to fetch markets at startup: {e}")
            logger.error("❌ Cannot start without market data")
            return
        
        self.is_running = True
        
        # Start periodic market sync task
        sync_task = asyncio.create_task(self._periodic_market_sync())
        
        try:
            while self.is_running:
                try:
                    await self._connect_and_monitor()
                    # Reset reconnect attempts on successful connection
                    self.reconnect_attempts = 0
                except Exception as e:
                    logger.error(f"❌ Connection error: {e}")
                    await self._handle_reconnect()
        finally:
            sync_task.cancel()
            try:
                await sync_task
            except asyncio.CancelledError:
                pass
    
    async def stop(self):
        """Stop the liquidation detection service."""
        self.is_running = False
    
    async def _connect_and_monitor(self):
        """Connect to WebSocket and monitor for liquidations."""
        logger.info(f"🔗 Connecting to {self.config.LIGHTER_WEBSOCKET_URL}")
        
        # Reset connection start time
        self.connection_start_time = time.time()

        try:
            async with websockets.connect(
                self.config.LIGHTER_WEBSOCKET_URL,
                ping_interval=60,
                ping_timeout=30,
                close_timeout=10,
                open_timeout=20,
                max_size=2**20,
                compression=None,
                max_queue=64,
            ) as ws:
                self.websocket = ws
                logger.info("✅ WebSocket connected successfully")

                await self._subscribe_to_markets(ws)
                logger.info("🎯 Starting message loop...")

                # Enhanced message loop with better error handling and health monitoring
                try:
                    while True:
                        try:
                            # Check connection lifetime to prevent policy violations
                            connection_age = time.time() - self.connection_start_time
                            if connection_age > self.max_connection_lifetime:
                                logger.info(f"🔄 Proactive reconnection after {connection_age:.0f}s (lifetime limit)")
                                raise ConnectionClosed(1000, "Proactive reconnection - lifetime limit")
                            
                            # Wait for message with timeout to check connection health
                            message = await asyncio.wait_for(ws.recv(), timeout=60.0)
                            self.last_message_time = time.time()  # Update last message time
                            
                            if isinstance(message, str):
                                try:
                                    data = json.loads(message)
                                except Exception:
                                    data = None
                                if isinstance(data, dict) and data.get("type") == "ping":
                                    await ws.send('{"type":"pong"}')
                                    logger.debug("💓 Responded to app-level ping")
                                    continue
                            
                            await self._process_message(message)
                            
                        except asyncio.TimeoutError:
                            # No message received in 60 seconds, check connection health
                            time_since_last_message = time.time() - self.last_message_time
                            connection_age = time.time() - self.connection_start_time
                            
                            # Check if we're approaching lifetime limit
                            if connection_age > (self.max_connection_lifetime * 0.9):  # 90% of lifetime
                                logger.info(f"🔄 Preemptive reconnection at {connection_age:.0f}s (approaching lifetime limit)")
                                raise ConnectionClosed(1000, "Preemptive reconnection - approaching lifetime limit")
                            
                            if time_since_last_message > 120:  # 2 minutes without any message
                                logger.warning(f"⚠️ No messages received for {time_since_last_message:.0f}s, connection may be stale")
                                # Send a manual ping to test connection
                                try:
                                    await ws.send('{"type":"ping"}')
                                    logger.debug("💓 Sent manual ping to test connection")
                                except Exception as e:
                                    logger.error(f"❌ Failed to send manual ping: {e}")
                                    raise ConnectionClosed(1011, "Manual ping failed")
                            continue
                            
                        except ConnectionClosed as e:
                            # Handle specific policy violation errors
                            if e.code == 1008:
                                logger.warning(f"🚫 Policy violation detected (code {e.code}): {e.reason}")
                                logger.info("🔄 Will reconnect with fresh connection")
                            else:
                                logger.warning(f"🔚 WebSocket connection closed (code {e.code}): {e.reason}")
                            raise
                            
                        except Exception as e:
                            error_str = str(e)
                            # Handle policy violation errors that come as regular exceptions
                            if "1008" in error_str or "policy violation" in error_str.lower():
                                logger.warning(f"🚫 Policy violation detected: {e}")
                                logger.info("🔄 Will reconnect with fresh connection")
                                raise ConnectionClosed(1008, "Policy violation detected")
                            else:
                                logger.error(f"❌ Error processing message: {e}")
                                # Continue processing other messages for non-critical errors
                                continue
                            
                except ConnectionClosed as e:
                    logger.warning(f"🔚 WebSocket connection closed in message loop: {e}")
                    raise
                except Exception as e:
                    logger.error(f"❌ Error in message loop: {e}")
                    raise
                        
                logger.warning("🔚 Message loop ended - WebSocket closed")
                
        except ConnectionClosed as e:
            # Mark policy violations for extended reconnection delay
            if e.code == 1008:
                self._last_error_was_policy_violation = True
                logger.error(f"❌ WebSocket policy violation (code {e.code}): {e}")
            else:
                logger.error(f"❌ WebSocket connection closed: {e}")
            raise
        except WebSocketException as e:
            # Check if this is a policy violation in exception form
            error_str = str(e)
            if "1008" in error_str or "policy violation" in error_str.lower():
                self._last_error_was_policy_violation = True
                logger.error(f"❌ WebSocket policy violation exception: {e}")
            else:
                logger.error(f"❌ WebSocket exception: {e}")
            raise
        except Exception as e:
            # Check if this is a policy violation in exception form
            error_str = str(e)
            if "1008" in error_str or "policy violation" in error_str.lower():
                self._last_error_was_policy_violation = True
                logger.error(f"❌ Policy violation error: {e}")
            else:
                logger.error(f"❌ Unexpected error in connection: {e}")
            raise
    
    async def _subscribe_to_markets(self, ws):
        """Subscribe to trade channels for all markets.

        Sends subscriptions in small batches and drains incoming ACKs between batches
        so we never exceed Lighter's 50-inflight-message limit and the whole burst
        finishes well before the first keepalive ping fires.
        """
        market_ids = sorted(self.market_names.keys())
        logger.info(f"📡 Subscribing to {len(market_ids)} markets...")

        batch_size = 25  # well under Lighter's 50-inflight cap
        for i, market_id in enumerate(market_ids):
            try:
                await ws.send(json.dumps({"type": "subscribe", "channel": f"trade/{market_id}"}))
                self.subscribed_markets.add(market_id)

                if (i + 1) % batch_size == 0 or (i + 1) == len(market_ids):
                    logger.info(f"📡 Sent {i+1}/{len(market_ids)} subscriptions, draining ACKs...")
                    await self._drain_subscription_acks(ws, expected=batch_size)
                else:
                    await asyncio.sleep(0.02)
            except Exception as e:
                logger.error(f"❌ Failed to subscribe to market {market_id}: {e}")
                raise

        logger.info(f"✅ All {len(market_ids)} market subscriptions sent")

    async def _drain_subscription_acks(self, ws, expected: int, timeout: float = 5.0):
        """Read pending messages so subscription ACKs don't pile up in the recv buffer.

        Returns after `expected` ACKs are seen or after `timeout` seconds of silence.
        Any non-ACK messages (trades, pings) are processed normally so we don't drop them.
        """
        seen = 0
        deadline = time.time() + timeout
        while seen < expected and time.time() < deadline:
            try:
                remaining = max(0.1, deadline - time.time())
                message = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except asyncio.TimeoutError:
                return

            self.last_message_time = time.time()
            if isinstance(message, str):
                try:
                    data = json.loads(message)
                except Exception:
                    data = None
                if isinstance(data, dict):
                    msg_type = data.get("type")
                    if msg_type == "subscribed/trade":
                        seen += 1
                        continue
                    if msg_type == "ping":
                        await ws.send('{"type":"pong"}')
                        continue
            # Anything else (trade update, etc.) — process it
            await self._process_message(message)
    
    async def _subscribe_to_market_ids(self, market_ids: List[int]):
        """Subscribe to specific market IDs (for new markets discovered during sync)."""
        if not self.websocket:
            logger.warning("⚠️ Cannot subscribe to new markets - no active WebSocket connection")
            return
            
        logger.info(f"📡 Subscribing to {len(market_ids)} new markets...")
        
        for market_id in market_ids:
            try:
                await self.websocket.send(json.dumps({"type": "subscribe", "channel": f"trade/{market_id}"}))
                self.subscribed_markets.add(market_id)
                symbol = self.market_names.get(market_id, f"Market {market_id}")
                logger.info(f"📡 Subscribed to new market: {market_id} ({symbol})")
                await asyncio.sleep(0.1)
            except Exception as e:
                logger.error(f"❌ Failed to subscribe to new market {market_id}: {e}")
    
    async def _periodic_market_sync(self):
        """Periodically sync markets from API and subscribe to new ones."""
        while self.is_running:
            # Wait for sync interval (default 1 hour)
            await asyncio.sleep(self.config.MARKET_SYNC_INTERVAL)
            
            if not self.is_running:
                break
                
            logger.info("🔄 Running periodic market sync...")
            
            try:
                new_markets = await fetch_markets()
                new_ids = set(new_markets.keys()) - self.subscribed_markets
                
                if new_ids:
                    logger.info(f"🆕 Found {len(new_ids)} new markets: {sorted(new_ids)}")
                    self.market_names.update(new_markets)
                    await self._subscribe_to_market_ids(sorted(new_ids))
                else:
                    logger.info("✅ No new markets found")
                    
            except Exception as e:
                logger.warning(f"⚠️ Periodic market sync failed: {e} - will retry next cycle")
    
    async def _process_message(self, message: str):
        """Process incoming WebSocket message."""
        try:
            data = json.loads(message)
            
            # Check if this is a trade update
            if data.get("type") == "update/trade":
                await self._process_trade_update(data)
            elif data.get("type") == "subscribed/trade":
                logger.info(f"✅ Subscribed to trade channel: {data.get('channel')}")
            elif data.get("type") == "ping":
                # This should be handled in the reader loop, but log for debugging
                logger.debug(f"💓 Received app-level ping: {data}")
            elif data.get("type") == "pong":
                logger.debug(f"💓 Received app-level pong: {data}")
            elif data.get("type") == "error":
                logger.error(f"❌ Server error: {data}")
            else:
                logger.debug(f"📨 Received message type: {data.get('type', 'unknown')}")
                
        except json.JSONDecodeError as e:
            logger.error(f"❌ Failed to parse JSON: {e}")
            logger.debug(f"Raw message: {message[:200]}...")  # Truncate long messages
    
    async def _process_trade_update(self, data: Dict[str, Any]):
        """Process trade update and check for liquidations."""
        channel = data.get("channel", "")
        liquidation_trades = data.get("liquidation_trades")
        trades = data.get("trades", [])
        
        # Count total trades received
        total_trades_in_update = len(trades) + (len(liquidation_trades) if liquidation_trades else 0)
        self.trade_count += total_trades_in_update
        
        # Check for liquidations - prioritize liquidation_trades field
        liquidations_found = []
        
        # First check dedicated liquidation_trades field
        if liquidation_trades and len(liquidation_trades) > 0:
            liquidations_found.extend(liquidation_trades)
        
        # Only check regular trades if no liquidations in dedicated field
        if not liquidations_found:
            liquidation_trades_in_regular = [
                trade for trade in trades 
                if trade.get("type") == "liquidation"
            ]
            liquidations_found.extend(liquidation_trades_in_regular)
        
        # Handle liquidations if found
        if liquidations_found:
            await self._handle_liquidations(liquidations_found, channel)
        
        # Show periodic status message
        current_time = time.time()
        if current_time - self.last_status_time >= self.status_interval:
            await self._show_status_update()
            self.last_status_time = current_time
    
    async def _show_status_update(self):
        """Show periodic status update."""
        logger.info(f"📊 Status Update: {self.trade_count} trades received, {self.liquidation_count} liquidations detected")
    
    async def _handle_liquidations(self, liquidations: List[Dict[str, Any]], channel: str):
        """Handle liquidation trades and send to Telegram."""
        for liquidation in liquidations:
            # Check USD amount filter
            usd_amount = float(liquidation.get("usd_amount", "0"))
            if usd_amount < self.config.MIN_LIQUIDATION_USD:
                logger.debug(f"⏭️ Skipping liquidation ${usd_amount:.2f} (below ${self.config.MIN_LIQUIDATION_USD} threshold)")
                continue
            
            self.liquidation_count += 1
            
            logger.warning(f"🚨 LIQUIDATION DETECTED! #{self.liquidation_count}")
            logger.info(f"   Channel: {channel}")
            logger.info(f"   Trade ID: {liquidation.get('trade_id')}")
            logger.info(f"   Size: {liquidation.get('size')}")
            logger.info(f"   Price: ${liquidation.get('price')}")
            logger.info(f"   USD Amount: ${liquidation.get('usd_amount')}")
            
            # Log full liquidation message for debugging
            logger.info(f"🔍 FULL LIQUIDATION MESSAGE:")
            logger.info(f"   Raw liquidation data: {json.dumps(liquidation, indent=2)}")
            
            # Send to Telegram
            await self._send_telegram_alert(liquidation, channel)
    
    async def _send_telegram_alert(self, liquidation: Dict[str, Any], channel: str):
        """Send liquidation alert to Telegram channel."""
        try:
            # Create message
            message = self._format_liquidation_message(liquidation, channel)
            
            # Send to Telegram
            await self.bot.send_message(
                chat_id=self.config.TELEGRAM_CHANNEL_ID,
                text=message,
                parse_mode='Markdown',
                disable_web_page_preview=True
            )
            
            logger.info(f"📱 Liquidation alert sent to Telegram")
            
        except TelegramError as e:
            logger.error(f"❌ Failed to send Telegram message: {e}")
        except Exception as e:
            logger.error(f"❌ Unexpected error sending Telegram message: {e}")
    
    def _format_liquidation_message(self, liquidation: Dict[str, Any], channel: str) -> str:
        """Format liquidation data for Telegram message."""
        market_id = liquidation.get("market_id", "Unknown")
        size = float(liquidation.get("size", "0"))
        price = float(liquidation.get("price", "0"))
        usd_amount = float(liquidation.get("usd_amount", "0"))
        is_maker_ask = liquidation.get("is_maker_ask", False)
        tx_hash = liquidation.get("tx_hash", "")
        
        # Debug: Log liquidation data to understand available fields
        logger.debug(f"🔍 Liquidation data fields: {list(liquidation.keys())}")
        logger.debug(f"🔍 tx_hash value: '{tx_hash}'")
        
        # Get market name from dynamically loaded market data
        market_name = self.market_names.get(market_id, f"Market {market_id}")
        
        # Determine liquidation type based on position direction
        # is_maker_ask: true = maker was selling, SHORT position liquidated (forced to buy)
        # is_maker_ask: false = maker was buying, LONG position liquidated (forced to sell)
        
        if is_maker_ask:
            # Maker was selling, SHORT position liquidated (forced to buy at higher price)
            liquidation_type = "Short"
            emoji = "🟢"
        else:
            # Maker was buying, LONG position liquidated (forced to sell at lower price)
            liquidation_type = "Long"
            emoji = "🔴"
        
        # Format USD amount
        if usd_amount >= 1_000_000:
            usd_formatted = f"${usd_amount/1_000_000:.1f}M"
        elif usd_amount >= 1_000:
            usd_formatted = f"${usd_amount/1_000:.1f}k"
        else:
            usd_formatted = f"${usd_amount:.2f}"
        
        # Format price with dynamic precision for 6-7 total digits
        def format_price(price: float) -> str:
            """Format price with appropriate precision to show 6-7 significant digits."""
            if price >= 10000:
                # >= $10,000: show whole numbers only (e.g., $45,000)
                return f"${price:,.0f}"
            elif price >= 1000:
                # >= $1,000: show 1 decimal (e.g., $1,234.5)
                return f"${price:,.1f}"
            elif price >= 100:
                # >= $100: show 2 decimals (e.g., $123.45)
                return f"${price:,.2f}"
            elif price >= 10:
                # >= $10: show 3 decimals (e.g., $12.345)
                return f"${price:,.3f}"
            elif price >= 1:
                # >= $1: show 4 decimals (e.g., $1.2345)
                return f"${price:,.4f}"
            elif price >= 0.1:
                # >= $0.1: show 5 decimals (e.g., $0.12345)
                return f"${price:.5f}"
            elif price >= 0.01:
                # >= $0.01: show 6 decimals (e.g., $0.012345)
                return f"${price:.6f}"
            elif price > 0:
                # < $0.01: show 7 decimals (e.g., $0.0012345)
                return f"${price:.7f}"
            else:
                # Handle zero or negative prices
                return f"${price:.2f}"
        
        price_formatted = format_price(price)
        
        # Create transaction link
        tx_link = ""
        if tx_hash:
            # Use Telegram markdown format for hyperlinks - Lighter explorer logs
            # Link preview disabled at message level
            tx_link = f" 🔗 [tx](https://app.lighter.xyz/explorer/logs/{tx_hash})"
        
        # Create simplified message
        message = f"{emoji} #{market_name} {liquidation_type} Liquidation: {usd_formatted} @ {price_formatted}{tx_link}"
        
        return message
    
    async def _handle_reconnect(self):
        """Handle reconnection logic with exponential backoff."""
        self.reconnect_attempts += 1
        
        # Log reconnection cycle status
        if self.reconnect_attempts > self.config.MAX_RECONNECT_ATTEMPTS:
            logger.warning(f"🔄 Completed reconnection cycle ({self.config.MAX_RECONNECT_ATTEMPTS} attempts)")
            logger.info("🔄 Starting new reconnection cycle with longer delays...")
            # Reset attempts but use longer base delay for next cycle
            self.reconnect_attempts = 1
        
        # Exponential backoff with extended delays after max attempts
        base_delay = self.config.RECONNECT_DELAY
        if self.reconnect_attempts > self.config.MAX_RECONNECT_ATTEMPTS:
            # Use longer delays for subsequent cycles (30s base instead of 5s)
            base_delay = 30
        
        delay = min(base_delay * (2 ** (self.reconnect_attempts - 1)), 300)  # Max 5 minutes
        
        # Add extra delay for policy violations to avoid hitting server limits
        if hasattr(self, '_last_error_was_policy_violation') and self._last_error_was_policy_violation:
            delay = max(delay, 60)  # Minimum 1 minute delay for policy violations
            logger.warning(f"🚫 Policy violation detected - using extended delay")
            self._last_error_was_policy_violation = False
        
        logger.warning(f"🔄 Reconnecting in {delay} seconds... (Attempt {self.reconnect_attempts})")
        await asyncio.sleep(delay)
        
        # Reset connection tracking
        self.connection_start_time = time.time()
        
        # Reset reconnect attempts on successful connection
        # This will be done in the main loop when connection succeeds
