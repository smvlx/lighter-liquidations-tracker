#!/usr/bin/env python3
"""
Market Syncer Module
Fetches market data from Lighter funding rates API.
"""

import httpx
from typing import Dict
from loguru import logger

FUNDING_RATES_URL = "https://mainnet.zklighter.elliot.ai/api/v1/funding-rates"


async def fetch_markets(timeout: int = 30) -> Dict[int, str]:
    """Fetch all Lighter markets from the funding rates API.

    Args:
        timeout: Request timeout in seconds

    Returns:
        Dict mapping market_id (int) to symbol (str)

    Raises:
        Exception: If API request fails
    """
    try:
        async with httpx.AsyncClient(timeout=float(timeout)) as client:
            resp = await client.get(FUNDING_RATES_URL)
            if resp.status_code != 200:
                raise Exception(f"API returned status {resp.status_code}")
            data = resp.json()

        markets = {}
        for entry in data.get("funding_rates", []):
            if entry.get("exchange") == "lighter":
                market_id = entry.get("market_id")
                symbol = entry.get("symbol")
                if market_id is not None and symbol:
                    markets[market_id] = symbol

        logger.info(f"📊 Fetched {len(markets)} markets from Lighter API")
        return markets

    except httpx.HTTPError as e:
        logger.error(f"❌ Failed to fetch markets from API: {e}")
        raise
    except Exception as e:
        logger.error(f"❌ Error fetching markets: {e}")
        raise
