#!/usr/bin/env python3
"""
Main entry point for Lighter Liquidation Detection Backend
"""

import asyncio
import os
import sys
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables from .env file (if exists)
load_dotenv(override=True)

# Add src to path
sys.path.insert(0, str(Path(__file__).parent / "src"))

from liquidation_detector import LiquidationDetector
from config import Config

async def run_app():
    """Run the main application."""
    # Create logs directory if it doesn't exist
    Path("logs").mkdir(exist_ok=True)
    
    # Validate configuration
    if not Config.validate():
        print("❌ Configuration validation failed")
        sys.exit(1)
    
    # Create and start the detector
    detector = LiquidationDetector()
    await detector.start()

if __name__ == "__main__":
    try:
        asyncio.run(run_app())
    except KeyboardInterrupt:
        # Fast exit on Ctrl+C
        sys.exit(0)
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)
