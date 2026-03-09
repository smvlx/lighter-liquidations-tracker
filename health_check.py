#!/usr/bin/env python3
"""
Health check endpoint for Railway deployment
"""

import os
import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent / "src"))

from config import Config

def health_check():
    """Simple health check for Railway."""
    try:
        config = Config()
        
        # Basic configuration validation
        if not config.TELEGRAM_BOT_TOKEN:
            return False, "Missing Telegram bot token"
        
        if not config.TELEGRAM_CHANNEL_ID:
            return False, "Missing Telegram channel ID"
        
        return True, "Configuration valid"
        
    except Exception as e:
        return False, f"Health check failed: {e}"

if __name__ == "__main__":
    is_healthy, message = health_check()
    
    if is_healthy:
        print("✅ Health check passed")
        print(f"📝 {message}")
        sys.exit(0)
    else:
        print("❌ Health check failed")
        print(f"📝 {message}")
        sys.exit(1)
