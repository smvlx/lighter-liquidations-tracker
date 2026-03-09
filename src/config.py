import os

class Config:
    """Configuration for Lighter liquidation detector backend."""
    
    # Lighter WebSocket settings
    LIGHTER_WEBSOCKET_URL: str = os.getenv("LIGHTER_WEBSOCKET_URL", "wss://mainnet.zklighter.elliot.ai/stream")
    
    # Telegram settings (required - set via environment variables)
    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHANNEL_ID: str = os.getenv("TELEGRAM_CHANNEL_ID", "")
    
    # Market sync settings (markets are fetched dynamically from API)
    MARKET_SYNC_INTERVAL: int = int(os.getenv("MARKET_SYNC_INTERVAL", "3600"))  # 1 hour
    
    # Liquidation filter settings
    MIN_LIQUIDATION_USD: float = float(os.getenv("MIN_LIQUIDATION_USD", "30000.0"))  # Minimum USD amount for alerts
    
    # App settings
    LOG_LEVEL: str = os.getenv("LOG_LEVEL", "INFO")
    RECONNECT_DELAY: int = int(os.getenv("RECONNECT_DELAY", "5"))
    MAX_RECONNECT_ATTEMPTS: int = int(os.getenv("MAX_RECONNECT_ATTEMPTS", "10"))
    WEBSOCKET_PING_INTERVAL: int = int(os.getenv("WEBSOCKET_PING_INTERVAL", "15"))  # saner defaults for edges/latency
    WEBSOCKET_PING_TIMEOUT: int = int(os.getenv("WEBSOCKET_PING_TIMEOUT", "10"))   # saner timeout
    STATUS_UPDATE_INTERVAL: int = int(os.getenv("STATUS_UPDATE_INTERVAL", "300"))  # 5 minutes
    MAX_CONNECTION_LIFETIME: int = int(os.getenv("MAX_CONNECTION_LIFETIME", "3600"))  # 1 hour max connection
    
    @classmethod
    def validate(cls) -> bool:
        """Validate required configuration."""
        if not cls.TELEGRAM_BOT_TOKEN:
            print("❌ TELEGRAM_BOT_TOKEN not set")
            return False
            
        if not cls.TELEGRAM_CHANNEL_ID:
            print("❌ TELEGRAM_CHANNEL_ID not set")
            return False
            
        print("✅ Configuration validated successfully")
        return True
