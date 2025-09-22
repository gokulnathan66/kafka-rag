"""
Stream Manager for Real-time Data Integration

This module provides a high-level interface to manage multiple real-time data streams
and integrate them with your existing RAG-based Kafka event tagging system.

Features:
- Easy stream configuration and management
- Health monitoring and auto-restart
- Stream performance metrics
- Integration with existing RAG consumer
"""

import time
import json
import logging
from typing import Dict, List, Optional, Any
from datetime import datetime, timedelta
from dataclasses import dataclass, asdict
from threading import Thread, Event
from src.realtime_producer import RealTimeDataProducer, StreamConfig
from config.settings import settings

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class StreamMetrics:
    """Metrics for monitoring stream performance"""
    stream_name: str
    events_sent: int = 0
    errors: int = 0
    last_event_time: Optional[datetime] = None
    start_time: datetime = None
    status: str = "stopped"  # stopped, running, error
    
    def to_dict(self) -> Dict:
        return {
            **asdict(self),
            'last_event_time': self.last_event_time.isoformat() if self.last_event_time else None,
            'start_time': self.start_time.isoformat() if self.start_time else None,
            'uptime_seconds': (datetime.now() - self.start_time).total_seconds() if self.start_time else 0
        }

class StreamManager:
    """High-level manager for real-time data streams"""
    
    def __init__(self):
        self.producer = RealTimeDataProducer()
        self.metrics: Dict[str, StreamMetrics] = {}
        self.monitoring_thread: Optional[Thread] = None
        self.stop_event = Event()
        self.health_check_interval = 30  # seconds
        logger.info("Stream Manager initialized ✅")

    def add_financial_streams(self, config: Dict[str, Any] = None):
        """Add financial market data streams"""
        config = config or {}
        
        # Cryptocurrency streams (free)
        crypto_symbols = config.get('crypto_symbols', ['btcusdt', 'ethusdt'])
        for symbol in crypto_symbols:
            self.producer.start_binance_stream(symbol)
            self.metrics[f'binance_{symbol}'] = StreamMetrics(
                stream_name=f'binance_{symbol}',
                start_time=datetime.now(),
                status='running'
            )
        
        # Stock data (requires API key)
        if config.get('alpha_vantage_api_key'):
            symbols = config.get('stock_symbols', ['AAPL', 'GOOGL'])
            for symbol in symbols:
                self.producer.start_alpha_vantage_polling(
                    config['alpha_vantage_api_key'], 
                    symbol, 
                    config.get('polling_interval', 60)
                )
                self.metrics[f'alphavantage_{symbol}'] = StreamMetrics(
                    stream_name=f'alphavantage_{symbol}',
                    start_time=datetime.now(),
                    status='running'
                )
        
        logger.info("📈 Financial streams added")

    def add_weather_streams(self, config: Dict[str, Any]):
        """Add weather data streams"""
        if not config.get('openweather_api_key'):
            logger.warning("OpenWeather API key required for weather streams")
            return
        
        cities = config.get('cities', ['London', 'New York', 'Tokyo'])
        interval = config.get('polling_interval', 300)
        
        for city in cities:
            self.producer.start_weather_polling(
                config['openweather_api_key'],
                city,
                interval
            )
            self.metrics[f'weather_{city.lower().replace(" ", "_")}'] = StreamMetrics(
                stream_name=f'weather_{city}',
                start_time=datetime.now(),
                status='running'
            )
        
        logger.info("🌤️ Weather streams added")

    def add_custom_websocket(self, name: str, ws_url: str, message_handler=None):
        """Add custom WebSocket stream"""
        self.producer.start_custom_websocket(ws_url, name, message_handler)
        self.metrics[f'custom_{name}'] = StreamMetrics(
            stream_name=f'custom_{name}',
            start_time=datetime.now(),
            status='running'
        )
        logger.info(f"🔌 Custom WebSocket stream added: {name}")

    def add_mock_stream(self, interval: int = 5):
        """Add mock data stream for testing"""
        self.producer.start_mock_stream(interval)
        self.metrics['mock'] = StreamMetrics(
            stream_name='mock',
            start_time=datetime.now(),
            status='running'
        )
        logger.info("🎭 Mock stream added")

    def start_monitoring(self):
        """Start health monitoring for all streams"""
        def monitor_streams():
            while not self.stop_event.is_set():
                try:
                    self._check_stream_health()
                    self._log_metrics()
                    time.sleep(self.health_check_interval)
                except Exception as e:
                    logger.error(f"Error in stream monitoring: {e}")
                    time.sleep(5)
        
        self.monitoring_thread = Thread(target=monitor_streams, daemon=True)
        self.monitoring_thread.start()
        logger.info("📊 Stream monitoring started")

    def _check_stream_health(self):
        """Check health of all streams"""
        current_time = datetime.now()
        
        for stream_name, metrics in self.metrics.items():
            if metrics.status == 'running':
                # Check if stream has been silent for too long
                if metrics.last_event_time:
                    silence_duration = current_time - metrics.last_event_time
                    if silence_duration > timedelta(minutes=5):  # 5 minutes silence threshold
                        logger.warning(f"⚠️ Stream {stream_name} has been silent for {silence_duration}")
                        metrics.status = 'warning'

    def _log_metrics(self):
        """Log current metrics for all streams"""
        total_events = sum(m.events_sent for m in self.metrics.values())
        total_errors = sum(m.errors for m in self.metrics.values())
        active_streams = len([m for m in self.metrics.values() if m.status == 'running'])
        
        logger.info(f"📊 Streams: {active_streams} active | Events: {total_events} | Errors: {total_errors}")

    def get_metrics(self) -> Dict[str, Dict]:
        """Get current metrics for all streams"""
        return {name: metrics.to_dict() for name, metrics in self.metrics.items()}

    def get_stream_status(self) -> Dict[str, str]:
        """Get status of all streams"""
        return {name: metrics.status for name, metrics in self.metrics.items()}

    def stop_stream(self, stream_name: str):
        """Stop a specific stream"""
        if stream_name in self.metrics:
            self.metrics[stream_name].status = 'stopped'
            logger.info(f"🛑 Stream stopped: {stream_name}")

    def restart_stream(self, stream_name: str):
        """Restart a specific stream (placeholder for future implementation)"""
        logger.info(f"🔄 Restarting stream: {stream_name}")
        # Implementation would depend on stream type

    def start_all(self):
        """Start all configured streams and monitoring"""
        self.producer.start_all_streams()
        self.start_monitoring()
        logger.info("🚀 All streams and monitoring started")

    def stop_all(self):
        """Stop all streams and monitoring"""
        self.stop_event.set()
        self.producer.stop_all_streams()
        
        if self.monitoring_thread:
            self.monitoring_thread.join(timeout=5)
        
        logger.info("🛑 All streams and monitoring stopped")

    def close(self):
        """Clean shutdown"""
        self.stop_all()
        self.producer.close()
        logger.info("Stream Manager closed")


# =============================================================================
# CONFIGURATION PRESETS
# =============================================================================

class StreamPresets:
    """Predefined stream configurations for common use cases"""
    
    @staticmethod
    def crypto_trading():
        """Configuration for cryptocurrency trading"""
        return {
            'financial': {
                'crypto_symbols': ['btcusdt', 'ethusdt', 'adausdt', 'dotusdt']
            }
        }
    
    @staticmethod
    def stock_market(alpha_vantage_key: str):
        """Configuration for stock market monitoring"""
        return {
            'financial': {
                'alpha_vantage_api_key': alpha_vantage_key,
                'stock_symbols': ['AAPL', 'GOOGL', 'MSFT', 'TSLA'],
                'polling_interval': 60
            }
        }
    
    @staticmethod
    def weather_monitoring(openweather_key: str):
        """Configuration for weather monitoring"""
        return {
            'weather': {
                'openweather_api_key': openweather_key,
                'cities': ['London', 'New York', 'Tokyo', 'Sydney'],
                'polling_interval': 300
            }
        }
    
    @staticmethod
    def development_testing():
        """Configuration for development and testing"""
        return {
            'mock': {'interval': 10},
            'financial': {
                'crypto_symbols': ['btcusdt']  # Just one crypto stream for testing
            }
        }

# =============================================================================
# EXAMPLE USAGE
# =============================================================================

def main():
    """Example usage of StreamManager"""
    manager = StreamManager()
    
    try:
        # Choose your configuration
        config = StreamPresets.development_testing()
        
        # Add streams based on configuration
        if 'financial' in config:
            manager.add_financial_streams(config['financial'])
        
        if 'weather' in config:
            manager.add_weather_streams(config['weather'])
        
        if 'mock' in config:
            manager.add_mock_stream(config['mock']['interval'])
        
        # Start everything
        manager.start_all()
        
        logger.info("🚀 Stream Manager running. Press Ctrl+C to stop...")
        
        # Keep running and show periodic status
        while True:
            time.sleep(30)
            status = manager.get_stream_status()
            logger.info(f"📊 Stream Status: {status}")
            
    except KeyboardInterrupt:
        logger.info("Stopping Stream Manager...")
    finally:
        manager.close()

if __name__ == "__main__":
    main()
