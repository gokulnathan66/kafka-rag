"""
Real-time Data Producer for RAG-based Kafka Event Tagging System

This module provides real-time data streaming capabilities by connecting to various
data sources (WebSocket APIs, REST APIs, etc.) and feeding them into your existing
RAG-enhanced Kafka consumer pipeline.

Supported Data Sources:
- Financial market data (Binance, Alpha Vantage, Finnhub)
- Weather data (OpenWeatherMap)
- Custom WebSocket streams
- REST API polling
"""

import asyncio
import websocket
import requests
import json
import time
import uuid
import threading
import schedule
from datetime import datetime, timezone
from typing import Dict, List, Optional, Callable
from kafka import KafkaProducer
from config.settings import settings
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class RealTimeDataProducer:
    """Enhanced producer that connects to real-time data sources"""
    
    def __init__(self):
        self.producer = KafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda x: json.dumps(x, default=str).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        self.active_streams = {}
        self.is_running = False
        logger.info("Real-time Data Producer initialized ✅")

    def create_event(self, source: str, event_type: str, message: str, 
                    raw_data: Dict = None, metadata: Dict = None) -> Dict:
        """Create standardized event format for your RAG system"""
        return {
            "id": str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": source,
            "event_type": event_type,
            "message": message,
            "metadata": {
                **(metadata or {}),
                "raw_data": raw_data,
                "stream_type": "realtime"
            }
        }

    def send_event(self, event: Dict) -> None:
        """Send event to Kafka raw-events topic"""
        try:
            future = self.producer.send(
                settings.KAFKA_RAW_EVENTS_TOPIC,
                key=event.get('id'),
                value=event
            )
            future.get(timeout=10)
            logger.info(f"📡 Real-time event sent: {event['source']} - {event['event_type']}")
        except Exception as e:
            logger.error(f"Failed to send real-time event: {e}")

    # =============================================================================
    # FINANCIAL DATA STREAMS
    # =============================================================================

    def start_binance_stream(self, symbol: str = "btcusdt"):
        """Start Binance cryptocurrency WebSocket stream"""
        def on_message(ws, message):
            try:
                data = json.loads(message)
                
                # Transform Binance ticker data to event format
                event = self.create_event(
                    source="binance_api",
                    event_type="price_update",
                    message=f"Price update for {symbol.upper()}: ${float(data.get('c', 0)):.2f}",
                    raw_data=data,
                    metadata={
                        "symbol": symbol.upper(),
                        "price": float(data.get('c', 0)),
                        "volume": float(data.get('v', 0)),
                        "price_change": float(data.get('P', 0)),
                        "high_24h": float(data.get('h', 0)),
                        "low_24h": float(data.get('l', 0))
                    }
                )
                self.send_event(event)
                
            except Exception as e:
                logger.error(f"Error processing Binance message: {e}")

        def on_error(ws, error):
            logger.error(f"Binance WebSocket error: {error}")

        def on_close(ws, close_status_code, close_msg):
            logger.info("Binance WebSocket connection closed")

        def on_open(ws):
            logger.info(f"🚀 Binance WebSocket connected for {symbol.upper()}")

        # Create WebSocket connection
        ws_url = f"wss://stream.binance.com:9443/ws/{symbol}@ticker"
        ws = websocket.WebSocketApp(
            ws_url,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
            on_open=on_open
        )
        
        # Run in separate thread
        def run_websocket():
            ws.run_forever()
        
        thread = threading.Thread(target=run_websocket, daemon=True)
        thread.start()
        self.active_streams['binance'] = {'thread': thread, 'ws': ws}
        
        return ws

    def start_alpha_vantage_polling(self, api_key: str, symbol: str = "AAPL", interval: int = 60):
        """Start Alpha Vantage stock data polling"""
        def fetch_stock_data():
            try:
                url = f"https://www.alphavantage.co/query"
                params = {
                    'function': 'GLOBAL_QUOTE',
                    'symbol': symbol,
                    'apikey': api_key
                }
                
                response = requests.get(url, params=params, timeout=10)
                data = response.json()
                
                if 'Global Quote' in data:
                    quote = data['Global Quote']
                    event = self.create_event(
                        source="alpha_vantage",
                        event_type="stock_quote",
                        message=f"Stock quote for {symbol}: ${quote.get('05. price', 'N/A')}",
                        raw_data=quote,
                        metadata={
                            "symbol": symbol,
                            "price": float(quote.get('05. price', 0)),
                            "change": quote.get('09. change', 'N/A'),
                            "change_percent": quote.get('10. change percent', 'N/A'),
                            "volume": int(quote.get('06. volume', 0))
                        }
                    )
                    self.send_event(event)
                else:
                    logger.warning(f"No data received from Alpha Vantage: {data}")
                    
            except Exception as e:
                logger.error(f"Error fetching Alpha Vantage data: {e}")

        # Schedule polling
        schedule.every(interval).seconds.do(fetch_stock_data)
        
        def run_scheduler():
            while self.is_running:
                schedule.run_pending()
                time.sleep(1)
        
        thread = threading.Thread(target=run_scheduler, daemon=True)
        thread.start()
        self.active_streams['alpha_vantage'] = {'thread': thread}
        
        logger.info(f"🚀 Alpha Vantage polling started for {symbol} (every {interval}s)")

    # =============================================================================
    # WEATHER DATA STREAMS
    # =============================================================================

    def start_weather_polling(self, api_key: str, city: str = "London", interval: int = 300):
        """Start OpenWeatherMap weather data polling"""
        def fetch_weather_data():
            try:
                url = f"http://api.openweathermap.org/data/2.5/weather"
                params = {
                    'q': city,
                    'appid': api_key,
                    'units': 'metric'
                }
                
                response = requests.get(url, params=params, timeout=10)
                data = response.json()
                
                if response.status_code == 200:
                    event = self.create_event(
                        source="openweather_api",
                        event_type="weather_update",
                        message=f"Weather in {city}: {data['main']['temp']}°C, {data['weather'][0]['description']}",
                        raw_data=data,
                        metadata={
                            "city": city,
                            "temperature": data['main']['temp'],
                            "humidity": data['main']['humidity'],
                            "pressure": data['main']['pressure'],
                            "description": data['weather'][0]['description'],
                            "wind_speed": data.get('wind', {}).get('speed', 0)
                        }
                    )
                    self.send_event(event)
                else:
                    logger.warning(f"Weather API error: {data}")
                    
            except Exception as e:
                logger.error(f"Error fetching weather data: {e}")

        # Schedule polling
        schedule.every(interval).seconds.do(fetch_weather_data)
        
        def run_scheduler():
            while self.is_running:
                schedule.run_pending()
                time.sleep(1)
        
        thread = threading.Thread(target=run_scheduler, daemon=True)
        thread.start()
        self.active_streams['weather'] = {'thread': thread}
        
        logger.info(f"🚀 Weather polling started for {city} (every {interval}s)")

    # =============================================================================
    # CUSTOM WEBSOCKET STREAMS
    # =============================================================================

    def start_custom_websocket(self, ws_url: str, name: str, 
                              message_handler: Callable[[Dict], Dict] = None):
        """Start custom WebSocket stream with user-defined message handler"""
        
        def default_handler(data):
            return self.create_event(
                source=f"custom_{name}",
                event_type="websocket_message",
                message=f"Custom WebSocket message from {name}",
                raw_data=data
            )
        
        handler = message_handler or default_handler
        
        def on_message(ws, message):
            try:
                data = json.loads(message)
                event = handler(data)
                if event:
                    self.send_event(event)
            except Exception as e:
                logger.error(f"Error processing custom WebSocket message: {e}")

        def on_error(ws, error):
            logger.error(f"Custom WebSocket error ({name}): {error}")

        def on_close(ws, close_status_code, close_msg):
            logger.info(f"Custom WebSocket connection closed ({name})")

        def on_open(ws):
            logger.info(f"🚀 Custom WebSocket connected ({name})")

        ws = websocket.WebSocketApp(
            ws_url,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
            on_open=on_open
        )
        
        def run_websocket():
            ws.run_forever()
        
        thread = threading.Thread(target=run_websocket, daemon=True)
        thread.start()
        self.active_streams[name] = {'thread': thread, 'ws': ws}
        
        return ws

    # =============================================================================
    # MOCK DATA GENERATION (FOR TESTING)
    # =============================================================================

    def start_mock_stream(self, interval: int = 5):
        """Start mock data stream for testing"""
        mock_events = [
            {
                "source": "mock_security",
                "event_type": "login_attempt",
                "message": "Failed login attempt detected from suspicious IP",
                "metadata": {"ip": "192.168.1.100", "attempts": 5}
            },
            {
                "source": "mock_performance",
                "event_type": "high_latency",
                "message": "API response time exceeded threshold: 2.5s",
                "metadata": {"endpoint": "/api/users", "latency_ms": 2500}
            },
            {
                "source": "mock_business",
                "event_type": "payment_processed",
                "message": "High-value payment processed successfully",
                "metadata": {"amount": 15000, "currency": "USD", "method": "credit_card"}
            }
        ]
        
        def generate_mock_event():
            import random
            template = random.choice(mock_events)
            event = self.create_event(
                source=template["source"],
                event_type=template["event_type"],
                message=template["message"],
                metadata=template["metadata"]
            )
            self.send_event(event)
        
        schedule.every(interval).seconds.do(generate_mock_event)
        
        def run_scheduler():
            while self.is_running:
                schedule.run_pending()
                time.sleep(1)
        
        thread = threading.Thread(target=run_scheduler, daemon=True)
        thread.start()
        self.active_streams['mock'] = {'thread': thread}
        
        logger.info(f"🚀 Mock data stream started (every {interval}s)")

    # =============================================================================
    # CONTROL METHODS
    # =============================================================================

    def start_all_streams(self):
        """Start the producer and all configured streams"""
        self.is_running = True
        logger.info("🚀 All real-time streams started")

    def stop_all_streams(self):
        """Stop all active streams"""
        self.is_running = False
        
        for name, stream_info in self.active_streams.items():
            try:
                if 'ws' in stream_info:
                    stream_info['ws'].close()
                logger.info(f"Stopped stream: {name}")
            except Exception as e:
                logger.error(f"Error stopping stream {name}: {e}")
        
        self.active_streams.clear()
        logger.info("🛑 All real-time streams stopped")

    def get_active_streams(self) -> List[str]:
        """Get list of currently active streams"""
        return list(self.active_streams.keys())

    def close(self):
        """Close the producer and all streams"""
        self.stop_all_streams()
        self.producer.close()
        logger.info("Real-time Data Producer closed")


# =============================================================================
# EXAMPLE USAGE AND CONFIGURATION
# =============================================================================

class StreamConfig:
    """Configuration class for different streaming scenarios"""
    
    @staticmethod
    def financial_trading_setup(producer: RealTimeDataProducer):
        """Setup for financial trading data"""
        # Binance crypto stream
        producer.start_binance_stream("btcusdt")
        producer.start_binance_stream("ethusdt")
        
        # Alpha Vantage stock data (requires API key)
        # producer.start_alpha_vantage_polling("YOUR_API_KEY", "AAPL", 60)
        
        logger.info("📈 Financial trading streams configured")

    @staticmethod
    def iot_monitoring_setup(producer: RealTimeDataProducer):
        """Setup for IoT and monitoring data"""
        # Weather data (requires API key)
        # producer.start_weather_polling("YOUR_API_KEY", "New York", 300)
        
        # Mock IoT sensors
        producer.start_mock_stream(10)
        
        logger.info("🌡️ IoT monitoring streams configured")

    @staticmethod
    def development_setup(producer: RealTimeDataProducer):
        """Setup for development and testing"""
        producer.start_mock_stream(5)
        producer.start_binance_stream("btcusdt")  # Free crypto data
        
        logger.info("🛠️ Development streams configured")


if __name__ == "__main__":
    producer = RealTimeDataProducer()
    
    try:
        # Choose your configuration
        StreamConfig.development_setup(producer)  # Change this as needed
        
        producer.start_all_streams()
        
        logger.info("🚀 Real-time streaming started. Press Ctrl+C to stop...")
        
        # Keep the main thread alive
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        logger.info("Stopping real-time streams...")
    finally:
        producer.close()
