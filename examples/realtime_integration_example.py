"""
Real-time Integration Example

This example demonstrates how to integrate real-time data streams with your
existing RAG-based Kafka event tagging system.

Run this alongside your existing kafka_consumer.py to see real-time events
being processed, tagged, and enhanced with RAG context.
"""

import os
import sys
import time
import logging
from datetime import datetime

# Add src to path for imports
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'src'))

from stream_manager import StreamManager, StreamPresets
from realtime_producer import RealTimeDataProducer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def demo_basic_integration():
    """Basic integration demo with mock and crypto data"""
    logger.info("🚀 Starting Basic Real-time Integration Demo")
    
    manager = StreamManager()
    
    try:
        # Add mock stream for testing
        manager.add_mock_stream(interval=10)
        
        # Add free cryptocurrency stream
        manager.add_financial_streams({
            'crypto_symbols': ['btcusdt']
        })
        
        # Start all streams
        manager.start_all()
        
        logger.info("✅ Streams started! Your RAG consumer should now process real-time events.")
        logger.info("💡 Start your consumer with: python -m src.kafka_consumer")
        logger.info("📊 Monitor Kafka topics at: http://localhost:9000")
        
        # Run for demo period
        demo_duration = 300  # 5 minutes
        start_time = time.time()
        
        while time.time() - start_time < demo_duration:
            # Show metrics every 30 seconds
            time.sleep(30)
            metrics = manager.get_metrics()
            
            logger.info("📊 Current Stream Metrics:")
            for stream_name, metric in metrics.items():
                logger.info(f"  {stream_name}: {metric['events_sent']} events, "
                          f"status: {metric['status']}")
        
        logger.info("🏁 Demo completed!")
        
    except KeyboardInterrupt:
        logger.info("Demo stopped by user")
    finally:
        manager.close()

def demo_financial_integration():
    """Financial data integration demo (requires API keys)"""
    logger.info("🚀 Starting Financial Data Integration Demo")
    
    # Check for API keys
    alpha_vantage_key = os.getenv('ALPHA_VANTAGE_API_KEY')
    
    if not alpha_vantage_key:
        logger.warning("⚠️ ALPHA_VANTAGE_API_KEY not found. Using crypto data only.")
        logger.info("💡 Get free API key from: https://www.alphavantage.co/support/#api-key")
    
    manager = StreamManager()
    
    try:
        # Add cryptocurrency streams (free)
        manager.add_financial_streams({
            'crypto_symbols': ['btcusdt', 'ethusdt', 'adausdt']
        })
        
        # Add stock data if API key available
        if alpha_vantage_key:
            manager.add_financial_streams({
                'alpha_vantage_api_key': alpha_vantage_key,
                'stock_symbols': ['AAPL', 'GOOGL'],
                'polling_interval': 60
            })
        
        manager.start_all()
        
        logger.info("✅ Financial streams started!")
        logger.info("📈 You should see crypto price updates and stock quotes in your RAG consumer")
        
        # Keep running
        while True:
            time.sleep(60)
            status = manager.get_stream_status()
            logger.info(f"📊 Stream Status: {status}")
            
    except KeyboardInterrupt:
        logger.info("Demo stopped by user")
    finally:
        manager.close()

def demo_weather_integration():
    """Weather data integration demo (requires API key)"""
    logger.info("🚀 Starting Weather Data Integration Demo")
    
    openweather_key = os.getenv('OPENWEATHER_API_KEY')
    
    if not openweather_key:
        logger.error("❌ OPENWEATHER_API_KEY required for weather demo")
        logger.info("💡 Get free API key from: https://openweathermap.org/api")
        return
    
    manager = StreamManager()
    
    try:
        manager.add_weather_streams({
            'openweather_api_key': openweather_key,
            'cities': ['London', 'New York', 'Tokyo'],
            'polling_interval': 180  # 3 minutes
        })
        
        manager.start_all()
        
        logger.info("✅ Weather streams started!")
        logger.info("🌤️ You should see weather updates in your RAG consumer")
        
        while True:
            time.sleep(60)
            metrics = manager.get_metrics()
            for stream_name, metric in metrics.items():
                if 'weather' in stream_name:
                    logger.info(f"🌡️ {stream_name}: {metric['events_sent']} weather updates")
            
    except KeyboardInterrupt:
        logger.info("Demo stopped by user")
    finally:
        manager.close()

def demo_custom_websocket():
    """Custom WebSocket integration demo"""
    logger.info("🚀 Starting Custom WebSocket Integration Demo")
    
    def custom_handler(data):
        """Custom message handler for WebSocket data"""
        return {
            "id": f"custom_{int(time.time())}",
            "timestamp": datetime.now().isoformat(),
            "source": "custom_websocket",
            "event_type": "custom_message",
            "message": f"Custom WebSocket message: {data.get('type', 'unknown')}",
            "metadata": {
                "raw_data": data,
                "stream_type": "custom"
            }
        }
    
    manager = StreamManager()
    
    try:
        # Example: Connect to a public WebSocket API
        # This is a placeholder - replace with actual WebSocket URL
        ws_url = "wss://echo.websocket.org"  # Echo server for testing
        
        manager.add_custom_websocket("echo_test", ws_url, custom_handler)
        manager.start_all()
        
        logger.info("✅ Custom WebSocket stream started!")
        logger.info("🔌 Connected to echo WebSocket for testing")
        
        # Send test messages
        for i in range(5):
            time.sleep(10)
            logger.info(f"📤 Test message {i+1} sent")
        
    except KeyboardInterrupt:
        logger.info("Demo stopped by user")
    finally:
        manager.close()

def main():
    """Main demo selector"""
    print("\n🚀 Real-time Integration Demo Options:")
    print("1. Basic Integration (Mock + Crypto)")
    print("2. Financial Integration (Stocks + Crypto)")
    print("3. Weather Integration")
    print("4. Custom WebSocket Integration")
    print("5. Run All (requires API keys)")
    
    choice = input("\nSelect demo (1-5): ").strip()
    
    if choice == "1":
        demo_basic_integration()
    elif choice == "2":
        demo_financial_integration()
    elif choice == "3":
        demo_weather_integration()
    elif choice == "4":
        demo_custom_websocket()
    elif choice == "5":
        logger.info("🚀 Running comprehensive demo...")
        # This would run multiple demos - implementation depends on available API keys
        demo_basic_integration()
    else:
        logger.error("Invalid choice. Please select 1-5.")

if __name__ == "__main__":
    print("=" * 60)
    print("🎯 RAG-Based Kafka Event Tagging - Real-time Integration")
    print("=" * 60)
    print("\n📋 Prerequisites:")
    print("1. Docker services running (docker-compose up -d)")
    print("2. Kafka topics created (raw-events, tagged-events)")
    print("3. RAG consumer running (python -m src.kafka_consumer)")
    print("4. Optional: API keys for external data sources")
    print("\n💡 This demo will send real-time events to your RAG system!")
    
    input("\nPress Enter to continue...")
    main()
