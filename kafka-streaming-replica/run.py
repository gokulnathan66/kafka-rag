#!/usr/bin/env python3
"""
Simple run script to start the Kafka streaming system
Based on the original start.py from data-streams project
"""

import subprocess
import time
import signal
import sys
import argparse
from multiprocessing import Process

def signal_handler(signum, frame):
    print("\nShutting down gracefully...")
    sys.exit(0)

def start_infrastructure():
    """Start Kafka and Zookeeper using Docker Compose"""
    print("🚀 Starting Kafka infrastructure...")
    try:
        # Build and start containers
        subprocess.run(["docker-compose", "build"], check=True)
        subprocess.run(["docker-compose", "up", "-d", "zookeeper", "kafka"], check=True)
        
        print("⏳ Waiting for Kafka to be ready...")
        time.sleep(15)  # Give containers time to start
        
        print("✅ Infrastructure started successfully!")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ Failed to start infrastructure: {e}")
        return False

def run_producer_consumer():
    """Run producer and consumer in separate processes"""
    print("📊 Starting producer and consumer...")
    
    def run_producer():
        subprocess.run([sys.executable, "producer.py", "--delay", "1.0"])
    
    def run_consumer():
        time.sleep(2)  # Give producer a head start
        subprocess.run([sys.executable, "consumer.py"])
    
    # Start processes
    producer_process = Process(target=run_producer)
    consumer_process = Process(target=run_consumer)
    
    producer_process.start()
    consumer_process.start()
    
    try:
        # Wait for processes
        producer_process.join()
        consumer_process.join()
    except KeyboardInterrupt:
        print("\n🛑 Stopping processes...")
        producer_process.terminate()
        consumer_process.terminate()
        producer_process.join()
        consumer_process.join()

def main():
    parser = argparse.ArgumentParser(description="Kafka Streaming System Runner")
    parser.add_argument("--infrastructure-only", action="store_true", 
                       help="Only start infrastructure (Kafka + Zookeeper)")
    parser.add_argument("--skip-infrastructure", action="store_true",
                       help="Skip infrastructure setup (assume already running)")
    
    args = parser.parse_args()
    
    # Setup signal handlers
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        if not args.skip_infrastructure:
            if not start_infrastructure():
                return
        
        if args.infrastructure_only:
            print("🎯 Infrastructure started. Run 'python producer.py' and 'python consumer.py' separately.")
            print("Press Ctrl+C to stop...")
            try:
                while True:
                    time.sleep(1)
            except KeyboardInterrupt:
                pass
        else:
            run_producer_consumer()
            
    except KeyboardInterrupt:
        print("\n👋 Goodbye!")
    finally:
        print("🧹 Cleaning up...")
        subprocess.run(["docker-compose", "down"], capture_output=True)

if __name__ == "__main__":
    main()
