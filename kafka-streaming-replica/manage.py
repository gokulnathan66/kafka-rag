#!/usr/bin/env python3
"""
Kafka Book Streaming Management Script
Provides easy commands to manage the streaming pipeline
"""

import argparse
import subprocess
import sys
import json
import time
from kafka_utils import wait_for_kafka, create_topic, KAFKA_CONFIG
from kafka.admin import KafkaAdminClient
from kafka import KafkaConsumer
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class StreamManager:
    def __init__(self):
        self.admin_client = None
    
    def connect_admin(self):
        """Connect to Kafka admin client"""
        if not wait_for_kafka():
            logger.error("Kafka is not available")
            return False
        
        try:
            self.admin_client = KafkaAdminClient(**KAFKA_CONFIG)
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Kafka admin: {e}")
            return False
    
    def list_topics(self):
        """List all Kafka topics"""
        if not self.connect_admin():
            return
        
        try:
            topics = self.admin_client.list_topics()
            print("\n📋 Available Topics:")
            for topic in sorted(topics):
                print(f"  • {topic}")
            print()
        except Exception as e:
            logger.error(f"Failed to list topics: {e}")
        finally:
            if self.admin_client:
                self.admin_client.close()
    
    def create_topics(self):
        """Create default topics"""
        topics_to_create = [
            ("book-ratings", 3, "Raw book rating data"),
            ("processed-books", 3, "Enriched book analytics"),
            ("book-recommendations", 2, "Book recommendation data"),
            ("user-analytics", 2, "User behavior analytics")
        ]
        
        print("\n🔧 Creating topics...")
        for topic_name, partitions, description in topics_to_create:
            if create_topic(topic_name, num_partitions=partitions):
                print(f"  ✅ {topic_name} ({partitions} partitions) - {description}")
            else:
                print(f"  ❌ Failed to create {topic_name}")
    
    def show_topic_info(self, topic_name):
        """Show detailed information about a topic"""
        if not self.connect_admin():
            return
        
        try:
            # Get topic metadata
            metadata = self.admin_client.describe_topics([topic_name])
            topic_metadata = metadata[topic_name]
            
            print(f"\n📊 Topic Information: {topic_name}")
            print(f"  • Partitions: {len(topic_metadata.partitions)}")
            print(f"  • Replication Factor: {len(topic_metadata.partitions[0].replicas) if topic_metadata.partitions else 'N/A'}")
            
            # Get consumer groups
            groups = self.admin_client.list_consumer_groups()
            print(f"  • Consumer Groups: {len(groups)}")
            
        except Exception as e:
            logger.error(f"Failed to get topic info: {e}")
        finally:
            if self.admin_client:
                self.admin_client.close()
    
    def peek_messages(self, topic_name, max_messages=10):
        """Peek at messages in a topic"""
        print(f"\n👀 Peeking at messages in '{topic_name}' (max {max_messages})...")
        
        try:
            consumer = KafkaConsumer(
                topic_name,
                auto_offset_reset='earliest',
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                consumer_timeout_ms=5000,
                **KAFKA_CONFIG
            )
            
            message_count = 0
            for message in consumer:
                if message_count >= max_messages:
                    break
                
                print(f"\n  Message {message_count + 1}:")
                print(f"    Partition: {message.partition}, Offset: {message.offset}")
                print(f"    Timestamp: {message.timestamp}")
                
                # Pretty print the message value
                if isinstance(message.value, dict):
                    for key, value in message.value.items():
                        if isinstance(value, str) and len(value) > 50:
                            value = value[:47] + "..."
                        print(f"    {key}: {value}")
                else:
                    print(f"    Value: {message.value}")
                
                message_count += 1
            
            if message_count == 0:
                print("  No messages found in topic")
            else:
                print(f"\n  Total messages shown: {message_count}")
                
        except Exception as e:
            logger.error(f"Failed to peek messages: {e}")
        finally:
            consumer.close()
    
    def start_component(self, component, **kwargs):
        """Start a streaming component"""
        commands = {
            'producer': ['python3', 'producer.py'],
            'consumer': ['python3', 'consumer.py'],
            'processor': ['python3', 'stream_processor.py'],
            'ui': ['docker-compose', 'up', '-d', 'kafka-ui']
        }
        
        if component not in commands:
            print(f"❌ Unknown component: {component}")
            print(f"Available components: {', '.join(commands.keys())}")
            return
        
        cmd = commands[component].copy()
        
        # Add component-specific arguments
        if component == 'producer' and 'delay' in kwargs:
            cmd.extend(['--delay', str(kwargs['delay'])])
        elif component == 'consumer' and 'topic' in kwargs:
            cmd.extend(['--input-topic', kwargs['topic']])
        elif component == 'processor':
            if 'input_topic' in kwargs:
                cmd.extend(['--input-topic', kwargs['input_topic']])
            if 'output_topic' in kwargs:
                cmd.extend(['--output-topic', kwargs['output_topic']])
        
        print(f"🚀 Starting {component}: {' '.join(cmd)}")
        
        try:
            subprocess.run(cmd, check=True)
        except subprocess.CalledProcessError as e:
            logger.error(f"Failed to start {component}: {e}")
        except KeyboardInterrupt:
            print(f"\n🛑 Stopped {component}")
    
    def health_check(self):
        """Perform health check on the streaming infrastructure"""
        print("\n🏥 Health Check")
        
        # Check Docker containers
        print("\n🐳 Docker Services:")
        try:
            result = subprocess.run(['docker-compose', 'ps'], 
                                  capture_output=True, text=True, check=True)
            print(result.stdout)
        except subprocess.CalledProcessError:
            print("  ❌ Docker Compose not running")
        
        # Check Kafka connectivity
        print("\n🔗 Kafka Connectivity:")
        if wait_for_kafka():
            print("  ✅ Kafka is accessible")
            
            # List topics
            if self.connect_admin():
                try:
                    topics = self.admin_client.list_topics()
                    print(f"  ✅ Found {len(topics)} topics")
                except Exception as e:
                    print(f"  ⚠️  Could not list topics: {e}")
                finally:
                    if self.admin_client:
                        self.admin_client.close()
        else:
            print("  ❌ Kafka is not accessible")
        
        # Check Kafka UI
        print("\n🖥️  Kafka UI:")
        try:
            import requests
            response = requests.get("http://localhost:8080", timeout=5)
            if response.status_code == 200:
                print("  ✅ Kafka UI is accessible at http://localhost:8080")
            else:
                print(f"  ⚠️  Kafka UI returned status {response.status_code}")
        except Exception:
            print("  ❌ Kafka UI is not accessible")

def main():
    parser = argparse.ArgumentParser(description="Kafka Book Streaming Management")
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # List topics command
    subparsers.add_parser('list-topics', help='List all Kafka topics')
    
    # Create topics command
    subparsers.add_parser('create-topics', help='Create default topics')
    
    # Topic info command
    topic_info_parser = subparsers.add_parser('topic-info', help='Show topic information')
    topic_info_parser.add_argument('topic', help='Topic name')
    
    # Peek messages command
    peek_parser = subparsers.add_parser('peek', help='Peek at messages in a topic')
    peek_parser.add_argument('topic', help='Topic name')
    peek_parser.add_argument('--max', type=int, default=10, help='Maximum messages to show')
    
    # Start component commands
    start_parser = subparsers.add_parser('start', help='Start a streaming component')
    start_parser.add_argument('component', choices=['producer', 'consumer', 'processor', 'ui'],
                             help='Component to start')
    start_parser.add_argument('--delay', type=float, help='Producer delay (seconds)')
    start_parser.add_argument('--topic', help='Consumer input topic')
    start_parser.add_argument('--input-topic', help='Processor input topic')
    start_parser.add_argument('--output-topic', help='Processor output topic')
    
    # Health check command
    subparsers.add_parser('health', help='Perform health check')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return
    
    manager = StreamManager()
    
    if args.command == 'list-topics':
        manager.list_topics()
    elif args.command == 'create-topics':
        manager.create_topics()
    elif args.command == 'topic-info':
        manager.show_topic_info(args.topic)
    elif args.command == 'peek':
        manager.peek_messages(args.topic, args.max)
    elif args.command == 'start':
        kwargs = {}
        if hasattr(args, 'delay') and args.delay:
            kwargs['delay'] = args.delay
        if hasattr(args, 'topic') and args.topic:
            kwargs['topic'] = args.topic
        if hasattr(args, 'input_topic') and args.input_topic:
            kwargs['input_topic'] = args.input_topic
        if hasattr(args, 'output_topic') and args.output_topic:
            kwargs['output_topic'] = args.output_topic
        manager.start_component(args.component, **kwargs)
    elif args.command == 'health':
        manager.health_check()

if __name__ == "__main__":
    main()
