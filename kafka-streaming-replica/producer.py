#!/usr/bin/env python3
"""
Kafka Producer - Streams book rating data to Kafka
Adapted for books.csv streaming
"""

import csv
import json
import time
import argparse
from kafka_utils import wait_for_kafka, create_topic, create_producer
from config import DEFAULT_BOOK_TOPIC, DEFAULT_STREAM_DELAY, BOOKS_FILE
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class BookRatingProducer:
    def __init__(self, topic_name=DEFAULT_BOOK_TOPIC, stream_delay=DEFAULT_STREAM_DELAY):
        self.topic_name = topic_name
        self.stream_delay = stream_delay
        self.producer = None
        
    def generate_book_messages(self):
        """Generator that yields book rating messages"""
        while True:  # Infinite loop for continuous streaming
            try:
                with open(BOOKS_FILE, 'r', encoding='utf-8') as file:
                    csv_reader = csv.DictReader(file)
                    for row in csv_reader:
                        # Create enriched book message
                        message = {
                            'bookId': row['bookId'],
                            'userId': row['userId'],
                            'rating': float(row['rating']),
                            'timestamp': int(row['timestamp']),
                            'title': row['title'],
                            'message_type': 'book_rating',
                            'stream_timestamp': int(time.time())
                        }
                        yield message
                        
            except FileNotFoundError:
                logger.error(f"Books file not found: {BOOKS_FILE}")
                break
            except Exception as e:
                logger.error(f"Error reading books: {e}")
                break
    
    def start_streaming(self):
        """Start the streaming process"""
        logger.info("Starting Kafka Book Producer...")
        
        # Wait for Kafka to be ready
        if not wait_for_kafka():
            logger.error("Kafka is not available. Please start Kafka first.")
            return
        
        # Create topic if it doesn't exist
        if not create_topic(self.topic_name):
            logger.error(f"Failed to create topic '{self.topic_name}'")
            return
        
        # Create producer
        self.producer = create_producer()
        if not self.producer:
            logger.error("Failed to create Kafka producer")
            return
        
        # Start streaming
        logger.info(f"Starting to stream book data to topic '{self.topic_name}' with {self.stream_delay}s delay")
        logger.info("Press Ctrl+C to stop streaming...")
        
        try:
            message_count = 0
            for message in self.generate_book_messages():
                # Send message to Kafka
                future = self.producer.send(self.topic_name, value=message)
                
                # Optional: Wait for message to be sent
                try:
                    record_metadata = future.get(timeout=10)
                    message_count += 1
                    
                    # Log every 100th message
                    if message_count % 100 == 0:
                        logger.info(f"Sent {message_count} messages. Latest: User {message['userId']} rated '{message['title'][:50]}...' - {message['rating']}/5.0")
                    
                except Exception as e:
                        logger.error(f"Failed to send message: {e}")
                
                # Wait before sending next message
                time.sleep(self.stream_delay)
                
        except KeyboardInterrupt:
            logger.info("Stopping producer...")
        except Exception as e:
            logger.error(f"Error during streaming: {e}")
        finally:
            if self.producer:
                self.producer.close()
                logger.info("Producer closed")

def main():
    parser = argparse.ArgumentParser(description="Kafka Book Rating Producer")
    parser.add_argument("--topic", default=DEFAULT_BOOK_TOPIC, help="Kafka topic name")
    parser.add_argument("--delay", type=float, default=DEFAULT_STREAM_DELAY, 
                       help="Delay between messages in seconds (0.1-10.0)")
    
    args = parser.parse_args()
    
    # Validate delay
    if not 0.1 <= args.delay <= 10.0:
        logger.error("Delay must be between 0.1 and 10.0 seconds")
        return
    
    producer = BookRatingProducer(topic_name=args.topic, stream_delay=args.delay)
    producer.start_streaming()

if __name__ == "__main__":
    main()