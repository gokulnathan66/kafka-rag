#!/usr/bin/env python3
"""
Kafka Consumer - Consumes book rating data from Kafka
Adapted for books.csv streaming with processing pipeline
"""

import argparse
import signal
import sys
from kafka_utils import wait_for_kafka, create_consumer, create_producer, create_topic
from config import DEFAULT_BOOK_TOPIC, DEFAULT_PROCESSED_TOPIC, DEFAULT_CONSUMER_GROUP
import logging
import json
from datetime import datetime
import statistics

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class BookRatingConsumer:
    def __init__(self, input_topic=DEFAULT_BOOK_TOPIC, output_topic=DEFAULT_PROCESSED_TOPIC, 
                 group_id=DEFAULT_CONSUMER_GROUP, process_and_forward=False):
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.group_id = group_id
        self.process_and_forward = process_and_forward
        self.consumer = None
        self.producer = None
        self.running = True
        self.message_count = 0
        self.book_stats = {}  # Track statistics per book
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"Received signal {signum}. Shutting down gracefully...")
        self.running = False
    
    def update_book_stats(self, message):
        """Update book statistics"""
        book_id = message['bookId']
        rating = message['rating']
        
        if book_id not in self.book_stats:
            self.book_stats[book_id] = {
                'title': message['title'],
                'ratings': [],
                'total_ratings': 0,
                'avg_rating': 0.0,
                'last_updated': message['timestamp']
            }
        
        self.book_stats[book_id]['ratings'].append(rating)
        self.book_stats[book_id]['total_ratings'] += 1
        self.book_stats[book_id]['avg_rating'] = statistics.mean(self.book_stats[book_id]['ratings'])
        self.book_stats[book_id]['last_updated'] = message['timestamp']
    
    def create_processed_message(self, original_message):
        """Create a processed message with enriched data"""
        book_id = original_message['bookId']
        stats = self.book_stats.get(book_id, {})
        
        processed_message = {
            'bookId': book_id,
            'title': original_message['title'],
            'latest_rating': original_message['rating'],
            'userId': original_message['userId'],
            'original_timestamp': original_message['timestamp'],
            'processed_timestamp': int(datetime.now().timestamp()),
            'total_ratings': stats.get('total_ratings', 1),
            'average_rating': round(stats.get('avg_rating', original_message['rating']), 2),
            'message_type': 'processed_book_rating',
            'processing_stage': 'enriched'
        }
        
        return processed_message
    
    def process_message(self, message):
        """Process a single message"""
        try:
            self.message_count += 1
            
            # Extract message data
            book_id = message['bookId']
            user_id = message['userId']
            rating = message['rating']
            timestamp = message['timestamp']
            title = message['title']
            
            # Update statistics
            self.update_book_stats(message)
            
            # Convert timestamp to readable format
            readable_time = datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')
            
            # Format output
            avg_rating = self.book_stats[book_id]['avg_rating']
            total_ratings = self.book_stats[book_id]['total_ratings']
            
            output = (
                f"[Kafka Consumer] Message #{self.message_count} | "
                f"User {user_id} rated '{title[:50]}...' "
                f"→ {rating}/5.0 (Avg: {avg_rating:.2f}, Total: {total_ratings}) | "
                f"Time: {readable_time}"
            )
            
            print(output)
            
            # If processing and forwarding, send to output topic
            if self.process_and_forward and self.producer:
                processed_msg = self.create_processed_message(message)
                future = self.producer.send(self.output_topic, value=processed_msg)
                
                # Log processing every 50 messages
                if self.message_count % 50 == 0:
                    logger.info(f"Processed and forwarded {self.message_count} messages to '{self.output_topic}'")
            
            # Log summary every 100 messages
            if self.message_count % 100 == 0:
                logger.info(f"Processed {self.message_count} messages. Tracking {len(self.book_stats)} unique books")
                
        except KeyError as e:
            logger.error(f"Missing key in message: {e}")
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    def start_consuming(self):
        """Start consuming messages from Kafka"""
        logger.info("Starting Kafka Book Consumer...")
        
        # Wait for Kafka to be ready
        if not wait_for_kafka():
            logger.error("Kafka is not available. Please start Kafka first.")
            return
        
        # Create consumer
        self.consumer = create_consumer(self.input_topic, self.group_id)
        if not self.consumer:
            logger.error("Failed to create Kafka consumer")
            return
        
        # Create producer if processing and forwarding
        if self.process_and_forward:
            # Create output topic
            if not create_topic(self.output_topic):
                logger.error(f"Failed to create output topic '{self.output_topic}'")
                return
            
            self.producer = create_producer()
            if not self.producer:
                logger.error("Failed to create Kafka producer for forwarding")
                return
            
            logger.info(f"Processing mode enabled: {self.input_topic} -> {self.output_topic}")
        
        logger.info(f"Consuming messages from topic '{self.input_topic}' with group '{self.group_id}'")
        logger.info("Press Ctrl+C to stop consuming...")
        
        try:
            while self.running:
                # Poll for messages with timeout
                message_batch = self.consumer.poll(timeout_ms=1000)
                
                if not message_batch:
                    continue
                
                # Process each message in the batch
                for topic_partition, messages in message_batch.items():
                    for message in messages:
                        if not self.running:
                            break
                        
                        try:
                            self.process_message(message.value)
                        except Exception as e:
                            logger.error(f"Error processing message: {e}")
                
        except Exception as e:
            logger.error(f"Error during consumption: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.close()
            logger.info(f"Consumer closed. Total messages processed: {self.message_count}")
            logger.info(f"Final stats: Tracked {len(self.book_stats)} unique books")

def main():
    parser = argparse.ArgumentParser(description="Kafka Book Rating Consumer")
    parser.add_argument("--input-topic", default=DEFAULT_BOOK_TOPIC, help="Input Kafka topic name")
    parser.add_argument("--output-topic", default=DEFAULT_PROCESSED_TOPIC, help="Output Kafka topic name")
    parser.add_argument("--group", default=DEFAULT_CONSUMER_GROUP, help="Consumer group ID")
    parser.add_argument("--process", action="store_true", 
                       help="Enable processing mode: consume from input topic and produce to output topic")
    
    args = parser.parse_args()
    
    consumer = BookRatingConsumer(
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        group_id=args.group,
        process_and_forward=args.process
    )
    consumer.start_consuming()

if __name__ == "__main__":
    main()