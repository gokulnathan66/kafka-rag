#!/usr/bin/env python3
"""
Stream Processor - Demonstrates real-time stream processing
Consumes from one topic, processes data, and produces to another topic
"""

import argparse
import signal
import sys
from kafka_utils import wait_for_kafka, create_consumer, create_producer, create_topic
from config import DEFAULT_BOOK_TOPIC, DEFAULT_PROCESSED_TOPIC
import logging
import json
from datetime import datetime
import statistics
import time

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class BookStreamProcessor:
    def __init__(self, input_topic=DEFAULT_BOOK_TOPIC, output_topic=DEFAULT_PROCESSED_TOPIC, 
                 group_id="stream-processor-group"):
        self.input_topic = input_topic
        self.output_topic = output_topic
        self.group_id = group_id
        self.consumer = None
        self.producer = None
        self.running = True
        self.processed_count = 0
        self.book_analytics = {}
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"Received signal {signum}. Shutting down stream processor...")
        self.running = False
    
    def analyze_book_data(self, message):
        """Perform analytics on book rating data"""
        book_id = message['bookId']
        rating = message['rating']
        
        if book_id not in self.book_analytics:
            self.book_analytics[book_id] = {
                'title': message['title'],
                'ratings': [],
                'rating_sum': 0,
                'rating_count': 0,
                'min_rating': rating,
                'max_rating': rating,
                'first_seen': message['timestamp'],
                'last_updated': message['timestamp'],
                'user_ratings': set()
            }
        
        analytics = self.book_analytics[book_id]
        analytics['ratings'].append(rating)
        analytics['rating_sum'] += rating
        analytics['rating_count'] += 1
        analytics['min_rating'] = min(analytics['min_rating'], rating)
        analytics['max_rating'] = max(analytics['max_rating'], rating)
        analytics['last_updated'] = message['timestamp']
        analytics['user_ratings'].add(message['userId'])
        
        return analytics
    
    def create_enriched_message(self, original_message, analytics):
        """Create enriched message with analytics"""
        book_id = original_message['bookId']
        
        # Calculate statistics
        avg_rating = analytics['rating_sum'] / analytics['rating_count']
        rating_variance = statistics.variance(analytics['ratings']) if len(analytics['ratings']) > 1 else 0
        unique_users = len(analytics['user_ratings'])
        
        # Determine rating category
        rating_category = "poor" if avg_rating < 2.5 else "average" if avg_rating < 4.0 else "excellent"
        
        # Create enriched message
        enriched_message = {
            # Original data
            'bookId': book_id,
            'title': original_message['title'],
            'latest_rating': original_message['rating'],
            'latest_user': original_message['userId'],
            'original_timestamp': original_message['timestamp'],
            
            # Analytics
            'analytics': {
                'total_ratings': analytics['rating_count'],
                'average_rating': round(avg_rating, 2),
                'min_rating': analytics['min_rating'],
                'max_rating': analytics['max_rating'],
                'rating_variance': round(rating_variance, 2),
                'unique_users': unique_users,
                'rating_category': rating_category,
                'first_seen': analytics['first_seen'],
                'last_updated': analytics['last_updated']
            },
            
            # Processing metadata
            'processing': {
                'processed_at': int(time.time()),
                'processed_by': 'BookStreamProcessor',
                'processing_latency_ms': int((time.time() - original_message.get('stream_timestamp', time.time())) * 1000),
                'message_type': 'enriched_book_analytics'
            }
        }
        
        return enriched_message
    
    def process_message(self, message):
        """Process a single message and forward enriched version"""
        try:
            # Analyze the book data
            analytics = self.analyze_book_data(message)
            
            # Create enriched message
            enriched_message = self.create_enriched_message(message, analytics)
            
            # Send to output topic
            future = self.producer.send(self.output_topic, value=enriched_message)
            
            # Wait for message to be sent (optional)
            try:
                record_metadata = future.get(timeout=5)
                self.processed_count += 1
                
                # Log processing progress
                if self.processed_count % 50 == 0:
                    logger.info(f"Processed {self.processed_count} messages. "
                              f"Book '{message['title'][:30]}...' avg rating: {enriched_message['analytics']['average_rating']}")
                    
            except Exception as e:
                logger.error(f"Failed to send enriched message: {e}")
                
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    def start_processing(self):
        """Start the stream processing pipeline"""
        logger.info("Starting Book Stream Processor...")
        
        # Wait for Kafka to be ready
        if not wait_for_kafka():
            logger.error("Kafka is not available. Please start Kafka first.")
            return
        
        # Create output topic if it doesn't exist
        if not create_topic(self.output_topic, num_partitions=3):
            logger.error(f"Failed to create output topic '{self.output_topic}'")
            return
        
        # Create consumer
        self.consumer = create_consumer(self.input_topic, self.group_id)
        if not self.consumer:
            logger.error("Failed to create Kafka consumer")
            return
        
        # Create producer
        self.producer = create_producer()
        if not self.producer:
            logger.error("Failed to create Kafka producer")
            return
        
        logger.info(f"Stream processing pipeline started: {self.input_topic} → {self.output_topic}")
        logger.info("Press Ctrl+C to stop processing...")
        
        try:
            while self.running:
                # Poll for messages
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
            logger.error(f"Error during stream processing: {e}")
        finally:
            if self.consumer:
                self.consumer.close()
            if self.producer:
                self.producer.close()
            logger.info(f"Stream processor stopped. Total processed: {self.processed_count}")
            logger.info(f"Analytics generated for {len(self.book_analytics)} unique books")

def main():
    parser = argparse.ArgumentParser(description="Kafka Book Stream Processor")
    parser.add_argument("--input-topic", default=DEFAULT_BOOK_TOPIC, 
                       help="Input Kafka topic name")
    parser.add_argument("--output-topic", default=DEFAULT_PROCESSED_TOPIC, 
                       help="Output Kafka topic name")
    parser.add_argument("--group", default="stream-processor-group", 
                       help="Consumer group ID")
    
    args = parser.parse_args()
    
    processor = BookStreamProcessor(
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        group_id=args.group
    )
    processor.start_processing()

if __name__ == "__main__":
    main()
