#!/usr/bin/env python3
"""
Kafka Consumer - Consumes movie rating data from Kafka
Based on the original data-streams project
"""

import argparse
import signal
import sys
from kafka_utils import wait_for_kafka, create_consumer
import logging
import json
from datetime import datetime

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class MovieRatingConsumer:
    def __init__(self, topic_name="movie-ratings", group_id="movie-rating-group"):
        self.topic_name = topic_name
        self.group_id = group_id
        self.consumer = None
        self.running = True
        self.message_count = 0
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"Received signal {signum}. Shutting down gracefully...")
        self.running = False
    
    def process_message(self, message):
        """Process a single message"""
        try:
            self.message_count += 1
            
            # Extract message data
            user_id = message['userId']
            movie = message['movie']
            rating = message['rating']
            timestamp = message['timestamp']
            
            # Convert timestamp to readable format
            readable_time = datetime.fromtimestamp(timestamp).strftime('%Y-%m-%d %H:%M:%S')
            
            # Format output
            output = (
                f"[Kafka] Message #{self.message_count} | "
                f"User {user_id} rated '{movie['title']}' ({', '.join(movie['genres'])}) "
                f"→ {rating}/5.0 stars | Time: {readable_time}"
            )
            
            print(output)
            
            # Log summary every 50 messages
            if self.message_count % 50 == 0:
                logger.info(f"Processed {self.message_count} messages")
                
        except KeyError as e:
            logger.error(f"Missing key in message: {e}")
        except Exception as e:
            logger.error(f"Error processing message: {e}")
    
    def start_consuming(self):
        """Start consuming messages from Kafka"""
        logger.info("Starting Kafka consumer...")
        
        # Wait for Kafka to be ready
        if not wait_for_kafka():
            logger.error("Kafka is not available. Please start Kafka first.")
            return
        
        # Create consumer
        self.consumer = create_consumer(self.topic_name, self.group_id)
        if not self.consumer:
            logger.error("Failed to create Kafka consumer")
            return
        
        logger.info(f"Consuming messages from topic '{self.topic_name}' with group '{self.group_id}'")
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
                logger.info(f"Consumer closed. Total messages processed: {self.message_count}")

def main():
    parser = argparse.ArgumentParser(description="Kafka Movie Rating Consumer")
    parser.add_argument("--topic", default="movie-ratings", help="Kafka topic name")
    parser.add_argument("--group", default="movie-rating-group", help="Consumer group ID")
    
    args = parser.parse_args()
    
    consumer = MovieRatingConsumer(topic_name=args.topic, group_id=args.group)
    consumer.start_consuming()

if __name__ == "__main__":
    main()

