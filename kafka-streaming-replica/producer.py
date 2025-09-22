#!/usr/bin/env python3
"""
Kafka Producer - Streams movie rating data to Kafka
Based on the original data-streams project
"""

import csv
import json
import time
import argparse
from kafka_utils import wait_for_kafka, create_topic, create_producer
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class MovieRatingProducer:
    def __init__(self, topic_name="movie-ratings", stream_delay=2.0):
        self.topic_name = topic_name
        self.stream_delay = stream_delay
        self.movies_dict = {}
        self.producer = None
        
    def load_movies(self):
        """Load movie data into memory for enrichment"""
        try:
            with open('data/movies.csv', 'r') as file:
                csv_reader = csv.DictReader(file)
                for row in csv_reader:
                    movie_id = row['movieId']
                    self.movies_dict[movie_id] = {
                        'movieId': movie_id,
                        'title': row['title'],
                        'genres': row['genres'].split('|') if row['genres'] else []
                    }
            logger.info(f"Loaded {len(self.movies_dict)} movies")
        except FileNotFoundError:
            logger.error("movies.csv file not found in data/ directory")
            raise
        except Exception as e:
            logger.error(f"Error loading movies: {e}")
            raise
    
    def generate_rating_messages(self):
        """Generator that yields enriched rating messages"""
        while True:  # Infinite loop for continuous streaming
            try:
                with open('data/ratings.csv', 'r') as file:
                    csv_reader = csv.DictReader(file)
                    for row in csv_reader:
                        movie_id = row['movieId']
                        
                        # Enrich rating with movie information
                        message = {
                            'userId': row['userId'],
                            'movie': self.movies_dict.get(movie_id, {
                                'movieId': movie_id,
                                'title': 'Unknown Movie',
                                'genres': []
                            }),
                            'rating': float(row['rating']),
                            'timestamp': int(row['timestamp'])
                        }
                        yield message
                        
            except FileNotFoundError:
                logger.error("ratings.csv file not found in data/ directory")
                break
            except Exception as e:
                logger.error(f"Error reading ratings: {e}")
                break
    
    def start_streaming(self):
        """Start the streaming process"""
        logger.info("Starting Kafka producer...")
        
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
        
        # Load movie data
        self.load_movies()
        
        # Start streaming
        logger.info(f"Starting to stream data to topic '{self.topic_name}' with {self.stream_delay}s delay")
        
        try:
            message_count = 0
            for message in self.generate_rating_messages():
                # Send message to Kafka
                future = self.producer.send(self.topic_name, value=message)
                
                # Optional: Wait for message to be sent
                try:
                    record_metadata = future.get(timeout=10)
                    message_count += 1
                    
                    # Log every 10th message
                    if message_count % 10 == 0:
                        logger.info(f"Sent {message_count} messages. Latest: User {message['userId']} rated '{message['movie']['title']}' - {message['rating']}/5.0")
                    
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
    parser = argparse.ArgumentParser(description="Kafka Movie Rating Producer")
    parser.add_argument("--topic", default="movie-ratings", help="Kafka topic name")
    parser.add_argument("--delay", type=float, default=2.0, 
                       help="Delay between messages in seconds (0.1-10.0)")
    
    args = parser.parse_args()
    
    # Validate delay
    if not 0.1 <= args.delay <= 10.0:
        logger.error("Delay must be between 0.1 and 10.0 seconds")
        return
    
    producer = MovieRatingProducer(topic_name=args.topic, stream_delay=args.delay)
    producer.start_streaming()

if __name__ == "__main__":
    main()

