from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, NoBrokersAvailable
from time import sleep
import json
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Kafka Configuration
KAFKA_CONFIG = {
    'bootstrap_servers': 'localhost:9093',
    'security_protocol': 'SASL_PLAINTEXT',
    'sasl_mechanism': 'PLAIN',
    'sasl_plain_username': 'admin',
    'sasl_plain_password': 'admin'
}

def wait_for_kafka(max_retries=30):
    """Wait for Kafka to be available"""
    retries = 0
    while retries < max_retries:
        try:
            admin_client = KafkaAdminClient(**KAFKA_CONFIG)
            topics = admin_client.list_topics()
            logger.info(f"Kafka is ready! Available topics: {topics}")
            admin_client.close()
            return True
        except Exception as e:
            retries += 1
            logger.info(f"Waiting for Kafka... (attempt {retries}/{max_retries})")
            sleep(2)
    
    logger.error("Kafka is not available after maximum retries")
    return False

def create_topic(topic_name, num_partitions=1, replication_factor=1):
    """Create a Kafka topic if it doesn't exist"""
    try:
        admin_client = KafkaAdminClient(**KAFKA_CONFIG)
        
        # Check if topic already exists
        existing_topics = admin_client.list_topics()
        if topic_name in existing_topics:
            logger.info(f"Topic '{topic_name}' already exists")
            admin_client.close()
            return True
        
        # Create new topic
        topic = NewTopic(
            name=topic_name,
            num_partitions=num_partitions,
            replication_factor=replication_factor
        )
        
        admin_client.create_topics([topic], validate_only=False)
        logger.info(f"Topic '{topic_name}' created successfully")
        admin_client.close()
        return True
        
    except TopicAlreadyExistsError:
        logger.info(f"Topic '{topic_name}' already exists")
        return True
    except Exception as e:
        logger.error(f"Failed to create topic '{topic_name}': {e}")
        return False

def create_producer():
    """Create a Kafka producer"""
    max_retries = 10
    retries = 0
    
    while retries < max_retries:
        try:
            producer = KafkaProducer(
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                **KAFKA_CONFIG
            )
            logger.info("Kafka producer created successfully")
            return producer
        except NoBrokersAvailable:
            retries += 1
            logger.info(f"Failed to connect to Kafka (attempt {retries}/{max_retries})")
            sleep(2)
    
    logger.error("Failed to create Kafka producer after maximum retries")
    return None

def create_consumer(topic_name, group_id=None):
    """Create a Kafka consumer"""
    try:
        consumer = KafkaConsumer(
            topic_name,
            group_id=group_id,
            auto_offset_reset='earliest',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            **KAFKA_CONFIG
        )
        logger.info(f"Kafka consumer created for topic '{topic_name}'")
        return consumer
    except Exception as e:
        logger.error(f"Failed to create Kafka consumer: {e}")
        return None
