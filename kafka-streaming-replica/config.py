# Kafka Configuration
KAFKA_CONFIG = {
    'bootstrap_servers': 'localhost:9093',
    'security_protocol': 'SASL_PLAINTEXT',
    'sasl_mechanism': 'PLAIN',
    'sasl_plain_username': 'admin',
    'sasl_plain_password': 'admin'
}

# Topic Configuration
DEFAULT_BOOK_TOPIC = 'book-ratings'
DEFAULT_PROCESSED_TOPIC = 'processed-books'
DEFAULT_CONSUMER_GROUP = 'book-rating-group'

# Streaming Configuration
DEFAULT_STREAM_DELAY = 1.0

# Paths
DATA_DIR = 'data'
BOOKS_FILE = 'data/books.csv'

# External Access Configuration
EXTERNAL_KAFKA_CONFIG = {
    'bootstrap_servers': '0.0.0.0:9093',
    'security_protocol': 'SASL_PLAINTEXT',
    'sasl_mechanism': 'PLAIN',
    'sasl_plain_username': 'admin',
    'sasl_plain_password': 'admin'
}

