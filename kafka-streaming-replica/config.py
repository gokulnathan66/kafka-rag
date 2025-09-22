# Kafka Configuration
KAFKA_CONFIG = {
    'bootstrap_servers': 'localhost:9093',
    'security_protocol': 'SASL_PLAINTEXT',
    'sasl_mechanism': 'PLAIN',
    'sasl_plain_username': 'admin',
    'sasl_plain_password': 'admin'
}

# Topic Configuration
DEFAULT_TOPIC = 'movie-ratings'
DEFAULT_CONSUMER_GROUP = 'movie-rating-group'

# Streaming Configuration
DEFAULT_STREAM_DELAY = 2.0

# Paths
DATA_DIR = 'data'
MOVIES_FILE = 'data/movies.csv'
RATINGS_FILE = 'data/ratings.csv'

