FROM confluentinc/cp-kafka:7.4.0

USER root

# Copy and set up initialization script
COPY init.sh /usr/local/bin/init.sh
RUN chmod +x /usr/local/bin/init.sh

# Switch back to appuser for security
USER appuser

# Use default Kafka entrypoint
ENTRYPOINT ["/etc/confluent/docker/run"]