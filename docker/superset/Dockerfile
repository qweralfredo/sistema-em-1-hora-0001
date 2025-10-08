FROM apache/superset:latest

# Switch to root to install packages
USER root

# Install additional packages including netcat for health checks
RUN apt-get update && apt-get install -y netcat-openbsd && \
    pip install --no-cache-dir \
    duckdb \
    duckdb-engine \
    psycopg2-binary && \
    rm -rf /var/lib/apt/lists/*

# Copy configuration files
COPY superset_config.py /app/superset_config.py
COPY bootstrap.sh /app/bootstrap.sh

# Make bootstrap script executable
RUN chmod +x /app/bootstrap.sh

# Create directories
RUN mkdir -p /app/superset_home /app/data

# Switch back to superset user
USER superset

# Set working directory
WORKDIR /app

EXPOSE 8088
CMD ["/app/bootstrap.sh"]