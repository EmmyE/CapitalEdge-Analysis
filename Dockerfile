# 1. Use the official image (Handles Sentinel and Pathing automatically)
FROM apache/airflow:2.10.2-python3.11

# 2. Set root to install system drivers for Postgres
USER root
RUN apt-get update && apt-get install -y \
    build-essential \
    libpq-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# 3. Switch back to 'airflow' user (Crucial for the 'command not found' fix)
USER airflow
WORKDIR /opt/airflow

# 4. Install your project-specific requirements
# Note: Remove 'apache-airflow' from your requirements.txt
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 5. Copy your DAGs and code
COPY . .