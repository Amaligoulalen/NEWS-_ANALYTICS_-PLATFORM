# ============================================================
# AIRFLOW DOCKERFILE
# Base: apache/airflow:2.8.1-python3.11
# ============================================================

FROM apache/airflow:2.8.1-python3.11

# Switch to root for system package installation
USER root

RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    python3-dev \
    libpq-dev \
    curl \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Switch back to airflow user for pip installs
USER airflow

# Copy requirements and install
COPY requirements.txt /tmp/airflow_requirements.txt
RUN pip install --no-cache-dir -r /tmp/airflow_requirements.txt

# Set working dir
WORKDIR /opt/airflow