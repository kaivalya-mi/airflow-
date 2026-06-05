FROM python:3.12-slim

WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    git \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy dbt project files
COPY dbt_project.yml .
COPY profiles.yml .
COPY models/ models/

# dbt command will be passed by Airflow DockerOperator
ENTRYPOINT ["dbt"]
