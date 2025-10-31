# Kafka Producer

This project produces random vitals data and sends it to a Kafka topic.

## Prerequisites

- Docker
- Docker Compose (optional)
- Kafka broker with SASL/SCRAM-SHA-512 authentication

## Setup

1.  Clone the repository.
2.  Create a `.env` file based on the `.env.example` file and fill in the Kafka broker details, SASL credentials, and output topic.
3.  Install the requirements:
    ```bash
    pip install -r requirements.txt
    ```

## Running the application

### Using Docker

1.  Build the Docker image:
    ```bash
    docker build -t kafka-producer .
    ```
2.  Run the Docker container, making sure to pass the environment variables:
    ```bash
    docker run -d --name kafka-producer --env-file .env kafka-producer
    ```

### Without Docker

1.  Set the environment variables:
    ```bash
    export KAFKA_BROKER=<your_kafka_broker>
    export OUTPUT_TOPIC=<your_output_topic>
    export SASL_USERNAME=<your_sasl_username>
    export SASL_PASSWORD=<your_sasl_password>
    export INTERVAL_MS=1000
    ```
2.  Run the Python script:
    ```bash
    python kafka_producer.py
    ```
