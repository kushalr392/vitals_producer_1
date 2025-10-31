
import json
import os
import time
import random
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configuration from environment variables
KAFKA_BROKER = os.environ.get("KAFKA_BROKER")
OUTPUT_TOPIC = os.environ.get("OUTPUT_TOPIC")
SASL_USERNAME = os.environ.get("SASL_USERNAME")
SASL_PASSWORD = os.environ.get("SASL_PASSWORD")
INTERVAL_MS = int(os.environ.get("INTERVAL_MS", 1000))


def generate_vitals_data():
    body_temp = round(random.uniform(36.0, 38.0), 1)  # Realistic body temperature
    heart_rate = random.randint(60, 100)  # Realistic heart rate
    systolic_pressure = random.randint(90, 140)  # Realistic systolic pressure
    diastolic_pressure = random.randint(60, 90)  # Realistic diastolic pressure
    breaths_per_minute = random.randint(12, 20)  # Realistic breaths per minute
    oxygen_saturation = random.randint(95, 100)  # Realistic oxygen saturation
    blood_glucose = random.randint(70, 140)  # Realistic blood glucose

    return {
        "body_temp": body_temp,
        "heart_rate": heart_rate,
        "systolic_pressure": systolic_pressure,
        "diastolic_pressure": diastolic_pressure,
        "breaths_per_minute": breaths_per_minute,
        "oxygen_saturation": oxygen_saturation,
        "blood_glucose": blood_glucose,
        "timestamp": time.time()
    }


def on_send_success(record_metadata):
    print(f"Message sent to topic: {record_metadata.topic}, partition: {record_metadata.partition}, offset: {record_metadata.offset}")

def on_send_error(excp):
    print(f"Error occurred: {excp}")

def create_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            sasl_plain_username=SASL_USERNAME,
            sasl_plain_password=SASL_PASSWORD,
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="SCRAM-SHA-512",
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            api_version=(0, 11, 5),
            retries=5,  # Configure retries
            linger_ms=5, # Wait for more records to batch
        )
        return producer
    except Exception as e:
        print(f"Failed to create Kafka producer: {e}")
        return None


def main():
    producer = create_producer()
    if producer is None:
        return
    
    while True:
        data = generate_vitals_data()
        try:
            producer.send(OUTPUT_TOPIC, value=data).add_callback(on_send_success).add_errback(on_send_error)
            producer.flush() # Ensure message is sent immediately
        except KafkaError as e:
            print(f"Failed to send message: {e}")
            producer.close()
            return # Exit if sending fails

        time.sleep(INTERVAL_MS / 1000)

if __name__ == "__main__":
    main()
