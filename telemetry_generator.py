import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw.logs"

USERS = ["alice", "bob", "charlie", "david", "admin", "svc-backup"]
HOSTS = ["host-01", "host-02", "host-03", "db-01", "web-01", "vpn-gw"]
IPS = ["10.0.0.10", "10.0.0.20", "10.0.0.30", "172.16.1.5", "192.168.1.8"]

def make_event():
    is_attack = random.random() < 0.12
    if is_attack:
        return {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "user": random.choice(["admin", "svc-backup"]),
            "host": random.choice(HOSTS),
            "src_ip": random.choice(["185.220.101.5", "45.155.205.12", "91.240.118.9"]),
            "event_type": random.choice(["failed_login", "privilege_escalation", "suspicious_process"]),
            "failed_logins": random.randint(8, 30),
            "bytes_out": random.randint(8000000, 50000000),
            "process_count": random.randint(150, 400),
            "country": random.choice(["RU", "CN", "IR", "KP"]),
            "label": "suspicious"
        }
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "user": random.choice(USERS),
        "host": random.choice(HOSTS),
        "src_ip": random.choice(IPS),
        "event_type": random.choice(["login", "file_access", "dns_query", "http_request"]),
        "failed_logins": random.randint(0, 3),
        "bytes_out": random.randint(1000, 500000),
        "process_count": random.randint(20, 120),
        "country": random.choice(["IL", "US", "DE", "GB"]),
        "label": "normal"
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(f"Producing telemetry to Kafka topic: {TOPIC}")
    while True:
        event = make_event()
        producer.send(TOPIC, event)
        producer.flush()
        print("sent:", event)
        time.sleep(1)

if __name__ == "__main__":
    main()
