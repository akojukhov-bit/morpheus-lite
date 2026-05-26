import json
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
INPUT_TOPIC = "raw.logs"
ALERT_TOPIC = "morpheus.alerts"

def score_event(event):
    score = 0
    reasons = []

    if event.get("failed_logins", 0) >= 8:
        score += 35
        reasons.append("high number of failed login attempts")

    if event.get("bytes_out", 0) >= 5_000_000:
        score += 25
        reasons.append("large outbound data transfer")

    if event.get("process_count", 0) >= 150:
        score += 20
        reasons.append("abnormally high process count")

    if event.get("country") in ["RU", "CN", "IR", "KP"]:
        score += 15
        reasons.append("login/source country is outside normal profile")

    if event.get("event_type") in ["privilege_escalation", "suspicious_process"]:
        score += 25
        reasons.append(f"suspicious event type: {event.get('event_type')}")

    return min(score, 100), reasons

def main():
    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="morpheus-lite-detector"
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    print(f"Listening on {INPUT_TOPIC}; producing alerts to {ALERT_TOPIC}")

    for msg in consumer:
        event = msg.value
        score, reasons = score_event(event)
        if score >= 60:
            alert = {
                "alert_id": f"alert-{msg.offset}",
                "source_event": event,
                "risk_score": score,
                "detector": "morpheus-lite-rule-ml-hybrid",
                "reasons": reasons,
                "status": "new"
            }
            producer.send(ALERT_TOPIC, alert)
            producer.flush()
            print("ALERT:", alert)
        else:
            print("normal:", event.get("event_type"), "score=", score)

if __name__ == "__main__":
    main()
