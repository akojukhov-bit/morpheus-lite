import json
import random
from kafka import KafkaConsumer, KafkaProducer
from sklearn.ensemble import IsolationForest

BOOTSTRAP_SERVERS = "localhost:9092"
INPUT_TOPIC = "raw.logs"
ALERT_TOPIC = "morpheus.alerts"

RISKY_COUNTRIES = {"RU", "CN", "IR", "KP"}
SUSPICIOUS_EVENT_TYPES = {"privilege_escalation", "suspicious_process"}


def extract_features(event):
    return [
        float(event.get("failed_logins", 0)),
        float(event.get("bytes_out", 0)),
        float(event.get("process_count", 0)),
        1.0 if event.get("country") in RISKY_COUNTRIES else 0.0,
        1.0 if event.get("event_type") in SUSPICIOUS_EVENT_TYPES else 0.0,
    ]


def train_baseline_model():
    normal_samples = []
    for _ in range(500):
        normal_samples.append([
            random.randint(0, 3),
            random.randint(1_000, 500_000),
            random.randint(20, 120),
            0,
            0,
        ])

    model = IsolationForest(
        n_estimators=100,
        contamination=0.12,
        random_state=42,
    )
    model.fit(normal_samples)
    return model


def explain_event(event):
    reasons = []

    if event.get("failed_logins", 0) >= 8:
        reasons.append("high number of failed login attempts")

    if event.get("bytes_out", 0) >= 5_000_000:
        reasons.append("large outbound data transfer")

    if event.get("process_count", 0) >= 150:
        reasons.append("abnormally high process count")

    if event.get("country") in RISKY_COUNTRIES:
        reasons.append("login/source country is outside normal profile")

    if event.get("event_type") in SUSPICIOUS_EVENT_TYPES:
        reasons.append(f"suspicious event type: {event.get('event_type')}")

    return reasons


def score_event(event, model):
    features = extract_features(event)
    prediction = model.predict([features])[0]
    anomaly_score = float(model.decision_function([features])[0])
    reasons = explain_event(event)

    if prediction == -1:
        risk_score = 70
        reasons.append("Isolation Forest marked this event as anomalous")
    else:
        risk_score = 20

    evidence_count = len([r for r in reasons if not r.startswith("Isolation Forest")])

    if evidence_count >= 4:
        risk_score = 100
    elif evidence_count == 3:
        risk_score = max(risk_score, 85)
    elif evidence_count == 2:
        risk_score = max(risk_score, 70)
    elif evidence_count == 1:
        risk_score = max(risk_score, 50)

    return min(risk_score, 100), reasons, anomaly_score, int(prediction), features


def main():
    model = train_baseline_model()
    print("Isolation Forest model trained for Morpheus-lite anomaly detection")

    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="morpheus-lite-detector",
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Listening on {INPUT_TOPIC}; producing alerts to {ALERT_TOPIC}")

    for msg in consumer:
        event = msg.value
        score, reasons, anomaly_score, prediction, features = score_event(event, model)

        if score >= 60:
            alert = {
                "alert_id": f"alert-{msg.offset}",
                "source_event": event,
                "risk_score": score,
                "detector": "morpheus-lite-isolation-forest",
                "ml_model": "IsolationForest",
                "isolation_forest_prediction": prediction,
                "anomaly_score": anomaly_score,
                "features": {
                    "failed_logins": features[0],
                    "bytes_out": features[1],
                    "process_count": features[2],
                    "risky_country": features[3],
                    "suspicious_event_type": features[4],
                },
                "reasons": reasons,
                "status": "new",
            }
            producer.send(ALERT_TOPIC, alert)
            producer.flush()
            print("ALERT:", alert)
        else:
            print(
                "normal:",
                event.get("event_type"),
                "score=", score,
                "anomaly_score=", round(anomaly_score, 4),
                "prediction=", prediction,
            )


if __name__ == "__main__":
    main()
