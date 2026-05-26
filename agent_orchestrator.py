import json
from kafka import KafkaConsumer, KafkaProducer
import os
import requests
from openai import OpenAI
grok_client = OpenAI(
    api_key=os.getenv("XAI_API_KEY"),
    base_url="https://api.x.ai/v1"
)

BOOTSTRAP_SERVERS = "localhost:9092"
ALERT_TOPIC = "morpheus.alerts"
INVESTIGATION_TOPIC = "agent.investigations"
EXPLANATION_TOPIC = "agent.explanations"
RAI_TOPIC = "audit.rai"

def threat_hunter_agent(alert):
    event = alert["source_event"]
    findings = []

    if event["event_type"] in ["privilege_escalation", "suspicious_process"]:
        findings.append("Possible post-compromise activity detected.")

    if event["failed_logins"] >= 8:
        findings.append("Authentication anomaly suggests brute force or credential stuffing.")

    if event["bytes_out"] >= 5_000_000:
        findings.append("Possible data exfiltration pattern.")

    return {
        "agent": "Threat Hunter Agent",
        "findings": findings,
        "mitre_mapping": [
            "TA0006 Credential Access",
            "TA0010 Exfiltration",
            "TA0004 Privilege Escalation"
        ]
    }

def rai_policy_agent(alert, investigation):
    risk = alert["risk_score"]
    if risk >= 85:
        action = "recommend_isolation_with_human_approval"
        allowed = True
        policy_note = "High risk. Isolation may be recommended, but human approval is required."
    elif risk >= 60:
        action = "increase_monitoring"
        allowed = True
        policy_note = "Medium risk. Automated destructive actions are blocked."
    else:
        action = "no_action"
        allowed = False
        policy_note = "Risk below response threshold."

    return {
        "agent": "RAI Policy Agent",
        "allowed": allowed,
        "recommended_action": action,
        "policy_note": policy_note,
        "human_approval_required": action == "recommend_isolation_with_human_approval"
    }

def xai_agent(alert, investigation, rai):

    prompt = f"""
You are an Explainable AI cybersecurity SOC agent.

Explain the following alert clearly for a SOC analyst.

Alert:
{json.dumps(alert, indent=2)}

Threat Hunter Findings:
{json.dumps(investigation, indent=2)}

RAI Policy:
{json.dumps(rai, indent=2)}

Your explanation must include:
1. Why the alert was triggered
2. The strongest evidence
3. MITRE ATT&CK interpretation
4. Why human approval is required
5. Recommended analyst next step
"""

    try:

        response = requests.post(
            "http://localhost:11434/api/generate",
            json={
                "model": "llama3",
                "prompt": prompt,
                "stream": False,
                "options": {
                    "temperature": 0.2
                }
            },
            timeout=180
        )

        response.raise_for_status()

        explanation = response.json()["response"]

        agent_name = "Ollama Llama3 XAI Agent"

    except Exception as e:

        explanation = (
            f"Ollama unavailable: {str(e)}. "
            f"Fallback explanation: alert {alert['alert_id']} "
            f"has risk score {alert['risk_score']}."
        )

        agent_name = "Fallback XAI Agent"

    return {
        "agent": agent_name,
        "alert_id": alert["alert_id"],
        "plain_language_explanation": explanation,
        "evidence": alert["reasons"],
        "confidence": alert["risk_score"] / 100
    }

def main():
    consumer = KafkaConsumer(
        ALERT_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
        group_id="agent-orchestrator"
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    print(f"Agent orchestrator listening on {ALERT_TOPIC}")

    for msg in consumer:
        alert = msg.value
        print("\nReceived alert:", alert["alert_id"])

        investigation = threat_hunter_agent(alert)
        rai = rai_policy_agent(alert, investigation)
        xai = xai_agent(alert, investigation, rai)

        final_case = {
            "alert": alert,
            "investigation": investigation,
            "rai": rai,
            "xai": xai
        }

        producer.send(INVESTIGATION_TOPIC, final_case)
        producer.send(EXPLANATION_TOPIC, xai)
        producer.send(RAI_TOPIC, rai)
        producer.flush()

        print("Investigation:", investigation)
        print("RAI:", rai)
        print("XAI:", xai["plain_language_explanation"])

if __name__ == "__main__":
    main()
