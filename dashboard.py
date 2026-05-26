import json
import pandas as pd
import streamlit as st
from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "agent.investigations"

st.set_page_config(page_title="Morpheus-lite Agentic SOC", layout="wide")
st.title("Morpheus-lite Agentic SOC Dashboard")
st.caption("Kafka -> Detection -> Agent Orchestration -> RAI/XAI")

if "cases" not in st.session_state:
    st.session_state.cases = []

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    consumer_timeout_ms=3000,
    group_id=None
)

if st.button("Fetch new cases from Kafka"):
    new_count = 0
    for msg in consumer:
        st.session_state.cases.append(msg.value)
        new_count += 1
    st.success(f"Fetched {new_count} new cases")

cases = st.session_state.cases

col1, col2, col3 = st.columns(3)
col1.metric("Cases", len(cases))
col2.metric("High Risk", sum(1 for c in cases if c["alert"]["risk_score"] >= 85))
col3.metric("Human Approval Required", sum(1 for c in cases if c["rai"]["human_approval_required"]))

if cases:
    rows = []
    for c in cases:
        event = c["alert"]["source_event"]
        rows.append({
            "alert_id": c["alert"]["alert_id"],
            "risk_score": c["alert"]["risk_score"],
            "user": event["user"],
            "host": event["host"],
            "src_ip": event["src_ip"],
            "event_type": event["event_type"],
            "recommended_action": c["rai"]["recommended_action"]
        })

    st.subheader("Cases")
    st.dataframe(pd.DataFrame(rows), use_container_width=True)

    st.subheader("Detailed Explanations")
    for c in reversed(cases[-10:]):
        with st.expander(f"{c['alert']['alert_id']} | Risk {c['alert']['risk_score']} | {c['alert']['source_event']['host']}"):
            st.write("### XAI Explanation")
            st.write(c["xai"]["plain_language_explanation"])

            st.write("### Evidence")
            st.write(c["xai"]["evidence"])

            st.write("### RAI Decision")
            st.json(c["rai"])

            st.write("### Threat Hunter Findings")
            st.json(c["investigation"])
else:
    st.info("No cases yet. Run telemetry_generator.py, morpheus_lite_detector.py, and agent_orchestrator.py first.")
