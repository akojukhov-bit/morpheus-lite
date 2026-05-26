Morpheus-lite: AI-Native Agentic SOC

Morpheus-lite is a lightweight educational AI-native Security Operations Center (SOC) prototype demonstrating:

Streaming cybersecurity telemetry
AI-based anomaly detection using Isolation Forest
Multi-agent cybersecurity orchestration
Responsible AI (RAI)
Explainable AI (XAI)
Local LLM reasoning with Ollama + Llama3/Phi3
Real-time SOC dashboard visualization

The platform simulates how modern autonomous cybersecurity systems combine:

telemetry,
machine learning,
agentic workflows,
and explainable AI reasoning.
Project Components
Telemetry Generator
        ↓
Kafka / Redpanda
        ↓
Isolation Forest Detector
        ↓
Threat Hunter Agent
        ↓
RAI Policy Agent
        ↓
LLM-based XAI Agent
        ↓
SOC Dashboard
Project Files
docker-compose.yml
telemetry_generator.py
morpheus_lite_detector.py
agent_orchestrator.py
dashboard.py
Prerequisites

Install:

Docker Desktop
Python 3
Ollama

Install Python packages:

pip install kafka-python scikit-learn pandas streamlit requests

Install local LLM:

ollama pull phi3

or:

ollama pull llama3
Deployment Flow
Step 1 — Start Kafka / Redpanda
docker compose up
Step 2 — Start Telemetry Generator

Open new terminal:

python telemetry_generator.py
Step 3 — Start AI Detector

Open new terminal:

python morpheus_lite_detector.py

Expected output:

Isolation Forest model trained for Morpheus-lite anomaly detection
Step 4 — Start Agent Orchestrator

Open new terminal:

python agent_orchestrator.py

Expected output:

Agent orchestrator listening on morpheus.alerts
Step 5 — Start SOC Dashboard

Open new terminal:

python -m streamlit run dashboard.py

Open browser:

http://localhost:8501

Click:

Fetch new cases from Kafka
Example Workflow
Telemetry events are generated
Isolation Forest detects anomalies
Threat Hunter Agent investigates
RAI Agent evaluates policy constraints
Local LLM generates XAI explanation
Dashboard displays final SOC case
Technologies
Kafka / Redpanda
Streamlit
Scikit-learn
Ollama
Llama3 / Phi3
Python