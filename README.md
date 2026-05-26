# Morpheus Lite: AI-Native Agentic SOC

Morpheus Lite is a lightweight educational prototype of an AI-native Security Operations Center (SOC). It demonstrates how streaming telemetry, anomaly detection, multi-agent investigation, Responsible AI (RAI) policy checks, Explainable AI (XAI), and a SOC dashboard can work together in a simplified cybersecurity workflow.

The project is intended for teaching, demos, and research prototyping. It is not a production SOC platform.

## What the project demonstrates

- Streaming cybersecurity telemetry using Kafka-compatible Redpanda
- Synthetic security event generation
- Anomaly detection with Isolation Forest
- Rule/policy-based risk scoring
- Threat-hunter style investigation logic
- RAI policy gating for human approval
- Optional local LLM-based explanation generation through Ollama
- Streamlit dashboard for SOC-style case review

## Architecture

```text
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
```

## Repository contents

```text
.
├── agent_orchestrator.py          # Threat hunter, RAI policy, and XAI orchestration
├── dashboard.py                   # Streamlit SOC dashboard
├── docker-compose.yml             # Redpanda Kafka-compatible broker
├── morpheus_lite_detector.py      # Isolation Forest anomaly detector
├── morpheus_lite_detector_policy.py # Simpler rule/policy detector alternative
├── telemetry_generator.py         # Synthetic telemetry producer
├── requirements.txt               # Python dependencies
├── README_RUN_ORDER.txt           # Short run-order reminder
├── SOC.pptx                       # Teaching/demo slides
├── test.py                        # Simple Kafka producer test
└── test_kafka.py                  # Simple Kafka producer test
```

## Prerequisites

Install:

- Python 3.10+
- Docker Desktop
- Ollama, optional, for local LLM explanations

Optional local LLM setup:

```bash
ollama pull llama3
```

If Ollama is unavailable, the orchestrator falls back to a basic explanation.

## Setup

Create and activate a virtual environment:

```bash
python -m venv .venv
```

On macOS/Linux:

```bash
source .venv/bin/activate
```

On Windows PowerShell:

```powershell
.venv\Scripts\Activate.ps1
```

Install dependencies:

```bash
pip install -r requirements.txt
```

## Run order

Use separate terminals for the components below.

### 1. Start Redpanda

```bash
docker compose up
```

### 2. Start the telemetry generator

```bash
python telemetry_generator.py
```

### 3. Start the anomaly detector

```bash
python morpheus_lite_detector.py
```

Expected output:

```text
Isolation Forest model trained for Morpheus-lite anomaly detection
Listening on raw.logs; producing alerts to morpheus.alerts
```

### 4. Start the agent orchestrator

```bash
python agent_orchestrator.py
```

Expected output:

```text
Agent orchestrator listening on morpheus.alerts
```

### 5. Start the dashboard

```bash
streamlit run dashboard.py
```

Open:

```text
http://localhost:8501
```

Click **Fetch new cases from Kafka** to load investigations.

## Topics

The system uses the following Kafka topics:

| Topic | Purpose |
|---|---|
| `raw.logs` | Synthetic raw telemetry events |
| `morpheus.alerts` | Detector-generated alerts |
| `agent.investigations` | Final SOC investigation cases |
| `agent.explanations` | XAI explanations |
| `audit.rai` | RAI policy decisions |

## Example workflow

1. Synthetic telemetry events are generated.
2. The detector scores events and emits alerts when risk is high.
3. The threat-hunter agent adds investigation findings and MITRE-style interpretation.
4. The RAI policy agent decides whether human approval is required.
5. The XAI agent generates a plain-language explanation.
6. The dashboard displays cases, evidence, policy decisions, and explanations.

## Educational framing

Morpheus Lite can be used to teach:

- AI in cybersecurity
- SOC automation and orchestration
- Human-in-the-loop decision support
- Responsible AI policy gates
- Explainable AI for security analysts
- Streaming AI pipelines
- Prototype-to-production gaps in cyber-AI systems

## Limitations

This is a simplified research and teaching prototype. It uses synthetic telemetry, simple detection logic, and local orchestration. It should not be used for real security monitoring or automated response.

## Suggested future extensions

- Add persistent case storage
- Add analyst feedback and labels
- Add drift monitoring
- Add more realistic telemetry sources
- Add SHAP or feature-attribution explanations
- Add policy configuration files
- Add Dockerized Python services
- Add tests and CI workflow
- Add integration with real SIEM/SOAR tools

## License

Add a license before publishing publicly. MIT is a reasonable default for an educational prototype unless institutional policy requires otherwise.
