Run order:

1. Start Redpanda/Kafka:
   docker compose up

2. Open a second CMD and install packages:
   pip install -r requirements.txt

3. Run telemetry generator:
   python telemetry_generator.py

4. Open a third CMD and run detector:
   python morpheus_lite_detector.py

5. Open a fourth CMD and run agent orchestrator:
   python agent_orchestrator.py

6. Open a fifth CMD and run dashboard:
   streamlit run dashboard.py

Browser URL:
   http://localhost:8501
