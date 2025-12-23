QUICK START — Real‑Time Vitals Streaming with Kafka + Your PyTorch Model
=======================================================================

0) Prereqs:
   - Docker + Docker Compose installed
   - Python 3.9+
   - The following files present in the same folder:
       - Human_vital_signs_R_noleak.csv
       - clf_noleak.pt
       - scaler_noleak.pkl
       - features_noleak.json

1) Start Kafka locally (Zookeeper + Broker):
   > docker compose up -d

   Broker will be at PLAINTEXT://localhost:29092

2) Create a virtualenv and install deps:
   > python -m venv .venv && source .venv/bin/activate   (Windows: .venv\Scripts\activate)
   > pip install -r requirements.txt

3) Run the predictor (consumer -> producer):
   > export KAFKA_BOOTSTRAP_SERVERS=localhost:29092
   > python predictor.py

   This listens on 'vitals_raw' and writes predictions to 'vitals_pred'.

4) In a second terminal, run the producer (CSV -> Kafka):
   > export ROWS_PER_SEC=4
   > python producer.py

   It streams rows from Human_vital_signs_R_noleak.csv to topic 'vitals_raw'.

5) Start the real-time dashboard (consumes 'vitals_pred'):
   > streamlit run dashboard_app.py

   Open the shown local URL in your browser. You should see live charts.

Notes:
- Topics auto-create is enabled in docker-compose, so manual topic creation is not needed.
- Tune ROWS_PER_SEC to control streaming speed.
- If you want durable storage, change Kafka volumes in docker-compose.
