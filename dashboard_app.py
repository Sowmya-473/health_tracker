import json
import threading
import pandas as pd
import dash
from dash import dcc, html
from dash.dependencies import Input, Output
from confluent_kafka import Consumer, KafkaError
import plotly.graph_objects as go
import plotly.express as px

# ------------------------------------------------------------
# ⚙️ CONFIGURATION
# ------------------------------------------------------------
BROKER = "127.0.0.1:29092"  # 👈 your IP from ifconfig
TOPIC = "vitals_pred"
REFRESH_INTERVAL = 3000  # ms

df_live = pd.DataFrame(columns=[
    "Timestamp", "HR (BPM)", "RESP (BPM)", "SpO2 (%)",
    "SBP_mmHg", "DBP_mmHg"
])
lock = threading.Lock()

# ------------------------------------------------------------
# 🧠 ABNORMALITY DETECTION (GENERAL)
# ------------------------------------------------------------
def is_patient_abnormal(row):
    try:
        if (
            row["HR (BPM)"] < 50 or row["HR (BPM)"] > 120 or
            row["SpO2 (%)"] < 90 or
            row["RESP (BPM)"] < 12 or row["RESP (BPM)"] > 25 or
            row["SBP_mmHg"] < 90 or row["SBP_mmHg"] > 140 or
            row["DBP_mmHg"] < 60 or row["DBP_mmHg"] > 90
        ):
            return True
    except Exception:
        pass
    return False

# ------------------------------------------------------------
# 📡 KAFKA CONSUMER THREAD
# ------------------------------------------------------------
def consume_kafka():
    global df_live
    consumer_conf = {
        "bootstrap.servers": BROKER,
        "group.id": "health-dashboard-group",
        "auto.offset.reset": "latest",
    }
    consumer = Consumer(consumer_conf)
    consumer.subscribe([TOPIC])
    print(f"✅ Listening to Kafka topic '{TOPIC}' at {BROKER}...")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print("⚠️ Kafka Error:", msg.error())
            continue
        record = json.loads(msg.value().decode("utf-8"))
        with lock:
            df_live = pd.concat(
                [df_live, pd.DataFrame([record])], ignore_index=True
            ).tail(200)
    consumer.close()

threading.Thread(target=consume_kafka, daemon=True).start()

# ------------------------------------------------------------
# 🖼️ DASH APP LAYOUT
# ------------------------------------------------------------
app = dash.Dash(__name__, title="Health Monitoring Dashboard")

app.layout = html.Div(
    style={"backgroundColor": "#f9f9f9", "fontFamily": "Arial", "padding": "25px"},
    children=[
        html.H1("🏥 Real-Time Health Monitoring Dashboard",
                style={"textAlign": "center", "color": "#004080"}),

        html.Div(id="patient-status",
                 style={"textAlign": "center", "marginTop": "20px"}),

        html.Hr(),

        html.Div(id="graphs-container",
                 style={"display": "flex", "flexWrap": "wrap",
                        "justifyContent": "space-around"}),

        dcc.Interval(id="interval", interval=REFRESH_INTERVAL, n_intervals=0)
    ]
)

# ------------------------------------------------------------
# 🔁 CALLBACK
# ------------------------------------------------------------
@app.callback(
    [Output("patient-status", "children"),
     Output("graphs-container", "children")],
    Input("interval", "n_intervals")
)
def update_dashboard(n):
    with lock:
        df = df_live.copy()

    if df.empty:
        return html.H3("⏳ Waiting for Kafka data...", style={"color": "#555"}), html.Div()

    df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    latest = df.iloc[-1]

    # Determine overall abnormality
    abnormal = is_patient_abnormal(latest)
    status_color = "#ff4d4d" if abnormal else "#2ecc71"
    status_text = "🚨 Abnormal" if abnormal else "Stable"

    status_card = html.Div(
        style={
            "backgroundColor": status_color,
            "color": "white",
            "padding": "15px 40px",
            "display": "inline-block",
            "borderRadius": "10px",
            "fontSize": "20px",
            "fontWeight": "bold",
            "boxShadow": "2px 2px 10px rgba(0,0,0,0.2)"
        },
        children=status_text
    )

    # --- Graphs ---
    graphs = []

    # Heart Rate
    fig_hr = px.line(df, x="Timestamp", y="HR (BPM)", title="Heart Rate (BPM)",
                     markers=True, color_discrete_sequence=["#004080"])
    fig_hr.update_layout(height=300, plot_bgcolor="white", paper_bgcolor="white")
    graphs.append(html.Div(dcc.Graph(figure=fig_hr),
                           style={"width": "48%", "margin": "10px"}))

    # Respiration
    fig_resp = px.line(df, x="Timestamp", y="RESP (BPM)", title="Respiration Rate (BPM)",
                       markers=True, color_discrete_sequence=["#0080ff"])
    fig_resp.update_layout(height=300, plot_bgcolor="white", paper_bgcolor="white")
    graphs.append(html.Div(dcc.Graph(figure=fig_resp),
                           style={"width": "48%", "margin": "10px"}))

    # SpO2
    fig_spo2 = px.line(df, x="Timestamp", y="SpO2 (%)", title="Oxygen Saturation (%)",
                       markers=True, color_discrete_sequence=["#009933"])
    fig_spo2.update_layout(height=300, plot_bgcolor="white", paper_bgcolor="white")
    graphs.append(html.Div(dcc.Graph(figure=fig_spo2),
                           style={"width": "48%", "margin": "10px"}))

    # Blood Pressure (SBP + DBP)
    fig_bp = go.Figure()
    fig_bp.add_trace(go.Scatter(x=df["Timestamp"], y=df["SBP_mmHg"],
                                mode="lines+markers", name="SBP",
                                line=dict(color="#ff6600")))
    fig_bp.add_trace(go.Scatter(x=df["Timestamp"], y=df["DBP_mmHg"],
                                mode="lines+markers", name="DBP",
                                line=dict(color="#ff0000")))
    fig_bp.update_layout(
        title="Blood Pressure (mmHg)",
        height=300, plot_bgcolor="white", paper_bgcolor="white",
        legend_title="BP Type", font=dict(color="#004080")
    )
    graphs.append(html.Div(dcc.Graph(figure=fig_bp),
                           style={"width": "48%", "margin": "10px"}))

    return status_card, graphs

# ------------------------------------------------------------
# 🚀 RUN APP
# ------------------------------------------------------------
if __name__ == "__main__":
    print("📊 Dashboard running → http://127.0.0.1:8050/")
    app.run(debug=True, host="0.0.0.0", port=8050)
