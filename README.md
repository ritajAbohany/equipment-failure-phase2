# Predicting Equipment Failure – Phase 2: Real-Time Big Data Pipeline

**Students:** Ritaj Mohamed Omar, Jana Alaa Eldin
**Course:** DS413 Big Data Analytics. Lecturer: Dr. Prof. Ossama Mohamed Badawy. TA: Eng. Hady Yaser

Phase 1 built a model that predicts whether a piece of equipment will fail in the next 24 hours.
Phase 2 turns it into a **real-time pipeline**: sensor readings are streamed through **Kafka**,
scored by **Spark Structured Streaming + MLlib**, stored in **MongoDB**, and shown on a
**live dashboard** with insights and corrective actions. Docker Compose runs the full pipeline.

![Dashboard](docs/dashboard.png)

Full page: [docs/dashboard_full.png](docs/dashboard_full.png)

The dashboard screenshots show live predictions from the Docker Compose verification run.

---

## 1. Architecture

This follows the Week 12 pipeline (Data Sources → Kafka → Spark Streaming + MLlib → MongoDB → Visualization):

```mermaid
flowchart LR
    P["producer<br/>(Phase 1 simulator,<br/>5 readings/second)"] -->|JSON messages| K[("Kafka topic<br/>equipment-readings")]
    K -->|readStream| S["spark-consumer<br/>Spark Structured Streaming<br/>+ MLlib PipelineModel"]
    T["trainer<br/>(runs once)<br/>Spark MLlib GBT"] -->|saved model| S
    S -->|foreachBatch insert| M[("MongoDB<br/>equipment_monitoring.predictions")]
    M -->|every 3 s| D["dashboard<br/>Streamlit, real time<br/>localhost:8501"]
```

| Box in the architecture | Service (container) | What it does |
|---|---|---|
| Data Sources | `producer` | Uses the **Phase 1 simulator** to create sensor readings for 100 production lines and sends each one as JSON to Kafka. |
| Data Ingestion | `kafka` + `kafka-init` | Kafka 4.1.1 in KRaft mode (no ZooKeeper), the same version as the video. `kafka-init` creates the topic. |
| MLlib | `trainer` | Runs once. Generates data with the Phase 1 simulator, applies the Phase 1 cleaning and features, trains a Spark ML pipeline and saves it to `models/`. |
| Spark Streaming + Spark Kafka Consumer | `spark-consumer` | Reads the topic, parses JSON, applies the Phase 1 features, loads the model, predicts the failure probability, adds risk level, anomalies and corrective action, and saves each micro-batch to MongoDB. |
| Storage | `mongo` | MongoDB 7 stores every scored reading (`predictions`) and the model's test scores (`model_info`). |
| Visualization | `dashboard` | Streamlit dashboard that refreshes itself every few seconds (**real-time bonus**). It also exports CSV for Power BI. |

## 2. How Phase 1 connects to Phase 2

| Phase 1 (notebook in `phase1/`) | Reused in Phase 2 |
|---|---|
| `simulate_batch` data generator | Copied unchanged into `common/simulator.py`. It is used both to train the model and to produce the live stream. |
| Cleaning (negative vibration → missing), `temperature_above_reference_c` feature, same 9 features | `spark/features.py`, which is used by training **and** streaming, so both see identical features. |
| Chronological split with a 1-day gap, median imputation | Same split and an `Imputer(strategy="median")` in `spark/train_model.py`. |
| Best model XGBoost (F1 0.312, ROC-AUC 0.783) | Spark's gradient-boosted trees `GBTClassifier` (MLlib's counterpart of XGBoost), because the streaming job in the video loads a Spark `PipelineModel`. It gets **F1 0.326, ROC-AUC 0.781** on 50,000 held-out readings from the Docker verification run. |
| Finding: at threshold 0.5 the model catches only ~1 in 5 failures | Phase 2 adds a **MEDIUM** risk tier at 0.25, which raises recall from **22.2 % to 50.6 %** (F1 0.46) in that run. |
| SHAP: vibration is the strongest driver | The GBT feature importance agrees: vibration first, then temperature. Both are shown on the dashboard. |

## 3. How the data travels through the pipeline

1. **producer** creates one reading, for example `{"message_id": "...", "group_id": 76, "temperature_c": 61.6, "vibration_mm_s": 2.63, ..., "label": 0}`,
   and calls `producer.produce(topic, json.dumps(message))`, the same as the video's producer notebook.
2. **Kafka** stores it in the topic `equipment-readings` (3 partitions, key = production line).
3. **spark-consumer** reads new messages every 2 seconds (`spark.readStream.format("kafka")`),
   turns the binary `value` into columns with `from_json(col("value").cast("string"), schema)`,
   applies the Phase 1 features, and runs `model.transform(df)`, as in the video's consumer notebook.
4. In `foreachBatch`, each reading gets:
   - `failure_probability` from the model
   - `risk_level`: **HIGH** ≥ 0.50, **MEDIUM** ≥ 0.25, otherwise **LOW**
   - `alerts`: high vibration or overheating (above the training data's 99th percentile), low pressure (< 5.8 bar),
     overload (> 85 %), service overdue (above the 90th percentile), or sensor fault (missing or invalid value)
   - `is_anomaly`: true for statistical outliers and sensor faults
   - `corrective_action`: the action for the main driver, with an urgency set by the risk level
5. The batch is inserted into **MongoDB** and a summary line is printed (`Batch 12: 10 readings saved | HIGH 1 | ...`).
6. The **dashboard** reads the latest readings from MongoDB and redraws every 3 seconds.

## 4. Dashboard

- **Pipeline health:** total readings processed, throughput per minute, end-to-end latency (producer → MongoDB), lines reporting.
- **KPIs:** HIGH and MEDIUM risk counts, anomaly rate, actual failure rate, and **live recall and precision** (the simulator sends the true label, so the model is checked live).
- **Insights:** generated sentences, for example which line to inspect first, the most common risk driver, and the sensor fault rate.
- **Charts:** readings by risk level over time, top 10 lines to inspect, main drivers of risk, and vibration vs. temperature coloured by risk.
- **Corrective actions:** a table with one recommended action per driver, the number of readings and the most affected lines, plus the latest HIGH-risk readings with their actions.
- **Model details:** test ROC-AUC, PR-AUC, recall and F1 at both thresholds, and feature importance.
- **Real time:** `st.fragment(run_every=3)` re-runs only the dashboard part every 3 s, so new Kafka messages appear without reloading the page.
- **Power BI:** the *Download CSV* button exports the current view. Power BI Desktop can open it with *Get Data → Text/CSV*.

## 5. Requirements

- **Docker Desktop** (Windows or Mac) or Docker Engine with the Compose plugin (Linux).
- About **4 GB of RAM** for Docker (Docker Desktop → Settings → Resources).
- Internet the **first time only**, to download the images and Python packages.

No Java, Spark, Kafka, MongoDB or Python installation is needed on your computer.

## 6. Run the project

Start Docker Desktop and open a terminal in the extracted project folder containing
`docker-compose.yml`. Build the three application images in order on the first run.

```bash
docker compose build trainer
docker compose build producer
docker compose build dashboard
docker compose up -d --no-build
```

The first run downloads dependencies and trains the model. Use `docker compose ps -a`
to check that the services start. Then:

1. `kafka` and `mongo` start and become healthy.
2. `kafka-init` creates the topic and exits.
3. `trainer` trains on 400,000 simulated readings, saves the model to `models/` and exits. On later runs it skips training.
4. `spark-consumer` and `producer` start. You will see lines like `Batch 7: 10 readings saved | HIGH 1 | MEDIUM 2 | anomalies 0`.
5. Open **http://localhost:8501**. The numbers keep changing as new readings arrive.

Watch new predictions with `docker compose logs -f spark-consumer`. After the first
successful run, start the demo from cached images with `docker compose up -d --no-build --pull never`.

### Stop

```bash
docker compose down        # stop and remove containers (MongoDB data and the model are kept)
docker compose down -v     # also delete the MongoDB data
```

### Useful commands

| Task | Command |
|---|---|
| See running services | `docker compose ps` |
| Logs of one service | `docker compose logs -f producer` (or `spark-consumer`, `trainer`, `kafka`) |
| Watch raw Kafka messages | `docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic equipment-readings` |
| List topics | `docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` |
| Count documents in MongoDB | `docker exec -it mongo mongosh equipment_monitoring --eval "db.predictions.countDocuments()"` |
| Show one stored document | `docker exec -it mongo mongosh equipment_monitoring --eval "db.predictions.findOne({risk_level:'HIGH'})"` |
| Send faster or slower | set `MESSAGES_PER_SECOND=20` in `.env`, then `docker compose up -d producer` |
| Pause the stream (dashboard shows "No new data") | `docker compose stop producer`, then `docker compose start producer` |
| Retrain the model | `docker compose run --rm -e FORCE_RETRAIN=true trainer` |

### Configuration

Copy `.env.example` to `.env` to change `KAFKA_TOPIC`, `MESSAGES_PER_SECOND`, `MONGO_DB` or `FORCE_RETRAIN`.
No passwords or API keys are used. MongoDB has no login because it only runs on your own computer
for this demo. Add authentication before exposing it anywhere else.

## 7. Testing

```bash
docker compose run --rm --no-deps spark-consumer python -m pytest -q /app/tests
```

The tests check that the producer's messages are valid JSON (missing values are sent as `null`)
and that the risk and corrective-action rules work. They also run the **real Spark Structured
Streaming job** (parse JSON → Phase 1 features → model → insights → documents) on two
micro-batches, using a folder of JSON lines instead of Kafka and an in-memory MongoDB
(`mongomock`). The model must be trained first, which `docker compose up` does.

On 11 December 2026, all three tests passed. The live run verified rising MongoDB prediction counts, a restart from cached Docker images, and the dashboard changing from Live to No new data and back when the producer was paused and resumed.

Manual end-to-end check after `docker compose up`:
1. `docker compose logs producer`: shows "Sent 50 messages ...".
2. `docker compose logs spark-consumer`: shows "Batch N: ... readings saved".
3. The MongoDB count command above increases each time you run it.
4. The dashboard shows "🟢 Live" and "Readings processed" increases.

## 8. Project structure

```
equipment-failure-phase2/
├── docker-compose.yml          # all 7 services
├── .env.example                # optional settings
├── common/
│   ├── simulator.py            # Phase 1 data generator + JSON message format
│   └── insights.py             # risk levels, anomaly rules, corrective actions
├── producer/
│   ├── producer.py             # Kafka producer (confluent-kafka)
│   ├── Dockerfile
│   └── requirements.txt
├── spark/
│   ├── features.py             # Phase 1 cleaning/features + message schema
│   ├── train_model.py          # Spark MLlib training → models/
│   ├── stream_processor.py     # Kafka → Spark Streaming → model → MongoDB
│   ├── Dockerfile
│   └── requirements.txt
├── dashboard/
│   ├── app.py                  # real-time Streamlit dashboard
│   ├── .streamlit/config.toml
│   ├── Dockerfile
│   └── requirements.txt
├── models/                     # created by the trainer (not committed)
├── phase1/                     # Phase 1 notebook
├── tests/test_pipeline.py
└── docs/                       # screenshots
```

## 9. Troubleshooting

| Problem | Fix |
|---|---|
| Port 9092, 27017 or 8501 already in use | Stop the other program (for example a Kafka you started by hand), or change the left side of the port in `docker-compose.yml`. |
| `spark-consumer` exits or restarts | Run `docker compose logs spark-consumer`. Usually Docker has too little memory; give it at least 4 GB. |
| Dashboard says "Waiting for data" | The consumer needs about 30–60 s to start Spark. Check `docker compose logs spark-consumer`. |
| Build fails while downloading | Check the connection and rerun the failed build command to reuse completed layers. |
| Want a clean start | `docker compose down -v`, delete everything in `models/` except `.gitkeep`, then `docker compose up --build`. |

## 10. Limitations

- The data is simulated (from Phase 1), so the results describe the simulator, not real machines.
- Kafka and Spark each run as a single node, which is enough for a demo. Production use would need more brokers, replication and a Spark cluster.
- Corrective actions are rule-based recommendations for the maintenance team, not automatic control.
