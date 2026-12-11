# Demo Guide: Saturday Code Demonstration

## Before you go (the day before)

1. Start Docker Desktop. In *Settings → Resources*, give it at least 4 GB of memory.
2. Follow the first-run build commands in [README.md](README.md#6-run-the-project) before the demo.
   The first run downloads dependencies and trains the model.
3. Open http://localhost:8501 and check that the numbers change.
4. Run `docker compose down` when rehearsal ends. On demo day, start from the cached images
   with `docker compose up -d --no-build --pull never`.
5. Open these files in VS Code, in this order: `docker-compose.yml`, `producer/producer.py`,
   `spark/stream_processor.py`, `spark/features.py`, `common/insights.py`, `spark/train_model.py`, `dashboard/app.py`.

---

## Demo script (about 7 minutes)

| # | Do this | Show | Say |
|---|---|---|---|
| 1 | Show the architecture diagram in README.md | Mermaid diagram | "We implemented the Week 12 pipeline: Data Sources → Kafka → Spark Streaming + MLlib → MongoDB → Dashboard. Every box is one Docker container." |
| 2 | `docker compose up -d --no-build --pull never` then `docker compose ps -a` | 5 services running; `kafka-init` and `trainer` exited (0) | "One command starts everything. `kafka-init` creates the topic and `trainer` trains the model, then both exit, which is expected." |
| 3 | Open `docker-compose.yml` | the `depends_on` conditions | "The order is controlled: Kafka must be healthy, the topic created and the model trained before the Spark consumer starts." |
| 4 | Open `producer/producer.py` | `simulate_batch`, `json.dumps`, `producer.produce`, `poll(0)`, `sleep` | "Same producer logic as the instructor's notebook. The data comes from our Phase 1 simulator, 5 readings per second from 100 production lines." |
| 5 | `docker compose logs -f producer` (Ctrl+C after a few lines) | "Sent 50 messages..." | "Messages are being sent to Kafka." |
| 6 | `docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic equipment-readings` (Ctrl+C) | raw JSON messages | "This is exactly what is inside the Kafka topic: one JSON reading per message." |
| 7 | Open `spark/stream_processor.py` | `readStream.format("kafka")`, `from_json`, `PipelineModel.load`, `model.transform`, `foreachBatch` | "Like the video's consumer: read the stream, parse the JSON with a schema, load the saved model, predict. Instead of the console we save each micro-batch to MongoDB with insights added." |
| 8 | `docker compose logs -f spark-consumer` | "Batch 25: 10 readings saved \| HIGH 1 \| MEDIUM 2" | "Every 2 seconds Spark processes a micro-batch." |
| 9 | `docker exec -it mongo mongosh equipment_monitoring --eval "db.predictions.findOne({risk_level:'HIGH'})"` | one stored document | "Each document has the sensors, the failure probability, risk level, alerts and corrective action." |
| 10 | Open http://localhost:8501 | KPIs, charts, corrective actions | Explain the KPIs, then: "Line X should be inspected first; the table tells maintenance what to do." |
| 11 | **Real-time proof:** `docker compose stop producer`, wait 30 s, then `docker compose start producer` | Indicator changes to "No new data", then back to "🟢 Live"; counter grows again | "The dashboard updates by itself every 3 seconds without reloading the page. This is the real-time bonus." |
| 12 | Expand "Model details" | ROC-AUC, recall 22.2 % → 50.6 % | "Phase 1 showed that threshold 0.5 misses most failures, so we added a MEDIUM tier at 0.25 that more than doubles recall." |

---

## 1. The project in simple words

Factories have machines that can break. Sensors measure temperature, vibration, pressure, power,
humidity, load and time since the last service. **Phase 1** trained a model that predicts whether a
machine will fail in the next 24 hours. **Phase 2** makes it live: readings arrive continuously,
each one is scored within about 2–3 seconds, and a dashboard tells the maintenance team which
lines are at risk and what to do.

## 2. The Kafka pipeline, step by step

1. **Producer** creates a reading and sends it as a JSON message to the Kafka topic `equipment-readings`.
2. **Kafka** keeps the messages in order in the topic. It separates the sender from the receiver: if
   Spark is slow or restarts, no message is lost because Kafka stores them.
3. **Spark Structured Streaming** asks Kafka for new messages every 2 seconds (a *micro-batch*).
4. Spark converts the bytes to text, then to columns using a **schema** (`from_json`).
5. The **Phase 1 features** are added and the **MLlib model** predicts a failure probability.
6. **foreachBatch** adds risk level, alerts and corrective action, then inserts the batch into **MongoDB**.
7. The **dashboard** reads MongoDB every 3 seconds and redraws.

## 3. Purpose of every service

| Service | Purpose |
|---|---|
| `kafka` | Message broker. Receives and stores the stream of readings. KRaft mode means no ZooKeeper is needed. |
| `kafka-init` | Runs `kafka-topics.sh --create` once to create the topic with 3 partitions. |
| `mongo` | Database that stores every prediction so the dashboard can query it. |
| `trainer` | Trains the Spark ML model once and saves it to `models/equipment_failure_gbt`. |
| `spark-consumer` | The streaming job: Kafka → features → model → insights → MongoDB. |
| `producer` | Simulates live sensors and sends readings to Kafka. |
| `dashboard` | Real-time web dashboard on port 8501. |

## 4. How data travels (one reading)

`producer` → JSON → Kafka topic (partition chosen by the line number) → Spark reads it in the next
micro-batch → `from_json` → features → `model.transform` → probability, e.g. 0.62 → HIGH →
alert "high vibration" → action "Inspect within 24 h. Inspect bearings ..." → MongoDB document →
the dashboard shows it within 3 seconds. The *End-to-end latency* KPI measures this whole trip
(about 2–3 s, mainly the 2 s micro-batch interval).

## 5. How Phase 1 connects to Phase 2

- The **same simulator** (`simulate_batch`) is copied unchanged into `common/simulator.py`.
- The **same cleaning and features** (invalid vibration → missing, `temperature_above_reference_c`,
  the same 9 features) are in `spark/features.py`.
- The **same chronological split** with a one-day gap and **median imputation**.
- Phase 1's best model was XGBoost, which is not a Spark model. The pipeline in the video loads a Spark
  `PipelineModel` inside the stream, so we retrained the equivalent model in Spark MLlib:
  **GBTClassifier** (gradient-boosted trees, the same idea as XGBoost). Results are almost identical:
  F1 0.326 and ROC-AUC 0.781 in the Docker verification run.
- Phase 1's conclusion (the 0.5 threshold misses most failures) became the **MEDIUM risk tier**.
- Phase 1's SHAP result (vibration matters most) matches the GBT feature importance shown on the dashboard.

## 6. How Docker works in the project

- A **Dockerfile** is a recipe for an image: base OS + Java + Python packages + our code.
  We have three: `spark/Dockerfile` (Java 17 + PySpark 3.5.7 + Kafka connector),
  `producer/Dockerfile`, `dashboard/Dockerfile`. Kafka and MongoDB use official images.
- **docker-compose.yml** starts all containers on one private network. Containers find each other
  by **service name**: Spark connects to `kafka:29092` and `mongodb://mongo:27017`.
- **Healthchecks + depends_on** control the start order.
- **Volumes:** `./models` is shared between `trainer` and `spark-consumer`. `mongo-data` keeps the
  database between restarts.
- **Ports:** 8501 (dashboard), 9092 (Kafka from your laptop), 27017 (MongoDB Compass / Power BI).
- Why Kafka has two listeners: inside Docker, clients use `kafka:29092`; from your laptop, clients use
  `localhost:9092`. Kafka must tell each client an address that works from where that client is.

## 7. How the dashboard receives and visualizes data

The dashboard never talks to Kafka. It reads the latest N documents from MongoDB
(`find().sort("processed_at", -1).limit(N)`), loads them into a pandas DataFrame, computes the
KPIs and draws Plotly charts with Streamlit.

## 8. How the real-time part works

`@st.fragment(run_every=refresh)` tells Streamlit to re-run only the dashboard function every 3
seconds (adjustable in the sidebar). Each run reads MongoDB again, so new readings appear
automatically without reloading the page. Data is fresh because Spark writes every 2 seconds.

## 9. Most important code to understand

| File | Function | What to know |
|---|---|---|
| `producer/producer.py` | `main()` | Loop: simulate row → `row_to_message` → `produce` → `poll(0)` → `sleep`. |
| `common/simulator.py` | `simulate_batch`, `row_to_message` | Phase 1 generator. NaN becomes `null` because NaN is not valid JSON. |
| `spark/features.py` | `MESSAGE_SCHEMA`, `prepare_features` | The schema used by `from_json`; Phase 1 feature engineering. |
| `spark/stream_processor.py` | `parse_messages`, `score`, `make_batch_writer`, `main` | The streaming pipeline. `foreachBatch` lets us run normal Python (pymongo) on each micro-batch. |
| `common/insights.py` | `risk_level`, `find_alerts`, `corrective_action` | Business rules: thresholds and actions. |
| `spark/train_model.py` | `main` | Pipeline = Imputer → VectorAssembler → GBTClassifier; evaluation; `model.write().overwrite().save()`. |
| `dashboard/app.py` | `load_window`, `live_dashboard`, `insights` | Reading MongoDB, KPIs, charts, real-time refresh. |

---

## 10. Questions the instructor might ask

**Why Kafka? Why not send data straight to Spark?**
Kafka decouples producers from consumers and stores messages. If Spark crashes or restarts, the
messages wait in Kafka and Spark continues from its saved offsets (the checkpoint). Many producers
and consumers can share the same topic.

**What is a topic, a partition and an offset?**
A topic is a named stream of messages. It is split into partitions, which allow parallel reading.
An offset is the position of a message inside a partition. Spark records the offsets it has
processed in its checkpoint folder.

**What is KRaft?**
Kafka's built-in metadata system that replaced ZooKeeper (Kafka 4.x has no ZooKeeper). Our single
container is both broker and controller.

**What is a micro-batch?**
Spark Structured Streaming collects the messages that arrived since the last trigger (every 2 s)
and processes them as a small DataFrame. This means the same DataFrame code works for batch and streaming.

**Why `from_json` with a schema?**
Kafka gives the value as bytes. We cast it to a string and parse it with a known schema, so every
field gets the correct type. Messages that do not match the schema become null and are filtered out.

**Why `foreachBatch` instead of `format("console")`?**
The console sink only prints. `foreachBatch` gives us each micro-batch as a DataFrame, so we can add
the corrective actions and write to MongoDB with pymongo.

**Why did you retrain the model in Spark instead of using XGBoost from Phase 1?**
The pipeline in the video applies a Spark `PipelineModel` inside the stream (`model.transform`),
which runs distributed on Spark. GBTClassifier is MLlib's gradient-boosting model, the same family as
XGBoost, and it achieved F1 0.326 and ROC-AUC 0.781 on the held-out readings.

**Your recall is low. Is the model useful?**
At 0.50 it caught 22.2 % of held-out failures. The MEDIUM tier at 0.25 raised
recall to 50.6 %, with precision of 42.4 %. Choosing a threshold is a trade-off between missed
failures and inspection workload. The dashboard shows live recall and precision.

**How do you detect anomalies?**
Statistical outliers: vibration or load-adjusted temperature above the 99th percentile of the
training data (computed with `approxQuantile` in the trainer), plus faulty sensors (missing
temperature or negative vibration). Low pressure, overload and overdue service are known risk
conditions from the Phase 1 simulator.

**Where does the true label come from in a live stream?**
The simulator also generates the outcome, so we send it as ground truth to monitor the model live.
In a real factory the label would arrive later, after we know whether the machine failed.

**What happens if the consumer restarts?**
It continues from the offsets saved in its checkpoint. Each document uses the producer's
`message_id` (a UUID, as imported in the video's producer) as its `_id`, so a re-processed message
is not stored twice.

**Why MongoDB?**
It is the storage in the Week 12 architecture. Documents fit our JSON messages directly (including
the list of alerts), and it is easy to query from the dashboard and from Power BI or Compass.

**Why Streamlit and not Power BI?**
The requirement allows Power BI or another tool. Power BI Desktop runs only on Windows and cannot
run inside Docker, and live refresh needs the online Power BI service. Streamlit runs in Docker and
updates every few seconds, which gives the real-time bonus. We still support Power BI through the
CSV export button (and MongoDB is reachable on port 27017).

**How would you scale this?**
More Kafka partitions and brokers, a Spark cluster instead of `local[*]` (several executors read
partitions in parallel), a MongoDB replica set, and a larger producer rate.

**What does `docker compose up --build` do?**
It builds our three images from the Dockerfiles, pulls the Kafka and MongoDB images, creates the
network and volumes, and starts the containers in the order set by `depends_on`.

---

## Upload to GitHub

1. Create an empty repository on github.com, e.g. `equipment-failure-phase2` (no README).
2. In the project folder:

```bash
git init
git add .
git commit -m "Phase 2: real-time Kafka + Spark + MongoDB pipeline with live dashboard"
git branch -M main
git remote add origin https://github.com/<your-username>/equipment-failure-phase2.git
git push -u origin main
```

3. Open the repository page and check that the README and the dashboard screenshot appear.
   `models/` and `.env` are not uploaded (they are in `.gitignore`).
4. Submit the repository link.
