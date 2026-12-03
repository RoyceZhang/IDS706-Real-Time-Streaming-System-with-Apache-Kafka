# Cold Chain Monitor

**Dashboard** · [Open the live Streamlit dashboard](https://ids706-coldchain-roycezhang.streamlit.app/)

Cold Chain Monitor follows four temperature sensors in a synthetic refrigerated warehouse. A door opening can let warm air into receiving, storage, or dispatch. The monitor shows when a reading crosses a demo limit of 5 °C and when a reading is unusually warm relative to that sensor's own history.

## Run locally

Install Docker with the Compose plugin, then run from the repository root:

```sh
docker compose up --build
```

Open [http://localhost:8501](http://localhost:8501) once. The Streamlit server starts the producer and both consumers on the first visit. Leave the dashboard open through the first 15–25 seconds to let the model warm up and see a door-opening burst. The source keeps sending indefinitely while the server runs, and charts refresh every two seconds without a manual reload. SQLite and Kafka data live in named Docker volumes. Run `docker compose down` to stop the services.

Without Docker, use Python 3.12 and Java 17 or 21, then install `requirements.txt` and run `streamlit run app.py`. The first visit starts a loopback-only Kafka broker using the official Apache Kafka 4.1.2 release and a pinned SHA-512 digest. This is also how the Streamlit Community Cloud deployment runs. On that host, the broker and SQLite are demo data and can reset when the instance restarts. Open the link again if the host has put the app to sleep.

To launch the producer and both consumers directly with an existing Kafka broker, run:

```sh
python -m coldchain.pipeline --bootstrap 127.0.0.1:19092 --db .runtime/telemetry.sqlite3
```

## Architecture

```mermaid
flowchart LR
    S["Four simulated cold-room sensors"] --> P["Python producer"]
    P --> K["Kafka: coldchain.telemetry.v1"]
    K --> C["Consumer group: coldchain-sqlite-v1"]
    K --> A["Consumer group: coldchain-anomaly-v1"]
    C --> T[("SQLite: telemetry")]
    A --> D[("SQLite: analysis and sensor_baseline")]
    T --> V["Streamlit: two-second refresh"]
    D --> V
```

The Kafka message key is `sensor_id`, which keeps each sensor in one partition so the model receives its readings in order. The topic has three partitions, and both groups receive every reading independently. Consumers commit Kafka offsets after committing SQLite writes. A replayed event ID leaves the saved reading, derived result, and model state unchanged.

### Source and schema

The generator emits one reading from each sensor about once a second. Each zone has its own set point, compressor cycles, and repeating door-opening schedule. Temperature moves toward the current target with thermal inertia, and humidity responds to openings with small Gaussian variations. A fixed seed makes the temperature and humidity patterns reproducible. Each run generates new IDs and UTC timestamps.

| Field | SQLite type | Meaning |
| --- | --- | --- |
| `event_id` | TEXT | Unique reading ID |
| `observed_at` | TEXT | ISO 8601 timestamp in UTC |
| `sensor_id` | TEXT | Sensor identifier and Kafka key |
| `zone` | TEXT | Warehouse area |
| `temperature_c` | REAL | Measured temperature in °C |
| `humidity_pct` | REAL | Relative humidity percentage |
| `door_open` | INTEGER | Boolean door state |
| `compressor_on` | INTEGER | Boolean compressor state |

### Derived results and sequential model

The processor writes one record per input to `analysis`. It computes the 5 °C excursion flag, prior baseline, standardized warming score, and model anomaly flag. The model learns a separate exponentially weighted mean and variance for each sensor (weight 0.18). After eight warm-up readings, it scores each new reading against the **prior** mean and standard deviation, with a 0.45 °C floor for the standard deviation. It flags an anomaly if the score is at least 3 and the temperature is at least 1.5 °C above that mean. Flagged readings leave the baseline unchanged so a warm-air burst does not immediately raise it. SQLite saves the result and the model update in one transaction.

The fixed threshold answers whether the temperature exceeded the demo limit. The sequential score measures sudden warming relative to local history. For example, a jump from a stable 3.0 °C to 4.8 °C scores 4.0 at the scale floor and triggers a model alert below the 5 °C threshold. A sustained shift in operating conditions can remain flagged until the sensor cools, and the synthetic stream provides no evidence about model precision in a real warehouse.

The dashboard shows four metrics, a temperature timeline, excursions by zone, a warming-score timeline, and an alert table. The time-series charts and recent alerts use a rolling five-minute window.

## Verify

```sh
python -m unittest discover -s tests -p 'test_*.py' -v
```

With Compose running and the dashboard open, sample both SQLite tables for five minutes:

```sh
docker compose exec -T dashboard python - --db /data/telemetry.sqlite3 < tests/verify_live.py
```

The verifier checks that both tables grow every minute, the newest row stays within five seconds of the clock, and the processor produces both excursions and anomalies.

In a five-minute run against Apache Kafka 4.1.2, both SQLite tables grew from 312 to 1,508 rows. At the final sample, the processor had recorded 89 excursions and 62 sequential anomalies. The newest reading was 0.18–0.95 seconds old at the five checkpoints. A separate visit to the public dashboard confirmed that the charts and counts refreshed without a page reload.
