# Real-Time Ingestion Pipeline with Schema Drift Handling

A beginner-friendly B.Sc. Data Science project. It collects **IoT sensor data** through **Apache Kafka**, detects **schema drift** (changes in the JSON structure), **validates** it (Pydantic), **transforms** it (Pandas) and stores it in **PostgreSQL** in micro-batches. The pipeline **keeps running** when new fields appear, fields are renamed or data types change.

---

## 1. How the pipeline works (big picture)

```
 PRODUCER                KAFKA                    CONSUMER (the pipeline)                         POSTGRESQL
+-----------+        +-----------+      +--------------------------------------------+      +------------------+
| generates | -----> |  topic    | ---> | 1 parse JSON                               |      | sensor_readings  |
| fake IoT  |  JSON  | iot-      |      | 2 detect schema drift + schema version     | ---> | (clean data)     |
| messages  |  text  | sensor-   |      | 3 normalize / convert / clean (Pandas)     |      |                  |
| (v1..v4,  |        | data      |      | 4 validate (Pydantic)  --bad--> rejected   | ---> | rejected_records |
|  invalid) |        +-----------+      | 5 enrich (Fahrenheit, comfort status)      |      | (bad data+reason)|
+-----------+                           +--------------------------------------------+      +------------------+
                                                        |
                                                        v
                                         logs/  (schema_changes, invalid_records,
                                                 data_quality, errors, pipeline)
```

**How Kafka, Python and PostgreSQL work together**

| Part | Job | Simple analogy |
|---|---|---|
| **Python producer** | Creates sensor messages and *sends* them to Kafka | A sensor posting letters |
| **Kafka** | Stores the messages in a *topic* in order and holds them until someone reads them | A post office / mail box |
| **Python consumer** | *Reads* messages, collects them into batches of 10 (or every 5 seconds), cleans and checks them | A clerk who sorts the mail |
| **PostgreSQL** | Permanently stores the clean data (and the rejected data) so we can run SQL queries | A filing cabinet |

Kafka sits **between** the producer and the consumer, so they never have to wait for each other. If the consumer stops for a minute, no data is lost: Kafka keeps the messages. The consumer tells Kafka "I finished these messages" (*commit*) only **after** they are saved in PostgreSQL.

---

## 2. Project structure - purpose of every folder and file

```
iot_schema_drift_pipeline/
├── README.md                       <- this file
├── requirements.txt                <- Python libraries to install
├── .env.example                    <- settings template (copy to .env)
├── docker-compose.yml              <- starts Kafka + PostgreSQL with one command
├── config.py                       <- reads the settings (.env) for all other files
│
├── producer/                       <- SENDS data
│   ├── data_generator.py           <- creates fake sensor messages (v1, v2, v3, v4, missing, invalid)
│   └── sensor_producer.py          <- sends them to Kafka continuously
│
├── consumer/                       <- RECEIVES and processes data
│   ├── kafka_consumer.py           <- MAIN program: reads Kafka, makes micro-batches, saves to the DB
│   └── batch_processor.py          <- the brain: drift -> transform -> validate -> enrich (no Kafka/DB inside)
│
├── schema_management/              <- SCHEMA DRIFT
│   ├── drift_detector.py           <- finds new / missing / type-changed fields
│   ├── schema_registry.py          <- remembers every schema version (v1, v2, ...)
│   └── schema_registry.json        <- the saved versions (starts with v1)
│
├── data_transformation/            <- PANDAS cleaning
│   └── transformer.py              <- normalize names, convert types, clean values, enrich
│
├── validation/                     <- PYDANTIC checks
│   └── validator.py                <- the SensorReading rules (ranges, required fields)
│
├── database/                       <- POSTGRESQL
│   ├── schema.sql                  <- CREATE TABLE statements
│   ├── db_connection.py            <- opens a connection
│   ├── db_operations.py            <- saves a batch (one transaction)
│   ├── setup_database.py           <- creates the tables manually (if needed)
│   └── view_data.py                <- prints what is stored (for demos)
│
├── monitoring/                     <- LOGGING
│   ├── logger_setup.py             <- creates the log files
│   ├── alerts.py                   <- raises ALERTS (schema drift, data-quality failure, DB down)
│   └── metrics.py                  <- counts valid / rejected / drifted records
│
├── tests/                          <- TESTING
│   ├── sample_data/*.json          <- sample messages of every schema version + invalid data
│   ├── test_schema_drift.py        <- tests for drift detection + registry
│   ├── test_transformer.py         <- tests for cleaning / Pandas
│   ├── test_validator.py           <- tests for Pydantic rules
│   ├── test_monitoring.py          <- tests for alerts and data-quality counters
│   ├── test_pipeline.py            <- end-to-end tests (no Kafka/DB needed)
│   ├── demo_without_kafka.py       <- prints a full demo without Kafka/PostgreSQL
│   └── helpers.py                  <- small helper for loading the samples
│
├── docs/
│   ├── CODE_EXPLANATION.md         <- line-by-line explanation of the important code
│   ├── VIVA_QUESTIONS.md           <- viva questions and answers
│   ├── ASSIGNMENT_MAPPING.md       <- which file satisfies which assignment requirement
│   └── SAMPLE_OUTPUT.md            <- real output of the demo + log examples
│
└── logs/                           <- log files appear here when you run the project
```
*(Every folder with Python files also has an empty `__init__.py`. It only tells Python "this folder is a package". You can ignore it.)*

---

## 3. Schema drift explained with simple examples

**Schema** = the structure of the data (field names + data types). **Schema drift** = that structure changes over time without warning. In IoT this is very common: a sensor gets a firmware update and suddenly sends different JSON.

Our baseline (**v1**):
```json
{"sensor_id": "SENSOR-001", "temperature": 27.5, "humidity": 62.0, "location": "Mumbai", "timestamp": "2026-12-03T10:00:00+00:00"}
```

| Drift type | Example message | What a *normal* pipeline would do | What *our* pipeline does |
|---|---|---|---|
| **New field** (v2) | `... "battery_level": 87, "firmware_version": "1.1.0"` | Crash (unknown column) | Detects it, logs it, saves the field (known ones in their own column, unknown ones in `extra_data` JSONB) |
| **Missing field** | no `humidity` | Crash or save a NULL | Detects it, logs it, **rejects only that record** (humidity is required) |
| **Type change** (v3) | `"temperature": "27.5"`, `"humidity": "55%"`, `"timestamp": 1796292000` | Crash / wrong data | Detects it, converts `"27.5"`->27.5, `"55%"`->55.0, epoch->datetime |
| **Renamed fields** (v4) | `device_id, temp_c, hum, place, ts` | Crash (`sensor_id` not found) | Detects it (shows as *new + missing*), maps the names back to the standard names |

**How we detect it:** for every record we build its "schema" (`{field: type}`) and compare it with v1. A schema we have never seen gets a new version name (v2, v3, ...) and a WARNING in `logs/schema_changes.log`. The versions are saved in `schema_registry.json`, so they survive a restart.

**Compatibility modes.** Every new schema version is also classified, so you can see how dangerous the change is:

| Mode | Meaning | Example |
|---|---|---|
| `COMPATIBLE` | only new fields were added | v2 (`battery_level`) |
| `CONVERTIBLE` | data types changed, fixed by casting | v3 (`"27.5"` -> 27.5) |
| `BREAKING` | fields missing / renamed - a strict pipeline would fail | v4 (`device_id`, `temp_c`...) |

A `BREAKING` change raises a **CRITICAL alert**; our pipeline still handles it (alias mapping), but a human is told.

> Version numbers (v2, v3...) are given in the order the structures *arrive*, so the same structure can be v3 on your computer and v4 on mine. That is normal.

---

## 4. Installation and setup on Windows

### 4.1 Install the software (one time)
1. **Python 3.11** - https://www.python.org/downloads/ . In the installer **tick "Add python.exe to PATH"**. Check: open *Command Prompt* and run `python --version`.
2. **VS Code** - https://code.visualstudio.com/ . Install the **Python** extension (Extensions icon -> search "Python" -> Install).
3. **Docker Desktop** - https://www.docker.com/products/docker-desktop/ . Install (keep "Use WSL 2" ticked), **restart the PC**, open Docker Desktop and wait until it says *Engine running*. Check: `docker --version`.

### 4.2 Prepare the project
1. Unzip the project, e.g. to `C:\Projects\iot_schema_drift_pipeline`.
2. In VS Code: **File -> Open Folder...** and select that folder.
3. Open the terminal: **Terminal -> New Terminal** (shortcut ``Ctrl + ` ``). Make sure the path shown is the project folder.
4. Create and activate a virtual environment (a private box for this project's libraries):
   ```
   python -m venv venv
   venv\Scripts\activate
   ```
   You should now see `(venv)` at the start of the line. *(If PowerShell says "running scripts is disabled", run `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` and activate again.)*
5. Tell VS Code to use it: ``Ctrl+Shift+P`` -> **Python: Select Interpreter** -> choose the one inside `venv`.
6. Install the libraries:
   ```
   pip install -r requirements.txt
   ```
7. Create your settings file:
   ```
   copy .env.example .env
   ```

### 4.3 Start Kafka and PostgreSQL
```
docker compose up -d
docker compose ps
```
Both `iot_kafka` and `iot_postgres` must show **running**. Wait about 20 seconds for Kafka to start. The database tables are created automatically.
*(If the tables are missing for some reason: `python -m database.setup_database`)*

---

## 5. How to run the complete project in VS Code

You need **three terminals** (use the **+** button in the terminal panel; activate `venv` in each one with `venv\Scripts\activate`).

| Terminal | Command | What you see |
|---|---|---|
| **1 - Consumer (the pipeline)** | `python -m consumer.kafka_consumer` | "Consumer started... Waiting for messages..." |
| **2 - Producer (the sensors)** | `python -m producer.sensor_producer` | One line per message sent |
| **3 - Database viewer** | `python -m database.view_data` | Row counts, last readings, rejected records |

Start the consumer first, then the producer. Within a few seconds Terminal 1 prints lines like `Saved batch: 9 valid + 1 rejected`. Run Terminal 3 whenever you want to see the database. Stop each program with **Ctrl + C**. Stop Docker with `docker compose down`.

Producer options:
```
python -m producer.sensor_producer --mode mixed            # all kinds, forever (default)
python -m producer.sensor_producer --mode v1 --count 20    # 20 normal messages
python -m producer.sensor_producer --mode v2 --count 5     # new fields
python -m producer.sensor_producer --mode v3 --count 5     # data types changed
python -m producer.sensor_producer --mode v4 --count 5     # field names changed
python -m producer.sensor_producer --mode missing --count 5
python -m producer.sensor_producer --mode invalid --count 5
python -m producer.sensor_producer --count 50 --delay 0.2  # 50 messages, fast
```

### Quick check without Kafka / PostgreSQL
```
python -m tests.demo_without_kafka
```
Runs every sample file through the processing logic and prints the result.

---

## 6. Sample input and output

**Input (one Kafka message, schema v3 - messy types):**
```json
{"sensor_id": "  sensor-002 ", "temperature": "26.8", "humidity": "64.5%", "location": "PUNE", "timestamp": 1796292000}
```
**Output (row in `sensor_readings`):**
```
sensor_id=SENSOR-002 | temperature=26.8 | humidity=64.5 | location=Pune | event_time=2026-12-03 10:00:00+00
temperature_f=80.24 | comfort_status=COMFORTABLE | schema_version=v4 | extra_data={}
```
**Input (schema v4 - renamed fields):** `{"device_id": "SENSOR-003", "temp_c": 24.9, "hum": 51.0, "place": "delhi", "ts": "2026-12-03T10:03:00+00:00"}`
**Output:** `SENSOR-003 | 24.9 C (76.82 F) | 51.0% | Delhi | 2026-12-03 10:03:00 | COMFORTABLE`

**Input (invalid):** `{"sensor_id": "SENSOR-001", "temperature": 150.0, "humidity": 120.0, ...}`
**Output (row in `rejected_records`):** `temperature: Input should be less than or equal to 100 (got 150.0); humidity: Input should be less than or equal to 100 (got 120.0)`

The complete real output of the demo (all schema versions) is in **`docs/SAMPLE_OUTPUT.md`**.

Example of what `python -m database.view_data` prints after the live test in section 7.2 (your numbers and version names will differ a little):
```
=== Row counts ===
(20, 10)
=== Valid records per schema version ===
('v1', 5) ('v2', 5) ...
=== Last 10 rejected records ===
('v7', 'humidity: value is missing or not valid', '{"sensor_id": "SENSOR-003", "temperature": 2')
```

---

## 7. How to test that schema drift handling works

### 7.1 Automated tests (no Kafka or PostgreSQL needed)
```
python -m unittest discover -s tests -v
```
All tests should say `ok` (43 tests). They check:
- new / missing / type-changed / renamed fields are **detected**
- new schema versions are **registered once** and **remembered after restart**
- types are **converted**, names **normalized**, text **cleaned**
- invalid data is **rejected** with a reason, and good records in the same batch are **still saved**
- a mixed batch of every version is processed **without stopping**

### 7.2 Live test with Kafka + PostgreSQL
1. Make sure Docker is running and the consumer (Terminal 1) is started.
2. In Terminal 2 send five messages of every kind:
   ```
   python -m producer.sensor_producer --mode v1 --count 5 --delay 0.2
   python -m producer.sensor_producer --mode v2 --count 5 --delay 0.2
   python -m producer.sensor_producer --mode v3 --count 5 --delay 0.2
   python -m producer.sensor_producer --mode v4 --count 5 --delay 0.2
   python -m producer.sensor_producer --mode missing --count 5 --delay 0.2
   python -m producer.sensor_producer --mode invalid --count 5 --delay 0.2
   ```
3. Wait ~5 seconds, then `python -m database.view_data`.
4. **Expected result:** `sensor_readings` has **20** rows (v1, v2, v3, v4 data all saved, all with the same clean format) and `rejected_records` has **10** rows (5 missing-field + 5 invalid). **The consumer never stopped.**
5. Open `logs/schema_changes.log` - you will see the `NEW SCHEMA VERSION ... detected` lines.

Useful SQL (run in pgAdmin/DBeaver, or `docker exec -it iot_postgres psql -U postgres -d iot_pipeline`):
```sql
SELECT schema_version, COUNT(*) FROM sensor_readings GROUP BY schema_version;
SELECT sensor_id, temperature, humidity, battery_level, extra_data FROM sensor_readings ORDER BY id DESC LIMIT 5;
SELECT error_reason, COUNT(*) FROM rejected_records GROUP BY error_reason ORDER BY 2 DESC;
```

### 7.3 Test your own new field (nice for the viva)
Send one hand-made message with a brand-new field using the Kafka console tool:
```
docker exec -it iot_kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic iot-sensor-data
```
then paste this line and press Enter (Ctrl + C to leave):
```
{"sensor_id": "SENSOR-009", "temperature": 29.5, "humidity": 55.0, "location": "Goa", "timestamp": "2026-12-03T12:00:00+00:00", "wind_speed": 12.4}
```
The record is saved, `extra_data` contains `{"wind_speed": 12.4}`, and `schema_changes.log` shows the new version. **No code change was needed.**

To start again with a clean schema registry, delete `schema_management/schema_registry.json` (it is recreated with v1). To clear the database: `docker compose down -v` and `docker compose up -d`.

---

## 8. Monitoring, alerting and the analytics view

The database also contains the view **`sensor_hourly_summary`** (average / min / max temperature and average humidity per sensor per hour) - the "analytics-ready" output. Query it with `SELECT * FROM sensor_hourly_summary;`. If your database already existed before you got this version, run `python -m database.setup_database` once to create the view.

### Monitoring - the log files (`logs/` folder)

| File | What is written |
|---|---|
| `schema_changes.log` | New schema versions, new / missing / type-changed fields |
| `invalid_records.log` | Every rejected record with the reason and the raw data |
| `data_quality.log` | One line per batch: received / valid / rejected / drifted. A WARNING if more than 20% are rejected |
| `alerts.log` | **Alerts**: every new schema version (WARNING), breaking changes (CRITICAL), high rejection rate (WARNING), database unavailable (CRITICAL). Also printed on the screen |
| `errors.log` | Database errors, Kafka connection errors, unexpected exceptions |
| `pipeline.log` | Start / stop, batches saved |
| `failed_batches.jsonl` | Safety net: raw messages that could not be saved after 3 database attempts |

---

## 9. Common errors and solutions

| Error | Reason | Solution |
|---|---|---|
| `NoBrokersAvailable` / "Cannot connect to Kafka" | Kafka not running or still starting | `docker compose ps`; wait 20 s; start Docker Desktop first |
| `docker : The term 'docker' is not recognized` | Docker not installed / PC not restarted | Install Docker Desktop, restart Windows |
| `error during connect ... docker_engine` | Docker Desktop is not open | Open Docker Desktop, wait for "Engine running" |
| `port is already allocated` (5432) | A local PostgreSQL is already using the port | Set `DB_PORT=5433` in `.env`, then `docker compose down` and `docker compose up -d` |
| `password authentication failed for user "postgres"` | `.env` password differs from the one used when the volume was first created | `docker compose down -v`, then `docker compose up -d` (this deletes old data) |
| `relation "sensor_readings" does not exist` | Tables not created | `python -m database.setup_database` |
| `ModuleNotFoundError: No module named 'config'` (or `producer`, `consumer`) | Program started from the wrong folder or as a plain file | Open the **project root** in the terminal and use `python -m consumer.kafka_consumer` (with `-m`, no `.py`) |
| `ModuleNotFoundError: No module named 'kafka'` / `pydantic` / `pandas` | Libraries not installed or `venv` not active | `venv\Scripts\activate` then `pip install -r requirements.txt` |
| `running scripts is disabled on this system` | PowerShell policy | `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` |
| `ModuleNotFoundError: kafka.vendor.six.moves` | Old `kafka-python` with a very new Python | `pip install --upgrade kafka-python` (or use Python 3.11) |
| Consumer is running but prints nothing | Group already read all messages, or producer uses another topic | Send new messages, or change `KAFKA_GROUP_ID` in `.env` to read from the beginning again |
| Messages sent but the database is empty | The batch is still waiting (up to `BATCH_INTERVAL_SECONDS`) | Wait 5 seconds or lower `BATCH_SIZE` in `.env` |
| Many records rejected | Normal for the `missing` / `invalid` modes | Read `logs/invalid_records.log` for the reason |
| `pip install psycopg2` fails to build | Wrong package | Use `psycopg2-binary` (already in requirements.txt) |

---

## 10. Design decisions and limitations (be ready to explain these)

- **Renamed fields** are handled with a simple *alias dictionary* (`FIELD_ALIASES` in `transformer.py`). A completely unknown new name (e.g. `tmp_celsius`) is **not** guessed: it is stored in `extra_data`, and the record is rejected if a required field is therefore missing. To support it, add one line to the dictionary.
- **Required fields** are `sensor_id, temperature, humidity, location, timestamp`. A record missing any of them is rejected (and stored in `rejected_records`), not silently filled.
- `battery_level` and `firmware_version` are **optional**; any other unknown field goes into the `extra_data` JSONB column.
- **Micro-batching** (10 messages or 5 seconds) is used instead of one insert per message because it is much faster for the database.
- **At-least-once delivery:** offsets are committed after saving. If the program crashes between saving and committing, the same batch may be saved twice. (Production systems add a unique key; not needed for a college project.)
- Timestamps without a time zone are treated as **UTC**.
- Every unique structure becomes a "schema version", so even a one-off broken record can create a version. That is intentional: it shows up in the log so a human can look at it.
