# Wilo Motor Monitoring

Vibration condition monitoring system for motors using ESP32 sensor nodes, a Raspberry Pi gateway, two alternating Neon PostgreSQL databases, a cloud dashboard, and a campus local server.

## System Architecture

1. **ESP32 Sensor Nodes (`esp32_one/`, `esp32_num2/`, `esp32_s3_sender/`)**
   - Sample 3-axis acceleration, compute statistics, displacement, velocity, and top 5 FFT peaks, and send JSON payloads to the Raspberry Pi (`POST /data`).

2. **Raspberry Pi Gateway (`rpi/`)**
   - Receives readings from the ESP32s and saves raw CSV files to `uploads/`, plus 33-column summaries to `master_data.csv` and `data_by_date/`.
   - Stores unsent readings in a local SQLite queue (`rpi_sync_queue.db`) and pushes them in batches to the active Neon database. If internet drops, readings stay queued on the Pi and upload when the connection returns.

3. **Cloud Dashboard (`cloud/` and root `cloud_server.py`)**
   - Runs on Render and serves the web dashboard (`/`).
   - Reads live telemetry, charts, KPIs, and saved fault events across both Neon databases.

4. **Campus Local Server (`local/`)**
   - Runs on an on-campus computer, downloads new rows from both Neon databases into `campus_data/` without deleting them from Neon, and serves the dashboard locally on port `5001`.

## 15-Day Database Rotation

Two Neon PostgreSQL connection strings (`NEON_DB_URL_1` and `NEON_DB_URL_2`) alternate every 15 days based on `NEON_ROTATION_START_DATE` (`YYYY-MM-DD` in UTC):

- Days 0 to 14: `NEON_DB_URL_1`
- Days 15 to 29: `NEON_DB_URL_2`
- Days 30 to 44: `NEON_DB_URL_1` (repeats)

Set the exact same `NEON_DB_URL_1`, `NEON_DB_URL_2`, `NEON_ROTATION_START_DATE`, and `NEON_ROTATION_DAYS` on the Raspberry Pi, Render, and the campus computer.

## Setup

### 1. Raspberry Pi (`rpi/`)

```bash
cd rpi
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Edit .env with NEON_DB_URL_1, NEON_DB_URL_2, and NEON_ROTATION_START_DATE

python server.py
```

Listens on `0.0.0.0:5000`. Check gateway and queue status at `GET /status`.

### 2. Cloud Dashboard on Render (`cloud/`)

- **Build Command**: `pip install -r requirements_cloud.txt` (or `pip install -r requirements.txt`)
- **Start Command**: `gunicorn -k gevent -w 1 --bind 0.0.0.0:$PORT --timeout 120 --access-logfile - --error-logfile - cloud_server:app`
- **Health Check Path**: `/health`
- **Environment Variables**: `NEON_DB_URL_1`, `NEON_DB_URL_2`, `NEON_ROTATION_START_DATE`, `NEON_ROTATION_DAYS=15`, `SECRET_KEY`, `PYTHON_VERSION=3.11.10`, `PYTHONUNBUFFERED=1`

### 3. Campus Local Server (`local/`)

```bash
cd local
python -m venv venv
# Windows PowerShell: .\venv\Scripts\Activate.ps1
# Linux/macOS:        source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Edit .env with NEON_DB_URL_1, NEON_DB_URL_2, and NEON_ROTATION_START_DATE

python campus_server.py
```

Open `http://localhost:5001` in a browser.

## Environment Variables

| Variable | Default | Used By | Description |
| --- | --- | --- | --- |
| `NEON_DB_URL_1` | - | All | First Neon PostgreSQL connection string |
| `NEON_DB_URL_2` | - | All | Second Neon PostgreSQL connection string |
| `NEON_ROTATION_START_DATE` | `2026-01-01` | All | Anchor date (`YYYY-MM-DD`, UTC) for Day 0 |
| `NEON_ROTATION_DAYS` | `15` | All | Days per database before switching |
| `PORT` | `5000` | RPi / Cloud | HTTP listening port |
| `NEON_SYNC_INTERVAL_SEC` | `5` | RPi | Seconds between upload checks |
| `NEON_RETENTION_DAYS` | `0` | RPi | Optional cleanup of rows older than N days (`0` disables) |
| `CAMPUS_PORT` | `5001` | Local | Campus web server port |
| `CAMPUS_SYNC_INTERVAL_SEC` | `10` | Local | Seconds between cloud sync polls |
| `CAMPUS_DATA_DIR` | `./campus_data` | Local | Folder for local CSV files and event exports |
| `RPI_CLIENT_URL` | - | Local | Optional direct RPi URL (`http://<rpi-ip>:5000`) for fallback file recovery |
| `SECRET_KEY` | - | All | Flask/Socket.IO session secret |
| `ESP32_API_KEY` | - | Cloud | Optional `X-API-Key` header check for direct `/data` posts |

## Main Endpoints

- `POST /data` — Receive JSON telemetry from ESP32 nodes (RPi gateway)
- `POST /upload` — Receive CSV file upload (RPi gateway)
- `GET /status` — RPi health, active Neon slot, and pending queue count
- `GET /health` — Cloud server health and active Neon slot
- `GET /api/axis_data` — Acceleration or displacement series for `Z`, `X`, or `Y`
- `GET /api/latest_status` — Latest threshold status and dominant frequency
- `GET /api/latest_kpi` — Latest peak and peak-to-peak displacement, velocity, and acceleration
- `POST /api/log_event`, `GET /api/events` — Save and list fault event CSV snapshots
