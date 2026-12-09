# CIRUS Raspberry Pi Cloud Gateway

Copy this entire `rpi/` folder onto the Raspberry Pi.

## Setup & Run

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Edit .env and paste your NEON_DB_URL_1, NEON_DB_URL_2, and NEON_ROTATION_START_DATE

python server.py
```

## Notes
- Listens on `0.0.0.0:5000` for ESP32 uploads (`POST /data` and `POST /upload`).
- Saves raw CSVs to `uploads/` and appends 33-column summaries to `master_data.csv` and `data_by_date/`.
- Queues readings in `rpi_sync_queue.db` and pushes batches to the active Neon DB (`NEON_DB_URL_1` / `NEON_DB_URL_2`, alternating every 15 days).
- Health & sync status endpoint: `GET /status`
