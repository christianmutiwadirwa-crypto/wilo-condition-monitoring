# Wilo Motor Monitoring — Cloud Dashboard (`cloud/`)

Deploy this folder directly on **Render** (Python Web Service / Blueprint).

## Render Settings
- **Build Command**: `pip install -r requirements_cloud.txt`
- **Start Command**: `gunicorn -k gevent -w 1 --bind 0.0.0.0:$PORT --timeout 120 --access-logfile - --error-logfile - cloud_server:app`
- **Health Check Path**: `/health`
- **Environment Variables**:
  - `NEON_DB_URL_1` — Primary Neon Postgres URL
  - `NEON_DB_URL_2` — Secondary Neon Postgres URL
  - `NEON_ROTATION_START_DATE` — `YYYY-MM-DD` matching RPi & Campus PC
  - `NEON_ROTATION_DAYS` — `15`
  - `SECRET_KEY` — Auto-generated on Render
