# CIRUS Campus Local Visualization Server

Copy this entire `local/` folder onto the campus computer.

## Setup & Run

```bash
python -m venv venv
# Windows PowerShell: .\venv\Scripts\Activate.ps1
# Linux/macOS:        source venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Edit .env and paste your NEON_DB_URL_1, NEON_DB_URL_2, and matching NEON_ROTATION_START_DATE

python campus_server.py
```

Open `http://localhost:5001` in your browser.

## Notes
- Downloads new rows from **both** Neon databases (`NEON_DB_URL_1` and `NEON_DB_URL_2`) into `campus_data/` without deleting rows from Neon.
- Visualizes Z/X/Y acceleration, displacement, FFT peak spectrum, threshold alerts, and fault event CSV exports.
