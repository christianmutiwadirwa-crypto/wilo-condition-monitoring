"""
server.py — Raspberry Pi Gateway Server for Vibration Monitoring
Role:
  1. Receives vibration telemetry from ESP32 nodes (POST /data JSON or POST /upload CSV).
  2. Persists raw CSV files in uploads/ and appends 33-column rows to local RPi storage
     (master_data.csv and data_by_date/YYYY-MM-DD/data_YYYY-MM-DD.csv).
  3. Queues every reading in a crash-safe local SQLite queue (rpi_sync_queue.db) and
     pushes batches to the active Neon PostgreSQL database in the background.
  4. Alternates automatically between NEON_DB_URL_1 and NEON_DB_URL_2 every 15 days
     (configurable via NEON_ROTATION_START_DATE and NEON_ROTATION_DAYS).
  5. Exposes headless gateway health, rotation status, and RPi file recovery endpoints.
"""

import os
import json
import time
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone

from flask import Flask, request, jsonify, send_from_directory
from flask_socketio import SocketIO, emit
from flask_cors import CORS

try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
    load_dotenv()
except ImportError:
    pass

import db as _db
from vibration_common import (
    CSV_HEADERS,
    THRESHOLDS,
    LocalCSVStore,
    _parse_teensy_string,
    parse_teensy_file,
    epoch_from_filename,
    parsed_to_csv_row,
    evaluate_parsed_thresholds,
)

# ================= CONFIGURATION =================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
UPLOAD_DIR = os.path.join(BASE_DIR, "uploads")
QUEUE_DB_PATH = os.path.join(BASE_DIR, "rpi_sync_queue.db")

FORWARD_URL = os.environ.get("FORWARD_URL") or os.environ.get("REMOTE_SERVER_URL", "")
SYNC_INTERVAL_SEC = max(1, int(os.environ.get("NEON_SYNC_INTERVAL_SEC", "5")))
NEON_RETENTION_DAYS = int(os.environ.get("NEON_RETENTION_DAYS", "0"))  # 0 = keep all
RETENTION_CHECK_INTERVAL_SEC = 3600

os.makedirs(UPLOAD_DIR, exist_ok=True)
store = LocalCSVStore(BASE_DIR)

# ================= FLASK SETUP =================
app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "cirus-rpi-gateway")
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*")

status_lock = threading.Lock()
latest_status = {
    "timestamp": None,
    "status": "Waiting for data...",
    "alert": None,
    "alert_type": None,
    "alert_time": None,
    "magnitude": 0,
    "frequency": 0,
}


# ================= DURABLE OFFLINE SYNC QUEUE =================
class CloudSyncQueue:
    """SQLite-backed outbound buffer so RPi never drops readings when internet is down."""

    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._stats_lock = threading.Lock()
        self.total_synced = 0
        self.last_sync_utc = None
        self.last_error = None
        self._init_sqlite()

    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.db_path, timeout=15)
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_sqlite(self):
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS pending_rows (
                        id           INTEGER PRIMARY KEY AUTOINCREMENT,
                        time_sec     REAL UNIQUE NOT NULL,
                        target_slot  INTEGER NOT NULL,
                        payload_json TEXT NOT NULL,
                        created_at   TEXT NOT NULL,
                        attempts     INTEGER NOT NULL DEFAULT 0,
                        last_error   TEXT
                    )
                    """
                )

    def enqueue(self, row_dict: dict, target_slot: int):
        payload_json = json.dumps(row_dict)
        now_iso = datetime.now(timezone.utc).isoformat()
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO pending_rows
                        (time_sec, target_slot, payload_json, created_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (float(row_dict["time_sec"]), int(target_slot), payload_json, now_iso),
                )

    def fetch_batch(self, limit: int = 100) -> list:
        with self._lock:
            with self._connect() as conn:
                cur = conn.execute(
                    """
                    SELECT id, target_slot, payload_json
                    FROM pending_rows
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (limit,),
                )
                return cur.fetchall()

    def mark_sent(self, row_ids: list):
        if not row_ids:
            return
        placeholders = ",".join("?" for _ in row_ids)
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    f"DELETE FROM pending_rows WHERE id IN ({placeholders})",
                    row_ids,
                )
        with self._stats_lock:
            self.total_synced += len(row_ids)
            self.last_sync_utc = datetime.now(timezone.utc).isoformat()
            self.last_error = None

    def mark_failed(self, row_ids: list, error_msg: str):
        if not row_ids:
            return
        placeholders = ",".join("?" for _ in row_ids)
        with self._lock:
            with self._connect() as conn:
                conn.execute(
                    f"""
                    UPDATE pending_rows
                    SET attempts = attempts + 1, last_error = ?
                    WHERE id IN ({placeholders})
                    """,
                    [str(error_msg)[:500]] + list(row_ids),
                )
        with self._stats_lock:
            self.last_error = str(error_msg)[:500]

    def count(self) -> int:
        with self._lock:
            with self._connect() as conn:
                cur = conn.execute("SELECT COUNT(*) FROM pending_rows")
                row = cur.fetchone()
                return int(row[0]) if row else 0

    def status_summary(self) -> dict:
        with self._stats_lock:
            return {
                "pending_count": self.count(),
                "total_synced_session": self.total_synced,
                "last_sync_utc": self.last_sync_utc,
                "last_error": self.last_error,
            }


sync_queue = CloudSyncQueue(QUEUE_DB_PATH)
sync_wake_event = threading.Event()
DB_CONFIGURED = _db.is_configured()


def _flush_queue_once() -> int:
    """Push one batch per target slot from the SQLite queue to Neon Postgres."""
    if not DB_CONFIGURED:
        return 0

    batch = sync_queue.fetch_batch(limit=100)
    if not batch:
        return 0

    configured = _db.configured_slots()
    fallback_slot = _db.get_active_slot()

    grouped = {}
    for row_id, target_slot, payload_json in batch:
        slot = target_slot if target_slot in configured else fallback_slot
        grouped.setdefault(slot, []).append((row_id, json.loads(payload_json)))

    total_pushed = 0
    for slot, items in grouped.items():
        ids = [item[0] for item in items]
        payloads = [item[1] for item in items]
        try:
            _db.insert_many_rows(payloads, slot=slot)
            sync_queue.mark_sent(ids)
            total_pushed += len(ids)
            print(f"[NEON SYNC] Pushed {len(ids)} row(s) to Neon slot {slot}.")
        except Exception as e:
            sync_queue.mark_failed(ids, str(e))
            print(f"[NEON SYNC WARN] Slot {slot} unreachable ({e}) — {len(ids)} row(s) kept in local queue.")
    return total_pushed


def cloud_sync_loop():
    """Background worker pushing queued ESP32 readings to the active Neon DB."""
    if not DB_CONFIGURED:
        print("[NEON] No NEON_DB_URL_1 / NEON_DB_URL_2 / DATABASE_URL set — running in RPi local-only mode.")
        return

    print(f"[NEON] Gateway sync thread started (slots configured: {_db.configured_slots()}).")
    last_retention_check = 0.0
    backoff_sec = SYNC_INTERVAL_SEC

    # Try initializing DB schema on startup (non-fatal if offline right now)
    try:
        _db.init_db()
    except Exception as e:
        print(f"[NEON WARN] Startup init_db deferred (will retry): {e}")

    while True:
        try:
            pushed = _flush_queue_once()
            if pushed > 0:
                backoff_sec = SYNC_INTERVAL_SEC
                # If queue still has backlog, keep draining immediately
                if sync_queue.count() > 0:
                    continue
            elif sync_queue.count() > 0:
                # Failed to flush non-empty queue: gentle backoff up to 60s
                backoff_sec = min(60, backoff_sec * 2)
            else:
                backoff_sec = SYNC_INTERVAL_SEC

            now_m = time.monotonic()
            if NEON_RETENTION_DAYS > 0 and (now_m - last_retention_check) >= RETENTION_CHECK_INTERVAL_SEC:
                _db.trim_old_rows(NEON_RETENTION_DAYS)
                last_retention_check = now_m
        except Exception as e:
            print(f"[NEON SYNC LOOP ERROR] {e}")
            backoff_sec = min(60, backoff_sec * 2)

        sync_wake_event.wait(timeout=backoff_sec)
        sync_wake_event.clear()


threading.Thread(target=cloud_sync_loop, daemon=True).start()


# ================= INGESTION HELPERS =================
def _update_latest_status(parsed: dict, epoch_time: float, alert_status, alert_axis):
    top_freq = parsed["fft_peaks"][0][0] if parsed.get("fft_peaks") else 0
    ts_str = datetime.fromtimestamp(epoch_time, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    with status_lock:
        latest_status["timestamp"] = ts_str
        latest_status["magnitude"] = parsed.get("max_az") or 0
        latest_status["frequency"] = top_freq
        if alert_status:
            axis_name = alert_axis or "Z"
            latest_status["status"] = f"{alert_status} Threshold"
            latest_status["alert"] = True
            latest_status["alert_type"] = f"{axis_name}-Axis {alert_status} Threshold"
            latest_status["alert_time"] = ts_str
            socketio.emit(
                "alert_notification",
                {
                    "alert_type": latest_status["alert_type"],
                    "timestamp": ts_str,
                    "magnitude": parsed.get(f"max_a{axis_name.lower()}"),
                    "axis": axis_name,
                },
            )
        else:
            latest_status["status"] = "Normal"
            latest_status["alert"] = False
            latest_status["alert_type"] = None


def _persist_and_queue(filename: str, parsed: dict, date_str: str, epoch_time: float, extra: dict = None):
    """Save row to RPi CSV storage and enqueue for Neon cloud sync."""
    alert_status, alert_axis = evaluate_parsed_thresholds(parsed)
    row_list = parsed_to_csv_row(parsed, date_str, epoch_time)
    store.append_row(row_list, date_str)

    if DB_CONFIGURED:
        row_dict = _db.parsed_to_row_dict(parsed, date_str, epoch_time, extra=extra)
        target_slot = _db.get_active_slot(datetime.fromtimestamp(epoch_time, tz=timezone.utc))
        sync_queue.enqueue(row_dict, target_slot)
        sync_wake_event.set()

    _update_latest_status(parsed, epoch_time, alert_status, alert_axis)
    print(f"[RPi STORED] {filename} -> {date_str} (pending Neon queue: {sync_queue.count()})")
    return alert_status, alert_axis


def _extract_metric_dict(val):
    if isinstance(val, dict):
        return (
            float(val.get("max", 0.0)),
            float(val.get("min", 0.0)),
            float(val.get("peak", 0.0)),
            float(val.get("p2p", 0.0)),
            float(val.get("rms", 0.0)),
        )
    p = float(val or 0.0)
    return p, -p, p, 2.0 * p, p / 1.414


# ================= ROUTES =================
@app.route("/", methods=["GET"])
def home():
    """Headless RPi gateway summary endpoint."""
    return rpi_status()


@app.route("/status", methods=["GET"])
def rpi_status():
    """Health, Neon 15-day rotation status, and local queue telemetry."""
    try:
        csv_files = (
            [f for f in os.listdir(UPLOAD_DIR) if f.endswith(".csv")]
            if os.path.exists(UPLOAD_DIR)
            else []
        )
        with status_lock:
            status_copy = dict(latest_status)

        return jsonify(
            {
                "status": "running",
                "role": "Raspberry Pi Cloud Gateway",
                "time_utc": datetime.now(timezone.utc).isoformat(),
                "csv_files_count": len(csv_files),
                "available_dates_count": len(store.available_dates_cache),
                "neon_configured": DB_CONFIGURED,
                "neon_rotation": _db.get_rotation_info() if DB_CONFIGURED else None,
                "neon_sync_queue": sync_queue.status_summary(),
                "latest_status": status_copy,
            }
        ), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@app.route("/api/sync-status", methods=["GET"])
def api_sync_status():
    return jsonify(
        {
            "neon_configured": DB_CONFIGURED,
            "rotation": _db.get_rotation_info(),
            "queue": sync_queue.status_summary(),
        }
    ), 200


@app.route("/upload", methods=["POST"])
def upload():
    try:
        if request.is_json:
            return receive_esp32_data()

        if "file" not in request.files:
            return jsonify({"error": "no file"}), 400

        file = request.files["file"]
        if not file.filename:
            return jsonify({"error": "empty filename"}), 400

        safe_name = os.path.basename(file.filename)
        filepath = os.path.join(UPLOAD_DIR, safe_name)
        file.save(filepath)

        parsed = parse_teensy_file(filepath)
        date_str, epoch_time = epoch_from_filename(safe_name)
        alert_status, alert_axis = _persist_and_queue(safe_name, parsed, date_str, epoch_time)

        socketio.emit("data_update", {"type": "file", "filename": safe_name})
        return jsonify(
            {
                "status": "received",
                "filename": safe_name,
                "date": date_str,
                "alert": alert_status,
                "axis": alert_axis,
            }
        ), 200
    except Exception as e:
        print(f"[ERROR] /upload: {e}")
        return jsonify({"error": str(e)}), 500


@app.route("/data", methods=["POST"])
def receive_esp32_data():
    try:
        if not request.is_json:
            return jsonify({"error": "Expected JSON payload"}), 400

        data = request.get_json()
        core_id = data.get("core", 0)
        samples = data.get("samples", 0)
        print(f"\n[ESP32 Core {core_id}] Direct JSON received (samples: {samples})")

        now_utc = datetime.now(timezone.utc)
        epoch_now = now_utc.timestamp()
        now_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"ESP32_Core{core_id}_{now_str}.csv"

        record_start = data.get("record_start", 0)
        record_stop = data.get("record_stop", 0)
        duration_s = (record_stop - record_start) / 1000.0 if record_stop > record_start else 0.0

        epoch_field = data.get("record_start_epoch")
        if epoch_field and float(epoch_field) > 0:
            epoch_t = float(epoch_field)
            date_str = datetime.fromtimestamp(epoch_t).strftime("%Y-%m-%d")
        else:
            epoch_t = epoch_now
            date_str = datetime.now().strftime("%Y-%m-%d")

        freqs = data.get("freq", [])
        mags = data.get("mag", [])
        fft_lines = [f"{i + 1},{freqs[i]},{mags[i]}" for i in range(min(len(freqs), len(mags)))]

        _, _, disp_z_peak, disp_z_p2p, disp_z_rms = _extract_metric_dict(data.get("disp_z_mm"))
        _, _, disp_x_peak, disp_x_p2p, disp_x_rms = _extract_metric_dict(data.get("disp_x_mm"))
        _, _, disp_y_peak, disp_y_p2p, disp_y_rms = _extract_metric_dict(data.get("disp_y_mm"))

        _, _, vel_z_peak, vel_z_p2p, vel_z_rms = _extract_metric_dict(data.get("vel_z_ms"))
        _, _, vel_x_peak, vel_x_p2p, vel_x_rms = _extract_metric_dict(data.get("vel_x_ms"))
        _, _, vel_y_peak, vel_y_p2p, vel_y_rms = _extract_metric_dict(data.get("vel_y_ms"))
        diag = data.get("diag", {}) if isinstance(data.get("diag"), dict) else {}

        csv_lines = [
            "=== METADATA ===",
            "Parameter,Value,Unit",
            f"Device ID,ESP32_Core{core_id},-",
            "File number,0,-",
            f"File name,{filename},-",
            f"Reception time (UTC),{now_utc.isoformat()},-",
            "",
            "=== RECORDING INFO ===",
            "Parameter,Value,Unit",
            f"Record start,{record_start},ms from boot",
            f"Record stop,{record_stop},ms from boot",
            f"Duration,{duration_s:.3f},s",
            f"Total samples,{samples},samples",
            f"Sample rate,{data.get('sample_rate', 0.0)},Hz",
            "",
            "=== Z-AXIS STATISTICS ===",
            "Parameter,Value,Unit",
            f"Maximum Az,{data.get('max', 0.0)},m/s^2",
            f"Minimum Az,{data.get('min', 0.0)},m/s^2",
            f"Mean Az,{data.get('mean', 0.0)},m/s^2",
            f"Std Dev Az,{data.get('std_dev', 0.0)},m/s^2",
            f"Skewness Az,{data.get('skewness', 0.0)},-",
            f"Excess Kurtosis Az,{data.get('kurtosis', 0.0)},-",
            "",
            "=== X-AXIS STATISTICS ===",
            "Parameter,Value,Unit",
            f"Maximum Ax,{data.get('max_x', 0.0)},m/s^2",
            f"Minimum Ax,{data.get('min_x', 0.0)},m/s^2",
            f"Mean Ax,{data.get('mean_x', 0.0)},m/s^2",
            "",
            "=== Y-AXIS STATISTICS ===",
            "Parameter,Value,Unit",
            f"Maximum Ay,{data.get('max_y', 0.0)},m/s^2",
            f"Minimum Ay,{data.get('min_y', 0.0)},m/s^2",
            f"Mean Ay,{data.get('mean_y', 0.0)},m/s^2",
            "",
            "=== DISPLACEMENT STATISTICS (mm) ===",
            "Parameter,Value,Unit",
            f"Peak Disp Z (mm),{disp_z_peak},mm",
            f"P2P Disp Z (mm),{disp_z_p2p},mm",
            f"RMS Disp Z (mm),{disp_z_rms},mm",
            f"Peak Disp X (mm),{disp_x_peak},mm",
            f"P2P Disp X (mm),{disp_x_p2p},mm",
            f"RMS Disp X (mm),{disp_x_rms},mm",
            f"Peak Disp Y (mm),{disp_y_peak},mm",
            f"P2P Disp Y (mm),{disp_y_p2p},mm",
            f"RMS Disp Y (mm),{disp_y_rms},mm",
            "",
            "=== VELOCITY STATISTICS (m/s) ===",
            "Parameter,Value,Unit",
            f"Peak Vel Z (m/s),{vel_z_peak},m/s",
            f"P2P Vel Z (m/s),{vel_z_p2p},m/s",
            f"RMS Vel Z (m/s),{vel_z_rms},m/s",
            f"Peak Vel X (m/s),{vel_x_peak},m/s",
            f"P2P Vel X (m/s),{vel_x_p2p},m/s",
            f"RMS Vel X (m/s),{vel_x_rms},m/s",
            f"Peak Vel Y (m/s),{vel_y_peak},m/s",
            f"P2P Vel Y (m/s),{vel_y_p2p},m/s",
            f"RMS Vel Y (m/s),{vel_y_rms},m/s",
            "",
            "=== FILTER & FFT DIAGNOSTICS ===",
            "Parameter,Value,Unit",
            f"Cutoff Frequency (Hz),{diag.get('cutoff_hz', 0.0)},Hz",
            f"Valid FFT Samples,{diag.get('valid_samples', 0)},samples",
            "",
            "=== FFT PEAKS (Z-AXIS) ===",
            "Rank,Frequency (Hz),Magnitude",
        ] + fft_lines + ["================================================="]

        csv_content = "\n".join(csv_lines)

        # 1. Save raw CSV locally on RPi storage
        csv_filepath = os.path.join(UPLOAD_DIR, filename)
        try:
            with open(csv_filepath, "w", encoding="utf-8") as f:
                f.write(csv_content)
        except Exception as fe:
            print(f"[RPi Receiver WARNING] Could not write {csv_filepath}: {fe}")

        # 2. Parse, store in RPi CSVs, and enqueue for Neon DB
        parsed = _parse_teensy_string(csv_content)
        extra = {
            "core_id": core_id,
            "samples": samples,
            "sample_rate": data.get("sample_rate"),
            "vel_rms_z_ms": vel_z_rms,
            "vel_rms_x_ms": vel_x_rms,
            "vel_rms_y_ms": vel_y_rms,
            "vel_peak_z_ms": vel_z_peak,
            "vel_p2p_z_ms": vel_z_p2p,
            "vel_peak_x_ms": vel_x_peak,
            "vel_p2p_x_ms": vel_x_p2p,
            "vel_peak_y_ms": vel_y_peak,
            "vel_p2p_y_ms": vel_y_p2p,
        }
        alert_status, alert_axis = _persist_and_queue(filename, parsed, date_str, epoch_t, extra=extra)

        socketio.emit(
            "data_update",
            {
                "type": "esp32_direct",
                "filename": filename,
                "core": core_id,
                "samples": samples,
            },
        )

        # 3. Optional secondary HTTP forward
        if FORWARD_URL:
            try:
                import requests as _req
                files = {"file": (filename, csv_content.encode("utf-8"), "text/csv")}
                _req.post(FORWARD_URL, files=files, timeout=5)
            except Exception as fwd_err:
                print(f"[FORWARD WARNING] Could not forward to {FORWARD_URL}: {fwd_err}")

        return jsonify(
            {
                "status": "received",
                "filename": filename,
                "core": core_id,
                "alert": alert_status,
                "axis": alert_axis,
                "queued_for_neon": DB_CONFIGURED,
            }
        ), 200

    except Exception as e:
        print(f"[ERROR] /data: {e}")
        return jsonify({"error": str(e)}), 500


# ================= DIAGNOSTIC & FILE RECOVERY ROUTES =================
@app.route("/api/available-dates", methods=["GET"])
def get_available_dates():
    dates = store.get_available_dates()
    return jsonify({"success": True, "dates": dates, "latest": dates[0] if dates else None})


@app.route("/api/axis_data", methods=["GET"])
def api_axis_data():
    axis = request.args.get("axis", "Z")
    metric = request.args.get("metric", "acceleration")
    minutes = request.args.get("minutes")
    start_time = request.args.get("start_time")
    end_time = request.args.get("end_time")

    if start_time and end_time:
        data = store.get_axis_data(axis, metric=metric, start_time=start_time, end_time=end_time)
    else:
        mins = int(minutes) if minutes else 10
        data = store.get_axis_data(axis, metric=metric, last_n_minutes=mins)

    if data is None:
        return jsonify({"error": "No data available"}), 404
    return jsonify(data)


@app.route("/api/latest_status", methods=["GET"])
def api_latest_status():
    with status_lock:
        return jsonify(latest_status)


@app.route("/api/thresholds", methods=["GET"])
def api_thresholds():
    return jsonify(THRESHOLDS)


@app.route("/download/<filename>", methods=["GET"])
def download_file(filename):
    return send_from_directory(UPLOAD_DIR, os.path.basename(filename), as_attachment=True)


@app.route("/list-pending", methods=["GET"])
def list_pending():
    try:
        files = []
        if os.path.exists(UPLOAD_DIR):
            for fname in sorted(os.listdir(UPLOAD_DIR)):
                if not fname.endswith(".csv"):
                    continue
                date_str, epoch = epoch_from_filename(fname)
                fpath = os.path.join(UPLOAD_DIR, fname)
                files.append(
                    {
                        "filename": fname,
                        "date": date_str,
                        "epoch": epoch,
                        "size_bytes": os.path.getsize(fpath) if os.path.exists(fpath) else 0,
                    }
                )
        return jsonify({"status": "ok", "count": len(files), "files": files}), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@app.route("/fetch-file/<filename>", methods=["GET"])
def fetch_file(filename):
    safe_name = os.path.basename(filename)
    fpath = os.path.join(UPLOAD_DIR, safe_name)
    if not os.path.exists(fpath):
        return jsonify({"status": "error", "message": "File not found"}), 404
    return send_from_directory(UPLOAD_DIR, safe_name, as_attachment=True)


@app.route("/acknowledge", methods=["POST"])
def acknowledge():
    try:
        data = request.get_json(silent=True) or {}
        filenames = data.get("filenames", [])
        ack_dir = os.path.join(UPLOAD_DIR, "acknowledged")
        os.makedirs(ack_dir, exist_ok=True)
        moved = 0
        for fname in filenames:
            safe_name = os.path.basename(fname)
            src = os.path.join(UPLOAD_DIR, safe_name)
            dst = os.path.join(ack_dir, safe_name)
            if os.path.exists(src):
                try:
                    os.replace(src, dst)
                    moved += 1
                except Exception:
                    pass
        return jsonify({"status": "ok", "acknowledged": moved}), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@app.route("/api/log_event", methods=["POST"])
def api_log_event():
    data = request.get_json(silent=True) or {}
    if "fault_type" not in data:
        return jsonify({"error": "fault_type is required"}), 400
    success, msg = store.extract_and_save_event(data["fault_type"])
    return (jsonify({"status": "success", "message": msg}), 200) if success else (jsonify({"status": "error", "message": msg}), 500)


@app.route("/api/events", methods=["GET"])
def api_list_events():
    if not os.path.exists(store.events_dir):
        return jsonify([])
    files_list = []
    for root, _, files in os.walk(store.events_dir):
        for f in files:
            if f.endswith(".csv"):
                fault_type = os.path.basename(root)
                files_list.append({"fault_type": fault_type, "filename": f, "path": f"{fault_type}/{f}"})
    return jsonify(files_list)


@app.route("/api/events/download/<path:filepath>", methods=["GET"])
def api_download_event(filepath):
    safe_sub = os.path.basename(os.path.dirname(filepath))
    safe_file = os.path.basename(filepath)
    return send_from_directory(os.path.join(store.events_dir, safe_sub), safe_file, as_attachment=True)


# ================= SOCKETIO =================
@socketio.on("connect")
def handle_connect():
    emit("connection_response", {"status": "connected", "role": "rpi_gateway"})


@socketio.on("request_axis_data")
def handle_axis_request(data):
    axis = data.get("axis", "Z")
    metric = data.get("metric", "acceleration")
    minutes = data.get("minutes", 10)
    start_time = data.get("start_time")
    end_time = data.get("end_time")

    if start_time and end_time:
        graph_data = store.get_axis_data(axis, metric=metric, start_time=start_time, end_time=end_time)
    else:
        graph_data = store.get_axis_data(axis, metric=metric, last_n_minutes=minutes)

    emit("axis_data", graph_data or {"error": "No data available", "axis": axis})


# ================= MAIN =================
if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    print("=" * 60)
    print("CIRUS VIBRATION SERVER — RASPBERRY PI CLOUD GATEWAY")
    print(f"Listening on       : 0.0.0.0:{port}")
    print(f"CSV schema         : {len(CSV_HEADERS)} columns")
    print(f"Upload storage     : {UPLOAD_DIR}")
    print(f"Neon configured    : {DB_CONFIGURED} (slots: {_db.configured_slots()})")
    if DB_CONFIGURED:
        rot = _db.get_rotation_info()
        print(
            f"Active Neon slot   : Slot {rot['active_slot']} "
            f"(switches {rot['next_switch_date']}, {rot['days_remaining']}d left)"
        )
    print(f"Pending sync queue : {sync_queue.count()} row(s)")
    print("=" * 60)
    socketio.run(app, host="0.0.0.0", port=port, debug=False, allow_unsafe_werkzeug=True)
