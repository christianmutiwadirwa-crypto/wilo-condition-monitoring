"""
cloud_server.py — Render Cloud Dashboard Server (Dual-Neon 15-Day Rotation)
Designed from Wilow-Data cloud architecture for 24/7 Render deployment:
  - Gevent async mode under gunicorn + psycogreen for non-blocking Postgres queries
  - Zero pandas/numpy dependency (fast, lean Render builds via requirements_cloud.txt)
  - Reads telemetry, KPIs (Displacement/Velocity/Acceleration), and events across
    both NEON_DB_URL_1 and NEON_DB_URL_2 so 15-day rotations stay seamless
  - Serves the Wilo Motor Monitoring dashboard (is_cloud=True)
  - Stores fault event snapshots in Neon vibration_events table so they survive restarts
"""

try:
    from gevent import monkey
    monkey.patch_all()
    import gevent
    try:
        from psycogreen.gevent import patch_psycopg
        patch_psycopg()
    except ImportError:
        print("[CLOUD WARN] psycogreen not installed — DB queries may block event loop.", flush=True)
    GEVENT_AVAILABLE = True
except ImportError:
    gevent = None
    GEVENT_AVAILABLE = False

import copy
import csv
import hmac
import io
import os
import threading
import time
from datetime import datetime, timezone
from threading import Lock

try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
    load_dotenv()
except ImportError:
    pass

from flask import Flask, Response, jsonify, render_template, request, send_from_directory
from flask_cors import CORS
from flask_socketio import SocketIO, emit

import db
from vibration_common import (
    CSV_HEADERS,
    get_empty_thresholds,
    apply_threshold_payload,
    evaluate_parsed_thresholds,
    evaluate_parsed_thresholds_detailed,
    _parse_teensy_string,
    epoch_from_filename,
    parsed_to_csv_row,
)

# ================= CONFIGURATION =================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
TEMPLATE_DIR = os.path.join(BASE_DIR, "templates")
EVENTS_DIR = os.path.join(BASE_DIR, "events")
ESP32_API_KEY = os.environ.get("ESP32_API_KEY", "").strip()
ADMIN_KEY = os.environ.get("ADMIN_KEY", "").strip()

os.makedirs(STATIC_DIR, exist_ok=True)
os.makedirs(TEMPLATE_DIR, exist_ok=True)

# ================= FLASK + SOCKETIO SETUP =================
app = Flask(__name__, static_folder=STATIC_DIR, template_folder=TEMPLATE_DIR)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "wilo-cloud-monitor-key")
app.config["TEMPLATES_AUTO_RELOAD"] = True
CORS(app)
socketio = SocketIO(
    app,
    cors_allowed_origins="*",
    async_mode="gevent" if GEVENT_AVAILABLE else "threading",
    ping_timeout=60,
    ping_interval=25,
)

# ================= RUNTIME STATE =================
status_lock = Lock()
latest_status = {
    "timestamp": None,
    "status": "Waiting for data...",
    "alert": None,
    "alert_type": None,
    "alert_time": None,
    "magnitude": 0.0,
    "frequency": 0.0,
    "ai_confidence": None,
    "server_mode": "cloud",
    "db_connected": False,
}

kpi_lock = Lock()
latest_kpi = {
    "timestamp": None,
    "displacement": {
        "X": {"peak": None, "p2p": None},
        "Y": {"peak": None, "p2p": None},
        "Z": {"peak": None, "p2p": None},
    },
    "velocity": {
        "X": {"peak": None, "p2p": None},
        "Y": {"peak": None, "p2p": None},
        "Z": {"peak": None, "p2p": None},
    },
    "acceleration": {
        "X": {"peak": None, "p2p": None},
        "Y": {"peak": None, "p2p": None},
        "Z": {"peak": None, "p2p": None},
    },
}

_db_connected = False
_last_seen_epoch = 0.0
_last_data_received_ts = 0.0
_last_db_sync_time = 0.0
_connected_clients = 0
_clients_lock = Lock()

_axis_data_cache = {}
_cache_lock = Lock()

thresh_lock = Lock()
THRESHOLDS = get_empty_thresholds()
_thresholds_updated_at = 0.0
_latest_info = None
_last_auto_event_time = {}
_auto_event_lock = Lock()


def _spawn_bg(fn, *args, **kwargs):
    if GEVENT_AVAILABLE and gevent is not None:
        return gevent.spawn(fn, *args, **kwargs)
    t = threading.Thread(target=fn, args=args, kwargs=kwargs, daemon=True)
    t.start()
    return t


def _clear_axis_cache():
    with _cache_lock:
        _axis_data_cache.clear()


def _safe_kpi(v):
    try:
        f = float(v)
        return f if f != 0.0 else None
    except (TypeError, ValueError):
        return None


def _acc_kpi_pair(max_v, min_v):
    mx = _safe_kpi(max_v)
    mn = _safe_kpi(min_v)
    if mx is not None and mn is not None:
        return max(abs(mx), abs(mn)), mx - mn
    if mx is not None:
        return abs(mx), None
    if mn is not None:
        return abs(mn), None
    return None, None


def _check_admin_auth():
    """Verify ADMIN_KEY from X-Admin-Key header or JSON admin_key field."""
    if not ADMIN_KEY:
        return False, 403, "ADMIN_KEY is not configured on the server."
    provided = request.headers.get("X-Admin-Key", "").strip()
    if not provided and request.is_json:
        body = request.get_json(silent=True) or {}
        provided = str(body.get("admin_key", "")).strip()
    if not provided or not hmac.compare_digest(provided, ADMIN_KEY):
        return False, 401, "Invalid or missing Admin Key."
    return True, 200, "Authorized"


def _trigger_auto_event(fault_type: str, event_meta: dict = None, cooldown_secs: int = 60):
    now = time.time()
    with _auto_event_lock:
        if now - _last_auto_event_time.get(fault_type, 0.0) < cooldown_secs:
            return
        _last_auto_event_time[fault_type] = now

    def _worker():
        ok, msg = extract_and_save_event(fault_type, event_meta=event_meta, allow_empty=True)
        if ok:
            socketio.emit("event_logged", {
                "fault_type": fault_type,
                "message": msg,
                "timestamp": (event_meta or {}).get("event_time"),
            })

    _spawn_bg(_worker)


def _apply_kpi_info(info: dict, emit_sockets: bool = True) -> bool:
    """Update latest_kpi and latest_status from a fetch_latest_kpi_from_all_dbs() dict."""
    global _last_seen_epoch, _last_data_received_ts, _latest_info

    _latest_info = dict(info)
    epoch_t = float(info["time_sec"])
    is_new = epoch_t > _last_seen_epoch
    if is_new:
        _last_seen_epoch = epoch_t
        _last_data_received_ts = time.time()
        _clear_axis_cache()

    ts_iso = datetime.fromtimestamp(epoch_t, tz=timezone.utc).isoformat()
    ts_display = datetime.fromtimestamp(epoch_t, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    with kpi_lock:
        latest_kpi["timestamp"] = ts_iso
        latest_kpi["displacement"]["Z"]["peak"] = _safe_kpi(info.get("disp_peak_z_mm"))
        latest_kpi["displacement"]["Z"]["p2p"] = _safe_kpi(info.get("disp_p2p_z_mm"))
        latest_kpi["displacement"]["X"]["peak"] = _safe_kpi(info.get("disp_peak_x_mm"))
        latest_kpi["displacement"]["X"]["p2p"] = _safe_kpi(info.get("disp_p2p_x_mm"))
        latest_kpi["displacement"]["Y"]["peak"] = _safe_kpi(info.get("disp_peak_y_mm"))
        latest_kpi["displacement"]["Y"]["p2p"] = _safe_kpi(info.get("disp_p2p_y_mm"))

        latest_kpi["velocity"]["Z"]["peak"] = _safe_kpi(info.get("vel_peak_z_ms"))
        latest_kpi["velocity"]["Z"]["p2p"] = _safe_kpi(info.get("vel_p2p_z_ms"))
        latest_kpi["velocity"]["X"]["peak"] = _safe_kpi(info.get("vel_peak_x_ms"))
        latest_kpi["velocity"]["X"]["p2p"] = _safe_kpi(info.get("vel_p2p_x_ms"))
        latest_kpi["velocity"]["Y"]["peak"] = _safe_kpi(info.get("vel_peak_y_ms"))
        latest_kpi["velocity"]["Y"]["p2p"] = _safe_kpi(info.get("vel_p2p_y_ms"))

        latest_kpi["acceleration"]["Z"]["peak"], latest_kpi["acceleration"]["Z"]["p2p"] = _acc_kpi_pair(
            info.get("max_az"), info.get("min_az")
        )
        latest_kpi["acceleration"]["X"]["peak"], latest_kpi["acceleration"]["X"]["p2p"] = _acc_kpi_pair(
            info.get("max_ax"), info.get("min_ax")
        )
        latest_kpi["acceleration"]["Y"]["peak"], latest_kpi["acceleration"]["Y"]["p2p"] = _acc_kpi_pair(
            info.get("max_ay"), info.get("min_ay")
        )

    max_az = float(info["max_az"]) if info.get("max_az") is not None else 0.0
    top_freq = float(info["fft1_freq"]) if info.get("fft1_freq") is not None else 0.0

    with thresh_lock:
        thresh_snap = copy.deepcopy(THRESHOLDS)

    violation = evaluate_parsed_thresholds_detailed(info, thresh_snap)

    with status_lock:
        latest_status["timestamp"] = ts_display
        latest_status["magnitude"] = max_az
        latest_status["frequency"] = top_freq
        latest_status["db_connected"] = _db_connected
        if violation:
            latest_status["status"] = f"{violation['level']} Threshold"
            latest_status["alert"] = True
            latest_status["alert_type"] = violation["fault_type"]
            latest_status["alert_time"] = ts_display
        else:
            latest_status["status"] = "Normal"
            latest_status["alert"] = False
            latest_status["alert_type"] = None

    if is_new and emit_sockets and violation:
        event_meta = {
            "axis": violation["axis"],
            "metric": violation["metric"],
            "threshold_level": violation["level"],
            "threshold_value": violation["threshold_value"],
            "measured_value": violation["measured_value"],
            "event_time": ts_iso,
        }
        socketio.emit(
            "alert_notification",
            {
                "alert_type": violation["fault_type"],
                "timestamp": ts_display,
                "magnitude": violation["measured_value"],
                "axis": violation["axis"],
                "metric": violation["metric"],
                "threshold_level": violation["level"],
                "threshold_value": violation["threshold_value"],
            },
        )
        _trigger_auto_event(violation["fault_type"], event_meta=event_meta)
    return is_new


def _recheck_latest_status_thresholds():
    if _latest_info is not None:
        _apply_kpi_info(_latest_info, emit_sockets=False)


def _load_thresholds_from_db() -> bool:
    global _thresholds_updated_at, _db_connected
    if not db.is_configured():
        return False
    db_thresh, db_ts = db.load_thresholds()
    _db_connected = True
    if db_thresh is not None and db_ts > _thresholds_updated_at:
        with thresh_lock:
            apply_threshold_payload(THRESHOLDS, db_thresh)
            _thresholds_updated_at = db_ts
        _clear_axis_cache()
        _recheck_latest_status_thresholds()
        return True
    return False


# ================= NEON SYNC & BACKGROUND WATCHER =================
def _sync_latest_from_db(force: bool = False, emit_sockets: bool = True) -> bool:
    global _last_db_sync_time, _db_connected
    now_t = time.time()
    if not force and (now_t - _last_db_sync_time < 2.0):
        return False
    if not db.is_configured():
        return False

    _last_db_sync_time = now_t
    try:
        info = db.fetch_latest_kpi_from_all_dbs()
        _db_connected = True
        with status_lock:
            latest_status["db_connected"] = True
        if not info or not info.get("time_sec"):
            return False
        return _apply_kpi_info(info, emit_sockets=emit_sockets)
    except Exception as e:
        _db_connected = False
        with status_lock:
            latest_status["db_connected"] = False
        print(f"[CLOUD SYNC WARN] {e}", flush=True)
        return False


def _init_db_and_start_watcher():
    global _db_connected
    if not db.is_configured():
        print("[CLOUD WARNING] NEON_DB_URL_1/2 not set — running without Neon DB.", flush=True)
        return

    try:
        db.init_db()
        _db_connected = True
        with status_lock:
            latest_status["db_connected"] = True
        print(f"[CLOUD] Neon DBs initialised (slots: {db.configured_slots()}).", flush=True)
    except Exception as e:
        _db_connected = False
        print(f"[CLOUD WARNING] Neon init failed: {e} — watcher will retry.", flush=True)

    try:
        _load_thresholds_from_db()
    except Exception as e:
        print(f"[CLOUD WARNING] Initial threshold load failed: {e}", flush=True)

    _sync_latest_from_db(force=True, emit_sockets=False)

    while True:
        with _clients_lock:
            has_clients = _connected_clients > 0
        interval = 5.0 if has_clients else 15.0
        if GEVENT_AVAILABLE and gevent is not None:
            gevent.sleep(interval)
        else:
            time.sleep(interval)

        try:
            if not _db_connected:
                try:
                    db.init_db()
                    _db_connected = True
                    with status_lock:
                        latest_status["db_connected"] = True
                except Exception:
                    continue

            if _sync_latest_from_db(force=True):
                socketio.emit("data_update", {"type": "db_sync"})

            if _load_thresholds_from_db():
                with thresh_lock:
                    payload = copy.deepcopy(THRESHOLDS)
                    ts = _thresholds_updated_at
                payload["configured"] = ts > 0.0
                payload["updated_at"] = ts
                payload["admin_required"] = True
                socketio.emit("thresholds_updated", payload)
        except Exception as err:
            print(f"[CLOUD WATCHER WARN] {err}", flush=True)


if os.environ.get("TESTING") != "1":
    _spawn_bg(_init_db_and_start_watcher)


# ================= CHART QUERY (FROM NEON, NO PANDAS) =================
_COL_INDEX = {
    "date": 0, "time_sec": 1,
    "max_az": 2, "min_az": 3, "mean_az": 4, "std_az": 5, "skewness_az": 6, "kurtosis_az": 7,
    "max_ax": 8, "min_ax": 9, "mean_ax": 10,
    "max_ay": 11, "min_ay": 12, "mean_ay": 13,
    "disp_peak_z_mm": 14, "disp_p2p_z_mm": 15, "disp_rms_z_mm": 16,
    "disp_peak_x_mm": 17, "disp_p2p_x_mm": 18, "disp_rms_x_mm": 19,
    "disp_peak_y_mm": 20, "disp_p2p_y_mm": 21, "disp_rms_y_mm": 22,
    "fft1_freq": 23, "fft1_mag": 24,
}


def get_axis_data(axis="Z", metric="acceleration", last_n_minutes=None, start_time=None, end_time=None):
    is_live_query = start_time is None and end_time is None
    axis_upper = (axis or "Z").upper()
    metric_lower = (metric or "acceleration").lower()
    cache_key = (axis_upper, metric_lower, last_n_minutes or 10)
    now = time.time()

    if is_live_query:
        with _cache_lock:
            if cache_key in _axis_data_cache:
                cached_res, cache_t = _axis_data_cache[cache_key]
                if now - cache_t < 3.0:
                    return cached_res

    try:
        rows = db.fetch_rows_for_chart_all_dbs(
            start_time=start_time,
            end_time=end_time,
            last_n_minutes=last_n_minutes,
        )
        if not rows:
            return None

        if metric_lower == "displacement":
            col_map = {
                "Z": ("disp_peak_z_mm", "disp_p2p_z_mm", "disp_rms_z_mm"),
                "Y": ("disp_peak_y_mm", "disp_p2p_y_mm", "disp_rms_y_mm"),
                "X": ("disp_peak_x_mm", "disp_p2p_x_mm", "disp_rms_x_mm"),
            }
        else:
            col_map = {
                "Z": ("max_az", "min_az", "mean_az"),
                "Y": ("max_ay", "min_ay", "mean_ay"),
                "X": ("max_ax", "min_ax", "mean_ax"),
            }
        max_k, min_k, avg_k = col_map.get(axis_upper, col_map["Z"])
        max_i, min_i, avg_i = _COL_INDEX[max_k], _COL_INDEX[min_k], _COL_INDEX[avg_k]
        fft_i = _COL_INDEX["fft1_freq"]

        timestamps, max_vals, min_vals, avg_vals, freqs = [], [], [], [], []
        for r in rows:
            if r[max_i] is None or r[min_i] is None:
                continue
            timestamps.append(r[1])
            max_vals.append(r[max_i])
            min_vals.append(r[min_i])
            avg_vals.append(r[avg_i] if r[avg_i] is not None else (r[max_i] + r[min_i]) / 2.0)
            freqs.append(r[fft_i])

        if not timestamps:
            return None

        datetime_labels = [
            datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            for ts in timestamps
        ]
        valid_freqs = [float(f) for f in freqs if f is not None]
        avg_freq = sum(valid_freqs) / len(valid_freqs) if valid_freqs else None

        result = {
            "timestamps": timestamps,
            "datetime_labels": datetime_labels,
            "max": max_vals,
            "min": min_vals,
            "avg": avg_vals,
            "frequency": float(avg_freq) if avg_freq is not None else None,
            "axis": axis_upper,
            "metric": metric_lower,
            "alerts": {"datetimes": [], "values": []},
        }

        if is_live_query:
            with _cache_lock:
                if len(_axis_data_cache) > 32:
                    _axis_data_cache.clear()
                _axis_data_cache[cache_key] = (result, now)

        return result
    except Exception as e:
        print(f"[ERROR] get_axis_data (cloud): {e}", flush=True)
        return None


# ================= EVENT EXTRACTION (NEON DB + LOCAL BACKUP) =================
def _rows_to_csv_string(rows: list) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(CSV_HEADERS)
    for r in rows:
        writer.writerow(["" if v is None else v for v in r])
    return buf.getvalue()


def extract_and_save_event(fault_type: str, event_meta: dict = None, allow_empty: bool = False):
    try:
        safe_fault = "".join(c if c.isalnum() or c in " _-" else "_" for c in fault_type).strip() or "Unknown_Fault"
        rows = db.fetch_rows_for_chart_all_dbs(last_n_minutes=10) if db.is_configured() else []
        if not rows and not allow_empty:
            return False, "No data available in the last 10 minutes."

        csv_content = _rows_to_csv_string(rows)
        now_dt = datetime.now(timezone.utc)
        filename = f"event_{now_dt.strftime('%Y%m%d_%H%M%S')}_{now_dt.microsecond // 1000:03d}.csv"

        db_ok = False
        if db.is_configured():
            meta = dict(event_meta or {})
            db_ok = db.save_event(safe_fault, filename, csv_content, source="cloud", **meta)

        try:
            target_dir = os.path.join(EVENTS_DIR, safe_fault)
            os.makedirs(target_dir, exist_ok=True)
            with open(os.path.join(target_dir, filename), "w", encoding="utf-8", newline="") as f:
                f.write(csv_content)
        except Exception as fs_err:
            if not db_ok:
                return False, f"Failed saving event: {fs_err}"

        return True, f"Event saved successfully ({safe_fault}/{filename})"
    except Exception as e:
        return False, str(e)


# ================= ROUTES =================
@app.route("/")
def home():
    return render_template("dashboard.html", is_cloud=True)


@app.route("/health")
def health():
    age_sec = round(time.time() - _last_data_received_ts, 1) if _last_data_received_ts > 0 else None
    return jsonify(
        {
            "status": "ok",
            "server": "cloud",
            "db_connected": _db_connected,
            "last_data_age_sec": age_sec,
            "neon_rotation": db.get_rotation_info() if db.is_configured() else None,
        }
    ), 200


@app.route("/favicon.ico")
def favicon():
    return "", 204


@app.route("/api/available-dates", methods=["GET"])
def get_available_dates():
    try:
        dates = db.get_available_dates_all_dbs() if db.is_configured() else []
        return jsonify({"success": True, "dates": dates, "latest": dates[0] if dates else None})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)})


@app.route("/api/axis_data")
def api_axis_data():
    axis = request.args.get("axis", "Z")
    metric = request.args.get("metric", "acceleration")
    minutes = request.args.get("minutes")
    start_time = request.args.get("start_time")
    end_time = request.args.get("end_time")

    if start_time and end_time:
        data = get_axis_data(axis, metric=metric, start_time=start_time, end_time=end_time)
    else:
        mins = int(minutes) if minutes else 10
        data = get_axis_data(axis, metric=metric, last_n_minutes=mins)

    if data is None:
        return jsonify({"error": "No data available", "axis": axis, "metric": metric}), 404
    return jsonify(data)


@app.route("/api/latest_status")
def api_latest_status():
    _sync_latest_from_db()
    with status_lock:
        snap = dict(latest_status)
        snap["db_connected"] = _db_connected
        return jsonify(snap)


@app.route("/api/latest_kpi")
def api_latest_kpi():
    _sync_latest_from_db()
    with kpi_lock:
        return jsonify(copy.deepcopy(latest_kpi))


@app.route("/api/admin/verify", methods=["POST"])
def api_admin_verify():
    ok, code, msg = _check_admin_auth()
    return jsonify({"authorized": ok, "message": msg}), code


@app.route("/api/thresholds", methods=["GET", "POST"])
def api_thresholds():
    global _thresholds_updated_at
    if request.method == "POST":
        ok, code, msg = _check_admin_auth()
        if not ok:
            return jsonify({"status": "error", "message": msg}), code

        data = request.get_json(silent=True)
        if not isinstance(data, dict):
            return jsonify({"status": "error", "message": "Expected JSON object"}), 400

        with thresh_lock:
            apply_threshold_payload(THRESHOLDS, data)
            snap = copy.deepcopy(THRESHOLDS)

        ts = db.save_thresholds(snap) if db.is_configured() else time.time()
        if ts <= 0.0:
            ts = time.time()
        _thresholds_updated_at = ts
        _clear_axis_cache()
        _recheck_latest_status_thresholds()

        payload = copy.deepcopy(snap)
        payload["configured"] = True
        payload["updated_at"] = ts
        payload["admin_required"] = True
        payload["admin_configured"] = bool(ADMIN_KEY)
        socketio.emit("thresholds_updated", payload)
        return jsonify({"status": "saved", "thresholds": payload}), 200

    try:
        _load_thresholds_from_db()
    except Exception as e:
        print(f"[CLOUD THRESHOLDS WARN] {e}", flush=True)

    with thresh_lock:
        payload = copy.deepcopy(THRESHOLDS)
        ts = _thresholds_updated_at
    payload["configured"] = ts > 0.0
    payload["updated_at"] = ts
    payload["admin_required"] = True
    payload["admin_configured"] = bool(ADMIN_KEY)
    return jsonify(payload)


@app.route("/api/log_event", methods=["POST"])
def api_log_event():
    ok, code, msg = _check_admin_auth()
    if not ok:
        return jsonify({"status": "error", "message": msg}), code

    data = request.get_json(silent=True) or {}
    if "fault_type" not in data:
        return jsonify({"error": "fault_type is required"}), 400
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    success, msg = extract_and_save_event(
        data["fault_type"],
        event_meta={"axis": "Manual", "metric": "manual", "threshold_level": "Manual", "event_time": now_iso},
        allow_empty=True,
    )
    if success:
        socketio.emit("event_logged", {"fault_type": data["fault_type"], "message": msg, "timestamp": now_iso})
        return jsonify({"status": "success", "message": msg}), 200
    return jsonify({"status": "error", "message": msg}), 500


@app.route("/api/events")
def api_list_events():
    seen = {}
    if db.is_configured():
        for item in db.list_events_all_dbs(limit=200):
            seen[item["filename"]] = item

    if os.path.exists(EVENTS_DIR):
        for root, _, files in os.walk(EVENTS_DIR):
            for fname in files:
                if fname.endswith(".csv") and fname not in seen:
                    ft = os.path.basename(root)
                    seen[fname] = {"fault_type": ft, "filename": fname, "path": f"{ft}/{fname}"}

    return jsonify(sorted(seen.values(), key=lambda x: x.get("filename", ""), reverse=True))


@app.route("/api/events/download/<path:filepath>")
def api_download_event(filepath):
    safe_name = os.path.basename(filepath)
    if db.is_configured():
        csv_content = db.get_event_csv_all_dbs(safe_name)
        if csv_content is not None:
            return Response(
                csv_content,
                mimetype="text/csv",
                headers={"Content-Disposition": f'attachment; filename="{safe_name}"'},
            )
    safe_sub = os.path.basename(os.path.dirname(filepath))
    directory = os.path.join(EVENTS_DIR, safe_sub)
    if os.path.exists(os.path.join(directory, safe_name)):
        return send_from_directory(directory, safe_name, as_attachment=True)
    return jsonify({"error": "Event file not found"}), 404


# ================= OPTIONAL DIRECT INGESTION =================
@app.route("/upload", methods=["POST"])
def upload():
    if request.is_json:
        return receive_esp32_data()
    if "file" not in request.files:
        return jsonify({"error": "no file"}), 400
    file = request.files["file"]
    if not file.filename:
        return jsonify({"error": "empty filename"}), 400

    csv_content = file.read().decode("utf-8", errors="replace")
    parsed = _parse_teensy_string(csv_content)
    date_str, epoch_t = epoch_from_filename(file.filename)
    if db.is_configured():
        db.insert_row(db.parsed_to_row_dict(parsed, date_str, epoch_t))

    alert_status, alert_axis = evaluate_parsed_thresholds(parsed)
    _sync_latest_from_db(force=True)
    socketio.emit("data_update", {"type": "file", "filename": file.filename})
    return jsonify({"status": "received", "date": date_str, "alert": alert_status, "axis": alert_axis}), 200


@app.route("/data", methods=["POST"])
def receive_esp32_data():
    if ESP32_API_KEY and request.headers.get("X-API-Key", "") != ESP32_API_KEY:
        return jsonify({"error": "Unauthorized"}), 401
    if not request.is_json:
        return jsonify({"error": "Expected JSON payload"}), 400

    data = request.get_json()
    now_utc = datetime.now(timezone.utc)
    epoch_field = data.get("record_start_epoch")
    epoch_t = float(epoch_field) if epoch_field and float(epoch_field) > 0 else now_utc.timestamp()
    date_str = datetime.fromtimestamp(epoch_t, tz=timezone.utc).strftime("%Y-%m-%d")

    parsed = {
        "max_az": data.get("max"), "min_az": data.get("min"), "mean_az": data.get("mean"),
        "std_az": data.get("std_dev"), "skewness_az": data.get("skewness"), "kurtosis_az": data.get("kurtosis"),
        "max_ax": data.get("max_x"), "min_ax": data.get("min_x"), "mean_ax": data.get("mean_x"),
        "max_ay": data.get("max_y"), "min_ay": data.get("min_y"), "mean_ay": data.get("mean_y"),
        "fft_peaks": list(zip(data.get("freq", []), data.get("mag", [])))[:5],
    }
    for ax in ("z", "x", "y"):
        d = data.get(f"disp_{ax}_mm")
        if isinstance(d, dict):
            parsed[f"disp_peak_{ax}_mm"] = d.get("peak")
            parsed[f"disp_p2p_{ax}_mm"] = d.get("p2p")
            parsed[f"disp_rms_{ax}_mm"] = d.get("rms")

    extra = {"core_id": data.get("core"), "samples": data.get("samples"), "sample_rate": data.get("sample_rate")}
    for ax in ("z", "x", "y"):
        v = data.get(f"vel_{ax}_ms")
        if isinstance(v, dict):
            extra[f"vel_peak_{ax}_ms"] = v.get("peak")
            extra[f"vel_p2p_{ax}_ms"] = v.get("p2p")
            extra[f"vel_rms_{ax}_ms"] = v.get("rms")

    if db.is_configured():
        db.insert_row(db.parsed_to_row_dict(parsed, date_str, epoch_t, extra=extra))

    alert_status, alert_axis = evaluate_parsed_thresholds(parsed)
    _sync_latest_from_db(force=True)
    socketio.emit("data_update", {"type": "esp32_direct"})
    return jsonify({"status": "received", "alert": alert_status, "axis": alert_axis}), 200


# ================= SOCKETIO =================
@socketio.on("connect")
def handle_connect():
    global _connected_clients
    with _clients_lock:
        _connected_clients += 1
    emit("connection_response", {"status": "connected", "server": "cloud"})


@socketio.on("disconnect")
def handle_disconnect():
    global _connected_clients
    with _clients_lock:
        _connected_clients = max(0, _connected_clients - 1)


@socketio.on("request_axis_data")
def handle_axis_request(data):
    axis = data.get("axis", "Z")
    metric = data.get("metric", "acceleration")
    minutes = data.get("minutes", 10)
    start_time = data.get("start_time")
    end_time = data.get("end_time")

    if start_time and end_time:
        graph_data = get_axis_data(axis, metric=metric, start_time=start_time, end_time=end_time)
    else:
        graph_data = get_axis_data(axis, metric=metric, last_n_minutes=minutes)

    emit("axis_data", graph_data or {"error": "No data available", "axis": axis})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    print(f"WILO MOTOR MONITORING — CLOUD SERVER (0.0.0.0:{port})", flush=True)
    socketio.run(app, host="0.0.0.0", port=port, debug=False, allow_unsafe_werkzeug=True)
