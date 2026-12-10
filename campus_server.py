"""
campus_server.py — Campus Local Visualization Server for Vibration Monitoring
Role:
  1. Runs on an on-campus computer.
  2. Polls BOTH Neon PostgreSQL databases (NEON_DB_URL_1 and NEON_DB_URL_2)
     on startup and periodically (default every 10s), downloading any rows newer
     than the local watermark into local CSV storage (master_data.csv & data_by_date/).
  3. Never deletes rows from Neon DB (cloud dashboard keeps its data).
  4. Serves the local real-time visualization dashboard at http://localhost:5001/.
"""

import os
import copy
import hmac
import time
import threading
from datetime import datetime, timezone

from flask import Flask, request, jsonify, render_template, send_from_directory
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
    get_empty_thresholds,
    apply_threshold_payload,
    evaluate_parsed_thresholds_detailed,
    LocalCSVStore,
    parse_teensy_file,
    epoch_from_filename,
    parsed_to_csv_row,
)

# ================= CONFIGURATION =================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CAMPUS_DATA_DIR = os.environ.get("CAMPUS_DATA_DIR") or os.path.join(BASE_DIR, "campus_data")
TEMPLATE_DIR = os.path.join(BASE_DIR, "templates")
STATIC_DIR = os.path.join(BASE_DIR, "static")

SYNC_INTERVAL_SEC = max(2, int(os.environ.get("CAMPUS_SYNC_INTERVAL_SEC", "10")))
RPI_CLIENT_URL = os.environ.get("RPI_CLIENT_URL", "").strip().rstrip("/")
ADMIN_KEY = os.environ.get("ADMIN_KEY", "").strip()

os.makedirs(TEMPLATE_DIR, exist_ok=True)
os.makedirs(STATIC_DIR, exist_ok=True)

store = LocalCSVStore(CAMPUS_DATA_DIR)
CAMPUS_UPLOAD_CACHE = os.path.join(CAMPUS_DATA_DIR, "rpi_cache")
os.makedirs(CAMPUS_UPLOAD_CACHE, exist_ok=True)

# ================= FLASK SETUP =================
app = Flask(__name__, static_folder=STATIC_DIR, template_folder=TEMPLATE_DIR)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "cirus-campus-local")
app.config["TEMPLATES_AUTO_RELOAD"] = True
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

kpi_lock = threading.Lock()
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

sync_state_lock = threading.Lock()
sync_state = {
    "last_sync_utc": None,
    "last_synced_count": 0,
    "total_downloaded": 0,
    "last_local_epoch": store.get_last_epoch(),
    "last_error": None,
}
sync_wake_event = threading.Event()
DB_CONFIGURED = _db.is_configured()

thresh_lock = threading.Lock()
THRESHOLDS = get_empty_thresholds()
_thresholds_updated_at = 0.0
_last_row_tuple = None


def _check_admin_auth():
    if not ADMIN_KEY:
        return True, 200, "Local mode (no ADMIN_KEY set)"
    provided = request.headers.get("X-Admin-Key", "").strip()
    if not provided and request.is_json:
        body = request.get_json(silent=True) or {}
        provided = str(body.get("admin_key", "")).strip()
    if not provided or not hmac.compare_digest(provided, ADMIN_KEY):
        return False, 401, "Invalid or missing Admin Key."
    return True, 200, "Authorized"


def _row_tuple_to_parsed(row_tuple: tuple) -> dict:
    return {
        "max_az": row_tuple[2], "min_az": row_tuple[3],
        "max_ax": row_tuple[8], "min_ax": row_tuple[9],
        "max_ay": row_tuple[11], "min_ay": row_tuple[12],
        "disp_peak_z_mm": row_tuple[14],
        "disp_peak_x_mm": row_tuple[17],
        "disp_peak_y_mm": row_tuple[20],
    }


def _load_thresholds_from_db() -> bool:
    global _thresholds_updated_at
    if not DB_CONFIGURED:
        return False
    db_thresh, db_ts = _db.load_thresholds()
    if db_thresh is not None and db_ts > _thresholds_updated_at:
        with thresh_lock:
            apply_threshold_payload(THRESHOLDS, db_thresh)
            _thresholds_updated_at = db_ts
        if _last_row_tuple is not None:
            _update_status_from_row(_last_row_tuple, emit_alert=False)
        return True
    return False


# ================= SYNC LOGIC (NON-DESTRUCTIVE) =================
def _update_status_from_row(row_tuple: tuple, emit_alert: bool = True):
    """Update latest_status from a 33-column DB row tuple."""
    global _last_row_tuple
    try:
        _last_row_tuple = row_tuple
        epoch = float(row_tuple[1])
        max_az = float(row_tuple[2]) if row_tuple[2] is not None else 0.0
        top_freq = float(row_tuple[23]) if row_tuple[23] is not None else 0.0

        with thresh_lock:
            thresh_snap = copy.deepcopy(THRESHOLDS)
        violation = evaluate_parsed_thresholds_detailed(_row_tuple_to_parsed(row_tuple), thresh_snap)

        ts_str = datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        with status_lock:
            latest_status["timestamp"] = ts_str
            latest_status["magnitude"] = max_az
            latest_status["frequency"] = top_freq
            if violation:
                latest_status["status"] = f"{violation['level']} Threshold"
                latest_status["alert"] = True
                latest_status["alert_type"] = violation["fault_type"]
                latest_status["alert_time"] = ts_str
            else:
                latest_status["status"] = "Normal"
                latest_status["alert"] = False
                latest_status["alert_type"] = None

        if emit_alert and violation:
            socketio.emit(
                "alert_notification",
                {
                    "alert_type": violation["fault_type"],
                    "timestamp": ts_str,
                    "magnitude": violation["measured_value"],
                    "axis": violation["axis"],
                    "metric": violation["metric"],
                    "threshold_level": violation["level"],
                    "threshold_value": violation["threshold_value"],
                },
            )
    except Exception as e:
        print(f"[CAMPUS SYNC] Status update warning: {e}")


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


def _update_kpi_from_row(row_tuple: tuple, vel_info: dict = None):
    """Populate latest_kpi from a 33-column row tuple and optional velocity dict."""
    try:
        epoch = float(row_tuple[1])
        ts_iso = datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat()
        with kpi_lock:
            latest_kpi["timestamp"] = ts_iso
            # Indices in 33-column CSV_HEADERS:
            # 2:Max_Az, 3:Min_Az, 8:Max_Ax, 9:Min_Ax, 11:Max_Ay, 12:Min_Ay
            # 14:Disp_Peak_Z, 15:Disp_P2P_Z, 17:Disp_Peak_X, 18:Disp_P2P_X, 20:Disp_Peak_Y, 21:Disp_P2P_Y
            latest_kpi["displacement"]["Z"]["peak"] = _safe_kpi(row_tuple[14])
            latest_kpi["displacement"]["Z"]["p2p"] = _safe_kpi(row_tuple[15])
            latest_kpi["displacement"]["X"]["peak"] = _safe_kpi(row_tuple[17])
            latest_kpi["displacement"]["X"]["p2p"] = _safe_kpi(row_tuple[18])
            latest_kpi["displacement"]["Y"]["peak"] = _safe_kpi(row_tuple[20])
            latest_kpi["displacement"]["Y"]["p2p"] = _safe_kpi(row_tuple[21])

            latest_kpi["acceleration"]["Z"]["peak"], latest_kpi["acceleration"]["Z"]["p2p"] = _acc_kpi_pair(row_tuple[2], row_tuple[3])
            latest_kpi["acceleration"]["X"]["peak"], latest_kpi["acceleration"]["X"]["p2p"] = _acc_kpi_pair(row_tuple[8], row_tuple[9])
            latest_kpi["acceleration"]["Y"]["peak"], latest_kpi["acceleration"]["Y"]["p2p"] = _acc_kpi_pair(row_tuple[11], row_tuple[12])

            if vel_info:
                latest_kpi["velocity"]["Z"]["peak"] = _safe_kpi(vel_info.get("vel_peak_z_ms"))
                latest_kpi["velocity"]["Z"]["p2p"] = _safe_kpi(vel_info.get("vel_p2p_z_ms"))
                latest_kpi["velocity"]["X"]["peak"] = _safe_kpi(vel_info.get("vel_peak_x_ms"))
                latest_kpi["velocity"]["X"]["p2p"] = _safe_kpi(vel_info.get("vel_p2p_x_ms"))
                latest_kpi["velocity"]["Y"]["peak"] = _safe_kpi(vel_info.get("vel_peak_y_ms"))
                latest_kpi["velocity"]["Y"]["p2p"] = _safe_kpi(vel_info.get("vel_p2p_y_ms"))
    except Exception as e:
        print(f"[CAMPUS SYNC] KPI update warning: {e}")


def _refresh_kpi_from_neon():
    """Fetch velocity/displacement/acceleration KPI fields from newest Neon row."""
    if not DB_CONFIGURED:
        return
    try:
        info = _db.fetch_latest_kpi_from_all_dbs()
        if not info:
            return
        ts_iso = datetime.fromtimestamp(float(info["time_sec"]), tz=timezone.utc).isoformat()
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

            latest_kpi["acceleration"]["Z"]["peak"], latest_kpi["acceleration"]["Z"]["p2p"] = _acc_kpi_pair(info.get("max_az"), info.get("min_az"))
            latest_kpi["acceleration"]["X"]["peak"], latest_kpi["acceleration"]["X"]["p2p"] = _acc_kpi_pair(info.get("max_ax"), info.get("min_ax"))
            latest_kpi["acceleration"]["Y"]["peak"], latest_kpi["acceleration"]["Y"]["p2p"] = _acc_kpi_pair(info.get("max_ay"), info.get("min_ay"))
    except Exception as e:
        print(f"[CAMPUS SYNC] Neon KPI refresh warning: {e}")


def _pull_from_rpi_fallback(last_local_epoch: float) -> int:
    """Optional Layer 2 fallback: fetch newer CSVs directly from RPi if configured."""
    if not RPI_CLIENT_URL:
        return 0
    try:
        import requests as _req
        resp = _req.get(f"{RPI_CLIENT_URL}/list-pending", timeout=8)
        if resp.status_code != 200:
            return 0
        files = resp.json().get("files", [])
        new_files = [f for f in files if float(f.get("epoch", 0)) > last_local_epoch]
        if not new_files:
            return 0

        new_rows = []
        for f_info in new_files:
            fname = os.path.basename(f_info["filename"])
            fr = _req.get(f"{RPI_CLIENT_URL}/fetch-file/{fname}", timeout=8)
            if fr.status_code == 200:
                fpath = os.path.join(CAMPUS_UPLOAD_CACHE, fname)
                with open(fpath, "w", encoding="utf-8") as f:
                    f.write(fr.text)
                parsed = parse_teensy_file(fpath)
                date_str, epoch_t = epoch_from_filename(fname)
                if epoch_t > last_local_epoch:
                    new_rows.append(parsed_to_csv_row(parsed, date_str, epoch_t))
        if new_rows:
            store.append_rows(new_rows)
            print(f"[CAMPUS RPi-FALLBACK] Pulled {len(new_rows)} rows directly from RPi.")
        return len(new_rows)
    except Exception as e:
        print(f"[CAMPUS RPi-FALLBACK WARN] {e}")
        return 0


def sync_from_cloud_dbs() -> int:
    """
    Download rows newer than local watermark from ALL configured Neon DBs.
    Does NOT delete rows from Neon.
    """
    last_local_epoch = store.get_last_epoch()
    downloaded = 0

    if DB_CONFIGURED:
        try:
            rows = _db.fetch_rows_since_all_dbs(last_local_epoch)
            if rows:
                csv_rows = [_db.row_tuple_to_csv_list(r) for r in rows]
                store.append_rows(csv_rows)
                downloaded = len(rows)
                _update_status_from_row(rows[-1])
                _update_kpi_from_row(rows[-1])
                _refresh_kpi_from_neon()
                last_local_epoch = float(rows[-1][1])
                print(f"[CAMPUS SYNC] Downloaded {downloaded} new row(s) from Neon DBs.")
                socketio.emit("data_update", {"type": "cloud_sync", "count": downloaded})

            if _load_thresholds_from_db():
                with thresh_lock:
                    t_payload = copy.deepcopy(THRESHOLDS)
                    ts = _thresholds_updated_at
                t_payload["configured"] = ts > 0.0
                t_payload["updated_at"] = ts
                t_payload["admin_required"] = bool(ADMIN_KEY)
                t_payload["admin_configured"] = True
                socketio.emit("thresholds_updated", t_payload)

            with sync_state_lock:
                sync_state["last_sync_utc"] = datetime.now(timezone.utc).isoformat()
                sync_state["last_synced_count"] = downloaded
                sync_state["total_downloaded"] += downloaded
                sync_state["last_local_epoch"] = last_local_epoch
                sync_state["last_error"] = None
        except Exception as e:
            if _load_thresholds_from_db():
                with thresh_lock:
                    t_payload = copy.deepcopy(THRESHOLDS)
                    ts = _thresholds_updated_at
                t_payload["configured"] = ts > 0.0
                t_payload["updated_at"] = ts
                t_payload["admin_required"] = bool(ADMIN_KEY)
                t_payload["admin_configured"] = True
                socketio.emit("thresholds_updated", t_payload)

            with sync_state_lock:
                sync_state["last_error"] = str(e)
            print(f"[CAMPUS SYNC ERROR] Neon fetch failed: {e}")

    if downloaded == 0 and RPI_CLIENT_URL:
        pulled = _pull_from_rpi_fallback(last_local_epoch)
        if pulled > 0:
            downloaded += pulled
            socketio.emit("data_update", {"type": "rpi_sync", "count": pulled})

    return downloaded


def campus_sync_loop():
    if DB_CONFIGURED:
        try:
            _db.init_db()
        except Exception as e:
            print(f"[CAMPUS WARN] Startup DB check deferred: {e}")
    else:
        print("[CAMPUS WARN] No NEON_DB_URL_1/2 configured — viewing local CSVs only.")

    while True:
        try:
            sync_from_cloud_dbs()
        except Exception as e:
            print(f"[CAMPUS SYNC LOOP ERROR] {e}")
        sync_wake_event.wait(timeout=SYNC_INTERVAL_SEC)
        sync_wake_event.clear()


# Initialize status from existing local CSV if present
def _bootstrap_latest_status_from_csv():
    try:
        if not os.path.exists(store.master_csv):
            return
        import pandas as pd
        df = pd.read_csv(store.master_csv)
        if df.empty:
            return
        df["Time_sec"] = pd.to_numeric(df["Time_sec"], errors="coerce")
        df = df.dropna(subset=["Time_sec"]).sort_values("Time_sec")
        if df.empty:
            return
        last = df.iloc[-1]
        row_tuple = tuple(None if pd.isna(last.get(c)) else last.get(c) for c in CSV_HEADERS)
        _update_status_from_row(row_tuple)
        _update_kpi_from_row(row_tuple)
    except Exception:
        pass


_bootstrap_latest_status_from_csv()
threading.Thread(target=campus_sync_loop, daemon=True).start()


# ================= ROUTES =================
@app.route("/")
def home():
    return render_template("dashboard.html", is_cloud=False)


@app.route("/api/sync-status", methods=["GET"])
def api_sync_status():
    with sync_state_lock:
        state_copy = dict(sync_state)
    return jsonify(
        {
            "neon_configured": DB_CONFIGURED,
            "rotation": _db.get_rotation_info() if DB_CONFIGURED else None,
            "sync": state_copy,
            "data_dir": store.data_dir,
        }
    ), 200


@app.route("/api/sync-now", methods=["POST"])
def api_sync_now():
    count = sync_from_cloud_dbs()
    sync_wake_event.set()
    return jsonify({"status": "ok", "downloaded": count}), 200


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


@app.route("/api/latest_kpi", methods=["GET"])
def api_latest_kpi():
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

        ts = _db.save_thresholds(snap) if DB_CONFIGURED else time.time()
        if ts <= 0.0:
            ts = time.time()
        _thresholds_updated_at = ts
        if _last_row_tuple is not None:
            _update_status_from_row(_last_row_tuple, emit_alert=False)

        payload = copy.deepcopy(snap)
        payload["configured"] = True
        payload["updated_at"] = ts
        payload["admin_required"] = bool(ADMIN_KEY)
        payload["admin_configured"] = True
        socketio.emit("thresholds_updated", payload)
        return jsonify({"status": "saved", "thresholds": payload}), 200

    try:
        _load_thresholds_from_db()
    except Exception:
        pass

    with thresh_lock:
        payload = copy.deepcopy(THRESHOLDS)
        ts = _thresholds_updated_at
    payload["configured"] = ts > 0.0
    payload["updated_at"] = ts
    payload["admin_required"] = bool(ADMIN_KEY)
    payload["admin_configured"] = True
    return jsonify(payload)


@app.route("/api/log_event", methods=["POST"])
def api_log_event():
    ok, code, msg = _check_admin_auth()
    if not ok:
        return jsonify({"status": "error", "message": msg}), code

    data = request.get_json(silent=True) or {}
    if "fault_type" not in data:
        return jsonify({"error": "fault_type is required"}), 400
    success, msg = store.extract_and_save_event(data["fault_type"])
    return (
        (jsonify({"status": "success", "message": msg}), 200)
        if success
        else (jsonify({"status": "error", "message": msg}), 500)
    )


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
    emit("connection_response", {"status": "connected", "role": "campus_local"})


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
    port = int(os.environ.get("CAMPUS_PORT") or os.environ.get("PORT", 5001))
    print("=" * 60)
    print("CIRUS VIBRATION SERVER — CAMPUS LOCAL VISUALIZATION")
    print(f"Dashboard URL      : http://localhost:{port}")
    print(f"Local data dir     : {store.data_dir}")
    print(f"Neon configured    : {DB_CONFIGURED} (slots: {_db.configured_slots()})")
    if DB_CONFIGURED:
        rot = _db.get_rotation_info()
        print(
            f"Active Neon slot   : Slot {rot['active_slot']} "
            f"(switches {rot['next_switch_date']}, {rot['days_remaining']}d left)"
        )
    print("=" * 60)
    socketio.run(app, host="0.0.0.0", port=port, debug=False, allow_unsafe_werkzeug=True)
