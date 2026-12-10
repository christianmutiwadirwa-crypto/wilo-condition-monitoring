"""
db.py — Dual-Neon PostgreSQL module with 15-day rotation
Used by:
  - server.py (RPi gateway: writes ESP32 readings to the active Neon DB)
  - campus_server.py (Campus local server: downloads readings from both Neon DBs)

Environment variables:
  NEON_DB_URL_1            Primary Neon PostgreSQL connection string (Cycle Slot 1)
  NEON_DB_URL_2            Secondary Neon PostgreSQL connection string (Cycle Slot 2)
  DATABASE_URL             Optional single-DB fallback if NEON_DB_URL_1/2 are unset
  NEON_ROTATION_START_DATE ISO date (YYYY-MM-DD) anchoring Day 0 of the rotation (default: 2026-01-01)
  NEON_ROTATION_DAYS       Days per DB before alternating (default: 15)
"""

import os
import json
import threading
import urllib.parse
from datetime import datetime, date, timezone, timedelta
import psycopg2
import psycopg2.pool
import psycopg2.extras


# ================= CONFIGURATION HELPERS =================
def _get_slot_urls() -> dict:
    """Return mapping {slot_num: dsn} for configured Neon connection strings."""
    urls = {}
    u1 = os.environ.get("NEON_DB_URL_1", "").strip()
    u2 = os.environ.get("NEON_DB_URL_2", "").strip()
    fallback = os.environ.get("DATABASE_URL", "").strip()

    if u1:
        urls[1] = u1
    elif fallback and not u2:
        urls[1] = fallback

    if u2:
        urls[2] = u2
    return urls


def configured_slots() -> list:
    """Return sorted list of configured DB slot numbers (e.g., [1, 2])."""
    return sorted(_get_slot_urls().keys())


def is_configured() -> bool:
    """True if at least one Neon/Postgres connection string is configured."""
    return len(_get_slot_urls()) > 0


def _parse_start_date() -> date:
    raw = os.environ.get("NEON_ROTATION_START_DATE", "2026-01-01").strip()
    try:
        return datetime.strptime(raw, "%Y-%m-%d").date()
    except ValueError:
        print(f"[DB WARN] Invalid NEON_ROTATION_START_DATE '{raw}', defaulting to 2026-01-01")
        return date(2026, 1, 1)


def _get_rotation_days() -> int:
    raw = os.environ.get("NEON_ROTATION_DAYS", "15").strip()
    try:
        val = int(raw)
        return val if val >= 1 else 15
    except ValueError:
        return 15


def get_rotation_info(at_time: datetime = None) -> dict:
    """
    Compute which Neon DB slot is active for the given UTC datetime (default: now).
    Alternates strictly every NEON_ROTATION_DAYS (default 15) days from NEON_ROTATION_START_DATE.
    """
    now_utc = at_time.astimezone(timezone.utc) if at_time else datetime.now(timezone.utc)
    today = now_utc.date()
    start_date = _parse_start_date()
    rotation_days = _get_rotation_days()

    days_elapsed = (today - start_date).days
    cycle_index = days_elapsed // rotation_days
    ideal_slot = (cycle_index % 2) + 1

    cycle_start = start_date + timedelta(days=cycle_index * rotation_days)
    next_switch = cycle_start + timedelta(days=rotation_days)
    days_remaining = (next_switch - today).days

    slots = configured_slots()
    if ideal_slot in slots:
        active_slot = ideal_slot
    elif slots:
        active_slot = slots[0]
    else:
        active_slot = ideal_slot

    return {
        "active_slot": active_slot,
        "ideal_slot": ideal_slot,
        "cycle_index": cycle_index,
        "cycle_start_date": cycle_start.isoformat(),
        "next_switch_date": next_switch.isoformat(),
        "days_remaining": days_remaining,
        "rotation_days": rotation_days,
        "start_date": start_date.isoformat(),
        "configured_slots": slots,
    }


def get_active_slot(at_time: datetime = None) -> int:
    """Return the active Neon DB slot number (1 or 2)."""
    return get_rotation_info(at_time)["active_slot"]


# ================= CONNECTION POOLS =================
_pools: dict = {}
_pool_lock = threading.Lock()
_initialized_slots: set = set()


def _make_dsn(raw_dsn: str) -> str:
    """Append SSL + TCP keepalive parameters so Neon connections stay healthy on Render."""
    dsn = raw_dsn.strip()
    if not dsn:
        return ""
    sep = "&" if "?" in dsn else "?"
    for param in (
        "sslmode=require",
        "keepalives=1",
        "keepalives_idle=20",
        "keepalives_interval=10",
        "keepalives_count=3",
    ):
        key = param.split("=")[0]
        if f"{key}=" not in dsn:
            dsn = f"{dsn}{sep}{param}"
            sep = "&"
    return dsn


def _strip_channel_binding(dsn: str) -> str:
    parts = urllib.parse.urlsplit(dsn)
    qs = [
        (k, v)
        for k, v in urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
        if k.lower() != "channel_binding"
    ]
    return urllib.parse.urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urllib.parse.urlencode(qs), parts.fragment)
    )


def _get_pool(slot: int):
    urls = _get_slot_urls()
    raw_dsn = urls.get(slot)
    if not raw_dsn:
        raise RuntimeError(f"[DB] Connection string for Neon slot {slot} is not configured.")
    dsn = _make_dsn(raw_dsn)

    with _pool_lock:
        pool = _pools.get(slot)
        if pool is None or pool.closed:
            try:
                pool = psycopg2.pool.ThreadedConnectionPool(1, 5, dsn, connect_timeout=10)
            except psycopg2.OperationalError as exc:
                if "channel_binding" in str(exc).lower():
                    pool = psycopg2.pool.ThreadedConnectionPool(
                        1, 5, _strip_channel_binding(dsn), connect_timeout=10
                    )
                else:
                    raise
            _pools[slot] = pool
        return pool


def _reset_pool(slot: int):
    with _pool_lock:
        pool = _pools.pop(slot, None)
        if pool and not pool.closed:
            try:
                pool.closeall()
            except Exception:
                pass


def _get_conn(slot: int = None):
    """Fetch a live connection for the given slot (defaults to currently active slot)."""
    if slot is None:
        slot = get_active_slot()

    for attempt in range(3):
        pool = _get_pool(slot)
        conn = None
        try:
            conn = pool.getconn()
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
            return slot, conn
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
            print(f"[DB slot {slot}] Stale connection (attempt {attempt + 1}): {e}. Resetting pool.")
            if conn is not None:
                try:
                    pool.putconn(conn, close=True)
                except Exception:
                    pass
            _reset_pool(slot)

    pool = _get_pool(slot)
    return slot, pool.getconn()


def _put_conn(slot: int, conn, close: bool = False):
    try:
        pool = _pools.get(slot)
        if pool and not pool.closed:
            pool.putconn(conn, close=close)
    except Exception:
        pass


def close_all_pools():
    """Close all connection pools cleanly."""
    with _pool_lock:
        for pool in _pools.values():
            if pool and not pool.closed:
                try:
                    pool.closeall()
                except Exception:
                    pass
        _pools.clear()


# ================= SCHEMA & INIT =================
CSV_SELECT_COLUMNS = """
    date, time_sec,
    max_az, min_az, mean_az, std_az, skewness_az, kurtosis_az,
    max_ax, min_ax, mean_ax,
    max_ay, min_ay, mean_ay,
    disp_peak_z_mm, disp_p2p_z_mm, disp_rms_z_mm,
    disp_peak_x_mm, disp_p2p_x_mm, disp_rms_x_mm,
    disp_peak_y_mm, disp_p2p_y_mm, disp_rms_y_mm,
    fft1_freq, fft1_mag,
    fft2_freq, fft2_mag,
    fft3_freq, fft3_mag,
    fft4_freq, fft4_mag,
    fft5_freq, fft5_mag
"""

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS vibration_data (
    id              SERIAL PRIMARY KEY,
    date            TEXT,
    time_sec        DOUBLE PRECISION UNIQUE NOT NULL,
    max_az          DOUBLE PRECISION,
    min_az          DOUBLE PRECISION,
    mean_az         DOUBLE PRECISION,
    std_az          DOUBLE PRECISION,
    skewness_az     DOUBLE PRECISION,
    kurtosis_az     DOUBLE PRECISION,
    max_ax          DOUBLE PRECISION,
    min_ax          DOUBLE PRECISION,
    mean_ax         DOUBLE PRECISION,
    max_ay          DOUBLE PRECISION,
    min_ay          DOUBLE PRECISION,
    mean_ay         DOUBLE PRECISION,
    disp_peak_z_mm  DOUBLE PRECISION,
    disp_p2p_z_mm   DOUBLE PRECISION,
    disp_rms_z_mm   DOUBLE PRECISION,
    disp_peak_x_mm  DOUBLE PRECISION,
    disp_p2p_x_mm   DOUBLE PRECISION,
    disp_rms_x_mm   DOUBLE PRECISION,
    disp_peak_y_mm  DOUBLE PRECISION,
    disp_p2p_y_mm   DOUBLE PRECISION,
    disp_rms_y_mm   DOUBLE PRECISION,
    fft1_freq       DOUBLE PRECISION,
    fft1_mag        DOUBLE PRECISION,
    fft2_freq       DOUBLE PRECISION,
    fft2_mag        DOUBLE PRECISION,
    fft3_freq       DOUBLE PRECISION,
    fft3_mag        DOUBLE PRECISION,
    fft4_freq       DOUBLE PRECISION,
    fft4_mag        DOUBLE PRECISION,
    fft5_freq       DOUBLE PRECISION,
    fft5_mag        DOUBLE PRECISION,
    core_id         INTEGER,
    samples         INTEGER,
    sample_rate     DOUBLE PRECISION,
    vel_rms_z_ms    DOUBLE PRECISION,
    vel_rms_x_ms    DOUBLE PRECISION,
    vel_rms_y_ms    DOUBLE PRECISION,
    vel_peak_z_ms   DOUBLE PRECISION,
    vel_p2p_z_ms    DOUBLE PRECISION,
    vel_peak_x_ms   DOUBLE PRECISION,
    vel_p2p_x_ms    DOUBLE PRECISION,
    vel_peak_y_ms   DOUBLE PRECISION,
    vel_p2p_y_ms    DOUBLE PRECISION,
    created_at      TIMESTAMP DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_time_sec ON vibration_data(time_sec);
CREATE INDEX IF NOT EXISTS idx_date     ON vibration_data(date);

CREATE TABLE IF NOT EXISTS vibration_events (
    id              SERIAL PRIMARY KEY,
    fault_type      TEXT NOT NULL,
    filename        TEXT UNIQUE NOT NULL,
    created_at      DOUBLE PRECISION NOT NULL,
    event_time      TEXT,
    source          TEXT DEFAULT 'cloud',
    axis            TEXT,
    metric          TEXT,
    threshold_level TEXT,
    threshold_value DOUBLE PRECISION,
    measured_value  DOUBLE PRECISION,
    csv_content     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_created ON vibration_events(created_at DESC);

CREATE TABLE IF NOT EXISTS app_thresholds (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    config     TEXT NOT NULL,
    updated_at DOUBLE PRECISION NOT NULL
);
"""

_MIGRATION_COLUMNS = [
    ("max_ay", "DOUBLE PRECISION"),
    ("min_ay", "DOUBLE PRECISION"),
    ("mean_ay", "DOUBLE PRECISION"),
    ("disp_peak_z_mm", "DOUBLE PRECISION"),
    ("disp_p2p_z_mm", "DOUBLE PRECISION"),
    ("disp_rms_z_mm", "DOUBLE PRECISION"),
    ("disp_peak_x_mm", "DOUBLE PRECISION"),
    ("disp_p2p_x_mm", "DOUBLE PRECISION"),
    ("disp_rms_x_mm", "DOUBLE PRECISION"),
    ("disp_peak_y_mm", "DOUBLE PRECISION"),
    ("disp_p2p_y_mm", "DOUBLE PRECISION"),
    ("disp_rms_y_mm", "DOUBLE PRECISION"),
    ("core_id", "INTEGER"),
    ("samples", "INTEGER"),
    ("sample_rate", "DOUBLE PRECISION"),
    ("vel_rms_z_ms", "DOUBLE PRECISION"),
    ("vel_rms_x_ms", "DOUBLE PRECISION"),
    ("vel_rms_y_ms", "DOUBLE PRECISION"),
    ("vel_peak_z_ms", "DOUBLE PRECISION"),
    ("vel_p2p_z_ms", "DOUBLE PRECISION"),
    ("vel_peak_x_ms", "DOUBLE PRECISION"),
    ("vel_p2p_x_ms", "DOUBLE PRECISION"),
    ("vel_peak_y_ms", "DOUBLE PRECISION"),
    ("vel_p2p_y_ms", "DOUBLE PRECISION"),
]


def init_slot_db(slot: int):
    """Create or migrate vibration_data table on the specified Neon DB slot."""
    used_slot, conn = _get_conn(slot)
    close_conn = False
    try:
        with conn.cursor() as cur:
            cur.execute(_SCHEMA_SQL)
            for col_name, col_type in _MIGRATION_COLUMNS:
                cur.execute(
                    f"ALTER TABLE vibration_data ADD COLUMN IF NOT EXISTS {col_name} {col_type};"
                )
            conn.commit()
        _initialized_slots.add(used_slot)
        print(f"[DB slot {used_slot}] vibration_data table ready (33 CSV columns + metadata).")
    except Exception as e:
        close_conn = True
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"[DB slot {used_slot} ERROR] init_slot_db: {e}")
        raise
    finally:
        _put_conn(used_slot, conn, close=close_conn)


def init_db(slot: int = None) -> dict:
    """
    Initialize vibration_data on a specific slot or all configured slots.
    Returns dict {slot: True/False} indicating success per slot.
    """
    targets = [slot] if slot is not None else configured_slots()
    results = {}
    for s in targets:
        try:
            init_slot_db(s)
            results[s] = True
        except Exception:
            results[s] = False
    return results


def _ensure_slot_initialized(slot: int):
    if slot not in _initialized_slots:
        init_slot_db(slot)


# ================= WRITE =================
_INSERT_SQL = """
INSERT INTO vibration_data (
    date, time_sec,
    max_az, min_az, mean_az, std_az, skewness_az, kurtosis_az,
    max_ax, min_ax, mean_ax,
    max_ay, min_ay, mean_ay,
    disp_peak_z_mm, disp_p2p_z_mm, disp_rms_z_mm,
    disp_peak_x_mm, disp_p2p_x_mm, disp_rms_x_mm,
    disp_peak_y_mm, disp_p2p_y_mm, disp_rms_y_mm,
    fft1_freq, fft1_mag,
    fft2_freq, fft2_mag,
    fft3_freq, fft3_mag,
    fft4_freq, fft4_mag,
    fft5_freq, fft5_mag,
    core_id, samples, sample_rate,
    vel_rms_z_ms, vel_rms_x_ms, vel_rms_y_ms,
    vel_peak_z_ms, vel_p2p_z_ms,
    vel_peak_x_ms, vel_p2p_x_ms,
    vel_peak_y_ms, vel_p2p_y_ms
) VALUES (
    %(date)s, %(time_sec)s,
    %(max_az)s, %(min_az)s, %(mean_az)s, %(std_az)s, %(skewness_az)s, %(kurtosis_az)s,
    %(max_ax)s, %(min_ax)s, %(mean_ax)s,
    %(max_ay)s, %(min_ay)s, %(mean_ay)s,
    %(disp_peak_z_mm)s, %(disp_p2p_z_mm)s, %(disp_rms_z_mm)s,
    %(disp_peak_x_mm)s, %(disp_p2p_x_mm)s, %(disp_rms_x_mm)s,
    %(disp_peak_y_mm)s, %(disp_p2p_y_mm)s, %(disp_rms_y_mm)s,
    %(fft1_freq)s, %(fft1_mag)s,
    %(fft2_freq)s, %(fft2_mag)s,
    %(fft3_freq)s, %(fft3_mag)s,
    %(fft4_freq)s, %(fft4_mag)s,
    %(fft5_freq)s, %(fft5_mag)s,
    %(core_id)s, %(samples)s, %(sample_rate)s,
    %(vel_rms_z_ms)s, %(vel_rms_x_ms)s, %(vel_rms_y_ms)s,
    %(vel_peak_z_ms)s, %(vel_p2p_z_ms)s,
    %(vel_peak_x_ms)s, %(vel_p2p_x_ms)s,
    %(vel_peak_y_ms)s, %(vel_p2p_y_ms)s
)
ON CONFLICT (time_sec) DO NOTHING
"""

_ROW_DEFAULTS = {
    "date": None, "time_sec": None,
    "max_az": None, "min_az": None, "mean_az": None,
    "std_az": None, "skewness_az": None, "kurtosis_az": None,
    "max_ax": None, "min_ax": None, "mean_ax": None,
    "max_ay": None, "min_ay": None, "mean_ay": None,
    "disp_peak_z_mm": None, "disp_p2p_z_mm": None, "disp_rms_z_mm": None,
    "disp_peak_x_mm": None, "disp_p2p_x_mm": None, "disp_rms_x_mm": None,
    "disp_peak_y_mm": None, "disp_p2p_y_mm": None, "disp_rms_y_mm": None,
    "fft1_freq": None, "fft1_mag": None,
    "fft2_freq": None, "fft2_mag": None,
    "fft3_freq": None, "fft3_mag": None,
    "fft4_freq": None, "fft4_mag": None,
    "fft5_freq": None, "fft5_mag": None,
    "core_id": None, "samples": None, "sample_rate": None,
    "vel_rms_z_ms": None, "vel_rms_x_ms": None, "vel_rms_y_ms": None,
    "vel_peak_z_ms": None, "vel_p2p_z_ms": None,
    "vel_peak_x_ms": None, "vel_p2p_x_ms": None,
    "vel_peak_y_ms": None, "vel_p2p_y_ms": None,
}


def _normalize_row_dict(row_dict: dict) -> dict:
    normalized = dict(_ROW_DEFAULTS)
    for k, v in row_dict.items():
        if k in normalized:
            normalized[k] = None if v == "" else v
    return normalized


def insert_row(row_dict: dict, slot: int = None) -> int:
    """
    Insert one row into the active (or specified) Neon DB slot.
    Returns the slot number written to.
    """
    target_slot = slot if slot is not None else get_active_slot()
    _ensure_slot_initialized(target_slot)

    used_slot, conn = _get_conn(target_slot)
    close_conn = False
    try:
        with conn.cursor() as cur:
            cur.execute(_INSERT_SQL, _normalize_row_dict(row_dict))
            conn.commit()
        return used_slot
    except Exception as e:
        close_conn = True
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"[DB slot {used_slot} ERROR] insert_row: {e}")
        raise
    finally:
        _put_conn(used_slot, conn, close=close_conn)


def insert_many_rows(rows: list, slot: int = None) -> int:
    """
    Bulk insert rows into the active (or specified) Neon DB slot.
    Returns number of rows submitted.
    """
    if not rows:
        return 0
    target_slot = slot if slot is not None else get_active_slot()
    _ensure_slot_initialized(target_slot)

    normalized_rows = [_normalize_row_dict(r) for r in rows]
    used_slot, conn = _get_conn(target_slot)
    close_conn = False
    try:
        with conn.cursor() as cur:
            psycopg2.extras.execute_batch(cur, _INSERT_SQL, normalized_rows, page_size=100)
        conn.commit()
        return len(normalized_rows)
    except Exception as e:
        close_conn = True
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"[DB slot {used_slot} ERROR] insert_many_rows: {e}")
        raise
    finally:
        _put_conn(used_slot, conn, close=close_conn)


# ================= READ =================
def fetch_rows_since(epoch_time: float, slot: int = None) -> list:
    """
    Fetch all rows with time_sec > epoch_time from a specific slot (or active slot).
    Returns list of 33-element tuples in CSV_HEADERS order.
    """
    target_slot = slot if slot is not None else get_active_slot()
    _ensure_slot_initialized(target_slot)

    used_slot, conn = _get_conn(target_slot)
    close_conn = False
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT {CSV_SELECT_COLUMNS}
                FROM vibration_data
                WHERE time_sec > %s
                ORDER BY time_sec ASC
                """,
                (float(epoch_time),),
            )
            return cur.fetchall()
    except Exception as e:
        close_conn = True
        print(f"[DB slot {used_slot} ERROR] fetch_rows_since: {e}")
        return []
    finally:
        _put_conn(used_slot, conn, close=close_conn)


def fetch_rows_since_all_dbs(epoch_time: float) -> list:
    """
    Fetch rows with time_sec > epoch_time across ALL configured Neon DB slots.
    Deduplicates by time_sec and returns sorted ascending by time_sec.
    """
    by_epoch = {}
    for slot in configured_slots():
        try:
            rows = fetch_rows_since(epoch_time, slot=slot)
            for row in rows:
                ts = float(row[1])
                if ts not in by_epoch:
                    by_epoch[ts] = row
        except Exception as e:
            print(f"[DB slot {slot} WARN] fetch_rows_since_all_dbs skipped slot: {e}")
    return [by_epoch[ts] for ts in sorted(by_epoch.keys())]


def fetch_latest_kpi_from_all_dbs() -> dict:
    """
    Fetch the newest row across all configured Neon slots, including velocity KPI fields.
    Returns dict with time_sec, displacement, velocity, acceleration values or None if empty.
    """
    newest = None
    newest_ts = -1.0
    for slot in configured_slots():
        try:
            _ensure_slot_initialized(slot)
            used_slot, conn = _get_conn(slot)
            close_conn = False
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT time_sec,
                               disp_peak_z_mm, disp_p2p_z_mm,
                               disp_peak_x_mm, disp_p2p_x_mm,
                               disp_peak_y_mm, disp_p2p_y_mm,
                               vel_peak_z_ms, vel_p2p_z_ms,
                               vel_peak_x_ms, vel_p2p_x_ms,
                               vel_peak_y_ms, vel_p2p_y_ms,
                               max_az, min_az, max_ax, min_ax, max_ay, min_ay,
                               fft1_freq, date
                        FROM vibration_data
                        ORDER BY time_sec DESC
                        LIMIT 1
                        """
                    )
                    row = cur.fetchone()
                    if row and float(row[0]) > newest_ts:
                        newest_ts = float(row[0])
                        newest = row
            except Exception as e:
                close_conn = True
                print(f"[DB slot {used_slot} WARN] fetch_latest_kpi: {e}")
            finally:
                _put_conn(used_slot, conn, close=close_conn)
        except Exception:
            pass

    if not newest:
        return None

    return {
        "time_sec": newest[0],
        "disp_peak_z_mm": newest[1], "disp_p2p_z_mm": newest[2],
        "disp_peak_x_mm": newest[3], "disp_p2p_x_mm": newest[4],
        "disp_peak_y_mm": newest[5], "disp_p2p_y_mm": newest[6],
        "vel_peak_z_ms": newest[7], "vel_p2p_z_ms": newest[8],
        "vel_peak_x_ms": newest[9], "vel_p2p_x_ms": newest[10],
        "vel_peak_y_ms": newest[11], "vel_p2p_y_ms": newest[12],
        "max_az": newest[13], "min_az": newest[14],
        "max_ax": newest[15], "min_ax": newest[16],
        "max_ay": newest[17], "min_ay": newest[18],
        "fft1_freq": newest[19], "date": newest[20],
    }


def get_row_count(slot: int = None) -> int:
    """Return row count in the given (or active) Neon DB slot."""
    target_slot = slot if slot is not None else get_active_slot()
    _ensure_slot_initialized(target_slot)

    used_slot, conn = _get_conn(target_slot)
    close_conn = False
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM vibration_data")
            result = cur.fetchone()
            return int(result[0]) if result else 0
    except Exception as e:
        close_conn = True
        print(f"[DB slot {used_slot} ERROR] get_row_count: {e}")
        return 0
    finally:
        _put_conn(used_slot, conn, close=close_conn)


def health_check() -> bool:
    """Return True if at least the active Neon DB slot responds to SELECT 1."""
    if not is_configured():
        return False
    conn = None
    used_slot = None
    conn_broken = False
    try:
        used_slot, conn = _get_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
        conn.rollback()
        return True
    except Exception:
        conn_broken = True
        return False
    finally:
        if used_slot is not None and conn is not None:
            _put_conn(used_slot, conn, close=conn_broken)


def fetch_rows_for_chart_all_dbs(start_time=None, end_time=None, last_n_minutes=None) -> list:
    """
    Fetch chart rows across ALL configured Neon DB slots, deduplicated by time_sec
    and sorted ascending by time_sec.
    """
    by_epoch = {}
    for slot in configured_slots():
        try:
            _ensure_slot_initialized(slot)
            used_slot, conn = _get_conn(slot)
            close_conn = False
            try:
                with conn.cursor() as cur:
                    if start_time is not None and end_time is not None:
                        cur.execute(
                            f"""
                            SELECT {CSV_SELECT_COLUMNS}
                            FROM vibration_data
                            WHERE time_sec >= %s AND time_sec <= %s
                            ORDER BY time_sec ASC
                            """,
                            (float(start_time), float(end_time)),
                        )
                    elif last_n_minutes is not None:
                        cur.execute(
                            f"""
                            SELECT {CSV_SELECT_COLUMNS}
                            FROM vibration_data
                            WHERE time_sec >= EXTRACT(EPOCH FROM NOW()) - %s
                            ORDER BY time_sec ASC
                            """,
                            (float(last_n_minutes) * 60.0,),
                        )
                    else:
                        cur.execute(
                            f"""
                            SELECT {CSV_SELECT_COLUMNS}
                            FROM vibration_data
                            ORDER BY time_sec DESC
                            LIMIT 600
                            """
                        )
                    rows = cur.fetchall()
                    for r in rows:
                        ts = float(r[1])
                        if ts not in by_epoch:
                            by_epoch[ts] = r
            except Exception as e:
                close_conn = True
                print(f"[DB slot {used_slot} ERROR] fetch_rows_for_chart: {e}")
            finally:
                _put_conn(used_slot, conn, close=close_conn)
        except Exception as e:
            print(f"[DB slot {slot} WARN] fetch_rows_for_chart_all_dbs skipped slot: {e}")

    return [by_epoch[ts] for ts in sorted(by_epoch.keys())]


def get_available_dates_all_dbs() -> list:
    """Return sorted distinct dates (newest first) across all configured Neon slots."""
    dates = set()
    for slot in configured_slots():
        try:
            _ensure_slot_initialized(slot)
            used_slot, conn = _get_conn(slot)
            close_conn = False
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT DISTINCT date FROM vibration_data WHERE date IS NOT NULL")
                    for row in cur.fetchall():
                        if row[0]:
                            dates.add(row[0])
            except Exception as e:
                close_conn = True
                print(f"[DB slot {used_slot} WARN] get_available_dates: {e}")
            finally:
                _put_conn(used_slot, conn, close=close_conn)
        except Exception:
            pass
    return sorted(dates, reverse=True)


def save_event(fault_type: str, filename: str, csv_content: str, **meta) -> bool:
    """Save a fault event snapshot into the active Neon DB slot (bounded to 200 rows)."""
    if not is_configured():
        return False
    slot = get_active_slot()
    _ensure_slot_initialized(slot)
    used_slot, conn = _get_conn(slot)
    close_conn = False
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO vibration_events
                    (fault_type, filename, created_at, event_time, source,
                     axis, metric, threshold_level, threshold_value, measured_value, csv_content)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (filename) DO NOTHING
                """,
                (
                    fault_type,
                    filename,
                    datetime.now(timezone.utc).timestamp(),
                    meta.get("event_time"),
                    meta.get("source", "cloud"),
                    meta.get("axis"),
                    meta.get("metric"),
                    meta.get("threshold_level"),
                    meta.get("threshold_value"),
                    meta.get("measured_value"),
                    csv_content,
                ),
            )
            cur.execute(
                """
                DELETE FROM vibration_events
                WHERE id NOT IN (
                    SELECT id FROM vibration_events ORDER BY created_at DESC LIMIT 200
                )
                """
            )
            conn.commit()
        return True
    except Exception as e:
        close_conn = True
        try:
            conn.rollback()
        except Exception:
            pass
        print(f"[DB slot {used_slot} ERROR] save_event: {e}")
        return False
    finally:
        _put_conn(used_slot, conn, close=close_conn)


def list_events_all_dbs(limit: int = 200) -> list:
    """List saved fault events across all configured Neon DB slots."""
    seen = {}
    for slot in configured_slots():
        try:
            _ensure_slot_initialized(slot)
            used_slot, conn = _get_conn(slot)
            close_conn = False
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT fault_type, filename, created_at, event_time, source
                        FROM vibration_events
                        ORDER BY created_at DESC
                        LIMIT %s
                        """,
                        (int(limit),),
                    )
                    for ft, fn, created_at, ev_time, src in cur.fetchall():
                        if fn not in seen:
                            seen[fn] = {
                                "fault_type": ft,
                                "filename": fn,
                                "path": f"{ft}/{fn}",
                                "created_at": created_at,
                                "event_time": ev_time,
                                "source": src,
                            }
            except Exception as e:
                close_conn = True
                print(f"[DB slot {used_slot} WARN] list_events: {e}")
            finally:
                _put_conn(used_slot, conn, close=close_conn)
        except Exception:
            pass
    return sorted(seen.values(), key=lambda x: x.get("filename", ""), reverse=True)[:limit]


def get_event_csv_all_dbs(filename: str):
    """Fetch event CSV text by filename from any configured Neon DB slot."""
    safe_name = os.path.basename(filename)
    for slot in configured_slots():
        try:
            _ensure_slot_initialized(slot)
            used_slot, conn = _get_conn(slot)
            close_conn = False
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "SELECT csv_content FROM vibration_events WHERE filename = %s LIMIT 1",
                        (safe_name,),
                    )
                    row = cur.fetchone()
                    if row:
                        return row[0]
            except Exception as e:
                close_conn = True
                print(f"[DB slot {used_slot} WARN] get_event_csv: {e}")
            finally:
                _put_conn(used_slot, conn, close=close_conn)
        except Exception:
            pass
    return None


# ================= RETENTION / CLEANUP =================
def trim_old_rows(retention_days: int, slot: int = None) -> int:
    """
    Optionally delete rows older than retention_days (based on time_sec).
    Does nothing if retention_days <= 0.
    """
    if retention_days <= 0:
        return 0
    cutoff_epoch = datetime.now(timezone.utc).timestamp() - (retention_days * 86400)
    targets = [slot] if slot is not None else configured_slots()
    total_deleted = 0

    for s in targets:
        try:
            _ensure_slot_initialized(s)
            used_slot, conn = _get_conn(s)
            close_conn = False
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM vibration_data WHERE time_sec < %s",
                        (cutoff_epoch,),
                    )
                    deleted = cur.rowcount
                    conn.commit()
                    total_deleted += deleted
                    if deleted > 0:
                        print(f"[DB slot {used_slot}] Retention trim deleted {deleted} rows older than {retention_days} days.")
            except Exception as e:
                close_conn = True
                conn.rollback()
                print(f"[DB slot {used_slot} ERROR] trim_old_rows: {e}")
            finally:
                _put_conn(used_slot, conn, close=close_conn)
        except Exception as e:
            print(f"[DB slot {s} WARN] trim_old_rows skipped: {e}")

    return total_deleted


# ================= CONVERSION HELPERS =================
def parsed_to_row_dict(parsed: dict, date_str: str, epoch_time: float, extra: dict = None) -> dict:
    """Convert _parse_teensy_string() / parse_teensy_file() dict -> row_dict for insert_row()."""
    peaks = parsed.get("fft_peaks", [])

    def fv(i, j):
        return peaks[i][j] if i < len(peaks) else None

    row = {
        "date": date_str,
        "time_sec": float(epoch_time),
        "max_az": parsed.get("max_az"),
        "min_az": parsed.get("min_az"),
        "mean_az": parsed.get("mean_az"),
        "std_az": parsed.get("std_az"),
        "skewness_az": parsed.get("skewness_az"),
        "kurtosis_az": parsed.get("kurtosis_az"),
        "max_ax": parsed.get("max_ax"),
        "min_ax": parsed.get("min_ax"),
        "mean_ax": parsed.get("mean_ax"),
        "max_ay": parsed.get("max_ay"),
        "min_ay": parsed.get("min_ay"),
        "mean_ay": parsed.get("mean_ay"),
        "disp_peak_z_mm": parsed.get("disp_peak_z_mm"),
        "disp_p2p_z_mm": parsed.get("disp_p2p_z_mm"),
        "disp_rms_z_mm": parsed.get("disp_rms_z_mm"),
        "disp_peak_x_mm": parsed.get("disp_peak_x_mm"),
        "disp_p2p_x_mm": parsed.get("disp_p2p_x_mm"),
        "disp_rms_x_mm": parsed.get("disp_rms_x_mm"),
        "disp_peak_y_mm": parsed.get("disp_peak_y_mm"),
        "disp_p2p_y_mm": parsed.get("disp_p2p_y_mm"),
        "disp_rms_y_mm": parsed.get("disp_rms_y_mm"),
        "fft1_freq": fv(0, 0), "fft1_mag": fv(0, 1),
        "fft2_freq": fv(1, 0), "fft2_mag": fv(1, 1),
        "fft3_freq": fv(2, 0), "fft3_mag": fv(2, 1),
        "fft4_freq": fv(3, 0), "fft4_mag": fv(3, 1),
        "fft5_freq": fv(4, 0), "fft5_mag": fv(4, 1),
    }
    if extra:
        for k in (
            "core_id", "samples", "sample_rate",
            "vel_rms_z_ms", "vel_rms_x_ms", "vel_rms_y_ms",
            "vel_peak_z_ms", "vel_p2p_z_ms",
            "vel_peak_x_ms", "vel_p2p_x_ms",
            "vel_peak_y_ms", "vel_p2p_y_ms",
        ):
            if k in extra:
                row[k] = extra[k]
    return row


def row_tuple_to_csv_list(row_tuple: tuple) -> list:
    """Convert a 33-column DB tuple into a CSV row list (None -> '')."""
    return ["" if v is None else v for v in row_tuple]


# ================= SHARED THRESHOLDS (app_thresholds) =================
def save_thresholds(thresh_dict: dict) -> float:
    """
    Persist thresholds JSON to app_thresholds across all configured Neon slots
    so thresholds stay intact across 15-day DB rotations. Returns updated_at epoch.
    """
    if not is_configured():
        return 0.0
    updated_at = datetime.now(timezone.utc).timestamp()
    payload_json = json.dumps(thresh_dict)
    for slot in configured_slots():
        try:
            _ensure_slot_initialized(slot)
            used_slot, conn = _get_conn(slot)
            close_conn = False
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO app_thresholds (id, config, updated_at)
                        VALUES (1, %s, %s)
                        ON CONFLICT (id) DO UPDATE
                            SET config = EXCLUDED.config,
                                updated_at = EXCLUDED.updated_at
                        """,
                        (payload_json, updated_at),
                    )
                    conn.commit()
            except Exception as e:
                close_conn = True
                try:
                    conn.rollback()
                except Exception:
                    pass
                print(f"[DB slot {used_slot} WARN] save_thresholds: {e}")
            finally:
                _put_conn(used_slot, conn, close=close_conn)
        except Exception as e:
            print(f"[DB slot {slot} WARN] save_thresholds skipped: {e}")
    return updated_at


def load_thresholds():
    """
    Load the newest app_thresholds config across configured Neon slots.
    Returns (config_dict_or_None, updated_at_float).
    """
    if not is_configured():
        return None, 0.0
    best_cfg = None
    best_ts = 0.0
    for slot in configured_slots():
        try:
            _ensure_slot_initialized(slot)
            used_slot, conn = _get_conn(slot)
            close_conn = False
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT config, updated_at FROM app_thresholds WHERE id = 1")
                    row = cur.fetchone()
                    if row and float(row[1]) > best_ts:
                        best_ts = float(row[1])
                        best_cfg = json.loads(row[0])
            except Exception as e:
                close_conn = True
                print(f"[DB slot {used_slot} WARN] load_thresholds: {e}")
            finally:
                _put_conn(used_slot, conn, close=close_conn)
        except Exception:
            pass
    return best_cfg, best_ts
