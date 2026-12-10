"""
vibration_common.py — Shared CSV schema, parser, threshold logic, and DataStore
Used by both server.py (RPi gateway) and campus_server.py (Campus local visualizer).
"""

import os
import csv
import copy
import math
from threading import Lock
from datetime import datetime

# ================= THRESHOLDS =================
# Start empty (all None): no alerts trigger until configured by an authenticated Admin.
EMPTY_THRESHOLDS = {
    "z_axis": {
        "acceleration": {
            "over_positive": None,
            "under_positive": None,
            "under_negative": None,
            "over_negative": None,
        },
        "displacement": {
            "over_positive": None,
            "under_positive": None,
            "under_negative": None,
            "over_negative": None,
        },
    },
    "x_axis": {
        "acceleration": {
            "over_positive": None,
            "under_positive": None,
            "under_negative": None,
            "over_negative": None,
        },
        "displacement": {
            "over_positive": None,
            "under_positive": None,
            "under_negative": None,
            "over_negative": None,
        },
    },
    "y_axis": {
        "acceleration": {
            "over_positive": None,
            "under_positive": None,
            "under_negative": None,
            "over_negative": None,
        },
        "displacement": {
            "over_positive": None,
            "under_positive": None,
            "under_negative": None,
            "over_negative": None,
        },
    },
}

THRESHOLDS = copy.deepcopy(EMPTY_THRESHOLDS)


def get_empty_thresholds() -> dict:
    return copy.deepcopy(EMPTY_THRESHOLDS)


def to_float(val):
    """Safely convert value to finite float, or return None."""
    if val is None or val == "":
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def apply_threshold_payload(target: dict, payload: dict) -> dict:
    """Safely validate and apply incoming threshold levels into target dict in-place."""
    if not isinstance(payload, dict):
        return target
    for axis_key in ("z_axis", "x_axis", "y_axis"):
        axis_in = payload.get(axis_key)
        if not isinstance(axis_in, dict):
            continue
        target.setdefault(axis_key, copy.deepcopy(EMPTY_THRESHOLDS[axis_key]))
        for metric_key in ("acceleration", "displacement"):
            metric_in = axis_in.get(metric_key)
            if not isinstance(metric_in, dict):
                continue
            target[axis_key].setdefault(metric_key, copy.deepcopy(EMPTY_THRESHOLDS[axis_key][metric_key]))
            for lvl in ("over_positive", "under_positive", "under_negative", "over_negative"):
                if lvl in metric_in:
                    target[axis_key][metric_key][lvl] = to_float(metric_in.get(lvl))
    return target

# ================= CSV SCHEMA (33 columns) =================
CSV_HEADERS = [
    "Date", "Time_sec",
    "Max_Az", "Min_Az", "Mean_Az", "Std_Az", "Skewness_Az", "Kurtosis_Az",
    "Max_Ax", "Min_Ax", "Mean_Ax",
    "Max_Ay", "Min_Ay", "Mean_Ay",
    "Disp_Peak_Z_mm", "Disp_P2P_Z_mm", "Disp_RMS_Z_mm",
    "Disp_Peak_X_mm", "Disp_P2P_X_mm", "Disp_RMS_X_mm",
    "Disp_Peak_Y_mm", "Disp_P2P_Y_mm", "Disp_RMS_Y_mm",
    "FFT1_Freq", "FFT1_Mag",
    "FFT2_Freq", "FFT2_Mag",
    "FFT3_Freq", "FFT3_Mag",
    "FFT4_Freq", "FFT4_Mag",
    "FFT5_Freq", "FFT5_Mag",
]


def check_threshold_violation(value, thresholds):
    """Return 'OVER' / 'UNDER' / None for a scalar value against threshold dict (handles None)."""
    val = to_float(value)
    if val is None or not isinstance(thresholds, dict):
        return None
    over_pos = to_float(thresholds.get("over_positive"))
    under_pos = to_float(thresholds.get("under_positive"))
    over_neg = to_float(thresholds.get("over_negative"))
    under_neg = to_float(thresholds.get("under_negative"))

    if over_pos is not None and val > over_pos:
        return "OVER"
    if under_pos is not None and 0 < val < under_pos:
        return "UNDER"
    if over_neg is not None and val < over_neg:
        return "OVER"
    if under_neg is not None and under_neg < val < 0:
        return "UNDER"
    return None


def check_threshold_violation_detail(max_val, min_val, thresholds):
    """
    Evaluate max_val (positive side) and min_val (negative side) against 4 threshold levels.
    Returns (level, measured_value, threshold_value) or (None, None, None).
    """
    if not isinstance(thresholds, dict):
        return None, None, None
    mx = to_float(max_val)
    mn = to_float(min_val)
    over_pos = to_float(thresholds.get("over_positive"))
    under_pos = to_float(thresholds.get("under_positive"))
    over_neg = to_float(thresholds.get("over_negative"))
    under_neg = to_float(thresholds.get("under_negative"))

    if mx is not None and over_pos is not None and mx > over_pos:
        return "OVER", mx, over_pos
    if mn is not None and over_neg is not None and mn < over_neg:
        return "OVER", mn, over_neg
    if mx is not None and under_pos is not None and 0 < mx < under_pos:
        return "UNDER", mx, under_pos
    if mn is not None and under_neg is not None and under_neg < mn < 0:
        return "UNDER", mn, under_neg
    return None, None, None


def evaluate_parsed_thresholds(parsed: dict, thresholds: dict = None):
    """
    Check Z, X, Y acceleration & displacement against thresholds.
    Returns (alert_status, alert_axis) for backward compatibility with rpi/server.py.
    """
    detail = evaluate_parsed_thresholds_detailed(parsed, thresholds)
    if detail:
        return detail["level"], detail["axis"]
    return None, None


def evaluate_parsed_thresholds_detailed(parsed: dict, thresholds: dict = None):
    """
    Check Z, X, Y acceleration and displacement against configured thresholds.
    Returns dict {axis, metric, level, measured_value, threshold_value, fault_type} or None.
    """
    active = thresholds if thresholds is not None else THRESHOLDS
    if not isinstance(active, dict):
        return None

    checks = [
        ("z_axis", "acceleration", "Z", parsed.get("max_az"), parsed.get("min_az")),
        ("x_axis", "acceleration", "X", parsed.get("max_ax"), parsed.get("min_ax")),
        ("y_axis", "acceleration", "Y", parsed.get("max_ay"), parsed.get("min_ay")),
        ("z_axis", "displacement", "Z", parsed.get("disp_peak_z_mm"), None),
        ("x_axis", "displacement", "X", parsed.get("disp_peak_x_mm"), None),
        ("y_axis", "displacement", "Y", parsed.get("disp_peak_y_mm"), None),
    ]
    for axis_key, metric_key, label, mx, mn in checks:
        t_dict = active.get(axis_key, {}).get(metric_key)
        level, measured, thresh_val = check_threshold_violation_detail(mx, mn, t_dict)
        if level:
            metric_label = "Disp" if metric_key == "displacement" else "Accel"
            return {
                "axis": label,
                "metric": metric_key,
                "level": level,
                "measured_value": measured,
                "threshold_value": thresh_val,
                "fault_type": f"{label}-Axis {metric_label} {level} Threshold",
            }
    return None


# ================= TEENSY / ESP32 FILE PARSING =================
def _get_empty_parsed_data():
    return {
        "max_az": None, "min_az": None, "mean_az": None,
        "std_az": None, "skewness_az": None, "kurtosis_az": None,
        "max_ax": None, "min_ax": None, "mean_ax": None,
        "max_ay": None, "min_ay": None, "mean_ay": None,
        "disp_peak_z_mm": None, "disp_p2p_z_mm": None, "disp_rms_z_mm": None,
        "disp_peak_x_mm": None, "disp_p2p_x_mm": None, "disp_rms_x_mm": None,
        "disp_peak_y_mm": None, "disp_p2p_y_mm": None, "disp_rms_y_mm": None,
        "fft_peaks": [],
    }


def parse_teensy_file(filepath: str) -> dict:
    """Parse a Teensy/ESP32 CSV statistics file from disk."""
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            content = f.read()
        return _parse_teensy_string(content)
    except Exception as e:
        print(f"[PARSE ERROR] {filepath}: {e}")
        return _get_empty_parsed_data()


def _parse_teensy_string(csv_content: str) -> dict:
    """Parse reconstructed or uploaded Teensy/ESP32 statistics CSV text."""
    data = _get_empty_parsed_data()
    try:
        lines = csv_content.splitlines()
        current_section = None
        for line in lines:
            line = line.strip()
            if "=== Z-AXIS STATISTICS" in line:
                current_section = "z_stat"; continue
            elif "=== X-AXIS STATISTICS" in line:
                current_section = "x_stat"; continue
            elif "=== Y-AXIS STATISTICS" in line:
                current_section = "y_stat"; continue
            elif "=== DISPLACEMENT STATISTICS" in line:
                current_section = "disp_stat"; continue
            elif "=== FFT PEAKS" in line:
                current_section = "fft"; continue
            elif (
                line.startswith("===")
                or line.startswith("Parameter")
                or line.startswith("Rank")
                or not line
            ):
                continue

            parts = [p.strip() for p in line.split(",")]

            if current_section == "z_stat" and len(parts) >= 2:
                param, val_str = parts[0], parts[1]
                try:
                    val = float(val_str)
                except ValueError:
                    continue
                mapping = {
                    "Maximum Az": "max_az", "Minimum Az": "min_az",
                    "Mean Az": "mean_az", "Std Dev Az": "std_az",
                    "Skewness Az": "skewness_az",
                    "Excess Kurtosis Az": "kurtosis_az",
                }
                if param in mapping:
                    data[mapping[param]] = val

            elif current_section == "x_stat" and len(parts) >= 2:
                param, val_str = parts[0], parts[1]
                try:
                    val = float(val_str)
                except ValueError:
                    continue
                mapping = {
                    "Maximum Ax": "max_ax",
                    "Minimum Ax": "min_ax",
                    "Mean Ax": "mean_ax",
                }
                if param in mapping:
                    data[mapping[param]] = val

            elif current_section == "y_stat" and len(parts) >= 2:
                param, val_str = parts[0], parts[1]
                try:
                    val = float(val_str)
                except ValueError:
                    continue
                mapping = {
                    "Maximum Ay": "max_ay",
                    "Minimum Ay": "min_ay",
                    "Mean Ay": "mean_ay",
                }
                if param in mapping:
                    data[mapping[param]] = val

            elif current_section == "disp_stat" and len(parts) >= 2:
                param, val_str = parts[0], parts[1]
                try:
                    val = float(val_str)
                except ValueError:
                    continue
                disp_mapping = {
                    "Peak Disp Z (mm)": "disp_peak_z_mm", "Disp Peak Z": "disp_peak_z_mm",
                    "P2P Disp Z (mm)": "disp_p2p_z_mm",   "Disp P2P Z": "disp_p2p_z_mm",
                    "RMS Disp Z (mm)": "disp_rms_z_mm",   "Disp RMS Z": "disp_rms_z_mm",
                    "Peak Disp X (mm)": "disp_peak_x_mm", "Disp Peak X": "disp_peak_x_mm",
                    "P2P Disp X (mm)": "disp_p2p_x_mm",   "Disp P2P X": "disp_p2p_x_mm",
                    "RMS Disp X (mm)": "disp_rms_x_mm",   "Disp RMS X": "disp_rms_x_mm",
                    "Peak Disp Y (mm)": "disp_peak_y_mm", "Disp Peak Y": "disp_peak_y_mm",
                    "P2P Disp Y (mm)": "disp_p2p_y_mm",   "Disp P2P Y": "disp_p2p_y_mm",
                    "RMS Disp Y (mm)": "disp_rms_y_mm",   "Disp RMS Y": "disp_rms_y_mm",
                }
                if param in disp_mapping:
                    data[disp_mapping[param]] = val

            elif current_section == "fft" and len(parts) >= 3 and len(data["fft_peaks"]) < 5:
                try:
                    freq = float(parts[1])
                    mag = float(parts[2])
                    data["fft_peaks"].append((freq, mag))
                except ValueError:
                    continue
    except Exception as e:
        print(f"[PARSE ERROR] _parse_teensy_string: {e}")
    return data


def epoch_from_filename(filename: str):
    """Extract (YYYY-MM-DD, epoch_float) from e.g. ESP32_Core1_20261012_141619.csv."""
    try:
        base = os.path.splitext(os.path.basename(filename))[0]
        parts = base.split("_")
        if len(parts) >= 2:
            stamp = parts[-2] + parts[-1]
            dt = datetime.strptime(stamp, "%Y%m%d%H%M%S")
            return dt.strftime("%Y-%m-%d"), dt.timestamp()
        raise ValueError("Filename format not recognized")
    except Exception:
        now = datetime.now()
        return now.strftime("%Y-%m-%d"), now.timestamp()


def parsed_to_csv_row(parsed: dict, date_str: str, epoch_time: float) -> list:
    """Convert parsed dict + timestamps into a 33-element CSV row list."""
    fft_flat = []
    peaks = parsed.get("fft_peaks", [])
    for i in range(5):
        if i < len(peaks):
            fft_flat.extend([peaks[i][0], peaks[i][1]])
        else:
            fft_flat.extend(["", ""])

    def val(key):
        v = parsed.get(key)
        return v if v is not None else ""

    return [
        date_str, epoch_time,
        val("max_az"), val("min_az"), val("mean_az"),
        val("std_az"), val("skewness_az"), val("kurtosis_az"),
        val("max_ax"), val("min_ax"), val("mean_ax"),
        val("max_ay"), val("min_ay"), val("mean_ay"),
        val("disp_peak_z_mm"), val("disp_p2p_z_mm"), val("disp_rms_z_mm"),
        val("disp_peak_x_mm"), val("disp_p2p_x_mm"), val("disp_rms_x_mm"),
        val("disp_peak_y_mm"), val("disp_p2p_y_mm"), val("disp_rms_y_mm"),
    ] + fft_flat


# ================= LOCAL CSV STORAGE =================
class LocalCSVStore:
    """Thread-safe local CSV storage (master_data.csv, data_by_date/, events/)."""

    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.master_csv = os.path.join(self.data_dir, "master_data.csv")
        self.data_by_date_dir = os.path.join(self.data_dir, "data_by_date")
        self.events_dir = os.path.join(self.data_dir, "events")
        self.csv_lock = Lock()
        self.available_dates_cache = set()

        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.data_by_date_dir, exist_ok=True)
        os.makedirs(self.events_dir, exist_ok=True)

        self.initialize_master_csv()
        self.scan_existing_dates()

    def get_date_csv(self, date_str: str) -> str:
        date_folder = os.path.join(self.data_by_date_dir, date_str)
        os.makedirs(date_folder, exist_ok=True)
        self.available_dates_cache.add(date_str)
        return os.path.join(date_folder, f"data_{date_str}.csv")

    @staticmethod
    def init_date_csv(csv_path: str):
        if not os.path.exists(csv_path):
            with open(csv_path, "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerow(CSV_HEADERS)

    def scan_existing_dates(self):
        try:
            if os.path.exists(self.data_by_date_dir):
                for entry in os.listdir(self.data_by_date_dir):
                    if os.path.isdir(os.path.join(self.data_by_date_dir, entry)):
                        self.available_dates_cache.add(entry)
        except Exception as e:
            print(f"[DATES] Scan error: {e}")

    def initialize_master_csv(self):
        if not os.path.exists(self.master_csv):
            with open(self.master_csv, "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerow(CSV_HEADERS)
            return

        try:
            with open(self.master_csv, "r", newline="", encoding="utf-8") as f:
                rows = list(csv.reader(f))

            if not rows:
                with open(self.master_csv, "w", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerow(CSV_HEADERS)
                return

            header = rows[0]
            if header == CSV_HEADERS and all(len(r) == len(CSV_HEADERS) for r in rows[1:]):
                return

            print(f"[INIT] Upgrading {self.master_csv} schema to {len(CSV_HEADERS)} columns...")
            header_map = {col: idx for idx, col in enumerate(header)}
            new_rows = [CSV_HEADERS]
            for r in rows[1:]:
                if not r:
                    continue
                if len(r) == len(CSV_HEADERS):
                    new_rows.append(r)
                else:
                    new_r = [""] * len(CSV_HEADERS)
                    for c_idx, c_name in enumerate(CSV_HEADERS):
                        if c_name in header_map and header_map[c_name] < len(r):
                            new_r[c_idx] = r[header_map[c_name]]
                    new_rows.append(new_r)

            with open(self.master_csv, "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerows(new_rows)
        except Exception as e:
            print(f"[INIT WARNING] Could not upgrade {self.master_csv}: {e}")

    def append_row(self, row_list: list, date_str: str):
        self.append_rows([row_list])

    def append_rows(self, row_lists: list):
        if not row_lists:
            return
        with self.csv_lock:
            with open(self.master_csv, "a", newline="", encoding="utf-8") as f:
                csv.writer(f).writerows(row_lists)

            by_date = {}
            for r in row_lists:
                d = r[0] if r else ""
                if d:
                    by_date.setdefault(d, []).append(r)

            for d, d_rows in by_date.items():
                date_csv = self.get_date_csv(d)
                self.init_date_csv(date_csv)
                with open(date_csv, "a", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerows(d_rows)

    def get_last_epoch(self) -> float:
        import pandas as pd
        with self.csv_lock:
            if not os.path.exists(self.master_csv):
                return 0.0
            try:
                df = pd.read_csv(self.master_csv, usecols=["Time_sec"])
                if df.empty:
                    return 0.0
                ts_col = pd.to_numeric(df["Time_sec"], errors="coerce")
                return float(ts_col.max()) if not ts_col.isna().all() else 0.0
            except Exception:
                return 0.0

    def get_available_dates(self) -> list:
        return sorted(list(self.available_dates_cache), reverse=True)

    def get_axis_data(
        self,
        axis="Z",
        metric="acceleration",
        last_n_minutes=None,
        start_time=None,
        end_time=None,
    ):
        import pandas as pd
        try:
            with self.csv_lock:
                if not os.path.exists(self.master_csv):
                    return None
                df = pd.read_csv(self.master_csv)

            if df.empty:
                return None

            df["Time_sec"] = pd.to_numeric(df["Time_sec"], errors="coerce")
            df = df.dropna(subset=["Time_sec"]).sort_values("Time_sec")

            if start_time is not None and end_time is not None:
                df = df[(df["Time_sec"] >= float(start_time)) & (df["Time_sec"] <= float(end_time))]
            elif last_n_minutes is not None and len(df) > 0:
                cutoff = df["Time_sec"].max() - (float(last_n_minutes) * 60.0)
                df = df[df["Time_sec"] >= cutoff]

            if df.empty:
                return None

            axis_upper = axis.upper()
            if metric == "displacement":
                cols = {
                    "Z": ("Disp_Peak_Z_mm", "Disp_P2P_Z_mm", "Disp_RMS_Z_mm"),
                    "Y": ("Disp_Peak_Y_mm", "Disp_P2P_Y_mm", "Disp_RMS_Y_mm"),
                    "X": ("Disp_Peak_X_mm", "Disp_P2P_X_mm", "Disp_RMS_X_mm"),
                }
            else:
                cols = {
                    "Z": ("Max_Az", "Min_Az", "Mean_Az"),
                    "Y": ("Max_Ay", "Min_Ay", "Mean_Ay"),
                    "X": ("Max_Ax", "Min_Ax", "Mean_Ax"),
                }
            max_col, min_col, avg_col = cols.get(axis_upper, cols["Z"])

            max_values = pd.to_numeric(df.get(max_col, pd.Series(dtype=float)), errors="coerce")
            min_values = pd.to_numeric(df.get(min_col, pd.Series(dtype=float)), errors="coerce")
            avg_values = (
                pd.to_numeric(df.get(avg_col, pd.Series(dtype=float)), errors="coerce")
                if avg_col in df.columns
                else (max_values + min_values) / 2
            )

            frequencies = pd.to_numeric(df.get("FFT1_Freq", pd.Series(dtype=float)), errors="coerce")
            timestamps = df["Time_sec"]

            valid = max_values.notna() & min_values.notna()
            max_values = max_values[valid]
            min_values = min_values[valid]
            avg_values = avg_values[valid]
            frequencies = frequencies[valid]
            timestamps = timestamps[valid]

            if len(max_values) == 0:
                return None

            datetime_labels = [
                datetime.fromtimestamp(ts).astimezone().isoformat() for ts in timestamps
            ]
            avg_freq = frequencies.mean() if not frequencies.isna().all() else None

            # Latest FFT spectrum peaks from newest row
            fft_peaks = []
            last_row = df.iloc[-1]
            for i in range(1, 6):
                f_val = pd.to_numeric(last_row.get(f"FFT{i}_Freq"), errors="coerce")
                m_val = pd.to_numeric(last_row.get(f"FFT{i}_Mag"), errors="coerce")
                if pd.notna(f_val) and pd.notna(m_val) and f_val > 0:
                    fft_peaks.append({"freq": float(f_val), "mag": float(m_val)})

            return {
                "timestamps": timestamps.tolist(),
                "datetime_labels": datetime_labels,
                "max": max_values.tolist(),
                "min": min_values.tolist(),
                "avg": avg_values.tolist(),
                "frequency": float(avg_freq) if avg_freq is not None else None,
                "fft_peaks": fft_peaks,
                "axis": axis_upper,
                "metric": metric,
                "alerts": {"datetimes": [], "values": []},
            }
        except Exception as e:
            print(f"[ERROR] get_axis_data: {e}")
            return None

    def extract_and_save_event(self, fault_type: str):
        import pandas as pd
        try:
            safe_fault = "".join(
                c if c.isalnum() or c in " _-" else "_" for c in fault_type
            ).strip()
            if not safe_fault:
                return False, "Invalid fault_type."
            target_dir = os.path.join(self.events_dir, safe_fault)
            os.makedirs(target_dir, exist_ok=True)

            with self.csv_lock:
                if not os.path.exists(self.master_csv):
                    return False, "No data available."
                df = pd.read_csv(self.master_csv)

            if df.empty:
                return False, "No data available."

            df["Time_sec"] = pd.to_numeric(df["Time_sec"], errors="coerce")
            df = df.dropna(subset=["Time_sec"])
            if df.empty:
                return False, "No data available."

            cutoff = df["Time_sec"].max() - (10 * 60)
            df_event = df[df["Time_sec"] >= cutoff]
            if df_event.empty:
                return False, "No data available in the last 10 minutes."

            ts_name = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"event_{ts_name}.csv"
            filepath = os.path.join(target_dir, filename)
            df_event.to_csv(filepath, index=False)
            return True, f"Event saved successfully to events/{safe_fault}/{filename}"
        except Exception as e:
            print(f"[ERROR] extract_and_save_event: {e}")
            return False, str(e)
