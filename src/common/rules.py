"""Single source of truth for validation bounds, sampling rules, and anomaly math.

Both PySpark jobs (src/spark_jobs/*) and pure-Python unit tests import their
thresholds and classification conventions from this module so logic never drifts.
"""

from __future__ import annotations

import hashlib
import math
import random
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Sequence

# --- WBS 2.4.1: Validation bounds (corrupt sensor / schema errors) ---
MIN_VALID_KWH: float = 0.0
MAX_VALID_KWH: float = 500.0
MIN_VALID_VOLTAGE: float = 100.0
MAX_VALID_VOLTAGE: float = 300.0
MIN_VALID_YEAR: int = 2020
MAX_FUTURE_SKEW_SECONDS: int = 300  # 5 minutes clock skew allowance

# --- WBS 2.4.2: Sampling defaults ---
DEFAULT_SAMPLE_RATE: float = 0.10
DEFAULT_HASH_BUCKETS: int = 1000
DEFAULT_RESERVOIR_SIZE: int = 500

# --- WBS 2.4.3: Windowing & watermark defaults ---
DEFAULT_WATERMARK_DELAY: str = "2 minutes"
DEFAULT_WINDOW_DURATION: str = "5 minutes"
DEFAULT_SLIDE_DURATION: str = "5 minutes"

# --- WBS 2.4.5: Anomaly detection thresholds ---
# IEC 60038 standard operating band: 230V +/- 10% (207V - 253V)
VOLTAGE_LOW_ANOMALY: float = 207.0
VOLTAGE_HIGH_ANOMALY: float = 253.0
# Tuned on simulator data (30/11/2026): with lookback 12, min 8 samples, floor 0.5 and
# z 3.0, the noise in a 12-reading std estimate alone flagged about 0.65 % of normal
# readings as spikes and another 0.65 % as drops. Lookback 30, min 12, floor 0.8 and
# z 3.5 bring both to about 0.07 %; injected spikes (mean + 5-7 sigma) are still caught.
DEFAULT_ZSCORE_THRESHOLD: float = 3.5
HIGH_SEVERITY_ZSCORE: float = 5.0
DEFAULT_ROLLING_LOOKBACK: int = 30
DEFAULT_MIN_ROLLING_SAMPLES: int = 12
# Rolling std is floored at this fraction of the (interval-scaled) profile std, so a
# short, unusually calm history cannot turn normal noise into an alert.
ROLLING_STD_FLOOR_FACTOR: float = 0.8
MIN_STD_EPSILON: float = 1e-4
# Zero-drop thresholds are stated per hour and scaled by the reading interval (contract C1).
ZERO_DROP_KWH_THRESHOLD: float = 0.005
ZERO_DROP_EXPECTED_MIN_KWH: float = 0.25
CAPACITY_EXCEED_FACTOR: float = 1.25


# --- Contract C1: reading interval. `kWh` in a message = energy consumed in the interval. ---
DEFAULT_READING_INTERVAL_SECONDS: float = 3600.0

# --- Missing-readings detection (WBS scope: "missing readings") ---
# A meter window alerts when reading_count < expected - tolerance, where
# expected = window length / interval. Tolerance absorbs +-1 boundary jitter on long windows.
MISSING_TOLERANCE_MIN_EXPECTED: int = 10
MISSING_TOLERANCE_FRACTION: float = 0.10

KWH_ALERT_TYPES: frozenset[str] = frozenset(
    {"consumption_spike", "consumption_drop", "sudden_zero_drop", "capacity_exceeded"}
)

_DURATION_UNITS = {
    "second": 1, "seconds": 1, "sec": 1, "secs": 1, "s": 1,
    "minute": 60, "minutes": 60, "min": 60, "mins": 60, "m": 60,
    "hour": 3600, "hours": 3600, "h": 3600,
    "day": 86400, "days": 86400, "d": 86400,
}


def interval_scale(interval_seconds: float) -> float:
    """Factor converting an hourly kWh value into energy per reading interval."""
    if interval_seconds is None or float(interval_seconds) <= 0:
        raise ValueError(f"interval_seconds must be positive, got {interval_seconds}")
    return float(interval_seconds) / 3600.0


def parse_duration_seconds(duration: str) -> float:
    """Parse a Spark-style duration such as '5 minutes' or '30 seconds' into seconds."""
    m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([A-Za-z]+)\s*", str(duration))
    if not m or m.group(2).lower() not in _DURATION_UNITS:
        raise ValueError(f"Unsupported duration: {duration!r}")
    return float(m.group(1)) * _DURATION_UNITS[m.group(2).lower()]


def expected_readings_per_window(window_seconds: float, interval_seconds: float) -> int:
    """Number of readings one meter should send in a window (0 if interval > window)."""
    return int(math.floor(float(window_seconds) / float(interval_seconds) + 1e-9))


def missing_readings_tolerance(expected: int) -> int:
    """Readings that may be absent before alerting (0 for short windows)."""
    if expected < MISSING_TOLERANCE_MIN_EXPECTED:
        return 0
    return max(1, int(expected * MISSING_TOLERANCE_FRACTION))


def parse_iso_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a UTC-aware datetime."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _is_finite_number(value: Any) -> bool:
    if isinstance(value, bool) or value is None:
        return False
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(num)


def validate_reading(
    record: dict[str, Any],
    now_utc: datetime | None = None,
) -> tuple[bool, str | None]:
    """Validate a parsed meter reading dict against WBS 2.4.1 rules.

    Returns (True, None) if valid, or (False, reason_code) if invalid.
    """
    if not isinstance(record, dict):
        return False, "malformed_record"

    meter_id = record.get("meter_id")
    if not isinstance(meter_id, str) or not meter_id.strip():
        return False, "missing_meter_id"

    district = record.get("district")
    if not isinstance(district, str) or not district.strip():
        return False, "missing_district"

    ts = parse_iso_timestamp(record.get("timestamp"))
    if ts is None:
        return False, "invalid_timestamp"
    if ts.year < MIN_VALID_YEAR:
        return False, "timestamp_too_old"
    if now_utc is not None:
        ref_now = now_utc if now_utc.tzinfo else now_utc.replace(tzinfo=timezone.utc)
        if ts > ref_now + timedelta(seconds=MAX_FUTURE_SKEW_SECONDS):
            return False, "timestamp_in_future"

    raw_kwh = record.get("kWh") if "kWh" in record else record.get("kwh")
    if not _is_finite_number(raw_kwh):
        return False, "invalid_kwh"
    kwh = float(raw_kwh)
    if kwh < MIN_VALID_KWH or kwh > MAX_VALID_KWH:
        return False, "kwh_out_of_range"

    raw_voltage = record.get("voltage")
    if not _is_finite_number(raw_voltage):
        return False, "invalid_voltage"
    voltage = float(raw_voltage)
    if voltage < MIN_VALID_VOLTAGE or voltage > MAX_VALID_VOLTAGE:
        return False, "voltage_out_of_range"

    return True, None


def hash_meter_selected(
    meter_id: str,
    sample_rate: float = DEFAULT_SAMPLE_RATE,
    buckets: int = DEFAULT_HASH_BUCKETS,
) -> bool:
    """Deterministic hash-by-meter inclusion check (pure-Python reference)."""
    if not (0.0 <= sample_rate <= 1.0):
        raise ValueError(f"sample_rate must be in [0, 1], got {sample_rate}")
    if buckets <= 0:
        raise ValueError(f"buckets must be positive, got {buckets}")
    if sample_rate <= 0.0:
        return False
    if sample_rate >= 1.0:
        return True
    digest = hashlib.blake2b(meter_id.encode("utf-8"), digest_size=8).digest()
    bucket = int.from_bytes(digest, "big") % buckets
    threshold = int(round(sample_rate * buckets))
    return bucket < threshold


class ReservoirSampler:
    """Vitter's Algorithm R uniform streaming reservoir sampler."""

    def __init__(self, k: int = DEFAULT_RESERVOIR_SIZE, seed: int | None = None) -> None:
        if k < 1:
            raise ValueError(f"Reservoir size k must be >= 1, got {k}")
        self.k = k
        self._rng = random.Random(seed)
        self._reservoir: list[Any] = []
        self._seen: int = 0

    @property
    def seen_count(self) -> int:
        return self._seen

    @property
    def sample(self) -> list[Any]:
        return list(self._reservoir)

    def add(self, item: Any) -> None:
        self._seen += 1
        if len(self._reservoir) < self.k:
            self._reservoir.append(item)
        else:
            idx = self._rng.randint(0, self._seen - 1)
            if idx < self.k:
                self._reservoir[idx] = item

    def add_many(self, items: Iterable[Any]) -> None:
        for item in items:
            self.add(item)


def compute_zscore(
    value: float,
    mean: float,
    std: float,
    min_std: float = MIN_STD_EPSILON,
) -> float | None:
    """Compute safe z-score; returns None if std is below min_std or inputs invalid."""
    if not (_is_finite_number(value) and _is_finite_number(mean) and _is_finite_number(std)):
        return None
    if std < min_std:
        return None
    return (value - mean) / std


def rolling_mean_std(values: Sequence[float]) -> tuple[float | None, float | None]:
    """Compute sample mean and sample stddev (ddof=1) for a sequence of readings."""
    n = len(values)
    if n == 0:
        return None, None
    mean = sum(values) / n
    if n < 2:
        return mean, 0.0
    var = sum((x - mean) ** 2 for x in values) / (n - 1)
    return mean, math.sqrt(var)


def classify_anomaly(
    kwh: float,
    voltage: float,
    expected_kwh: float | None = None,
    expected_std: float | None = None,
    contract_capacity_kw: float | None = None,
    interval_minutes: float = 60.0,
    z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
) -> list[dict[str, Any]]:
    """Evaluate threshold and z-score anomaly rules on one enriched reading.

    `kwh`, `expected_kwh` and `expected_std` are energy per reading interval
    (`interval_minutes`); the zero-drop thresholds are scaled to that interval.

    Returns a list of anomaly alert dicts (empty if the reading is normal).
    """
    alerts: list[dict[str, Any]] = []
    hours = interval_minutes / 60.0
    zero_kwh_threshold = ZERO_DROP_KWH_THRESHOLD * hours
    zero_expected_min = ZERO_DROP_EXPECTED_MIN_KWH * hours

    if voltage < VOLTAGE_LOW_ANOMALY:
        severity = "high" if voltage < 195.0 else "medium"
        alerts.append(
            {
                "anomaly_type": "voltage_sag",
                "severity": severity,
                "z_score": None,
                "reason": f"voltage {voltage:.2f}V below {VOLTAGE_LOW_ANOMALY:.1f}V",
            }
        )
    elif voltage > VOLTAGE_HIGH_ANOMALY:
        severity = "high" if voltage > 265.0 else "medium"
        alerts.append(
            {
                "anomaly_type": "voltage_swell",
                "severity": severity,
                "z_score": None,
                "reason": f"voltage {voltage:.2f}V above {VOLTAGE_HIGH_ANOMALY:.1f}V",
            }
        )

    if (
        expected_kwh is not None
        and expected_kwh >= zero_expected_min
        and kwh <= zero_kwh_threshold
    ):
        alerts.append(
            {
                "anomaly_type": "sudden_zero_drop",
                "severity": "high",
                "z_score": compute_zscore(kwh, expected_kwh, expected_std or 0.0),
                "reason": f"near-zero kWh ({kwh:.4f}) while expected {expected_kwh:.2f}",
            }
        )
    elif expected_kwh is not None and expected_std is not None:
        z = compute_zscore(kwh, expected_kwh, expected_std)
        if z is not None and z >= z_threshold:
            alerts.append(
                {
                    "anomaly_type": "consumption_spike",
                    "severity": "high" if z >= HIGH_SEVERITY_ZSCORE else "medium",
                    "z_score": round(z, 4),
                    "reason": f"z-score {z:.2f} >= {z_threshold:.1f} (expected {expected_kwh:.2f} kWh)",
                }
            )
        elif z is not None and z <= -z_threshold:
            alerts.append(
                {
                    "anomaly_type": "consumption_drop",
                    "severity": "high" if abs(z) >= HIGH_SEVERITY_ZSCORE else "medium",
                    "z_score": round(z, 4),
                    "reason": f"z-score {z:.2f} <= -{z_threshold:.1f} (expected {expected_kwh:.2f} kWh)",
                }
            )

    if contract_capacity_kw is not None and contract_capacity_kw > 0 and interval_minutes > 0:
        max_interval_kwh = contract_capacity_kw * (interval_minutes / 60.0) * CAPACITY_EXCEED_FACTOR
        if kwh > max_interval_kwh:
            alerts.append(
                {
                    "anomaly_type": "capacity_exceeded",
                    "severity": "high",
                    "z_score": None,
                    "reason": f"kWh {kwh:.2f} exceeds contract limit {max_interval_kwh:.2f}",
                }
            )

    return alerts
