"""Equipment sensor simulator reused from Phase 1.

`simulate_batch` is copied from the Phase 1 notebook (section 2) without
changes to the formulas, so Phase 2 streams the same kind of data that
Phase 1 analysed. The only additions are helpers that turn rows into
JSON-safe Kafka messages.
"""
from datetime import datetime, timezone
import math

import numpy as np
import pandas as pd

SEED = 42

SENSOR_COLUMNS = ["temperature_c", "vibration_mm_s", "pressure_bar", "power_kw",
                  "humidity_pct", "load_pct", "hours_since_service", "recent_service"]


def simulate_batch(batch, rows, seed=SEED):
    """Phase 1 generator: one batch of independent inspection readings."""
    rng = np.random.default_rng(seed + batch)
    line = rng.integers(1, 101, rows)
    load = np.clip(rng.normal(65 + line % 5, 14, rows), 15, 100)
    hours = rng.gamma(2, 290, rows)
    service = (hours < 180).astype(int)
    humidity = np.clip(rng.normal(55, 12, rows), 5, 100)
    temperature = 45 + 0.29 * load + 0.006 * hours + rng.normal(0, 4, rows)
    vibration = 0.45 + 0.002 * hours + rng.gamma(2, 0.45, rows)
    pressure = rng.normal(6.8 - 0.008 * load, 0.45, rows)
    power = 2 + 0.085 * load + rng.normal(0, 0.5, rows)
    log_odds = (-3.1 + 0.10 * (temperature - 65) + 0.8 * (vibration - 2)
                + 0.65 * (pressure < 5.8) + 0.5 * (load > 85)
                - 0.35 * service + rng.normal(0, 0.9, rows))
    label = rng.binomial(1, 1 / (1 + np.exp(-log_odds)))
    temperature[rng.random(rows) < 0.01] = np.nan      # missing temperature
    vibration[rng.random(rows) < 0.003] = -1            # invalid vibration
    return pd.DataFrame({
        "reading_id": batch * rows + np.arange(rows),
        "event_time": pd.Timestamp("2025-01-01") + pd.to_timedelta(batch, unit="D")
                      + pd.to_timedelta(rng.integers(0, 86_400, rows), unit="s"),
        "group_id": line, "temperature_c": temperature, "vibration_mm_s": vibration,
        "pressure_bar": pressure, "power_kw": power, "humidity_pct": humidity,
        "load_pct": load, "hours_since_service": hours, "recent_service": service,
        "label": label,
    })


def _clean_number(value):
    """NaN is not valid JSON, so missing readings are sent as null."""
    if value is None:
        return None
    value = float(value)
    return None if math.isnan(value) else round(value, 3)


def row_to_message(row, message_id, sent_at=None):
    """Turn one simulated row into the JSON message sent to Kafka.

    `event_time` is the moment the reading is sent, so the stream behaves
    like live sensors. The simulator's label is kept as ground truth so the
    dashboard can check the model's live accuracy.
    """
    sent_at = sent_at or datetime.now(timezone.utc)
    return {
        "message_id": message_id,
        "reading_id": int(row["reading_id"]),
        "event_time": sent_at.isoformat(timespec="milliseconds"),
        "group_id": int(row["group_id"]),
        **{name: _clean_number(row[name]) for name in SENSOR_COLUMNS},
        "label": int(row["label"]),
    }
