"""Risk levels, anomaly rules and corrective actions.

Used by the Spark consumer on every micro-batch before the results are
saved to MongoDB. Kept in plain Python/pandas so it is easy to read and test.

How the rules were chosen
- Risk levels come from the model's failure probability. Phase 1 showed that
  a 0.5 threshold caught only about 1 in 5 failures, so a MEDIUM tier starts
  at a lower probability to catch more failures early.
- Low pressure (< 5.8 bar) and high load (> 85 %) are the fixed failure
  conditions in the Phase 1 data generator.
- The other limits are percentiles of the training data, calculated by
  spark/train_model.py and saved in models/thresholds.json.
"""
import math

HIGH_RISK = 0.50
MEDIUM_RISK = 0.25

DEFAULT_THRESHOLDS = {
    "vibration_mm_s": 4.6,                  # replaced by the training 99th percentile
    "temperature_above_reference_c": 17.0,  # replaced by the training 99th percentile
    "hours_since_service": 1100.0,          # replaced by the training 90th percentile
    "pressure_bar_min": 5.8,                # Phase 1 generator failure condition
    "load_pct_max": 85.0,                   # Phase 1 generator failure condition
}

# Checked in priority order: the first alert found is the main driver.
ALERTS = [
    ("high_vibration", "High vibration",
     "Inspect bearings, shaft alignment and balance; tighten loose mountings."),
    ("overheating", "Overheating for current load",
     "Check cooling and lubrication; reduce load until temperature normalises."),
    ("low_pressure", "Low pressure",
     "Check for leaks and inspect the pump, valves and seals."),
    ("overload", "Overload",
     "Reduce load or move part of the production to another line."),
    ("service_overdue", "Service overdue",
     "Schedule preventive maintenance at the next planned stop."),
    ("sensor_fault", "Sensor fault",
     "Recalibrate or replace the faulty sensor; the reading was incomplete."),
]
ALERT_LABELS = {key: label for key, label, _ in ALERTS}
# Statistical outliers (beyond the 99th percentile of normal data) and broken
# sensors count as anomalies. The other alerts are known risk conditions.
ANOMALY_KEYS = {"high_vibration", "overheating", "sensor_fault"}
ALERT_ACTIONS = {key: action for key, _, action in ALERTS}


def _missing(value):
    return value is None or (isinstance(value, float) and math.isnan(value))


def risk_level(probability):
    if probability >= HIGH_RISK:
        return "HIGH"
    if probability >= MEDIUM_RISK:
        return "MEDIUM"
    return "LOW"


def find_alerts(reading, thresholds=None):
    """Return the alert keys that apply to one reading (a dict)."""
    t = {**DEFAULT_THRESHOLDS, **(thresholds or {})}
    alerts = []
    vibration = reading.get("vibration_mm_s")
    temp_gap = reading.get("temperature_above_reference_c")
    pressure = reading.get("pressure_bar")
    load = reading.get("load_pct")
    hours = reading.get("hours_since_service")
    if not _missing(vibration) and vibration > t["vibration_mm_s"]:
        alerts.append("high_vibration")
    if not _missing(temp_gap) and temp_gap > t["temperature_above_reference_c"]:
        alerts.append("overheating")
    if not _missing(pressure) and pressure < t["pressure_bar_min"]:
        alerts.append("low_pressure")
    if not _missing(load) and load > t["load_pct_max"]:
        alerts.append("overload")
    if not _missing(hours) and hours > t["hours_since_service"]:
        alerts.append("service_overdue")
    if _missing(reading.get("temperature_c")) or _missing(vibration):
        alerts.append("sensor_fault")
    return alerts


def corrective_action(level, alerts):
    """One recommended action per reading, based on risk level and main driver."""
    driver = alerts[0] if alerts else None
    if level == "HIGH":
        fix = ALERT_ACTIONS[driver] if driver else "Run a full inspection."
        return f"Inspect within 24 h. {fix}"
    if level == "MEDIUM":
        fix = ALERT_ACTIONS[driver] if driver else "Check the main sensors."
        return f"Add to this shift's inspection list. {fix}"
    if driver == "sensor_fault":
        return ALERT_ACTIONS["sensor_fault"]
    if driver:
        return f"Monitor. {ALERT_ACTIONS[driver]}"
    return "No action needed. Continue monitoring."


def enrich(reading, thresholds=None):
    """Add risk level, alerts, main driver and corrective action to a reading."""
    level = risk_level(reading["failure_probability"])
    alerts = find_alerts(reading, thresholds)
    reading["risk_level"] = level
    reading["alerts"] = alerts
    reading["main_driver"] = ALERT_LABELS[alerts[0]] if alerts else "None"
    reading["is_anomaly"] = any(alert in ANOMALY_KEYS for alert in alerts)
    reading["corrective_action"] = corrective_action(level, alerts)
    return reading
