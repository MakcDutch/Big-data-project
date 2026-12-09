"""Canonical units and broad plausibility limits for OpenAQ hourly readings."""

MASS = {"pm1": 3000., "pm25": 3000., "pm10": 5000., "pm4": 5000., "bc": 1500.,
        "no2": 3000., "no": 4000., "nox": 5000., "o3": 2000., "so2": 4000., "co": 100000.}
MOLECULAR_WEIGHTS = {"no": 30.01, "no2": 46.01, "o3": 48., "so2": 64.07, "co": 28.01, "nox": 46.01}
LIMITS = {**{key: ("µg/m³", 0., high) for key, high in MASS.items()},
          "temperature": ("°C", -70., 65.), "relativehumidity": ("%", 0., 100.),
          "um003": ("particles/cm³", 0., 10000000.)}
QUARANTINE = {
    "bad_csv": "Unparsed or unexpected source fields",
    "bad_key": "Invalid station, source station mismatch, or missing sensor ID",
    "bad_timestamp": "Missing timezone or unparseable timestamp",
    "unknown_parameter": "Parameter lacks a configured unit and limits",
    "unknown_unit": "Unit is unsupported for the parameter",
    "invalid_value": "Value is missing or non-finite",
    "negative_value": "Negative concentration, particle count or humidity",
    "out_of_range": "Canonical value is outside broad plausibility limits",
    "duplicate": "Repeated station, sensor, parameter and UTC timestamp",
}
MEASUREMENT = ["location_id", "sensor_id", "parameter", "unit", "ts_utc", "value"]
MEASUREMENT_KEY = ["location_id", "sensor_id", "parameter", "ts_utc"]
