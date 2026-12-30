"""
biochar_app.config.core

Core experiment configuration:
- strips, depths, years, granularities
- display name mappings
- growing season defaults
- plotting constants (colors, bar widths)
- Refactor config mappings to uppercase constants
"""

from __future__ import annotations

import datetime
from math import pi

from zoneinfo import ZoneInfo
import os

from biochar_app.config.experiment_config import (
    STRIPS,
    STRIP_DESCRIPTIONS,
    TREATMENT_PAIRS,
    LOGGER_LOCATIONS,
    LOGGER_LOCATION_MAPPING,
    SENSOR_DEPTH_CODES,
    SENSOR_DEPTH_LABELS,
    SENSOR_DEPTH_VALUES,
    VARIABLES,
    STRIP_NAME_MAPPING,
)

# ---------------------------------------------------------------------
# Experiment structure
# ---------------------------------------------------------------------

YEARS = [2023, 2024, 2025, 2026, 2027]
VALUE_COLS_2024_PLUS = [
    "BattV_Min",
    "VWC_1_Avg", "EC_1_Avg", "T_1_Avg",
    "VWC_2_Avg", "EC_2_Avg", "T_2_Avg",
    "VWC_3_Avg", "EC_3_Avg", "T_3_Avg",
]

VALUE_COLS_STANDARD = [
    "VWC_1_Avg", "EC_1_Avg", "T_1_Avg",
    "VWC_2_Avg", "EC_2_Avg", "T_2_Avg",
    "VWC_3_Avg", "EC_3_Avg", "T_3_Avg",
]

# Granularities:
# - first element: UI value
# - second element: pandas offset alias used in resampling (or None)
GRANULARITIES = [
    ("15min", "15min"),
    ("hourly", "h"),
    ("daily", "d"),
    ("monthly", "ME"),
    ("gseason", None),
]

TRACE_CHOICES = ["depth", "loggerLocation"]

PLOT_BASED_ON_OPTIONS = [
    {"value": "depth", "label": "Depth"},
    {"value": "loggerLocation", "label": "Logger Location"},
]

TRACE_OPTION_MAP: dict[str, str] = {
    "depth": "depth",
    "depths": "depth",
    "loggerLocation": "loggerLocation",
    "logger_location": "loggerLocation",
    "logger-location": "loggerLocation",
    "locations": "loggerLocation",
    "location": "loggerLocation",
}

# ---------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------

DEFAULT_YEAR = 2026
_DEFAULT_YEAR_START = datetime.date(DEFAULT_YEAR, 1, 1)
_DEFAULT_YEAR_END = datetime.date(DEFAULT_YEAR, 12, 31)
_DEFAULT_LOCAL_TODAY = datetime.datetime.now(
    ZoneInfo(os.getenv("DEFAULT_TIMEZONE", "America/Denver"))
).date()
DEFAULT_START_DATE = _DEFAULT_YEAR_START.isoformat()
DEFAULT_END_DATE = min(
    max(_DEFAULT_LOCAL_TODAY, _DEFAULT_YEAR_START),
    _DEFAULT_YEAR_END,
).isoformat()

DEFAULT_SENSOR_DEPTH_CODE = "1"
DEFAULT_VARIABLE = "VWC"
DEFAULT_STRIP = "S1"
DEFAULT_LOGGER_LOCATION = "T"
DEFAULT_GRANULARITY = "daily"

TAB_LINKS = {
    "Interactive Plots": "main-tab",
    "Summary Statistics": "summary-tab",
    "Custom Season": "gseason-tab",
    "Pasture Quality Metrics": "nir-tab",
    "Biomass Samples and Fertilizer Recommendations": "biomass-field-tab",
    "Biomass (Field Samples)": "biomass-field-tab",  # Legacy narrative-page label.
    "Biological Health": "soilbio-tab",
    "Soil Chemistry": "soilchem-tab",
    "Biochar Material Characterization": "biochar-analysis-tab"
}
# ---------------------------------------------------------------------
# Growing-season defaults
# ---------------------------------------------------------------------

DEFAULT_GSEASON_PERIODS = {
    "Q1_Winter": {
        "label": "Winter",
        "start": "11-01",
        "end": "03-31",
    },
    "Q2_Growing": {
        "label": "Irrigation Season",
        "start": "04-01",
        "end": "10-31",
    },
}
MONTH_ABBR = {
    "01": "Jan",
    "02": "Feb",
    "03": "Mar",
    "04": "Apr",
    "05": "May",
    "06": "Jun",
    "07": "Jul",
    "08": "Aug",
    "09": "Sep",
    "10": "Oct",
    "11": "Nov",
    "12": "Dec",
}


def format_gseason_date(mm_dd: str) -> str:
    month, day = mm_dd.split("-")
    return f"{MONTH_ABBR.get(month, month)} {int(day)}"


def build_gseason_period_label(period: dict) -> str:
    label = period.get("label", "")
    start = format_gseason_date(period.get("start", ""))
    end = format_gseason_date(period.get("end", ""))
    return f"{label}: {start}–{end}"


def build_gseason_period_labels(periods: dict) -> list[str]:
    return [
        build_gseason_period_label(period)
        for period in periods.values()
    ]


# ---------------------------------------------------------------------
# Mappings (names)
# ---------------------------------------------------------------------


VARIABLE_NAME_MAPPING = {
    "VWC": "Vol. Water Content",
    "T": "Soil Temperature",
    "EC": "Bulk Electrical Conductivity (EC)",
    "SWC": "Soil Water Content",
}
GRANULARITY_NAME_MAPPING = {
    "gseason": "Seasonal Periods",
    "monthly": "Monthly",
    "daily": "Daily",
    "15min": "15 Minute",
    "hourly": "Hourly",
}
VARIABLE_NAME_ABBREV = {
    "VWC": "VWC",
    "EC": "Bulk EC",
    "SWC": "SWC",
    "T": "Soil Temp.",
    "temp_air": "Air Temp.",
    "precip_mm": "Precip.",
    "irrigation": "Irrigation",
}

# ---------------------------------------------------------------------
# Weather data (CoAgMet)
# ---------------------------------------------------------------------
COAG_STATION = "frt03"
COLLECT_PERIOD = "5min"
COAGNAMES_COMPLETE = ["t", "rh", "dewpt", "vp", "bp_avg", "solarRad", "rso", "precip", "wetb", "dt", "windSpeed",
                      "windDir", "windStdDev", "gustSpeed", "gustTime",
                      "gustDir", "st5cm", "st15cm", "windSpeed10m", "windDir10m", "windStdDev10m", "gustSpeed10m",
                      "gustTime10m", "gustDir10m"]
COAGMET_VARIABLE_MAP = {
    "t": "temp_air",
    "rh": "rh",
    "dewpt": "dewpoint",
    "vp": "vapor_pressure",
    "solarRad": "solar_rad",
    "precip": "precip",
    "windSpeed": "wind_speed",
    "windDir": "wind_dir",
    "st5cm": "soil_temp_5cm",
    "st15cm": "soil_temp_15cm",
}

SOIL_SAMPLING_DEPTH_LABEL = "0–12 in"

SOIL_TABLE_TOP_NOTE = (
    f"Rows: STRIP 1–4 ({SOIL_SAMPLING_DEPTH_LABEL}). "
    "Columns: sampling events. Values shown are strip means."
)
# ---------------------------------------------------------------------
# Plot appearance
# ---------------------------------------------------------------------

IRR_COLOR = "rgba(160, 82, 45, 0.55)"  # semi-transparent sienna

ms_per_day = 24 * 3600 * 1000
bar_width_map = {
    # Use a three-hour display width so isolated 15-minute precipitation
    # observations remain visible across multi-week plots. This affects only
    # presentation; the timestamp and measured amount remain unchanged.
    "15min": 3 * 60 * 60 * 1000,
    "hourly": 3600 * 1000,
    # Leave a visible gap between neighboring daily precipitation totals.
    "daily": ms_per_day * 0.5,
    "monthly": 30 * ms_per_day * 0.8,
}

# Okabe–Ito palette (colorblind-safe)
OKABE_ITO = {
    "black": "#000000",
    "orange": "#E69F00",
    "sky_blue": "#56B4E9",
    "bluish_green": "#009E73",
    "yellow": "#F0E442",
    "blue": "#0072B2",
    "vermillion": "#D55E00",
    "reddish_purple": "#CC79A7",
}

TITLE_FONT_SIZE = 18

PLOT_COLORS = {
    # Raw data traces
    "strip_S1": OKABE_ITO["blue"],
    "strip_S2": OKABE_ITO["orange"],
    "strip_S3": OKABE_ITO["bluish_green"],
    "strip_S4": OKABE_ITO["vermillion"],

    # Ratios
    "ratio_S1_S2": OKABE_ITO["blue"],
    "ratio_S3_S4": OKABE_ITO["vermillion"],
    "zero_line": "rgba(140,140,140,0.5)",

    # Temperature deltas
    "delta_T_S1_S2": OKABE_ITO["blue"],
    "delta_T_S3_S4": OKABE_ITO["vermillion"],

    # Weather overlays
    "precip": OKABE_ITO["sky_blue"],
    "air_temp": OKABE_ITO["reddish_purple"],

    "irrigation": OKABE_ITO["black"],
    "fertilizer": OKABE_ITO["reddish_purple"],

    # Reference lines / annotations
    "zero_line": OKABE_ITO["black"],

    # Depth traces
    "depth_1": OKABE_ITO["blue"],
    "depth_2": OKABE_ITO["orange"],
    "depth_3": OKABE_ITO["bluish_green"],
}

# ---------------------------------------------------------------------
# Legacy SWC reference-cylinder geometry.
#
# These values predate use of the documented CS650 sensing volume and are
# retained only so existing SWC_vol_* fields remain reproducible. New local
# sensor-volume fields use CS650_SENSING_VOLUME_CM3 from experiment_config.
# ---------------------------------------------------------------------

SWC_CYLINDER_LENGTH_CM = 10
SWC_CYLINDER_RADIUS_CM = 4


def cylinder_volume_m3(length_cm: float = SWC_CYLINDER_LENGTH_CM,
                       radius_cm: float = SWC_CYLINDER_RADIUS_CM) -> float:
    """Compute the legacy reference-cylinder volume in cubic metres."""
    h = length_cm / 100.0
    r = radius_cm / 100.0
    return pi * r * r * h


LOGGER_TIMEZONE = "America/Denver"  # semantic only, do NOT apply tzinfo
DEFAULT_TIMEZONE = ZoneInfo(os.getenv("DEFAULT_TIMEZONE", "America/Denver"))

# ---------------------------------------------------------------------
# Field geometry (source of truth)
# ---------------------------------------------------------------------


FIELD_GEOMETRY = {
    "S1": {"width_ft": 47.0, "length_ft": 370.0},
    "S2": {"width_ft": 47.0, "length_ft": 370.0},
    "S3": {"width_ft": 47.0, "length_ft": 370.0},
    "S4": {"width_ft": 47.0, "length_ft": 370.0},
}

# ---------------------------------------------------------------------
# Derived geometry (do NOT hardcode elsewhere)
# ---------------------------------------------------------------------


# --- Unit conversions ---

ACRE_TO_FT2: float = 43560.0  # square feet per acre
INCH_TO_FT: float = 1.0 / 12.0  # feet per inch
FT3_TO_GALLONS: float = 7.48052  # gallons per cubic foo

GALLONS_PER_ACRE_INCH = ACRE_TO_FT2 * INCH_TO_FT * FT3_TO_GALLONS

STRIP_AREA_FT2 = {
    k: v["width_ft"] * v["length_ft"]
    for k, v in FIELD_GEOMETRY.items()
}

STRIP_AREA_ACRES = {
    k: area_ft2 / ACRE_TO_FT2
    for k, area_ft2 in STRIP_AREA_FT2.items()
}

# Optional (very useful)
STRIP_GROUP_AREA_ACRES = {
    "S1_S2": STRIP_AREA_ACRES["S1"] + STRIP_AREA_ACRES["S2"],
    "S3_S4": STRIP_AREA_ACRES["S3"] + STRIP_AREA_ACRES["S4"],
}
