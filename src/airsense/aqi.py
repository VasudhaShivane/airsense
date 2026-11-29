"""AQI maths, written ONCE and used in two places:
  * pure-Python functions (used by the API and unit tests)
  * Spark Column expressions (used inside the streaming jobs, no slow UDFs)

Breakpoints: US EPA PM2.5 table (2024 revision). Formula (linear interpolation):
    AQI = (I_hi - I_lo) / (BP_hi - BP_lo) * (C - BP_lo) + I_lo
"""
from __future__ import annotations

import math

# (conc_low, conc_high, aqi_low, aqi_high)
PM25_BREAKPOINTS = [
    (0.0, 9.0, 0, 50),
    (9.1, 35.4, 51, 100),
    (35.5, 55.4, 101, 150),
    (55.5, 125.4, 151, 200),
    (125.5, 225.4, 201, 300),
    (225.5, 325.4, 301, 500),
]

CATEGORIES = [
    (50, "Good"),
    (100, "Moderate"),
    (150, "Unhealthy for Sensitive Groups"),
    (200, "Unhealthy"),
    (300, "Very Unhealthy"),
]
HAZARDOUS = "Hazardous"


def _truncate_1dp(c: float) -> float:
    # EPA says: truncate PM2.5 to 1 decimal place before using the table.
    return math.floor(round(c * 10, 4)) / 10


def pm25_to_aqi(pm25: float | None) -> int | None:
    if pm25 is None or pm25 < 0:
        return None
    c = _truncate_1dp(pm25)
    for blo, bhi, ilo, ihi in PM25_BREAKPOINTS:
        if blo <= c <= bhi:
            return int(round((ihi - ilo) / (bhi - blo) * (c - blo) + ilo))
    return 500  # beyond the scale


def aqi_category(aqi: int | None) -> str | None:
    if aqi is None:
        return None
    for upper, label in CATEGORIES:
        if aqi <= upper:
            return label
    return HAZARDOUS


def risk_score(aqi_pm25: float | None, no2: float | None, o3: float | None) -> float | None:
    """0-100 'how worried should a human be' score. Mostly PM2.5, a bit of NO2 and ozone."""
    if aqi_pm25 is None:
        return None
    pm_part = min(aqi_pm25 / 300.0, 1.0) * 100
    no2_part = min((no2 or 0.0) / 200.0, 1.0) * 100
    o3_part = min((o3 or 0.0) / 240.0, 1.0) * 100
    return round(0.70 * pm_part + 0.15 * no2_part + 0.15 * o3_part, 1)


def risk_level(score: float | None) -> str | None:
    if score is None:
        return None
    if score < 25:
        return "Low"
    if score < 50:
        return "Moderate"
    if score < 75:
        return "High"
    return "Severe"


# ----------------------------------------------------------------------------
# Spark (Column) versions - imported lazily so the API image does not need Spark
# ----------------------------------------------------------------------------
def pm25_to_aqi_col(col):
    from pyspark.sql import functions as F

    c = F.floor(F.round(col * 10, 4)) / 10
    expr = None
    for blo, bhi, ilo, ihi in PM25_BREAKPOINTS:
        val = F.round((ihi - ilo) / (bhi - blo) * (c - F.lit(blo)) + F.lit(ilo))
        cond = (c >= blo) & (c <= bhi)
        expr = F.when(cond, val) if expr is None else expr.when(cond, val)
    expr = expr.when(c > 325.4, F.lit(500)).otherwise(F.lit(None))
    return F.when(col.isNull() | (col < 0), F.lit(None)).otherwise(expr).cast("int")


def aqi_category_col(aqi):
    from pyspark.sql import functions as F

    expr = None
    for upper, label in CATEGORIES:
        expr = F.when(aqi <= upper, F.lit(label)) if expr is None else expr.when(aqi <= upper, F.lit(label))
    return F.when(aqi.isNull(), F.lit(None)).otherwise(expr.otherwise(F.lit(HAZARDOUS)))


def risk_score_col(aqi, no2, o3):
    from pyspark.sql import functions as F

    pm_part = F.least(aqi / 300.0, F.lit(1.0)) * 100
    no2_part = F.least(F.coalesce(no2, F.lit(0.0)) / 200.0, F.lit(1.0)) * 100
    o3_part = F.least(F.coalesce(o3, F.lit(0.0)) / 240.0, F.lit(1.0)) * 100
    return F.when(aqi.isNull(), F.lit(None)).otherwise(F.round(0.70 * pm_part + 0.15 * no2_part + 0.15 * o3_part, 1))


def risk_level_col(score):
    from pyspark.sql import functions as F

    return (
        F.when(score.isNull(), F.lit(None))
        .when(score < 25, "Low")
        .when(score < 50, "Moderate")
        .when(score < 75, "High")
        .otherwise("Severe")
    )
