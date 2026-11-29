import pytest

from airsense.aqi import aqi_category, pm25_to_aqi, risk_level, risk_score


@pytest.mark.parametrize("pm25,expected", [
    (0, 0), (9.0, 50), (9.1, 51), (35.4, 100), (35.5, 101), (55.5, 151), (125.5, 201), (225.5, 301), (900, 500),
])
def test_pm25_to_aqi_breakpoints(pm25, expected):
    assert pm25_to_aqi(pm25) == expected


def test_negative_or_none_gives_none():
    assert pm25_to_aqi(-1) is None
    assert pm25_to_aqi(None) is None


@pytest.mark.parametrize("aqi,label", [
    (0, "Good"), (50, "Good"), (51, "Moderate"), (101, "Unhealthy for Sensitive Groups"),
    (151, "Unhealthy"), (201, "Very Unhealthy"), (301, "Hazardous"),
])
def test_category(aqi, label):
    assert aqi_category(aqi) == label


def test_risk_score_is_bounded_and_ordered():
    low = risk_score(20, 10, 10)
    high = risk_score(300, 200, 240)
    assert 0 <= low < high <= 100
    assert risk_level(high) == "Severe" and risk_level(low) == "Low"
