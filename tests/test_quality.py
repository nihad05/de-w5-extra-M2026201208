from datetime import date

import numpy as np
import pandas as pd
import pytest

from src.extract import Window
from src.quality import CRITICAL, MEASUREMENTS, WARNING, run_checks

DAY = date(2026, 11, 3)
WINDOW = Window(DAY, DAY)


def good_day(city: str = "mingachevir") -> pd.DataFrame:
    ts = pd.date_range(f"{DAY} 00:00", periods=24, freq="h")
    df = pd.DataFrame({"city": city, "ts": ts, "day": ts.date})
    values = {
        "temperature_2m": 12.0, "relative_humidity_2m": 70.0, "precipitation": 0.0, "wind_speed_10m": 8.0,
        "pm2_5": 14.0, "pm10": 20.0, "nitrogen_dioxide": 9.0, "ozone": 60.0,
    }
    for column in MEASUREMENTS:
        df[column] = values[column]
    return df


def results_by_name(results):
    return {r.name: r for r in results}


def test_clean_day_passes_every_check():
    clean, quarantined, results = run_checks(good_day(), WINDOW)
    assert len(clean) == 24
    assert quarantined.empty
    assert all(r.passed for r in results)


def test_missing_column_fails_schema_and_stops():
    clean, quarantined, results = run_checks(good_day().drop(columns=["pm10"]), WINDOW)
    assert [r.name for r in results] == ["schema"]
    assert results[0].severity == CRITICAL and not results[0].passed
    assert clean.empty and quarantined.empty


def test_duplicate_hour_fails_unique_check():
    df = good_day()
    df = pd.concat([df, df.iloc[[5]]], ignore_index=True)
    result = results_by_name(run_checks(df, WINDOW)[2])["unique_city_ts"]
    assert result.severity == CRITICAL
    assert result.failed_rows == 2


def test_missing_hours_fail_completeness():
    df = good_day().drop(index=[0, 1, 2])
    result = results_by_name(run_checks(df, WINDOW)[2])["completeness_24h"]
    assert result.severity == CRITICAL
    assert result.failed_rows == 3
    assert "21h" in result.detail


def test_null_measurement_goes_to_quarantine():
    df = good_day()
    df.loc[4, "pm2_5"] = np.nan
    clean, quarantined, results = run_checks(df, WINDOW)
    assert len(clean) == 23
    assert quarantined["dq_reason"].tolist() == ["measurement_not_null"]
    assert results_by_name(results)["measurement_not_null"].severity == WARNING


@pytest.mark.parametrize(
    ("column", "value"),
    [("temperature_2m", 75.0), ("relative_humidity_2m", 130.0), ("pm2_5", -1.0), ("precipitation", -0.5)],
)
def test_physically_impossible_values_go_to_quarantine(column, value):
    df = good_day()
    df.loc[7, column] = value
    clean, quarantined, _ = run_checks(df, WINDOW)
    assert len(clean) == 23
    assert "valid_range" in quarantined.iloc[0]["dq_reason"]


def test_pm25_above_pm10_is_inconsistent():
    df = good_day()
    df.loc[10, ["pm2_5", "pm10"]] = [40.0, 30.0]
    _, quarantined, results = run_checks(df, WINDOW)
    assert quarantined.iloc[0]["dq_reason"] == "pm25_le_pm10"
    assert results_by_name(results)["pm25_le_pm10"].failed_rows == 1


def test_row_with_several_problems_lists_every_reason():
    df = good_day()
    df.loc[3, ["pm2_5", "pm10", "temperature_2m"]] = [50.0, 20.0, 99.0]
    _, quarantined, _ = run_checks(df, WINDOW)
    assert quarantined.iloc[0]["dq_reason"] == "valid_range;pm25_le_pm10"
