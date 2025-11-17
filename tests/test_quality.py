from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from etl.src.quality import flag_numeric_bounds, summarize_quality_metrics


@pytest.fixture(scope="session")
def spark():
    spark = SparkSession.builder.master("local[1]").appName("off_tests").getOrCreate()
    yield spark
    spark.stop()


def test_numeric_bounds_detection(spark):
    schema = "code string, sugars_100g double, salt_100g double, completeness_score double"
    rows = [
        ("p1", 12.5, 1.0, 0.8),
        ("p2", 120.0, 0.5, 0.6),  # hors borne sucre
        ("p3", 10.0, 30.0, 0.7),  # hors borne sel
    ]
    df = spark.createDataFrame(rows, schema=schema)
    bounds = {
        "sugars_100g": {"min": 0, "max": 100},
        "salt_100g": {"min": 0, "max": 25},
    }

    flagged = flag_numeric_bounds(df, bounds).cache()
    metrics = summarize_quality_metrics(flagged)

    ordered = flagged.orderBy("code").collect()
    assert ordered[0].quality_status == "PASS"
    assert ordered[1].quality_status == "FAIL"
    assert ordered[1].quality_issue_count == 1
    assert "sugars_100g_bounds" in ordered[1].quality_issues_json
    assert ordered[2].quality_status == "FAIL"
    assert ordered[2].quality_issue_count == 1

    assert metrics["row_count"] == 3
    assert metrics["anomaly_count"] == 2
    assert metrics["completeness_mean"] == pytest.approx(0.7, rel=1e-3)
    assert metrics["issues_by_rule"]["sugars_100g_bounds"] == 1
    assert metrics["issues_by_rule"]["salt_100g_bounds"] == 1
    assert metrics["quality_status_breakdown"]["FAIL"] == 2

    flagged.unpersist()


def test_metrics_without_quality_columns(spark):
    rows = [("p1",), ("p2",)]
    df = spark.createDataFrame(rows, schema="code string")
    metrics = summarize_quality_metrics(df)

    assert metrics["row_count"] == 2
    assert metrics["anomaly_count"] == 0
    assert metrics["issues_by_rule"] == {}
    assert metrics["quality_status_breakdown"] == {}
