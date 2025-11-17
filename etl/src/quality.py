from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict

from pyspark.sql import DataFrame, functions as F


def _build_bounds_condition(column: str, limits: Dict[str, float]):
    clauses = []
    if "min" in limits:
        clauses.append(F.col(column) < F.lit(limits["min"]))
    if "max" in limits:
        clauses.append(F.col(column) > F.lit(limits["max"]))
    if not clauses:
        return None
    predicate = clauses[0]
    for clause in clauses[1:]:
        predicate = predicate | clause
    return predicate


def flag_numeric_bounds(df: DataFrame, bounds: Dict[str, Dict[str, float]]) -> DataFrame:
    issue_expressions = []
    for column, limits in bounds.items():
        if column not in df.columns:
            continue
        predicate = _build_bounds_condition(column, limits)
        if predicate is None:
            continue
        issue_name = f"{column}_bounds"
        issue_expressions.append(F.when(predicate, F.lit(issue_name)))

    null_safe_candidates = [F.lit(None).cast("string")] + issue_expressions
    issues_column = F.filter(F.array(*null_safe_candidates), lambda value: value.isNotNull())

    qualified = (
        df.withColumn("quality_issues", issues_column)
        .withColumn("quality_issue_count", F.size("quality_issues"))
        .withColumn(
            "quality_status",
            F.when(F.col("quality_issue_count") == 0, F.lit("PASS")).otherwise(F.lit("FAIL")),
        )
        .withColumn("quality_issues_json", F.coalesce(F.to_json("quality_issues"), F.lit("[]")))
    )
    return qualified


def summarize_quality_metrics(df: DataFrame) -> Dict[str, Any]:
    agg_expressions = [F.count("*").alias("row_count")]

    if "quality_issue_count" in df.columns:
        agg_expressions.extend(
            [
                F.sum(F.when(F.col("quality_issue_count") > 0, 1).otherwise(0)).alias("anomaly_count"),
                F.sum(F.col("quality_issue_count")).alias("issue_total"),
            ]
        )
    if "completeness_score" in df.columns:
        agg_expressions.extend(
            [
                F.round(F.avg("completeness_score"), 4).alias("completeness_mean"),
                F.round(F.expr("percentile_approx(completeness_score, 0.5, 1000)"), 4).alias("completeness_p50"),
                F.round(F.expr("percentile_approx(completeness_score, 0.9, 1000)"), 4).alias("completeness_p90"),
            ]
        )
    if "primary_category" in df.columns:
        agg_expressions.append(
            F.sum(
                F.when(
                    F.col("primary_category").isNull() | (F.length("primary_category") == 0),
                    1,
                ).otherwise(0)
            ).alias("missing_category")
        )
    if "brand_name" in df.columns:
        agg_expressions.append(
            F.sum(F.when(F.col("brand_name").isNull() | (F.length("brand_name") == 0), 1).otherwise(0)).alias(
                "missing_brand"
            )
        )

    aggregated = df.agg(*agg_expressions).collect()[0].asDict()
    metrics = {
        "row_count": aggregated.get("row_count", 0),
        "anomaly_count": aggregated.get("anomaly_count", 0),
        "issue_total": aggregated.get("issue_total", 0),
        "completeness_mean": aggregated.get("completeness_mean"),
        "completeness_p50": aggregated.get("completeness_p50"),
        "completeness_p90": aggregated.get("completeness_p90"),
        "missing_category": aggregated.get("missing_category", 0),
        "missing_brand": aggregated.get("missing_brand", 0),
    }

    if "quality_issues" in df.columns:
        issue_rows = (
            df.select(F.explode_outer("quality_issues").alias("rule"))
            .groupBy("rule")
            .count()
            .where(F.col("rule").isNotNull())
            .orderBy(F.desc("count"))
            .collect()
        )
        metrics["issues_by_rule"] = {row["rule"]: row["count"] for row in issue_rows}
    else:
        metrics["issues_by_rule"] = {}

    if "quality_status" in df.columns:
        status_rows = df.groupBy("quality_status").count().collect()
        metrics["quality_status_breakdown"] = {row["quality_status"]: row["count"] for row in status_rows}
    else:
        metrics["quality_status_breakdown"] = {}

    return metrics


def export_metrics(metrics: Dict[str, Any], output_path: str | Path) -> None:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(metrics, handle, indent=2, ensure_ascii=False)
