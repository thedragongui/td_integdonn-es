from __future__ import annotations

import argparse
import logging
from datetime import datetime
from typing import Dict

from pyspark.sql import DataFrame

from etl.src.quality import export_metrics, flag_numeric_bounds, summarize_quality_metrics
from etl.src.transformations import (
    build_dimension_candidates,
    build_fact_table,
    build_product_category_bridge,
    compute_completeness_score,
    deduplicate_products,
    enrich_fields,
    merge_dim_product_history,
    normalize_units,
    select_core_fields,
)
from etl.src.utils import (
    init_spark,
    load_config,
    load_taxonomy_hierarchy,
    read_parquet_if_exists,
    read_schema,
    resolve_mysql_options,
)

LOGGER = logging.getLogger("off_etl")


def persist_stage(df: DataFrame, output_path: str | None, label: str) -> None:
    if not output_path:
        return
    try:
        LOGGER.info("Persisting %s layer to %s", label, output_path)
        df.write.mode("overwrite").parquet(output_path)
    except Exception as exc:  # pylint: disable=broad-except
        LOGGER.warning("Unable to persist %s layer (%s): %s", label, output_path, exc)


def run(config_path: str) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config(config_path)
    spark = init_spark(cfg["spark"])

    storage_cfg = cfg.get("storage", {})
    bronze_path = storage_cfg.get("bronze_path")
    silver_path = storage_cfg.get("silver_path")
    product_history_path = storage_cfg.get("product_history_path")

    try:
        schema = read_schema(cfg["input"].get("schema_path"))
        reader = spark.read.format(cfg["input"].get("format", "json"))
        if schema is not None:
            reader = reader.schema(schema)

        bronze_df = reader.load(cfg["input"]["dataset_path"])
        bronze_rows = bronze_df.count()
        LOGGER.info("Bronze rows: %s", bronze_rows)
        persist_stage(bronze_df, bronze_path, "bronze")

        curated = select_core_fields(bronze_df, cfg["input"]["columns"])
        curated = enrich_fields(curated, cfg["input"].get("language_priority", ["fr", "en"]))
        curated = normalize_units(curated)
        curated = deduplicate_products(curated)
        curated = compute_completeness_score(
            curated,
            cfg["quality"].get("required_fields", []),
            cfg["quality"].get("required_nutrients", []),
            weights=cfg["quality"].get("completeness_weights", {}),
        )
        qualified = flag_numeric_bounds(curated, cfg["quality"].get("numeric_bounds", {}))
        qualified.cache()
        silver_rows = qualified.count()
        LOGGER.info("Silver rows (post quality checks): %s", silver_rows)
        persist_stage(qualified, silver_path, "silver")

        taxonomy_df = None
        taxonomy_path = cfg["input"].get("taxonomy_path")
        if taxonomy_path:
            try:
                taxonomy_df = load_taxonomy_hierarchy(spark, taxonomy_path)
                if taxonomy_df is not None:
                    LOGGER.info("Loaded taxonomy with %s categories", taxonomy_df.count())
            except FileNotFoundError as exc:
                LOGGER.warning("Taxonomy not loaded: %s", exc)

        dims, product_stage, product_category_stage = build_dimension_candidates(qualified, taxonomy_df)

        history_df = read_parquet_if_exists(spark, product_history_path)
        dim_product, scd_stats = merge_dim_product_history(product_stage, history_df)
        dims["dim_product"] = dim_product

        if product_history_path:
            try:
                dim_product.write.mode("overwrite").parquet(product_history_path)
                LOGGER.info("Product SCD2 history persisted to %s", product_history_path)
            except Exception as exc:  # pylint: disable=broad-except
                LOGGER.warning("Unable to persist product history to %s: %s", product_history_path, exc)

        bridge_product_category = build_product_category_bridge(
            product_category_stage,
            dim_product,
            dims["dim_category"],
        )
        dims["bridge_product_category"] = bridge_product_category

        fact_df = build_fact_table(qualified, dim_product, dims["dim_time"])
        fact_rows = fact_df.count()
        LOGGER.info("Fact rows ready to load: %s", fact_rows)

        dim_counts = {name: df.count() for name, df in dims.items()}

        metrics = summarize_quality_metrics(qualified)
        metrics.update(
            {
                "environment": cfg.get("environment"),
                "dataset_path": cfg["input"]["dataset_path"],
                "bronze_rows": bronze_rows,
                "silver_rows": silver_rows,
                "fact_rows": fact_rows,
                "dim_counts": dim_counts,
                "scd2_stats": scd_stats,
                "run_ts": datetime.utcnow().isoformat(),
            }
        )
        export_metrics(metrics, cfg["output"]["metrics_path"])
        LOGGER.info("Metrics exported to %s", cfg["output"]["metrics_path"])

        mysql_opts = resolve_mysql_options(cfg["output"]["mysql"])
        dimension_mode = cfg["output"].get("dimension_mode", "overwrite")
        fact_mode = cfg["output"].get("fact_mode", "append")
        bridge_mode = cfg["output"].get("bridge_mode", "overwrite")

        for table_name in ["dim_brand", "dim_category", "dim_country", "dim_time", "dim_product"]:
            LOGGER.info("Writing dimension %s (mode=%s)", table_name, dimension_mode)
            write_jdbc(dims[table_name], table_name, mysql_opts, mode=dimension_mode)

        LOGGER.info("Writing product/category bridge (mode=%s)", bridge_mode)
        write_jdbc(dims["bridge_product_category"], "bridge_product_category", mysql_opts, mode=bridge_mode)

        LOGGER.info("Writing fact table (mode=%s)", fact_mode)
        write_jdbc(fact_df, "fact_nutrition_snapshot", mysql_opts, mode=fact_mode)

        qualified.unpersist()
    finally:
        spark.stop()


def write_jdbc(df: DataFrame, table: str, options: Dict[str, str], mode: str = "append") -> None:
    (
        df.write.mode(mode)
        .format("jdbc")
        .option("url", options["url"])
        .option("user", options["user"])
        .option("password", options["password"])
        .option("driver", options["driver"])
        .option("batchsize", options["batch_size"])
        .option("truncate", "true" if mode == "overwrite" else "false")
        .option("dbtable", table)
        .save()
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Pipeline OpenFoodFacts -> MySQL")
    parser.add_argument("--config", required=True, help="Chemin du fichier YAML de configuration")
    args = parser.parse_args()
    run(args.config)
