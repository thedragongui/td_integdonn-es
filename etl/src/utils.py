from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any, Dict, Optional

import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

LOGGER = logging.getLogger(__name__)


def load_config(path: str | Path) -> Dict[str, Any]:
    cfg_path = Path(path)
    with cfg_path.open("r", encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def init_spark(spark_cfg: Dict[str, Any]) -> SparkSession:
    builder = (
        SparkSession.builder.appName(spark_cfg.get("app_name", "off_etl"))
        .master(spark_cfg.get("master", "local[*]"))
    )
    for key, value in (spark_cfg.get("configs") or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(spark_cfg.get("log_level", "WARN"))
    return spark


def read_schema(schema_path: Optional[str]) -> Optional[StructType]:
    if not schema_path:
        return None
    path = Path(schema_path)
    if not path.exists():
        raise FileNotFoundError(f"Schema introuvable: {schema_path}")
    with path.open("r", encoding="utf-8") as handle:
        schema_json = json.load(handle)
    return StructType.fromJson(schema_json)


def resolve_mysql_options(mysql_cfg: Dict[str, Any]) -> Dict[str, Any]:
    password = mysql_cfg.get("password")
    if not password and mysql_cfg.get("password_env"):
        password = os.getenv(mysql_cfg["password_env"])
    if not password:
        raise ValueError("Missing MySQL password (config value or environment variable).")
    return {
        "url": mysql_cfg["url"],
        "user": mysql_cfg["user"],
        "password": password,
        "driver": mysql_cfg.get("driver", "com.mysql.cj.jdbc.Driver"),
        "batch_size": mysql_cfg.get("batch_size", 2000),
    }


def load_taxonomy_hierarchy(spark: SparkSession, taxonomy_path: str | Path | None) -> Optional[DataFrame]:
    if not taxonomy_path:
        return None
    path = Path(taxonomy_path)
    if not path.exists():
        raise FileNotFoundError(f"Taxonomy file not found: {taxonomy_path}")

    with path.open("r", encoding="utf-8") as handle:
        payload = json.load(handle)

    if not isinstance(payload, dict):
        LOGGER.warning("Unexpected taxonomy format in %s", taxonomy_path)
        return None

    rows = []
    for code, metadata in payload.items():
        if not isinstance(metadata, dict):
            continue
        name = None
        if isinstance(metadata.get("name"), dict):
            name = metadata["name"].get("fr") or metadata["name"].get("en")
        if not name:
            name = metadata.get("name_fr") or metadata.get("name") or metadata.get("label")
        if not name:
            name = code.split(":")[-1]

        parents = metadata.get("parents") or metadata.get("parent") or []
        if isinstance(parents, str):
            parents = [parents]
        parent_code = parents[0] if parents else None

        level = metadata.get("level")
        if level is None:
            level = 1 if not parents else len(parents) + 1

        rows.append(
            {
                "category_code": code,
                "category_name_fr": name,
                "parent_code": parent_code,
                "level": int(level),
            }
        )

    if not rows:
        return None
    return spark.createDataFrame(rows)


def read_parquet_if_exists(spark: SparkSession, path: str | Path | None) -> Optional[DataFrame]:
    if not path:
        return None
    try:
        return spark.read.parquet(str(path))
    except Exception as exc:  # pylint: disable=broad-except
        LOGGER.warning("Unable to read parquet dataset at %s: %s", path, exc)
        return None
