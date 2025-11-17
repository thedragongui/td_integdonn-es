from __future__ import annotations

from typing import Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

PRODUCT_DIM_COLUMNS = [
    "product_sk",
    "code",
    "product_name",
    "brand_sk",
    "primary_category_sk",
    "primary_country_sk",
    "countries_multi",
    "nutriscore_grade",
    "nova_group",
    "ecoscore_grade",
    "effective_from",
    "effective_to",
    "is_current",
    "product_hash",
]

PRODUCT_HASH_FIELDS = [
    "product_name",
    "brand_sk",
    "primary_category_sk",
    "primary_country_sk",
    "countries_multi",
    "nutriscore_grade",
    "nova_group",
    "ecoscore_grade",
]


def select_core_fields(df: DataFrame, columns: List[str]) -> DataFrame:
    available = [col for col in columns if col in df.columns]
    return df.select(*available)


def enrich_fields(df: DataFrame, lang_priority: List[str]) -> DataFrame:
    category_tags = F.split(F.coalesce(F.col("categories_tags"), F.lit("")), ",")
    country_tags = F.split(F.coalesce(F.col("countries_tags"), F.lit("")), ",")
    brand_tokens = F.split(F.coalesce(F.col("brands"), F.lit("")), ",")

    categories_clean = F.transform(
        category_tags,
        lambda tag: F.trim(F.regexp_replace(tag, "^[a-z]{2}:", "")),
    )
    countries_clean = F.transform(
        country_tags,
        lambda tag: F.trim(F.regexp_replace(tag, "^[a-z]{2}:", "")),
    )

    name_candidates = [
        F.col(f"product_name_{lang}") for lang in lang_priority if f"product_name_{lang}" in df.columns
    ]
    name_candidates.append(F.col("product_name"))

    return (
        df.withColumn("categories_array", categories_clean)
        .withColumn("countries_array", countries_clean)
        .withColumn("primary_category", F.element_at(categories_clean, 1))
        .withColumn("secondary_category", F.element_at(categories_clean, 2))
        .withColumn("primary_country", F.element_at(countries_clean, 1))
        .withColumn("countries_multi", F.to_json(countries_clean))
        .withColumn("brand_name", F.trim(F.element_at(brand_tokens, 1)))
        .withColumn("product_name_localized", F.trim(F.coalesce(*name_candidates)))
        .withColumn("last_modified_ts", F.to_timestamp(F.from_unixtime(F.col("last_modified_t"))))
        .withColumn("business_date", F.to_date(F.col("last_modified_ts")))
    )


def normalize_units(df: DataFrame) -> DataFrame:
    energy_kcal = F.col("nutriments.`energy-kcal_100g`")
    energy_kj = F.col("nutriments.energy_100g")
    sodium = F.col("nutriments.sodium_100g")

    return (
        df.withColumn("energy_kcal_100g", F.coalesce(energy_kcal, energy_kj / F.lit(4.184)))
        .withColumn("fat_100g", F.col("nutriments.fat_100g"))
        .withColumn("saturated_fat_100g", F.col("nutriments.`saturated-fat_100g`"))
        .withColumn("sugars_100g", F.col("nutriments.sugars_100g"))
        .withColumn("salt_100g", F.coalesce(F.col("nutriments.salt_100g"), sodium * F.lit(2.5)))
        .withColumn("proteins_100g", F.col("nutriments.proteins_100g"))
        .withColumn("fiber_100g", F.col("nutriments.fiber_100g"))
        .withColumn("sodium_100g", sodium)
    )


def deduplicate_products(df: DataFrame) -> DataFrame:
    window = Window.partitionBy("code").orderBy(F.col("last_modified_ts").desc())
    return (
        df.withColumn("row_num", F.row_number().over(window))
        .where(F.col("row_num") == 1)
        .drop("row_num")
    )


def compute_completeness_score(
    df: DataFrame,
    required_fields: List[str],
    required_nutrients: List[str],
    weights: Optional[Dict[str, float]] = None,
) -> DataFrame:
    weights = weights or {}
    checks = [column for column in required_fields + required_nutrients if column in df.columns]
    if not checks:
        return df.withColumn("completeness_score", F.lit(1.0))

    contributions = []
    total_weight = 0.0
    for column in checks:
        weight = float(weights.get(column, 1.0))
        total_weight += weight
        contributions.append(
            F.when(F.col(column).isNotNull() & (F.col(column) != ""), F.lit(weight)).otherwise(F.lit(0.0))
        )

    denominator = total_weight if total_weight > 0 else len(checks)
    score = sum(contributions) / F.lit(denominator)
    return df.withColumn("completeness_score", F.round(score, 4))


def build_dimension_candidates(
    df: DataFrame,
    taxonomy_df: Optional[DataFrame] = None,
) -> Tuple[Dict[str, DataFrame], DataFrame, DataFrame]:
    dims: Dict[str, DataFrame] = {}
    brand_w = Window.orderBy(F.col("brand_name"))
    country_w = Window.orderBy(F.col("country_code"))
    time_w = Window.orderBy(F.col("business_date"))

    dim_brand = (
        df.select("brand_name")
        .where(F.col("brand_name").isNotNull() & (F.length("brand_name") > 0))
        .distinct()
        .withColumn("brand_sk", F.row_number().over(brand_w))
        .select("brand_sk", "brand_name")
    )

    dim_country = (
        df.select(F.col("primary_country").alias("country_code"))
        .where(F.col("country_code").isNotNull() & (F.length("country_code") > 0))
        .distinct()
        .withColumn("country_sk", F.row_number().over(country_w))
        .select("country_sk", "country_code", F.col("country_code").alias("country_name_fr"))
    )

    dim_time = (
        df.select(F.col("business_date"))
        .where(F.col("business_date").isNotNull())
        .distinct()
        .withColumn("time_sk", F.row_number().over(time_w))
        .select(
            "time_sk",
            F.col("business_date").alias("date"),
            F.year("business_date").alias("year"),
            F.month("business_date").alias("month"),
            F.dayofmonth("business_date").alias("day"),
            F.weekofyear("business_date").alias("week"),
            F.date_format("business_date", "YYYY-'W'ww").alias("iso_week"),
        )
    )

    category_w = Window.orderBy(F.col("category_code"))
    if taxonomy_df is not None and all(col in taxonomy_df.columns for col in ["category_code", "category_name_fr"]):
        category_codes = (
            df.select(F.col("primary_category").alias("category_code"))
            .where(F.col("category_code").isNotNull() & (F.length("category_code") > 0))
            .distinct()
        )
        taxonomy_filtered = (
            taxonomy_df.select(
                "category_code",
                "category_name_fr",
                F.col("parent_code").alias("parent_category_code"),
                "level",
            )
            .join(category_codes, on="category_code", how="inner")
            .dropDuplicates(["category_code"])
        )
        dim_category_base = taxonomy_filtered.withColumn("category_sk", F.row_number().over(category_w))
        parent_lookup = dim_category_base.select(
            F.col("category_code").alias("parent_code_lookup"),
            F.col("category_sk").alias("parent_category_sk"),
        )
        dim_category = (
            dim_category_base.alias("child")
            .join(
                parent_lookup,
                F.col("child.parent_category_code") == F.col("parent_code_lookup"),
                how="left",
            )
            .select(
                F.col("child.category_sk"),
                F.col("child.category_code"),
                F.col("child.category_name_fr"),
                F.coalesce(F.col("child.level"), F.lit(1)).alias("level"),
                F.col("parent_category_sk"),
            )
        )
    else:
        dim_category = (
            df.select(
                F.col("primary_category").alias("category_code"),
                F.col("primary_category").alias("category_name_fr"),
            )
            .where(F.col("category_code").isNotNull() & (F.length("category_code") > 0))
            .distinct()
            .withColumn("category_sk", F.row_number().over(category_w))
            .select(
                "category_sk",
                "category_code",
                "category_name_fr",
                F.lit(1).alias("level"),
                F.lit(None).cast("int").alias("parent_category_sk"),
            )
        )

    dims["dim_brand"] = dim_brand
    dims["dim_country"] = dim_country
    dims["dim_time"] = dim_time
    dims["dim_category"] = dim_category

    brand_dim = dim_brand.alias("dim_brand")
    category_dim = dim_category.alias("dim_category")
    country_dim = dim_country.alias("dim_country")

    product_stage = (
        df.alias("src")
        .join(brand_dim, F.col("src.brand_name") == F.col("dim_brand.brand_name"), "left")
        .join(category_dim, F.col("src.primary_category") == F.col("dim_category.category_code"), "left")
        .join(country_dim, F.col("src.primary_country") == F.col("dim_country.country_code"), "left")
        .select(
            F.col("src.code"),
            F.col("src.product_name_localized").alias("product_name"),
            F.col("dim_brand.brand_sk"),
            F.col("dim_category.category_sk").alias("primary_category_sk"),
            F.col("dim_country.country_sk").alias("primary_country_sk"),
            F.col("src.countries_multi"),
            F.col("src.nutriscore_grade"),
            F.col("src.nova_group"),
            F.col("src.ecoscore_grade"),
            F.col("src.business_date").alias("effective_from"),
        )
        .withColumn("effective_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(1))
    )
    product_stage = product_stage.withColumn("product_hash", _product_hash_expression())

    product_category_stage = (
        df.select(
            "code",
            F.posexplode_outer("categories_array").alias("category_rank", "category_raw"),
        )
        .withColumn("category_code", F.trim(F.regexp_replace(F.col("category_raw"), "^[a-z]{2}:", "")))
        .drop("category_raw")
        .where(F.col("category_code").isNotNull() & (F.length("category_code") > 0))
    )

    return dims, product_stage, product_category_stage


def _product_hash_expression(prefix: Optional[str] = None) -> F.Column:
    values = []
    for column in PRODUCT_HASH_FIELDS:
        reference = F.col(f"{prefix}.{column}") if prefix else F.col(column)
        needs_cast = column.endswith("_sk") or column == "nova_group"
        if needs_cast:
            reference = reference.cast("string")
        values.append(F.coalesce(reference, F.lit("")))
    return F.sha2(F.concat_ws("||", *values), 256)


def merge_dim_product_history(
    staged_df: DataFrame,
    history_df: Optional[DataFrame],
) -> Tuple[DataFrame, Dict[str, int]]:
    staged = staged_df.select(
        "code",
        "product_name",
        "brand_sk",
        "primary_category_sk",
        "primary_country_sk",
        "countries_multi",
        "nutriscore_grade",
        "nova_group",
        "ecoscore_grade",
        "effective_from",
        "effective_to",
        "is_current",
        "product_hash",
    ).dropDuplicates(["code", "product_hash"])

    if history_df is None or history_df.rdd.isEmpty():
        window = Window.orderBy("code", "effective_from")
        dim_product = (
            staged.withColumn("product_sk", F.row_number().over(window))
            .select(*PRODUCT_DIM_COLUMNS)
        )
        inserted = dim_product.count()
        return dim_product, {"inserted_rows": inserted, "updated_rows": 0, "closed_rows": 0}

    history = history_df
    if "product_hash" not in history.columns:
        history = history.withColumn("product_hash", _product_hash_expression())

    current_hist = history.where(F.col("is_current") == 1)
    past_hist = history.where(F.col("is_current") == 0)

    join_condition = staged.alias("stage").join(
        current_hist.alias("hist"), on="code", how="left"
    )

    unchanged_rows = (
        join_condition.where(
            F.col("hist.product_sk").isNotNull()
            & (F.col("stage.product_hash") == F.col("hist.product_hash"))
        ).select("hist.*")
    )

    changed_rows = join_condition.where(
        F.col("hist.product_sk").isNotNull()
        & (F.col("stage.product_hash") != F.col("hist.product_hash"))
    )
    new_rows = join_condition.where(F.col("hist.product_sk").isNull())

    closed_rows = (
        changed_rows.select("hist.*", F.col("stage.effective_from").alias("incoming_effective_from"))
        .withColumn("effective_to", F.date_sub("incoming_effective_from", 1))
        .drop("incoming_effective_from")
        .withColumn("is_current", F.lit(0))
    )

    stage_updates = changed_rows.select("stage.*").unionByName(new_rows.select("stage.*"))

    max_sk = history.agg(F.max("product_sk")).collect()[0][0] or 0
    window_new = Window.orderBy("code", "effective_from", "product_hash")
    staged_new_versions = (
        stage_updates.withColumn("row_id", F.row_number().over(window_new))
        .withColumn("product_sk", F.col("row_id") + F.lit(max_sk))
        .drop("row_id")
    ).select(*PRODUCT_DIM_COLUMNS)

    stage_codes = staged.select("code").distinct()
    retained_current = current_hist.join(stage_codes, on="code", how="left_anti")

    new_versions_cached = staged_new_versions.cache()
    closed_cached = closed_rows.select(*PRODUCT_DIM_COLUMNS).cache()

    final_dim = (
        past_hist.select(*PRODUCT_DIM_COLUMNS)
        .unionByName(retained_current.select(*PRODUCT_DIM_COLUMNS))
        .unionByName(unchanged_rows.select(*PRODUCT_DIM_COLUMNS))
        .unionByName(closed_cached)
        .unionByName(new_versions_cached)
    )

    stats = {
        "inserted_rows": new_versions_cached.count(),
        "updated_rows": changed_rows.count(),
        "closed_rows": closed_cached.count(),
    }

    new_versions_cached.unpersist()
    closed_cached.unpersist()

    return final_dim, stats


def build_product_category_bridge(
    stage_df: DataFrame,
    dim_product: DataFrame,
    dim_category: DataFrame,
) -> DataFrame:
    product_lookup = (
        dim_product.where(F.col("is_current") == 1).select("code", "product_sk")
    )
    category_lookup = dim_category.select("category_code", "category_sk")

    return (
        stage_df.join(product_lookup, on="code", how="inner")
        .join(category_lookup, on="category_code", how="inner")
        .select(
            "product_sk",
            "category_sk",
            F.col("category_rank").cast("int").alias("category_rank"),
        )
        .dropDuplicates(["product_sk", "category_sk"])
    )


def build_fact_table(df: DataFrame, dim_product: DataFrame, dim_time: DataFrame) -> DataFrame:
    product_lookup = (
        dim_product.where(F.col("is_current") == 1).select("code", "product_sk")
    )
    time_lookup = dim_time.select("time_sk", F.col("date").alias("business_date"))

    return (
        df.join(product_lookup, on="code", how="inner")
        .join(time_lookup, on="business_date", how="left")
        .select(
            "product_sk",
            "time_sk",
            "energy_kcal_100g",
            "fat_100g",
            "saturated_fat_100g",
            "sugars_100g",
            "salt_100g",
            "proteins_100g",
            "fiber_100g",
            "sodium_100g",
            "nutriscore_grade",
            "nova_group",
            "ecoscore_grade",
            "completeness_score",
            "quality_status",
            "quality_issue_count",
            "quality_issues_json",
        )
        .withColumn("ingestion_ts", F.current_timestamp())
    )
