CREATE TABLE IF NOT EXISTS dim_time (
    time_sk INT AUTO_INCREMENT PRIMARY KEY,
    date DATE NOT NULL UNIQUE,
    year SMALLINT NOT NULL,
    month TINYINT NOT NULL,
    day TINYINT NOT NULL,
    week TINYINT NOT NULL,
    iso_week VARCHAR(7) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_brand (
    brand_sk INT AUTO_INCREMENT PRIMARY KEY,
    brand_name VARCHAR(255) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_category (
    category_sk INT AUTO_INCREMENT PRIMARY KEY,
    category_code VARCHAR(255) NOT NULL UNIQUE,
    category_name_fr VARCHAR(255) NOT NULL,
    level TINYINT NOT NULL DEFAULT 1,
    parent_category_sk INT NULL,
    CONSTRAINT fk_category_parent FOREIGN KEY (parent_category_sk) REFERENCES dim_category(category_sk)
);

CREATE TABLE IF NOT EXISTS dim_country (
    country_sk INT AUTO_INCREMENT PRIMARY KEY,
    country_code VARCHAR(10) NOT NULL UNIQUE,
    country_name_fr VARCHAR(255) NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_sk BIGINT AUTO_INCREMENT PRIMARY KEY,
    code VARCHAR(32) NOT NULL UNIQUE,
    product_name VARCHAR(512) NOT NULL,
    brand_sk INT,
    primary_category_sk INT,
    primary_country_sk INT,
    countries_multi JSON,
    nutriscore_grade CHAR(1),
    nova_group TINYINT,
    ecoscore_grade CHAR(1),
    effective_from DATE NOT NULL,
    effective_to DATE,
    is_current TINYINT NOT NULL DEFAULT 1,
    product_hash CHAR(64) NOT NULL,
    CONSTRAINT fk_product_brand FOREIGN KEY (brand_sk) REFERENCES dim_brand(brand_sk),
    CONSTRAINT fk_product_category FOREIGN KEY (primary_category_sk) REFERENCES dim_category(category_sk),
    CONSTRAINT fk_product_country FOREIGN KEY (primary_country_sk) REFERENCES dim_country(country_sk)
);

CREATE TABLE IF NOT EXISTS bridge_product_category (
    product_sk BIGINT NOT NULL,
    category_sk INT NOT NULL,
    category_rank TINYINT,
    PRIMARY KEY (product_sk, category_sk),
    CONSTRAINT fk_bridge_product FOREIGN KEY (product_sk) REFERENCES dim_product(product_sk),
    CONSTRAINT fk_bridge_category FOREIGN KEY (category_sk) REFERENCES dim_category(category_sk)
);

CREATE TABLE IF NOT EXISTS fact_nutrition_snapshot (
    fact_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    product_sk BIGINT NOT NULL,
    time_sk INT NOT NULL,
    energy_kcal_100g DECIMAL(8,2),
    fat_100g DECIMAL(6,3),
    saturated_fat_100g DECIMAL(6,3),
    sugars_100g DECIMAL(6,3),
    salt_100g DECIMAL(6,3),
    proteins_100g DECIMAL(6,3),
    fiber_100g DECIMAL(6,3),
    sodium_100g DECIMAL(6,3),
    nutriscore_grade CHAR(1),
    nova_group TINYINT,
    ecoscore_grade CHAR(1),
    completeness_score DECIMAL(5,2),
    quality_status CHAR(4),
    quality_issue_count INT,
    quality_issues_json JSON,
    ingestion_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_fact_product FOREIGN KEY (product_sk) REFERENCES dim_product(product_sk),
    CONSTRAINT fk_fact_time FOREIGN KEY (time_sk) REFERENCES dim_time(time_sk)
);

CREATE TABLE IF NOT EXISTS etl_run_metrics (
    run_id BIGINT AUTO_INCREMENT PRIMARY KEY,
    run_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    environment VARCHAR(32),
    dataset_path VARCHAR(512),
    bronze_rows BIGINT,
    silver_rows BIGINT,
    fact_rows BIGINT,
    anomaly_count BIGINT,
    completeness_mean DECIMAL(5,4),
    metrics_payload JSON
);
