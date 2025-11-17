# Dictionnaire de donnees

## Dimensions

### dim_time
| Colonne | Type | Description |
| --- | --- | --- |
| `time_sk` (PK) | INT | Cle substitut. |
| `date` | DATE | Jour reference (`business_date`). |
| `year` | SMALLINT | Annee civile. |
| `month` | TINYINT | Mois (1-12). |
| `day` | TINYINT | Jour du mois. |
| `week` | TINYINT | Numero ISO de semaine. |
| `iso_week` | VARCHAR(7) | Format `YYYY-Www`. |

### dim_brand
| Colonne | Type | Description |
| --- | --- | --- |
| `brand_sk` (PK) | INT | Cle substitut. |
| `brand_name` | VARCHAR(255) | Nom normalise (trim, premier token OFF). |

### dim_category
| Colonne | Type | Description |
| --- | --- | --- |
| `category_sk` (PK) | INT | Cle substitut categorie. |
| `category_code` | VARCHAR(255) | Code OFF (`fr:boissons`). |
| `category_name_fr` | VARCHAR(255) | Libelle francais deduit de la taxonomy. |
| `level` | TINYINT | Niveau dans la hierarchie OFF. |
| `parent_category_sk` | INT NULL | Reference vers la categorie parente. |

### dim_country
| Colonne | Type | Description |
| --- | --- | --- |
| `country_sk` (PK) | INT | Cle substitut pays. |
| `country_code` | VARCHAR(10) | Code OFF (`fr`). |
| `country_name_fr` | VARCHAR(255) | Libelle. |

### dim_product (SCD2)
| Colonne | Type | Description |
| --- | --- | --- |
| `product_sk` (PK) | BIGINT | Cle substitut par version. |
| `code` | VARCHAR(32) UNIQUE | Code-barres EAN/UPC. |
| `product_name` | VARCHAR(512) | Nom priorisant FR > EN > fallback. |
| `brand_sk` | INT FK | Vers `dim_brand`. |
| `primary_category_sk` | INT FK | Vers `dim_category`. |
| `primary_country_sk` | INT FK | Vers `dim_country`. |
| `countries_multi` | JSON | Liste complete des pays. |
| `nutriscore_grade` | CHAR(1) | Score OFF. |
| `nova_group` | TINYINT | Score NOVA. |
| `ecoscore_grade` | CHAR(1) | Score Eco. |
| `effective_from` | DATE | Debut de validite (date business). |
| `effective_to` | DATE NULL | Fin de validite. |
| `is_current` | TINYINT | 1 si version active. |
| `product_hash` | CHAR(64) | Hash 256 des attributs suivis, sert a detecter les changements. |

### bridge_product_category
| Colonne | Type | Description |
| --- | --- | --- |
| `product_sk` (PK1) | BIGINT FK | Produit (version courante). |
| `category_sk` (PK2) | INT FK | Categorie OFF. |
| `category_rank` | TINYINT | Rang dans les tags OFF, permet d'identifier la categorie principale/secondaire. |

## Table de faits

### fact_nutrition_snapshot
| Colonne | Type | Description |
| --- | --- | --- |
| `fact_id` (PK) | BIGINT AUTO_INCREMENT | Cle technique. |
| `product_sk` | BIGINT FK | Produit historise. |
| `time_sk` | INT FK | Jour de reference. |
| `energy_kcal_100g` | DECIMAL(8,2) | Energie (kcal pour 100 g/ml). |
| `fat_100g` | DECIMAL(6,3) | Lipides. |
| `saturated_fat_100g` | DECIMAL(6,3) | Acides gras satures. |
| `sugars_100g` | DECIMAL(6,3) | Sucres. |
| `salt_100g` | DECIMAL(6,3) | Sel (converti depuis sodium si besoin). |
| `proteins_100g` | DECIMAL(6,3) | Proteines. |
| `fiber_100g` | DECIMAL(6,3) | Fibres. |
| `sodium_100g` | DECIMAL(6,3) | Sodium. |
| `nutriscore_grade` | CHAR(1) | Score Nutri (A-E). |
| `nova_group` | TINYINT | Nova 1-4. |
| `ecoscore_grade` | CHAR(1) | Eco-score. |
| `completeness_score` | DECIMAL(5,4) | Score pondere entre 0 et 1. |
| `quality_status` | CHAR(4) | `PASS` ou `FAIL`. |
| `quality_issue_count` | INT | Nombre d'anomalies detectees. |
| `quality_issues_json` | JSON | Libelles des regles enfreintes. |
| `ingestion_ts` | TIMESTAMP | Horodatage ETL. |

## Observabilite

### etl_run_metrics
| Colonne | Type | Description |
| --- | --- | --- |
| `run_id` (PK) | BIGINT AUTO_INCREMENT | Identifiant du run. |
| `run_ts` | TIMESTAMP | Horodatage (UTC). |
| `environment` | VARCHAR(32) | dev/test/prod. |
| `dataset_path` | VARCHAR(512) | Source Bronze. |
| `bronze_rows` | BIGINT | Volume lu. |
| `silver_rows` | BIGINT | Volume dedupe/qualifie. |
| `fact_rows` | BIGINT | Lignes envoyees dans le fait. |
| `anomaly_count` | BIGINT | Nb de produits FAIL. |
| `completeness_mean` | DECIMAL(5,4) | Moyenne du score de completude. |
| `metrics_payload` | JSON | Copie du JSON genere (`metrics/latest_run.json`). |
