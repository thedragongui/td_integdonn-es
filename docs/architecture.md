# Architecture & Flux

## Vue generale
- Source principale : exports JSONL OpenFoodFacts (ou dump Mongo) exposes codes barres, nutriments 100g, scores OFF et taxonomies.
- Objectif : datamart `OpenFoodFacts Nutrition & Qualite` heberge dans MySQL, modele en etoile/focon avec historique produit (SCD2) et bridge produit↔categorie.
- Pile technique : PySpark pour toutes les transformations, stockage intermediaire Parquet (Bronze/Silver/Gold), JDBC MySQL pour le chargement final, YAML pour la configuration.

## Couches de donnees
### Bronze
- Lecture `spark.read.format(json)` avec schema explicite (fichier JSON Spark) pour fiabiliser les types et eviter l'inference.
- Conservation optionnelle en Parquet (`storage.bronze_path`) pour permettre le reprocessing et la comparaison inter-run.

### Silver
- Selection des colonnes attendues, flatten des nutriments et des tags OFF, priorisation linguistique (`fr > en > fallback`).
- Normalisation des unites : kJ → kcal, sodium → sel, TRIM/LOWER sur les libelles.
- Dedo doublonnage par `code` avec fenetre `last_modified_t DESC` pour ne garder que le produit courant.
- Calcul d'un score de completude pondere (poids definis dans `quality.completeness_weights`) sur les champs critiques.
- Application des regles quality : test des bornes physiques, detection des champs manquants, ajout de `quality_status`, `quality_issue_count`, `quality_issues_json`.
- Export optionnel en Parquet (`storage.silver_path`).

### Gold
- Chargement des taxonomies categories OFF (JSON) en DataFrame broadcast pour enrichir les codes.
- Construction des dimensions `dim_brand`, `dim_category`, `dim_country`, `dim_time` et du stage produit.
- Gestion SCD2 sur `dim_product` : calcul d'un hash des attributs suivis, comparaison avec l'historique parquet (`storage.product_history_path`), fermeture des lignes modifies (`effective_to = date_sub(new_effective_from,1)`), creation d'un nouvel enregistrement `is_current = 1` et incrementation du `product_sk`.
- Bridge `bridge_product_category` genere depuis tous les tags categories (`posexplode`) pour conserver la relation N-N.
- Table de faits `fact_nutrition_snapshot` : mesures nutritionnelles 100g, scores OFF, `completeness_score`, `quality_status`, `quality_issue_count`, JSON d'anomalies et `ingestion_ts`.

## Strategie de chargement MySQL
- Petit dimensions (brand, category, country, time, product) ecrites par defaut en mode `overwrite` pour rester coherent avec l'historisation Parquet (possible d'ajuster via `output.dimension_mode`).
- Bridge produit↔categorie ecrit en `overwrite` (peut passer en `insert on duplicate` si volume important).
- Fait charge en mode `append` (configurable `output.fact_mode`), les analyses s'appuient sur `dim_time/time_sk` pour la fraicheur.
- Connexion securisee via `resolve_mysql_options` (password fichier ou variable d'environnement). Batch JDBC configurable.

## Observabilite et qualite
- `quality.summarize_quality_metrics` renvoie : volumes par couche, nb d'anomalies, issues par regle, repartition PASS/FAIL, taux de completude (moyenne, p50, p90), nb de produits sans marque/categorie.
- Export JSON (`output.metrics_path`) + table SQL `etl_run_metrics` (voir `sql/schema.sql`) pour l'historisation des runs.
- Logs Spark niveau INFO + agrege SCD2 (`inserted_rows`, `updated_rows`, `closed_rows`). Possibilite d'alimenter un dashboard (Metabase, Grafana) sur la base des tables MySQL.

## Evolutions possibles
- Ajout d'une dimension `dim_nutri` (nutriments reference) ou d'une table d'anomalies detaillee.
- Support multi-sources (Mongo → Bronze) et orchestration Airflow.
- Detection d'anomalies avancées (IQR, z-score) dans un module dedie ou via un notebook Data Quality.
