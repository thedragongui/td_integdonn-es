# Plan de qualite

## Objectifs
- Garantir l'unicite code ↔ produit actif (`dim_product.is_current = 1`) et conserver l'historique SCD2.
- Detecter et tracer les anomalies nutritionnelles (bornes physiques, champs critiques manquants).
- Prioriser les libelles francophones tout en permettant un fallback anglais.
- Fournir des metriques actionnables par run pour suivre la couverture, les erreurs et l'efficacite du pipeline.

## Regles implantees
1. **Unicite code-barres** : dedoublonnage Silver via fenetre `ROW_NUMBER` + SCD2 (hash 256) pour cloturer les anciennes versions.
2. **Completude ponderee** : poids plus eleves sur `product_name_localized`, `brand_name`, `primary_category`, nutriments majeurs (cf. `quality.completeness_weights`). Score arrondi a 4 decimales.
3. **Bornes nutritionnelles** : limites min/max definies dans `quality.numeric_bounds` (energie, lipides, sucres, sel, proteines, fibres, sodium). Tout depassement ajoute `*_bounds` dans `quality_issues`.
4. **Unit mapping** : conversion kJ → kcal, sodium → sel, trim des chaines, detection des champs vides.
5. **Taxonomies OFF** : rattachement systematique aux codes categories fournis (JSON OFF) avec priorite sur les codes FR. Codes inconnus restent charges mais `category_sk` peut etre NULL et compte comme anomalie.
6. **Langues** : `product_name_localized = coalesce(product_name_fr, product_name_en, product_name)`.
7. **Bridge produit/categorie** : conservation des tags `posexplode` pour assurer la couverture des categories secondaires.

## Metriques produites
- `row_count`, `bronze_rows`, `silver_rows`, `fact_rows`, volume par dimension.
- `anomaly_count` (produits FAIL), `issue_total`, `issues_by_rule`, detail PASS/FAIL (`quality_status_breakdown`).
- `completeness_mean`, `p50`, `p90`, `missing_category`, `missing_brand`.
- Statistiques SCD2 (`inserted_rows`, `updated_rows`, `closed_rows`) pour surveiller les changements.
- Export JSON `metrics/latest_run.json` + table `etl_run_metrics` pour l'historisation SQL.

## Processus de controle
1. Application des regles en Silver (PySpark) → colonnes `quality_status`, `quality_issue_count`, `quality_issues_json`.
2. Mise a jour de `dim_product` via l'historique parquet, ecriture MySQL en mode `overwrite`.
3. Chargement du fait et du bridge en mode configure (append/overwrite) avec journalisation JDBC.
4. Stockage des metriques + verification manuelle lors des revues (hebdo) et ajout de nouvelles regles si besoin.

## Ameliorations envisagables
- Calcul d'indicateurs statistiques (IQR, z-score) pour detecter des valeurs aberrantes non couvertes par les bornes fixes.
- Insertion automatique des metriques dans un dashboard (Metabase) et alerting Slack/Teams.
- Integration d'un moteur de validation (ex. `Great Expectations`) pour declarer les tests de qualite.
