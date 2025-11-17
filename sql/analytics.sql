-- Top 10 marques par part de produits Nutri-Score A/B
SELECT b.brand_name,
       SUM(CASE WHEN f.nutriscore_grade IN ('A','B','a','b') THEN 1 ELSE 0 END) AS ab_count,
       COUNT(*) AS total_products,
       ROUND(SUM(CASE WHEN f.nutriscore_grade IN ('A','B','a','b') THEN 1 ELSE 0 END) / COUNT(*) * 100, 2) AS pct_ab
FROM fact_nutrition_snapshot f
JOIN dim_product p ON f.product_sk = p.product_sk
JOIN dim_brand b ON p.brand_sk = b.brand_sk
WHERE p.is_current = 1
GROUP BY b.brand_name
HAVING COUNT(*) >= 20
ORDER BY pct_ab DESC
LIMIT 10;

-- Distribution du Nutri-Score par categorie niveau 2
SELECT c.category_name_fr AS category_lvl2,
       f.nutriscore_grade,
       COUNT(*) AS product_count
FROM fact_nutrition_snapshot f
JOIN dim_product p ON f.product_sk = p.product_sk
JOIN dim_category c ON p.primary_category_sk = c.category_sk
GROUP BY c.category_name_fr, f.nutriscore_grade
ORDER BY c.category_name_fr, f.nutriscore_grade;

-- Heatmap pays x categorie : moyenne des sucres
SELECT co.country_name_fr,
       c.category_name_fr,
       ROUND(AVG(f.sugars_100g), 2) AS avg_sugars_100g
FROM fact_nutrition_snapshot f
JOIN dim_product p ON f.product_sk = p.product_sk
JOIN dim_country co ON p.primary_country_sk = co.country_sk
JOIN dim_category c ON p.primary_category_sk = c.category_sk
GROUP BY co.country_name_fr, c.category_name_fr
ORDER BY co.country_name_fr, c.category_name_fr;

-- Taux de completude par marque
SELECT b.brand_name,
       ROUND(AVG(f.completeness_score) * 100, 1) AS completeness_pct,
       COUNT(*) AS product_count
FROM fact_nutrition_snapshot f
JOIN dim_product p ON f.product_sk = p.product_sk
JOIN dim_brand b ON p.brand_sk = b.brand_sk
GROUP BY b.brand_name
ORDER BY completeness_pct DESC;

-- Liste des anomalies nutritionnelles (bornes + statut FAIL)
SELECT p.code,
       p.product_name,
       f.salt_100g,
       f.sugars_100g,
       f.quality_status,
       f.quality_issues_json
FROM fact_nutrition_snapshot f
JOIN dim_product p ON f.product_sk = p.product_sk
WHERE f.quality_status = 'FAIL'
   OR f.salt_100g > 25
   OR f.sugars_100g > 80
ORDER BY f.salt_100g DESC;

-- Evolution hebdomadaire de la completude
SELECT t.iso_week,
       ROUND(AVG(f.completeness_score) * 100, 1) AS completeness_pct,
       SUM(CASE WHEN f.quality_status = 'FAIL' THEN 1 ELSE 0 END) AS fail_count
FROM fact_nutrition_snapshot f
JOIN dim_time t ON f.time_sk = t.time_sk
GROUP BY t.iso_week
ORDER BY t.iso_week;

-- Taux de FAIL par categorie (grace au bridge)
SELECT c.category_name_fr,
       SUM(CASE WHEN f.quality_status = 'FAIL' THEN 1 ELSE 0 END) AS fail_products,
       COUNT(*) AS total_products,
       ROUND(SUM(CASE WHEN f.quality_status = 'FAIL' THEN 1 ELSE 0 END) / COUNT(*) * 100, 2) AS fail_rate_pct
FROM fact_nutrition_snapshot f
JOIN dim_product p ON f.product_sk = p.product_sk
JOIN bridge_product_category bpc ON p.product_sk = bpc.product_sk
JOIN dim_category c ON bpc.category_sk = c.category_sk
GROUP BY c.category_name_fr
ORDER BY fail_rate_pct DESC;
