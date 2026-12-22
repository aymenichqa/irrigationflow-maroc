-- Trois questions métier posées au lakehouse (Spark SQL).
-- Exécutées par src/analytics/run_queries.py.

-- 1. Quelles régions ont le plus souffert du déficit hydrique sur les 30 derniers jours ?
SELECT region,
       ROUND(AVG(deficit_hydrique_7j), 2) AS deficit_moyen,
       ROUND(AVG(pluie_30j), 2) AS pluie_moyenne_30j,
       COUNT(DISTINCT parcelle_id) AS parcelles
FROM gold_features
WHERE date >= date_sub((SELECT MAX(date) FROM gold_features), 30)
GROUP BY region
ORDER BY deficit_moyen DESC
LIMIT 5;

-- 2. Combien de parcelles sont en alerte, par culture, au dernier jour disponible ?
SELECT culture,
       COUNT(*) AS parcelles_en_alerte,
       ROUND(AVG(deficit_hydrique_7j), 2) AS deficit_moyen,
       ROUND(AVG(surface_ha), 2) AS surface_moyenne_ha
FROM gold_features
WHERE irrigation_necessaire = 1
  AND date = (SELECT MAX(date) FROM gold_features)
GROUP BY culture
ORDER BY parcelles_en_alerte DESC;

-- 3. Comment évoluent la pluie et l'évapotranspiration, mois par mois, par région ?
-- Moyenne par point de grille : une région n'a pas plus de pluie parce qu'elle a plus de points.
SELECT region,
       DATE_FORMAT(date, 'yyyy-MM') AS mois,
       ROUND(SUM(pluie_mm) / COUNT(DISTINCT point_id), 1) AS pluie_totale_mm,
       ROUND(SUM(et0_mm) / COUNT(DISTINCT point_id), 1) AS et0_totale_mm,
       ROUND((SUM(et0_mm) - SUM(pluie_mm)) / COUNT(DISTINCT point_id), 1) AS deficit_mm
FROM gold_meteo
WHERE date >= '2024-01-01'
GROUP BY region, DATE_FORMAT(date, 'yyyy-MM')
ORDER BY region, mois;
