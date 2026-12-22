# Catalogue de données

Ce catalogue décrit les tables du lakehouse, leur propriétaire, leur contenu
et leur niveau de sensibilité. Il est volontairement simple : un tableau par
couche, tenu à jour à la main, suffit pour le projet.

## Couche Bronze (brut, historique)

| Table | Contenu | Propriétaire | Sensibilité | Conservation |
|---|---|---|---|---|
| `bronze.meteo` | messages Kafka météo tels que reçus, avec `source`, `ingestion_ts`, partition et offset | pôle ingestion | publique | toute la durée du projet (rejeu) |
| `bronze.live_meteo` | messages du flux live (heures du jour, cumuls prévus à 7 jours) ; `source = live` ou `prevision` | pôle ingestion | publique | 31 jours utiles au calcul, journal Kafka 7 jours |
| `bronze.parcelles` | enveloppes Debezium brutes (before/after/op) des changements de parcelles | pôle ingestion | **données personnelles** (nom, téléphone en clair dans le JSON d'origine) | 30 jours, accès restreint |

La couche Bronze des parcelles contient les données personnelles d'origine :
elle est conservée uniquement pour la traçabilité technique et n'est jamais
exposée aux dashboards. La suppression après 30 jours est une règle écrite : aucun
job ne l'applique encore.

## Couche Silver (nettoyé, pseudonymisé)

| Table | Contenu | Propriétaire | Sensibilité | Règles |
|---|---|---|---|---|
| `silver.meteo` | mesures horaires dédupliquées, typées, valeurs hors plage écartées | pôle qualité | publique | plages physiques, nulls, doublons |
| `silver.live_meteo` | mesures et prévisions du flux live, dernière version de chaque heure | pôle qualité | publique | mêmes règles que `silver.meteo` |
| `rejected.meteo`, `rejected.live_meteo` | lignes écartées avec leur motif | pôle qualité | publique | consultation en cas d'anomalie |
| `silver.parcelles` | dernière version de chaque parcelle active | pôle qualité | **pseudonymisée** : `exploitant_pseudo`, `telephone_pseudo` (SHA-256 salé), pas de nom en clair | déduplication par identifiant, suppression propagée |

## Couche Gold (métier)

| Table | Contenu | Propriétaire | Sensibilité |
|---|---|---|---|
| `gold.meteo_journalier` | agrégats journaliers par point de grille (température, pluie, ET0, humidité du sol) | pôle analytics | publique |
| `gold.indicateurs_parcelles` | indicateurs par parcelle et par jour, avec la cible `irrigation_necessaire` | pôle analytics | pseudonymisée |
| `gold.features_ml` | mêmes lignes, colonnes prêtes pour MLlib | pôle ML | pseudonymisée |
| `gold.cube_region_mois` | cube région x mois x indicateur (Spark SQL) | pôle analytics | publique |
| `gold.alertes` | parcelles à irriguer à la dernière date, avec code de parcelle pseudonymisé | pôle analytics | pseudonymisée |
| `gold.live_meteo_journalier` | météo journalière et indicateurs du direct, 31 jours | pôle analytics | publique |
| `gold.live_indicateurs` | une ligne par parcelle pour le jour : indicateurs, règle sur la prévision, données complètes ou non | pôle analytics | pseudonymisée |
| `gold.metriques_modele` | AUC, F1, précision, rappel des deux modèles | pôle ML | publique |

## Couche de service (PostgreSQL)

| Table / vue | Contenu | Lecteur |
|---|---|---|
| `service.meteo_journalier` | copie de Gold pour Grafana | `lecteur_bi` (lecture seule) |
| `service.indicateurs_parcelles` | copie de Gold pour Superset | `lecteur_bi` |
| `service.alertes` | parcelles en alerte | `lecteur_bi` |
| `service.cube_region_mois` | cube pour les graphiques | `lecteur_bi` |
| `service.metriques_modele` | scores des modèles | `lecteur_bi` |
| `service.metriques_modele_mois` | rappel et précision de chaque modèle, par mois | `lecteur_bi` |
| `service.qualite_flux`, `service.qualite_regles` | bilan des contrôles Great Expectations, historique et direct | `lecteur_bi` |
| `service.kpi_region` | vue d'agrégation par région | `lecteur_bi` |
| `service.parcelles_alertees` | vue des alertes avec le total régional | `lecteur_bi` |
| `service.alertes_live` | décision live du jour : 180 parcelles, indicateurs, prévision 7 jours, probabilité du modèle, alertes | `lecteur_bi` |
| `service.suivi_live` | ligne de contrôle du dernier cycle live (date, points, parcelles, compteurs) | `lecteur_bi` |
| `service.meteo_live_journalier` | météo journalière live des 31 derniers jours par point | `lecteur_bi` |
| `service.kpi_live_region` | vue des alertes live agrégées par région | `lecteur_bi` |

## Rôles

| Rôle | Droits | Usage |
|---|---|---|
| `irrigation` (propriétaire) | tous les droits sur la base `irrigationflow` | jobs d'ingestion et d'export |
| `lecteur_bi` | `SELECT` uniquement sur le schéma `service` | Superset et Grafana |

Le rôle `lecteur_bi` ne peut ni modifier les données ni lire les schémas
`public`, `bronze` ou `silver` : les dashboards ne voient que la couche de
service déjà pseudonymisée.

## Lignage

```
Open-Meteo (archive) -> meteo.raw -> bronze.meteo -> silver.meteo
        -> gold.meteo_journalier -> gold.features_ml -> service (PostgreSQL)
PostgreSQL parcelles -> Debezium -> agri.parcelles -> bronze.parcelles
        -> silver.parcelles -> gold.indicateurs_parcelles -> service (PostgreSQL)
Open-Meteo (jour + prévision 7 j) -> meteo.live -> bronze.live_meteo
        -> silver.live_meteo -> gold.live_meteo_journalier, gold.live_indicateurs
        -> predire_live (modèle) -> service.alertes_live, suivi_live,
           meteo_live_journalier (PostgreSQL)
```

## Source externe

Données météo : Open-Meteo, licence CC BY 4.0, usage non commercial,
attribution obligatoire (reprise dans le README, le rapport, Superset et Grafana).
