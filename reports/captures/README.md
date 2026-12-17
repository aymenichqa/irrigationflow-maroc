# Plan B : captures d'écran de démonstration

Si un service ne répond pas le jour de la soutenance, on montre les captures
enregistrées ici. Les fichiers vont dans `reports/captures/` avec les noms
ci-dessous, pour les retrouver dans l'ordre du déroulé.

| Ordre | Fichier | Écran | Ce que la capture doit montrer |
|---|---|---|---|
| 1 | `01_architecture.png` | schéma d'architecture | copie de `reports/schema_architecture.png`, composants, flux, couches |
| 2 | `02_kafka_offsets.png` | terminal | sortie de `kafka-get-offsets.sh` sur `meteo.raw` (les 3 partitions, total 5 358 528) et sur `agri.parcelles` |
| 3 | `03_verification_couches.png` | terminal | sortie complète de `verification.py` : Bronze, Silver, rejets, Gold, service, source 180 |
| 4 | `04_qualite_gx.png` | terminal ou éditeur | résumé de `reports/quality/silver_meteo.json` : 200 000 lignes, `succes_gx` et `succes_global` à true |
| 5 | `05_airflow_dag.png` | interface Airflow | graphe du DAG `irrigationflow_pipeline` avec les 8 tâches en vert |
| 6 | `06_airflow_runs.png` | interface Airflow | liste des runs avec la date et le statut `success` |
| 7 | `07_superset_dashboard.png` | Superset | dashboard complet : 28 parcelles en alerte, graphique par région, par culture, tableau de priorité, attribution Open-Meteo |
| 8 | `08_superset_table.png` | Superset | gros plan sur le tableau « Parcelles a irriguer en priorite » trié par déficit |
| 9 | `09_grafana_dashboard.png` | Grafana | dashboard de monitoring : 28 alertes, points suivis, régions, courbes température et humidité du sol, pluie et ET0, alertes par région |
| 10 | `10_mlflow_runs.png` | MLflow | les derniers runs `regression_logistique` et `foret_aleatoire` (116 424 lignes de test) avec leurs métriques |
| 11 | `11_mlflow_metriques.png` | MLflow | détail d'un run : AUC, F1, précision, rappel, matrice de confusion, paramètres |
| 12 | `12_rgpd_avant.png` | terminal | `effacement_parcelle.py --id 42` : parcelle supprimée de la source |
| 13 | `13_rgpd_apres.png` | terminal | `effacement_parcelle.py --id 42 --verifier` : source=0, service=0, alertes=0 ; puis compteurs à 179 parcelles |
| 14 | `14_kappa_avant.png` | terminal | sortie de Gold avec le seuil modifié : nombre d'alertes différent de 28 |
| 15 | `15_kappa_retour.png` | terminal | sortie de Gold après remise du seuil : 28 alertes et volumes d'origine |
| 16 | `16_postgres_service.png` | terminal | `psql` : `SELECT count(*) FROM service.alertes;` et les vues `kpi_region`, `parcelles_alertees` |
| 17 | `17_audit_git.png` | terminal | `git status`, `git log --oneline -8` et la recherche de mentions interdites |

Conseils de prise :

- capturer l'écran entier ou la fenêtre du navigateur, pas seulement le
  graphique, pour qu'on voie l'URL et le service ;
- faire les captures quand les services tournent et que les chiffres sont
  ceux du rapport (180 parcelles, 28 alertes, 5 358 528 messages) ;
- refaire les captures après tout nouveau calcul qui change un chiffre.
