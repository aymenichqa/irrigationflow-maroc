# Gouvernance

Ce dossier rassemble les documents de gouvernance des données du projet.

| Fichier | Contenu |
|---|---|
| `catalogue.md` | catalogue de données : description, propriétaire, sensibilité et conservation de chaque table (Bronze, Silver, Gold, service), rôles et lignage |
| `rgpd.md` | registre des traitements : données personnelles, finalité, base légale, mesures (pseudonymisation, minimisation, accès par rôle, effacement, conservation) |

Les règles décrites ici sont appliquées dans le code : pseudonymisation dans
`src/lakehouse/silver.py`, rôles dans `src/serving/creer_roles.py`, effacement
dans `src/serving/effacement_parcelle.py`.
