# Registre des traitements et RGPD

## 1. Données personnelles traitées

| Donnée | Source | Finalité | Base légale (projet pédagogique) |
|---|---|---|---|
| Nom de l'exploitant (fictif) | génération du jeu de test | démonstration de la pseudonymisation | consentement fictif des personnes simulées |
| Téléphone (fictif) | génération du jeu de test | contact pour une alerte d'irrigation | consentement fictif |
| Coordonnées GPS de la parcelle | génération du jeu de test | rattachement au point météo le plus proche | intérêt légitime (service d'alerte) |
| Culture, surface | génération du jeu de test | calcul des besoins en eau | intérêt légitime |

Aucune donnée réelle d'exploitant n'est utilisée. Les noms et numéros sont
générés par script et ne correspondent à aucune personne existante.

## 2. Principes appliqués

- **Minimisation** : seuls le nom, le téléphone, la position, la culture et la
  surface sont collectés. Pas d'adresse, pas de données bancaires, pas de
  données de santé.
- **Pseudonymisation** : dès Silver, le nom et le téléphone sont remplacés par
  `exploitant_pseudo` et `telephone_pseudo`, des empreintes SHA-256 salées.
  Gold et la couche de service ne contiennent que ces empreintes et un code de
  parcelle (`code_parcelle`).
- **Séparation des rôles** : l'utilisateur des dashboards (`lecteur_bi`) n'a
  accès qu'en lecture au schéma `service`. Les couches Bronze et Silver ne lui
  sont pas accessibles.
- **Durée de conservation** : Bronze parcelles 30 jours (traçabilité ; règle écrite,
  purge pas encore automatique), Silver
  et Gold tant que la parcelle est active, puis suppression propagée.
- **Attribution** : les données météo Open-Meteo (CC BY 4.0) sont citées dans
  le README, le rapport et le dashboard. Elles ne contiennent pas de données
  personnelles.

## 3. Droit à l'effacement

Procédure démontrée par `src/serving/effacement_parcelle.py` :

1. suppression de la ligne dans la table PostgreSQL `parcelles` (source) ;
2. Debezium publie un événement `op = d` dans `agri.parcelles` ;
3. le job Bronze conserve l'événement (traçabilité) ;
4. Silver ne garde que le dernier état : la parcelle disparaît ;
5. Gold, les alertes et la base de service sont recalculés sans elle ;
6. `--verifier` confirme que la parcelle n'existe plus dans la couche de
   service.

Commande :

```bash
py -3 src/serving/effacement_parcelle.py --id 42
bash infra/spark/run.sh src/lakehouse/bronze_stream.py
bash infra/spark/run.sh src/lakehouse/silver.py
bash infra/spark/run.sh src/lakehouse/gold.py
bash infra/spark/run.sh src/serving/export_gold.py
py -3 src/serving/effacement_parcelle.py --id 42 --verifier
```

## 4. Droits des personnes

| Droit | Réponse du projet |
|---|---|
| accès | la parcelle et ses indicateurs sont identifiables par `code_parcelle` |
| rectification | modification dans PostgreSQL, propagée par CDC |
| effacement | procédure ci-dessus, jusqu'à la couche de service |
| opposition | la parcelle peut être supprimée ; les agrégats régionaux restent anonymes |

## 5. Limites assumées

- Les empreintes SHA-256 sont stables : sans la clé de sel, elles ne sont pas
  réversibles, mais elles restent corrélables. Le sel est secret (fichier
  `.env`, hors de Git) ; une vraie production ajouterait sa rotation.
- Après un effacement, Kafka, Bronze et les anciennes versions Delta gardent encore
  l'ancienne ligne un certain temps. Il faudrait une purge automatique.
- Les agrégats Gold par région ne permettent pas de réidentifier une parcelle,
  mais les indicateurs par parcelle restent pseudonymisés et non anonymes.
- Le projet est pédagogique et local : aucun transfert hors du Maroc ni de
  l'Union européenne n'est réalisé.
