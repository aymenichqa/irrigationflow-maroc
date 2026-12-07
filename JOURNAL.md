# Journal de bord

Un court bloc à remplir à la fin de chaque étape. Il nous servira de base pour le rapport.

## Modèle

### Étape N : titre
- **Ce qu'on a fait** :
- **Pourquoi** :
- **Ce que j'ai compris** (avec mes mots) :
- **Ce qui m'a bloqué / comment on l'a réglé** :
- **Commande ou requête pour le vérifier** :

---

## Jour 1

### Étape 1 : test de l'API Open-Meteo sur une ville, un mois

- **Ce qu'on a fait** : script `src/ingestion/open_meteo_casablanca.py` qui interroge l'API d'archive Open-Meteo pour Casablanca du 2025-11-01 au 2025-11-30, récupère les six variables prévues (température 2 m, humidité relative, précipitations, vent 10 m, ET0, humidité du sol), met la réponse en cache dans `data/cache/` et affiche les 5 premières lignes.
- **Pourquoi** : avant de télécharger 60 points de grille sur 10 ans, on vérifie sur un seul cas que l'API répond, que les noms de variables existent bien et que les valeurs sont cohérentes. Le cache évite aussi de dépendre d'Internet pendant la démonstration.
- **Ce que j'ai compris** (avec mes mots) : *(à compléter par moi après relecture du script)*
- **Ce qui m'a bloqué / comment on l'a réglé** : rien pour l'instant. L'API renvoie une liste de valeurs par variable, d'où la conversion en tableau avec pandas.
- **Commande ou requête pour le vérifier** : `py -3 src/ingestion/open_meteo_casablanca.py` (ou `python src/ingestion/open_meteo_casablanca.py`). On doit voir 720 heures x 7 colonnes, 0 valeur manquante, et 5 lignes horaires du 1er novembre 2025. Au deuxième lancement, le script affiche `Lecture du cache` : il ne rappelle pas l'API.
- **Résultat observé** : 720 heures, 0 valeur manquante, températures autour de 18 °C la nuit, pluie à 0 mm, ET0 à 0 mm la nuit, humidité du sol à 0,091. Fichier de cache : `data/cache/casablanca_2025-11-01_2025-11-30.json`.
