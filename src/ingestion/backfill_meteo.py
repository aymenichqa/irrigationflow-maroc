"""Étape 3 : producteur de backfill, du cache local vers le topic meteo.raw.

Le script relit les fichiers de data/cache/grille/ et publie un message par
point de grille et par heure. Chaque message porte la source et l'horodatage
d'ingestion, comme l'exige la couche Bronze.

C'est ce qui remplit Kafka avec l'historique : Spark pourra ensuite le rejouer
comme s'il s'agissait d'un flux normal (architecture Kappa).

Lancement :
    py -3 src/ingestion/backfill_meteo.py --limit-points 1 --limit-heures 24
    py -3 src/ingestion/backfill_meteo.py --reset-topic   # historique complet
"""

import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from grille_maroc import construire_grille

RACINE = Path(__file__).resolve().parents[2]
DOSSIER_CACHE = RACINE / "data" / "cache" / "grille"


def lire_env() -> None:
    fichier = RACINE / ".env"
    if not fichier.exists():
        return
    for ligne in fichier.read_text(encoding="utf-8").splitlines():
        ligne = ligne.strip()
        if not ligne or ligne.startswith("#") or "=" not in ligne:
            continue
        cle, valeur = ligne.split("=", 1)
        os.environ.setdefault(cle.strip(), valeur.strip())


def creer_topic(bootstrap: str, topic: str, partitions: int, reinitialiser: bool) -> None:
    """Crée le topic, ou le supprime puis le recrée pour repartir de zéro."""
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="backfill-meteo")
    try:
        if reinitialiser:
            try:
                admin.delete_topics([topic], timeout_ms=30000)
                print(f"Topic supprime : {topic}")
                time.sleep(3)  # laisse Kafka appliquer la suppression
            except Exception:  # noqa: BLE001 - le topic peut ne pas exister
                pass
        try:
            admin.create_topics([
                NewTopic(name=topic, num_partitions=partitions, replication_factor=1)
            ])
            print(f"Topic cree : {topic} ({partitions} partitions)")
        except TopicAlreadyExistsError:
            print(f"Topic deja present : {topic}")
    finally:
        admin.close()


def construire_message(point: dict, horodatage: str, mesures: dict, source: str) -> dict:
    return {
        "id": f"{point['point_id']}-{horodatage}",
        "point_id": point["point_id"],
        "region": point["region"],
        "latitude": point["latitude"],
        "longitude": point["longitude"],
        "horodatage": horodatage,
        "temperature_c": mesures["temperature_2m"],
        "humidite_pct": mesures["relative_humidity_2m"],
        "pluie_mm": mesures["precipitation"],
        "vent_kmh": mesures["wind_speed_10m"],
        "et0_mm": mesures["et0_fao_evapotranspiration"],
        "humidite_sol": mesures["soil_moisture_0_to_7cm"],
        "source": source,
        "ingestion_ts": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    parseur = argparse.ArgumentParser(description="Backfill de l'historique meteo dans Kafka.")
    parseur.add_argument("--limit-points", type=int, default=0)
    parseur.add_argument("--limit-heures", type=int, default=0)
    parseur.add_argument("--partitions", type=int, default=3)
    parseur.add_argument("--reset-topic", action="store_true")
    # Pour envoyer plus vite, on peut lancer plusieurs processus, chacun
    # traitant une partie des points : --shard-index 0 --shard-total 3, etc.
    parseur.add_argument("--shard-index", type=int, default=0)
    parseur.add_argument("--shard-total", type=int, default=1)
    # Pour compléter un topic déjà rempli, on reprend après les points déjà
    # envoyés : --start-index 36 envoie les points 37 et suivants.
    parseur.add_argument("--start-index", type=int, default=0)
    arguments = parseur.parse_args()

    lire_env()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = os.getenv("TOPIC_METEO", "meteo.raw")

    grille = construire_grille()
    if arguments.start_index:
        grille = grille[arguments.start_index:]
    if arguments.shard_total > 1:
        grille = [point for i, point in enumerate(grille) if i % arguments.shard_total == arguments.shard_index]
    if arguments.limit_points:
        grille = grille[: arguments.limit_points]

    # Un seul processus recrée le topic ; les autres le trouvent déjà là.
    creer_topic(bootstrap, topic, arguments.partitions, arguments.reset_topic and arguments.shard_index == 0)

    producteur = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks=1,
        linger_ms=50,
        batch_size=262144,
        compression_type="gzip",
        retries=5,
    )

    total = 0
    debut = time.time()
    for numero, point in enumerate(grille, start=1):
        fichier = DOSSIER_CACHE / f"{point['point_id']}.json"
        if not fichier.exists():
            print(f"{point['point_id']} : cache absent, point ignore")
            continue
        donnees = json.loads(fichier.read_text(encoding="utf-8"))
        heures = donnees["hourly"]
        nombre_heures = len(heures["time"])
        if arguments.limit_heures:
            nombre_heures = min(nombre_heures, arguments.limit_heures)

        for i in range(nombre_heures):
            mesures = {variable: heures[variable][i] for variable in (
                "temperature_2m", "relative_humidity_2m", "precipitation",
                "wind_speed_10m", "et0_fao_evapotranspiration", "soil_moisture_0_to_7cm",
            )}
            message = construire_message(point, heures["time"][i], mesures, "backfill")
            producteur.send(
                topic,
                key=point["point_id"].encode("utf-8"),
                value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
            )
            total += 1
            if total % 200000 == 0:
                producteur.flush()
                ecoule = time.time() - debut
                print(f"{total} messages envoyes ({total / ecoule:.0f} msg/s)")

        print(f"[{numero}/{len(grille)}] {point['point_id']} : {nombre_heures} messages")

    producteur.flush()
    producteur.close()
    ecoule = time.time() - debut
    print()
    print(f"Backfill termine : {total} messages en {ecoule:.1f} s ({total / max(ecoule, 1):.0f} msg/s)")
    print(f"Topic : {topic} sur {bootstrap}")


if __name__ == "__main__":
    main()
