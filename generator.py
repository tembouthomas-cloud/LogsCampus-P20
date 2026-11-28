"""
Générateur de logs pour l'infrastructure universitaire LogsCampus.
Produit des événements réalistes et les injecte dans Redis Streams (XADD)
en utilisant des clés naturelles déterministes (serveur_ts_seq) pour garantir l'idempotence.
"""

import argparse
import random
import time
from datetime import datetime, timezone, timedelta
import redis

from config import (
    REDIS_HOST,
    REDIS_PORT,
    REDIS_DB,
    REDIS_STREAM_KEY,
    SERVICES,
    SERVEURS,
    NIVEAUX,
    NIVEAUX_WEIGHTS,
    MESSAGES_TEMPLATES,
    get_hour_bucket,
    get_day_bucket,
    generate_natural_log_id,
)


def create_redis_client():
    """Établit la connexion au serveur Redis."""
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        decode_responses=True,
    )


def generate_log_payload(seq_num: int, base_time: datetime = None):
    """
    Génère un dictionnaire de log unitaire avec horodatage et clé naturelle.
    """
    if base_time is None:
        # Horodatage sur les dernières heures pour des tests vivants
        now = datetime.now(timezone.utc)
        random_offset_seconds = random.randint(0, 3600 * 6) # Réparti sur les 6 dernières heures
        ts = now - timedelta(seconds=random_offset_seconds)
    else:
        ts = base_time

    serveur = random.choice(SERVEURS)
    service = random.choice(SERVICES)
    niveau = random.choices(NIVEAUX, weights=NIVEAUX_WEIGHTS, k=1)[0]

    # Génération du message à partir des templates
    template = random.choice(MESSAGES_TEMPLATES[niveau])
    message = template.format(
        path=f"/api/v1/{service}/{random.choice(['users', 'grades', 'login', 'courses', 'status'])}",
        lat=random.randint(15, 2500),
        uid=f"etudiant_{random.randint(1000, 9999)}",
        ip=f"172.16.{random.randint(1, 250)}.{random.randint(1, 250)}",
        size=random.randint(50, 15000),
        pid=random.randint(100, 65000),
        mem=random.randint(75, 99),
        count=random.randint(150, 2000),
    )

    log_id = generate_natural_log_id(serveur, ts, seq_num)
    heure_bucket = get_hour_bucket(ts).isoformat()
    jour_bucket = get_day_bucket(ts).isoformat()

    return {
        "log_id": log_id,
        "ts": ts.isoformat(),
        "heure": heure_bucket,
        "jour": jour_bucket,
        "serveur": serveur,
        "service": service,
        "niveau": niveau,
        "message": message,
    }


def stream_logs(total_count: int, batch_size: int = 1000):
    """
    Injecte les logs dans le flux Redis Streams via des pipelines par lots
    pour maximiser le débit d'écriture (lignes/seconde).
    """
    r = create_redis_client()
    try:
        r.ping()
        print(f"[Générateur] Connecté à Redis sur {REDIS_HOST}:{REDIS_PORT}")
    except redis.ConnectionError as e:
        print(f"[Générateur] Erreur critique de connexion à Redis : {e}")
        return

    print(f"[Générateur] Démarrage de la génération de {total_count:,} logs (par paquets de {batch_size})...")
    start_time = time.time()
    sent_count = 0

    pipe = r.pipeline(transaction=False)
    for i in range(1, total_count + 1):
        payload = generate_log_payload(i)
        pipe.xadd(REDIS_STREAM_KEY, payload)

        if i % batch_size == 0 or i == total_count:
            pipe.execute()
            sent_count = i
            elapsed = time.time() - start_time
            rate = sent_count / elapsed if elapsed > 0 else 0
            print(
                f"\rProgression : {sent_count:,} / {total_count:,} logs injectés "
                f"({(sent_count / total_count) * 100:.1f}%) | Débit : {rate:,.0f} logs/s",
                end="",
                flush=True,
            )
            pipe = r.pipeline(transaction=False)

    total_time = time.time() - start_time
    global_rate = total_count / total_time if total_time > 0 else 0
    print(f"\n[Générateur] Injection terminée en {total_time:.2f}s | Débit moyen : {global_rate:,.0f} logs/s.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Générateur de flux de logs Redis Streams pour LogsCampus")
    parser.add_argument("--count", type=int, default=10000, help="Nombre total de logs à générer (défaut: 10 000)")
    parser.add_argument("--batch", type=int, default=1000, help="Taille des paquets de pipeline Redis (défaut: 1 000)")
    args = parser.parse_args()

    stream_logs(total_count=args.count, batch_size=args.batch)
