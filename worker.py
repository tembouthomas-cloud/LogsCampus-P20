"""
Worker d'ingestion LogsCampus :
1. Lit les messages par lots (~500) depuis Redis Streams (XREADGROUP).
2. Écrit en asynchrone dans les tables Cassandra (Q1, Q2, Q4).
3. Met à jour les structures en mémoire Redis (ZSET last_seen, SET erreurs Q3).
4. Envoie l'accusé de réception (XACK) UNIQUEMENT après confirmation d'écriture.
5. Gère l'idempotence et la reprise sur panne (XAUTOCLAIM / XPENDING).
"""

import argparse
import os
import re
import socket
import sys
import time
from datetime import datetime, timezone
from typing import List, Dict, Any

import redis
# config en premier → enregistre le reactor asyncio avant cassandra.cluster
from config import (
    CASSANDRA_HOSTS,
    CASSANDRA_PORT,
    CASSANDRA_KEYSPACE,
    REDIS_HOST,
    REDIS_PORT,
    REDIS_DB,
    REDIS_STREAM_KEY,
    REDIS_CONSUMER_GROUP,
    get_half_hour_bucket_key,
)
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.io.asyncioreactor import AsyncioConnection
from cassandra.policies import DCAwareRoundRobinPolicy


def normalize_message_for_top(msg: str) -> str:
    """
    Supprime les données variables (IPs, latences, UIDs) pour regrouper les messages récurrents.
    Ex: 'Requête HTTP 200 GET /api/v1/web/users exécutée en 45ms' -> 'Requête HTTP 200 GET /api/v1/web/users'
    """
    msg = re.sub(r"\d+(\.\d+)?ms", "<LAT>", msg)
    msg = re.sub(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}", "<IP>", msg)
    msg = re.sub(r"etudiant_\d+", "<UID>", msg)
    return msg[:120]


class LogsCampusWorker:
    def __init__(self, worker_id: str, batch_size: int = 500):
        self.worker_id = worker_id
        self.batch_size = batch_size

        print(f"[{self.worker_id}] Initialisation des connexions...")
        # 1. Connexion Redis
        self.redis_client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            db=REDIS_DB,
            decode_responses=True,
        )

        # 2. Connexion Cassandra (AsyncioConnection requis sur Python 3.12 — asyncore supprimé)
        self.cluster = Cluster(
            contact_points=CASSANDRA_HOSTS,
            port=CASSANDRA_PORT,
            connection_class=AsyncioConnection,
            load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1"),
        )
        self.session = self.cluster.connect(CASSANDRA_KEYSPACE)

        # 3. Préparation des requêtes CQL préparées (Prepared Statements)
        self.stmt_q1 = self.session.prepare(
            """
            INSERT INTO logs_by_service_level_hour (service, niveau, heure, ts, log_id, serveur, message)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """
        )
        self.stmt_q2 = self.session.prepare(
            """
            INSERT INTO logs_by_server (serveur, jour, ts, log_id, service, niveau, message)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """
        )
        self.stmt_q4 = self.session.prepare(
            """
            INSERT INTO logs_by_service_hour (service, heure, ts, log_id, serveur, niveau, message)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """
        )

        # 4. Création du Consumer Group si absent
        self._ensure_consumer_group()
        print(f"[{self.worker_id}] Prêt. En attente de messages sur le flux '{REDIS_STREAM_KEY}'...")

    def _ensure_consumer_group(self):
        try:
            self.redis_client.xgroup_create(
                name=REDIS_STREAM_KEY,
                groupname=REDIS_CONSUMER_GROUP,
                id="$",
                mkstream=True,
            )
            print(f"[{self.worker_id}] Consumer Group '{REDIS_CONSUMER_GROUP}' créé.")
        except redis.ResponseError as e:
            if "BUSYGROUP" in str(e):
                pass  # Groupe déjà existant
            else:
                raise e

    def process_batch(self, stream_entries: List[tuple]) -> int:
        """
        Traite un paquet de messages :
        1. Préparation des paramètres Cassandra pour les 3 tables (Q1, Q2, Q4).
        2. Écriture asynchrone par lots dans Cassandra.
        3. Indexation dans Redis (last_seen, compteurs d'erreurs Q3).
        4. Accusé de réception (XACK) une fois confirmé.
        """
        if not stream_entries:
            return 0

        q1_args = []
        q2_args = []
        q4_args = []
        msg_ids = []

        redis_pipe = self.redis_client.pipeline(transaction=False)

        for msg_id, data in stream_entries:
            log_id = data["log_id"]
            ts = datetime.fromisoformat(data["ts"])
            heure = datetime.fromisoformat(data["heure"])
            jour = datetime.fromisoformat(data["jour"])
            serveur = data["serveur"]
            service = data["service"]
            niveau = data["niveau"]
            message = data["message"]

            # Préparation arguments Cassandra
            q1_args.append((service, niveau, heure, ts, log_id, serveur, message))
            q2_args.append((serveur, jour, ts, log_id, service, niveau, message))
            q4_args.append((service, heure, ts, log_id, serveur, niveau, message))
            msg_ids.append(msg_id)

            # Mise à jour des index Redis
            ts_epoch = ts.timestamp()
            # Q5 : Dernier signe de vie par service (gt=True garde toujours l'horodatage le plus récent)
            redis_pipe.zadd("last_seen", {service: ts_epoch}, gt=True)

            # Q3 : Comptage idempotent des erreurs par service et heure via SET (SADD)
            if niveau == "ERROR":
                heure_str = heure.strftime("%Y%m%d%H")
                redis_pipe.sadd(f"erreurs:{service}:{heure_str}", log_id)

            # Classement des messages fréquents (Top messages)
            norm_msg = normalize_message_for_top(message)
            redis_pipe.zincrby("messages_top", 1, norm_msg)

            # Télémétrie temps réel pour le tableau de bord (volume par niveau & tranches 30 min)
            redis_pipe.hincrby("stats:level_counts", niveau, 1)
            bucket_30m_key = f"stats:bucket_30m:{get_half_hour_bucket_key(ts)}"
            redis_pipe.hincrby(bucket_30m_key, niveau, 1)
            redis_pipe.expire(bucket_30m_key, 86400)

        # Exécution des écritures asynchrones Cassandra (parallélisme optimisé)
        execute_concurrent_with_args(self.session, self.stmt_q1, q1_args, concurrency=50)
        execute_concurrent_with_args(self.session, self.stmt_q2, q2_args, concurrency=50)
        execute_concurrent_with_args(self.session, self.stmt_q4, q4_args, concurrency=50)

        # Exécution du pipeline Redis
        redis_pipe.execute()

        # Étape cruciale pour la consistance : XACK uniquement après succès de l'écriture Cassandra
        self.redis_client.xack(REDIS_STREAM_KEY, REDIS_CONSUMER_GROUP, *msg_ids)

        return len(stream_entries)

    def run(self):
        """Boucle principale de consommation du worker."""
        total_processed = 0
        start_time = time.time()

        while True:
            try:
                # 1. Vérification des messages orphelins non confirmés (Autoclaim après panne)
                try:
                    reclaimed = self.redis_client.xautoclaim(
                        name=REDIS_STREAM_KEY,
                        groupname=REDIS_CONSUMER_GROUP,
                        consumername=self.worker_id,
                        min_idle_time=10000,  # 10 secondes d'inactivité
                        start_id="0-0",
                        count=100,
                    )
                    if reclaimed and len(reclaimed) > 1 and reclaimed[1]:
                        orphaned_msgs = reclaimed[1]
                        print(f"\n[{self.worker_id}] ⚠️ Reprise de {len(orphaned_msgs)} messages orphelins suite à panne...")
                        self.process_batch(orphaned_msgs)
                except Exception as e:
                    pass

                # 2. Lecture des nouveaux messages (XREADGROUP)
                response = self.redis_client.xreadgroup(
                    groupname=REDIS_CONSUMER_GROUP,
                    consumername=self.worker_id,
                    streams={REDIS_STREAM_KEY: ">"},
                    count=self.batch_size,
                    block=2000,
                )

                if response:
                    for stream_name, messages in response:
                        count = self.process_batch(messages)
                        total_processed += count
                        elapsed = time.time() - start_time
                        rate = total_processed / elapsed if elapsed > 0 else 0
                        self.redis_client.set("stats:last_rate", f"{rate:.1f}")
                        print(
                            f"\r[{self.worker_id}] Traité : {total_processed:,} logs "
                            f"| Débit : {rate:,.0f} logs/s",
                            end="",
                            flush=True,
                        )

            except KeyboardInterrupt:
                print(f"\n[{self.worker_id}] Arrêt demandé par l'utilisateur.")
                break
            except Exception as e:
                print(f"\n[{self.worker_id}] Erreur lors du traitement : {e}")
                time.sleep(1)

        self.cluster.shutdown()

    def close(self):
        self.cluster.shutdown()

    def drain_once(self, max_batches: int = 50) -> Dict[str, Any]:
        """
        Consomme les messages actuellement en attente dans Redis Streams jusqu'à épuisement
        (ou max_batches atteint). Utilisé par l'API web lorsque l'utilisateur injecte des logs
        sans worker externe démarré.
        """
        total = 0
        t0 = time.time()
        for _ in range(max_batches):
            response = self.redis_client.xreadgroup(
                groupname=REDIS_CONSUMER_GROUP,
                consumername=self.worker_id,
                streams={REDIS_STREAM_KEY: ">"},
                count=self.batch_size,
                block=100,
            )
            if not response:
                break
            batch_count = 0
            for _, messages in response:
                batch_count += self.process_batch(messages)
            total += batch_count
            if batch_count < self.batch_size:
                break
        elapsed = time.time() - t0
        rate = total / elapsed if elapsed > 0 else 0.0
        if total > 0:
            self.redis_client.set("stats:last_rate", f"{rate:.1f}")
        return {"processed": total, "elapsed_s": round(elapsed, 3), "rate": round(rate, 1)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Worker d'ingestion Redis Streams -> Cassandra")
    parser.add_argument("--id", type=str, default=f"worker-{socket.gethostname()}-{os.getpid()}", help="Identifiant unique du worker")
    parser.add_argument("--batch", type=int, default=500, help="Taille des lots de lecture XREADGROUP (défaut: 500)")
    args = parser.parse_args()

    worker = LogsCampusWorker(worker_id=args.id, batch_size=args.batch)
    worker.run()
