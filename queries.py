"""
Module d'exécution des 5 requêtes métier (Q1 à Q5) pour LogsCampus :
Démontre le principe NoSQL Cassandra 'Query-First' (une requête = une table)
et l'utilisation conjointe des structures Redis en mémoire.
"""

import argparse
from datetime import datetime, timezone, timedelta
import redis
from cassandra.cluster import Cluster
from tabulate import tabulate

from config import (
    CASSANDRA_HOSTS,
    CASSANDRA_PORT,
    CASSANDRA_KEYSPACE,
    REDIS_HOST,
    REDIS_PORT,
    REDIS_DB,
    SERVICES,
    SERVEURS,
    get_hour_bucket,
    get_day_bucket,
)


class LogsQueries:
    def __init__(self):
        # Connexion Cassandra
        self.cluster = Cluster(contact_points=CASSANDRA_HOSTS, port=CASSANDRA_PORT)
        self.session = self.cluster.connect(CASSANDRA_KEYSPACE)

        # Connexion Redis
        self.redis_client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            db=REDIS_DB,
            decode_responses=True,
        )

    def close(self):
        self.cluster.shutdown()

    # =========================================================================
    # Q1 : Erreurs d'un service sur une heure
    # =========================================================================
    def execute_q1(self, service: str, dt_target: datetime = None, limit: int = 20):
        """
        Interroge la table 'logs_by_service_level_hour'.
        Cible une seule partition : (service, 'ERROR', heure).
        Tri automatique par ts DESC (les erreurs récentes d'abord).
        """
        if dt_target is None:
            dt_target = datetime.now(timezone.utc)
        heure_bucket = get_hour_bucket(dt_target)

        cql = """
            SELECT ts, log_id, serveur, message
            FROM logs_by_service_level_hour
            WHERE service = %s AND niveau = 'ERROR' AND heure = %s
            LIMIT %s
        """
        rows = list(self.session.execute(cql, (service, heure_bucket, limit)))

        headers = ["Horodatage", "Serveur", "Identifiant Naturel (log_id)", "Message d'erreur"]
        table_data = [[r.ts.strftime("%Y-%m-%d %H:%M:%S"), r.serveur, r.log_id, r.message[:70]] for r in rows]

        print(f"\n================================================================================")
        print(f"📌 REQUÊTE Q1 : Erreurs du service '{service}' pour l'heure {heure_bucket.strftime('%Y-%m-%d %H:00 UTC')}")
        print(f"   Table CQL ciblée : logs_by_service_level_hour | Clé de partition exacte ciblée")
        print(f"================================================================================")
        if table_data:
            print(tabulate(table_data, headers=headers, tablefmt="rounded_grid"))
            print(f"Total affiché : {len(rows)} erreurs (limite: {limit}).")
        else:
            print(f"Aucune erreur trouvée pour le service '{service}' sur cette tranche horaire.")
        return rows

    # =========================================================================
    # Q2 : Derniers journaux d'un serveur
    # =========================================================================
    def execute_q2(self, serveur: str, dt_target: datetime = None, limit: int = 15):
        """
        Interroge la table 'logs_by_server'.
        Cible la partition : (serveur, jour).
        Trié par clustering key 'ts DESC'.
        """
        if dt_target is None:
            dt_target = datetime.now(timezone.utc)
        jour_bucket = get_day_bucket(dt_target)

        cql = """
            SELECT ts, service, niveau, message
            FROM logs_by_server
            WHERE serveur = %s AND jour = %s
            LIMIT %s
        """
        rows = list(self.session.execute(cql, (serveur, jour_bucket, limit)))

        headers = ["Horodatage", "Service", "Niveau", "Message"]
        table_data = [[r.ts.strftime("%Y-%m-%d %H:%M:%S"), r.service, r.niveau, r.message[:70]] for r in rows]

        print(f"\n================================================================================")
        print(f"📌 REQUÊTE Q2 : Derniers {limit} journaux émis par le serveur '{serveur}'")
        print(f"   Table CQL ciblée : logs_by_server | Partition : ({serveur}, {jour_bucket.strftime('%Y-%m-%d')})")
        print(f"================================================================================")
        if table_data:
            print(tabulate(table_data, headers=headers, tablefmt="rounded_grid"))
        else:
            print(f"Aucun journal trouvé pour le serveur '{serveur}' à la date du {jour_bucket.strftime('%Y-%m-%d')}.")
        return rows

    # =========================================================================
    # Q3 : Nombre d'erreurs par service (Redis SET / SCARD)
    # =========================================================================
    def execute_q3(self, service: str, dt_target: datetime = None):
        """
        Comptage idempotent d'erreurs via ensemble Redis (SET).
        Évite l'écueil des COUNTER Cassandra (qui ne gèrent pas le TTL et faussent les comptes en cas de rejeu).
        """
        if dt_target is None:
            dt_target = datetime.now(timezone.utc)
        heure_bucket = get_hour_bucket(dt_target)
        heure_str = heure_bucket.strftime("%Y%m%d%H")

        key = f"erreurs:{service}:{heure_str}"
        count = self.redis_client.scard(key)

        print(f"\n================================================================================")
        print(f"📌 REQUÊTE Q3 : Nombre d'erreurs pour le service '{service}' (Tranche {heure_bucket.strftime('%Y-%m-%d %H:00 UTC')})")
        print(f"   Moteur : Redis (SET idempotent SADD / SCARD sur la clé '{key}')")
        print(f"================================================================================")
        print(f"👉 Total exact d'erreurs distinctes : {count:,}")
        return count

    # =========================================================================
    # Q4 : Journaux autour d'un instant t ± 5 min
    # =========================================================================
    def execute_q4(self, service: str, t_center: datetime = None, window_minutes: int = 5):
        """
        Interroge la table 'logs_by_service_hour'.
        Gère le cas critique où l'intervalle [t - 5 min, t + 5 min] est à cheval sur deux heures !
        """
        if t_center is None:
            t_center = datetime.now(timezone.utc) - timedelta(minutes=10)

        t_min = t_center - timedelta(minutes=window_minutes)
        t_max = t_center + timedelta(minutes=window_minutes)

        h1 = get_hour_bucket(t_min)
        h2 = get_hour_bucket(t_max)

        buckets = [h1]
        if h2 != h1:
            buckets.append(h2)

        all_rows = []
        cql = """
            SELECT ts, serveur, niveau, message
            FROM logs_by_service_hour
            WHERE service = %s AND heure = %s AND ts >= %s AND ts <= %s
        """

        for b in buckets:
            rows = self.session.execute(cql, (service, b, t_min, t_max))
            all_rows.extend(rows)

        # Tri en mémoire au cas où deux buckets ont été interrogés
        all_rows.sort(key=lambda r: r.ts)

        headers = ["Horodatage", "Serveur", "Niveau", "Message"]
        table_data = [[r.ts.strftime("%Y-%m-%d %H:%M:%S"), r.serveur, r.niveau, r.message[:70]] for r in all_rows]

        print(f"\n================================================================================")
        print(f"📌 REQUÊTE Q4 : Journaux du service '{service}' autour de {t_center.strftime('%H:%M:%S UTC')} (±{window_minutes} min)")
        print(f"   Fenêtre : [{t_min.strftime('%H:%M:%S')} ➔ {t_max.strftime('%H:%M:%S')}] | Buckets consultés : {len(buckets)}")
        print(f"================================================================================")
        if table_data:
            print(tabulate(table_data, headers=headers, tablefmt="rounded_grid"))
            print(f"Total trouvé dans la fenêtre : {len(all_rows)} événements.")
        else:
            print(f"Aucun journal trouvé dans la fenêtre temporelle spécifiée.")
        return all_rows

    # =========================================================================
    # Q5 : Détection des services silencieux (en panne)
    # =========================================================================
    def execute_q5(self, silence_threshold_minutes: int = 5):
        """
        Détecte les services n'ayant émis aucun log depuis plus de X minutes.
        Exploite l'ensemble trié Redis (ZSET 'last_seen').
        Requête : ZRANGEBYSCORE last_seen -inf (now - threshold)
        """
        now = datetime.now(timezone.utc)
        cutoff_epoch = (now - timedelta(minutes=silence_threshold_minutes)).timestamp()

        # Récupère tous les services avec score <= cutoff_epoch
        silent_services_with_scores = self.redis_client.zrangebyscore(
            "last_seen", "-inf", cutoff_epoch, withscores=True
        )

        headers = ["Service Fictif", "Dernier signe de vie (UTC)", "Inactif depuis (minutes)"]
        table_data = []

        for svc, ts_score in silent_services_with_scores:
            dt_last = datetime.fromtimestamp(ts_score, tz=timezone.utc)
            minutes_ago = (now - dt_last).total_seconds() / 60
            table_data.append([svc, dt_last.strftime("%Y-%m-%d %H:%M:%S"), f"{minutes_ago:.1f} min"])

        print(f"\n================================================================================")
        print(f"📌 REQUÊTE Q5 : Détection des services silencieux (Seuil d'inactivité : {silence_threshold_minutes} min)")
        print(f"   Moteur : Redis ZSET 'last_seen' (ZRANGEBYSCORE -inf {cutoff_epoch:.0f})")
        print(f"================================================================================")
        if table_data:
            print(tabulate(table_data, headers=headers, tablefmt="rounded_grid"))
            print(f"⚠️ Alerte : {len(table_data)} service(s) n'ont pas émis de journal récemment !")
        else:
            print("✅ Tous les services sont actifs et émettent normalement des logs.")
        return silent_services_with_scores

    def run_all(self):
        """Exécute une démonstration complète des 5 requêtes."""
        target_service = SERVICES[0]  # 'web'
        target_server = SERVEURS[0]   # 'srv-web-01'
        now = datetime.now(timezone.utc)

        self.execute_q1(service=target_service, dt_target=now)
        self.execute_q2(serveur=target_server, dt_target=now)
        self.execute_q3(service=target_service, dt_target=now)
        self.execute_q4(service=target_service, t_center=now - timedelta(minutes=15))
        self.execute_q5(silence_threshold_minutes=5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Exécuteur des requêtes Q1 à Q5 pour LogsCampus")
    parser.add_argument("--q1", action="store_true", help="Exécuter Q1 (Erreurs d'un service sur une heure)")
    parser.add_argument("--q2", action="store_true", help="Exécuter Q2 (Derniers logs d'un serveur)")
    parser.add_argument("--q3", action="store_true", help="Exécuter Q3 (Nombre d'erreurs par service)")
    parser.add_argument("--q4", action="store_true", help="Exécuter Q4 (Logs autour de t ± 5 min)")
    parser.add_argument("--q5", action="store_true", help="Exécuter Q5 (Services silencieux)")
    parser.add_argument("--all", action="store_true", help="Exécuter l'ensemble des requêtes Q1 à Q5")
    parser.add_argument("--service", type=str, default="web", help="Service cible pour Q1, Q3, Q4")
    parser.add_argument("--serveur", type=str, default="srv-web-01", help="Serveur cible pour Q2")
    parser.add_argument("--threshold", type=int, default=5, help="Seuil en minutes pour Q5")
    args = parser.parse_args()

    runner = LogsQueries()
    try:
        if args.q1:
            runner.execute_q1(service=args.service)
        elif args.q2:
            runner.execute_q2(serveur=args.serveur)
        elif args.q3:
            runner.execute_q3(service=args.service)
        elif args.q4:
            runner.execute_q4(service=args.service)
        elif args.q5:
            runner.execute_q5(silence_threshold_minutes=args.threshold)
        else:
            runner.run_all()
    finally:
        runner.close()
