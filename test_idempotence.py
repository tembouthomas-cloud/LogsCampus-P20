"""
Démonstration et vérification formelle de l'IDEMPOTENCE (Section 7 de la fiche P20).
Prouve qu'un rejeu de lot après incident (sans XACK) n'engendre AUCUN doublon
grâce au comportement UPSERT de Cassandra et aux clés naturelles déterministes.
"""

from datetime import datetime, timezone
# config en premier → enregistre le reactor asyncio avant cassandra.cluster
from config import (
    CASSANDRA_HOSTS,
    CASSANDRA_PORT,
    CASSANDRA_KEYSPACE,
    REDIS_HOST,
    REDIS_PORT,
    REDIS_DB,
    get_hour_bucket,
    generate_natural_log_id,
)
from cassandra.cluster import Cluster
from cassandra import ConsistencyLevel
from cassandra.io.asyncioreactor import AsyncioConnection
import redis
from tabulate import tabulate


def run_idempotence_proof(verbose: bool = True):
    if verbose:
        print("================================================================================")
        print("🔬 TEST ET PREUVE FORMELLE D'IDEMPOTENCE (Projet P20 - LogsCampus)")
        print("================================================================================")
        print("Scénario testé :")
        print("  1. Écriture d'un lot de logs de test avec des clés naturelles déterministes.")
        print("  2. Comptage exact dans Cassandra et dans le SET Redis d'erreurs (Q3).")
        print("  3. Simulation d'un crash avant l'envoi de l'accusé de réception (XACK).")
        print("  4. Rejeu complet du lot par un second worker.")
        print("  5. Constat : le nombre total de lignes reste strictement identique (UPSERT).")
        print("================================================================================\n")

    cluster = Cluster(
        contact_points=CASSANDRA_HOSTS,
        port=CASSANDRA_PORT,
        connection_class=AsyncioConnection,
    )
    session = cluster.connect(CASSANDRA_KEYSPACE)
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)

    test_service = "scolarite_test_idemp"
    test_server = "srv-test-01"
    now = datetime.now(timezone.utc).replace(minute=30, second=0, microsecond=0)
    heure_bucket = get_hour_bucket(now)
    heure_str = heure_bucket.strftime("%Y%m%d%H")
    redis_err_key = f"erreurs:{test_service}:{heure_str}"

    # Nettoyage initial des données de test
    session.execute(
        "DELETE FROM logs_by_service_level_hour WHERE service = %s AND niveau = 'ERROR' AND heure = %s",
        (test_service, heure_bucket),
    )
    r.delete(redis_err_key)

    # 1. Génération d'un lot fixe de 10 logs avec clés déterministes
    batch_size = 10
    test_logs = []
    for seq in range(1, batch_size + 1):
        log_id = generate_natural_log_id(test_server, now, seq)
        test_logs.append({
            "service": test_service,
            "niveau": "ERROR",
            "heure": heure_bucket,
            "ts": now,
            "log_id": log_id,
            "serveur": test_server,
            "message": f"Erreur critique simulée pour test d'idempotence #{seq}",
        })

    insert_stmt = session.prepare(
        """
        INSERT INTO logs_by_service_level_hour (service, niveau, heure, ts, log_id, serveur, message)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """
    )

    def write_batch(label: str):
        if verbose:
            print(f"[{label}] Écriture des {batch_size} logs dans Cassandra et Redis...")
        for log in test_logs:
            session.execute(insert_stmt, (
                log["service"],
                log["niveau"],
                log["heure"],
                log["ts"],
                log["log_id"],
                log["serveur"],
                log["message"],
            ))
            # Q3 : Comptage idempotent Redis via SET SADD
            r.sadd(redis_err_key, log["log_id"])

    # Étape 1 : Premier passage (Worker initial)
    write_batch("PASSE 1 - Worker Principal")

    # Mesures après Passe 1
    count_cql_1 = session.execute(
        "SELECT count(*) FROM logs_by_service_level_hour WHERE service = %s AND niveau = 'ERROR' AND heure = %s",
        (test_service, heure_bucket),
    ).one()[0]
    count_redis_1 = r.scard(redis_err_key)

    if verbose:
        print(f"  ➔ Lignes présentes dans Cassandra : {count_cql_1}")
        print(f"  ➔ Compteur d'erreurs Redis (SCARD) : {count_redis_1}")

    # Étape 2 : Simulation de panne avant XACK, rejeu complet du lot
    if verbose:
        print("\n⚠️  [SIMULATION PANNE] Le worker plante AVANT l'envoi du XACK...")
        print("🔄 Le lot est réattribué et rejoué par un second worker...")
    write_batch("PASSE 2 - Rejeu après panne")

    # Mesures après Passe 2
    count_cql_2 = session.execute(
        "SELECT count(*) FROM logs_by_service_level_hour WHERE service = %s AND niveau = 'ERROR' AND heure = %s",
        (test_service, heure_bucket),
    ).one()[0]
    count_redis_2 = r.scard(redis_err_key)

    if verbose:
        print(f"  ➔ Lignes présentes dans Cassandra : {count_cql_2}")
        print(f"  ➔ Compteur d'erreurs Redis (SCARD) : {count_redis_2}")

    passed = (count_cql_1 == count_cql_2 == batch_size and count_redis_1 == count_redis_2 == batch_size)
    cql_verdict = "✅ IDENTIQUE (UPSERT sans doublon)" if count_cql_1 == count_cql_2 == batch_size else "❌ DUPLICATION"
    redis_verdict = "✅ IDENTIQUE (SADD idempotent)" if count_redis_1 == count_redis_2 == batch_size else "❌ DUPLICATION"

    # Tableau comparatif
    comparison_table = [
        ["Cassandra (Lignes dans la partition)", batch_size, count_cql_1, count_cql_2, cql_verdict],
        [f"Redis SET ({redis_err_key})", batch_size, count_redis_1, count_redis_2, redis_verdict],
    ]

    if verbose:
        print("\n" + tabulate(
            comparison_table,
            headers=["Composant de stockage", "Attendu", "Après 1ère écriture", "Après Rejeu (Crash simulé)", "Verdict"],
            tablefmt="rounded_grid",
        ))
        if passed:
            print("\n🎉 CONCLUSION DU TEST : IDEMPOTENCE PARFAITEMENT DÉMONTRÉE !")
            print("Grâce à la clé primaire ((service, niveau, heure), ts, log_id), Cassandra a écrasé")
            print("la ligne existante sans créer de doublon. L'opération est 100% idempotente.")
        else:
            print("\n❌ ÉCHEC DU TEST : Duplication détectée !")

    cluster.shutdown()
    return {
        "passed": passed,
        "expected": batch_size,
        "rows": [
            {"component": "Cassandra · logs_by_service_level_hour", "expected": batch_size, "pass1": int(count_cql_1), "pass2": int(count_cql_2), "verdict": cql_verdict},
            {"component": f"Redis SET · {redis_err_key}", "expected": batch_size, "pass1": int(count_redis_1), "pass2": int(count_redis_2), "verdict": redis_verdict},
        ],
    }


if __name__ == "__main__":
    run_idempotence_proof()
