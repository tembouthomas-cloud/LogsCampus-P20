"""
Banc d'essai de distribution et cohérence (Section 6 de la fiche P20).
Mesure le débit d'écriture (lignes/s) et les latences (moyenne, p95)
pour différents niveaux de cohérence (ONE, QUORUM, ALL) et illustre le théorème PACELC.
"""

import argparse
import time
from datetime import datetime, timezone
import numpy as np
from tabulate import tabulate

# config en premier → enregistre le reactor asyncio avant cassandra.cluster
from config import (
    CASSANDRA_HOSTS,
    CASSANDRA_PORT,
    CASSANDRA_KEYSPACE,
    get_hour_bucket,
    generate_natural_log_id,
)
from cassandra.cluster import Cluster
from cassandra import ConsistencyLevel, Unavailable, WriteTimeout
from cassandra.io.asyncioreactor import AsyncioConnection


def benchmark_consistency_level(session, consistency_level: ConsistencyLevel, num_records: int = 2000):
    """
    Exécute un banc d'essai d'écritures pour un niveau de cohérence donné.
    Retourne (débit, latence_moyenne_ms, latence_p95_ms, statut).
    """
    insert_stmt = session.prepare(
        """
        INSERT INTO logs_by_service_level_hour (service, niveau, heure, ts, log_id, serveur, message)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """
    )
    insert_stmt.consistency_level = consistency_level

    now = datetime.now(timezone.utc)
    heure_bucket = get_hour_bucket(now)
    service = "benchmark_svc"
    serveur = "srv-bench-01"

    latencies_ms = []
    failed_writes = 0
    t_start = time.perf_counter()

    for i in range(1, num_records + 1):
        log_id = generate_natural_log_id(serveur, now, i)
        t0 = time.perf_counter()
        try:
            session.execute(insert_stmt, (
                service,
                "INFO",
                heure_bucket,
                now,
                log_id,
                serveur,
                f"Benchmark write operation test #{i}",
            ))
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        except (Unavailable, WriteTimeout) as e:
            failed_writes += 1
            if failed_writes == 1:
                print(f"    ⚠️ Exception attendue levée par Cassandra : {type(e).__name__} ({e})")
            if failed_writes >= 5:
                # Échec systématique attendu (ex: ALL avec nœud éteint)
                return 0, 0, 0, f"ÉCHEC SYSTÉMATIQUE ({type(e).__name__})"

    t_total = time.perf_counter() - t_start

    if failed_writes > 0:
        return 0, 0, 0, f"Échec ({failed_writes}/{num_records} requêtes rejetées)"

    throughput = num_records / t_total if t_total > 0 else 0
    avg_latency = float(np.mean(latencies_ms))
    p95_latency = float(np.percentile(latencies_ms, 95))

    return throughput, avg_latency, p95_latency, "SUCCÈS"


def run_pacelc_benchmarks(sample_size: int = 2000, verbose: bool = True):
    if verbose:
        print("================================================================================")
        print("⚡ BANC D'ESSAI DE DISTRIBUTION ET COHÉRENCE (P20 - Théorème PACELC)")
        print("================================================================================")
        print(f"Connexion au cluster Cassandra sur {CASSANDRA_HOSTS}:{CASSANDRA_PORT}...")
    cluster = Cluster(
        contact_points=CASSANDRA_HOSTS,
        port=CASSANDRA_PORT,
        connection_class=AsyncioConnection,
    )
    session = cluster.connect(CASSANDRA_KEYSPACE)

    # Récupération de l'état des nœuds connectés
    hosts = cluster.metadata.all_hosts()
    active_nodes_count = sum(1 for h in hosts if h.is_up)
    if verbose:
        print(f"Nœuds actifs détectés dans le cluster : {active_nodes_count} / {len(hosts)}")

    levels_to_test = [
        ("ONE", ConsistencyLevel.ONE, "Choix Latence (L) dans PACELC"),
        ("QUORUM", ConsistencyLevel.QUORUM, "Choix Cohérence (C), majorité (2/3)"),
        ("ALL", ConsistencyLevel.ALL, "Cohérence absolue (3/3 répliques)"),
    ]

    results_table = []
    structured_results = []

    for level_label, level, description in levels_to_test:
        name = f"ConsistencyLevel.{level_label}"
        if verbose:
            print(f"\n[Test en cours] Niveau : {name} ({sample_size} écritures)...")
        th, avg_l, p95_l, status = benchmark_consistency_level(session, level, num_records=sample_size)

        structured_results.append({
            "level": level_label,
            "throughput": round(th, 1),
            "avg_ms": round(avg_l, 2),
            "p95_ms": round(p95_l, 2),
            "status": status,
            "description": description,
        })

        if "ÉCHEC" in status:
            results_table.append([name, "0 (Bloqué)", "—", "—", status, description])
        else:
            results_table.append([
                name,
                f"{th:,.0f} logs/s",
                f"{avg_l:.2f} ms",
                f"{p95_l:.2f} ms",
                status,
                description,
            ])

    if verbose:
        print("\n================================================================================")
        print("📊 RÉSULTATS DU BENCHMARK CASSANDRA & ANALYSE PACELC")
        print("================================================================================")
        headers = ["Niveau Cohérence", "Débit d'écriture", "Latence Moyenne", "Latence p95", "Statut", "Interprétation PACELC"]
        print(tabulate(results_table, headers=headers, tablefmt="rounded_grid"))

        print("\n💡 RAPPEL POUR LE RAPPORT DE SOUTENANCE :")
        print(" • ONE    : Plus rapide car une seule réplique acquitte. Choix 'L' (Latency) de PACELC.")
        print(" • QUORUM : Exige la majorité (floor(RF/2)+1 = 2 répliques sur 3). Choix 'C' (Consistency).")
        print(" • Si 1 nœud est coupé : QUORUM fonctionne encore (2 répliques vivantes) alors que ALL échoue immédiatement.")

    cluster.shutdown()
    return {
        "active_nodes": active_nodes_count,
        "total_nodes": len(hosts),
        "results": structured_results,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Benchmark de cohérence et débit pour Cassandra (PACELC)")
    parser.add_argument("--count", type=int, default=2000, help="Nombre d'écritures par niveau (défaut: 2 000)")
    args = parser.parse_args()

    run_pacelc_benchmarks(sample_size=args.count)
