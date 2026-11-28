"""
Module analytique pour LogsCampus (Section 8 de la fiche P20) :
1. Analyse des erreurs par service et par heure (Pandas groupby).
2. Top 10 des messages les plus fréquents (Redis ZSET 'messages_top').
3. Matrice de corrélation temporelle des incidents entre services (df.corr()).
"""

import pandas as pd
import numpy as np
import redis
from cassandra.cluster import Cluster
from tabulate import tabulate
from datetime import datetime, timezone, timedelta

from config import (
    CASSANDRA_HOSTS,
    CASSANDRA_PORT,
    CASSANDRA_KEYSPACE,
    REDIS_HOST,
    REDIS_PORT,
    REDIS_DB,
    SERVICES,
    get_hour_bucket,
)


def analyze_top_messages(r: redis.Redis, top_n: int = 10):
    """
    Extrait les N messages les plus récurrents depuis l'ensemble trié Redis (messages_top).
    """
    top_entries = r.zrevrange("messages_top", 0, top_n - 1, withscores=True)

    print("\n================================================================================")
    print(f"🏆 TOP {top_n} DES MESSAGES LES PLUS FRÉQUENTS (Redis ZSET 'messages_top')")
    print("================================================================================")
    if not top_entries:
        print("Aucun message indexé dans 'messages_top'.")
        return

    table_data = [[i + 1, msg, f"{int(score):,}"] for i, (msg, score) in enumerate(top_entries)]
    print(tabulate(table_data, headers=["Rang", "Message Normalisé", "Nombre d'occurrences"], tablefmt="rounded_grid"))


def analyze_errors_and_correlations():
    """
    Interroge les erreurs stockées, construit une table croisée heure × service,
    et calcule la matrice de corrélation de Pearson pour détecter les pannes en cascade.
    """
    print("\n================================================================================")
    print("📈 ANALYSE DES ERREURS PAR SERVICE ET HEURE (Pandas Groupby)")
    print("================================================================================")

    cluster = Cluster(contact_points=CASSANDRA_HOSTS, port=CASSANDRA_PORT)
    session = cluster.connect(CASSANDRA_KEYSPACE)

    # Récupération des erreurs sur les 12 dernières tranches horaires
    now = datetime.now(timezone.utc)
    hour_buckets = [get_hour_bucket(now - timedelta(hours=i)) for i in range(12)]

    records = []
    cql = "SELECT count(*) FROM logs_by_service_level_hour WHERE service = %s AND niveau = 'ERROR' AND heure = %s"

    for h in hour_buckets:
        for svc in SERVICES:
            res = session.execute(cql, (svc, h)).one()[0]
            if res > 0:
                records.append({
                    "heure": h.strftime("%Y-%m-%d %H:00"),
                    "service": svc,
                    "erreurs": res,
                })

    cluster.shutdown()

    if not records:
        print("Pas assez de données d'erreurs réparties pour calculer des corrélations.")
        return

    df = pd.DataFrame(records)

    # 1. Tableau synthétique par service
    summary = df.groupby("service")["erreurs"].agg(["sum", "mean", "max"]).reset_index()
    summary.columns = ["Service", "Total Erreurs", "Moyenne / Heure", "Pic Max"]
    summary = summary.sort_values(by="Total Erreurs", ascending=False)
    print(tabulate(summary, headers="keys", tablefmt="rounded_grid", showindex=False))

    # 2. Tableau croisé dynamique : Heure x Service
    pivot_df = df.pivot_table(index="heure", columns="service", values="erreurs", fill_value=0)

    # 3. Matrice de corrélation
    if pivot_df.shape[0] > 1 and pivot_df.shape[1] > 1:
        corr_matrix = pivot_df.corr().round(2)
        print("\n================================================================================")
        print("🔗 MATRICE DE CORRÉLATION DES PANNES (Incident Cross-Correlation df.corr())")
        print("================================================================================")
        print("Permet de détecter les pannes en cascade : deux services avec un score proche de 1.0")
        print("subissent des pics d'erreurs synchronisés (ex: base de données impactant le web).\n")
        print(tabulate(corr_matrix, headers="keys", tablefmt="rounded_grid"))

        # Extraction des corrélations les plus fortes (> 0.7 hors diagonale)
        correlations = []
        services = corr_matrix.columns
        for i in range(len(services)):
            for j in range(i + 1, len(services)):
                c = corr_matrix.iloc[i, j]
                if not np.isnan(c) and c >= 0.7:
                    correlations.append((services[i], services[j], c))

        if correlations:
            print("\n⚠️ Corrélation forte détectée (Pannes dépendantes suspectées) :")
            for s1, s2, coef in sorted(correlations, key=lambda x: x[2], reverse=True):
                print(f"  • {s1} ⟷ {s2} : r = {coef:.2f}")


def run_all_analytics():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
    analyze_top_messages(r, top_n=10)
    analyze_errors_and_correlations()


if __name__ == "__main__":
    run_all_analytics()
