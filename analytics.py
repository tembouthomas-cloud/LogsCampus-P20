"""
Module analytique pour LogsCampus (Section 8 de la fiche P20) :
1. Analyse des erreurs par service et par heure (Pandas groupby).
2. Top 10 des messages les plus fréquents (Redis ZSET 'messages_top').
3. Matrice de corrélation temporelle des incidents entre services (df.corr()).
"""

# config en premier → enregistre le reactor asyncio avant cassandra.cluster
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
import pandas as pd
import numpy as np
import redis
from cassandra.cluster import Cluster
from cassandra.io.asyncioreactor import AsyncioConnection
from tabulate import tabulate
from datetime import datetime, timezone, timedelta


def get_top_messages_data(r: redis.Redis, top_n: int = 10):
    """Extrait les N messages les plus récurrents depuis Redis ZSET 'messages_top'."""
    top_entries = r.zrevrange("messages_top", 0, top_n - 1, withscores=True)
    return [{"message": msg, "count": int(score)} for msg, score in top_entries]


def analyze_top_messages(r: redis.Redis, top_n: int = 10):
    """
    Extrait les N messages les plus récurrents depuis l'ensemble trié Redis (messages_top).
    """
    top_entries = get_top_messages_data(r, top_n=top_n)

    print("\n================================================================================")
    print(f"🏆 TOP {top_n} DES MESSAGES LES PLUS FRÉQUENTS (Redis ZSET 'messages_top')")
    print("================================================================================")
    if not top_entries:
        print("Aucun message indexé dans 'messages_top'.")
        return

    table_data = [[i + 1, item["message"], f"{item['count']:,}"] for i, item in enumerate(top_entries)]
    print(tabulate(table_data, headers=["Rang", "Message Normalisé", "Nombre d'occurrences"], tablefmt="rounded_grid"))


def get_errors_and_correlations_data():
    """
    Calcule le résumé des erreurs sur 12h et la matrice de corrélation de Pearson
    pour l'API web et le CLI.
    """
    cluster = Cluster(
        contact_points=CASSANDRA_HOSTS,
        port=CASSANDRA_PORT,
        connection_class=AsyncioConnection,
    )
    session = cluster.connect(CASSANDRA_KEYSPACE)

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
        return {"summary": [], "corr_services": [], "corr_matrix": [], "strong_correlations": []}

    df = pd.DataFrame(records)
    summary = df.groupby("service")["erreurs"].agg(["sum", "mean", "max"]).reset_index()
    summary = summary.sort_values(by="sum", ascending=False)
    summary_list = [
        {
            "service": row["service"],
            "total": int(row["sum"]),
            "mean": round(float(row["mean"]), 1),
            "max": int(row["max"]),
        }
        for _, row in summary.iterrows()
    ]

    pivot_df = df.pivot_table(index="heure", columns="service", values="erreurs", fill_value=0)
    corr_services = []
    corr_matrix_list = []
    strong_correlations = []

    if pivot_df.shape[0] > 1 and pivot_df.shape[1] > 1:
        corr_matrix = pivot_df.corr().fillna(0).round(2)
        corr_services = list(corr_matrix.columns)
        corr_matrix_list = [[float(v) for v in row] for row in corr_matrix.values]
        for i in range(len(corr_services)):
            for j in range(i + 1, len(corr_services)):
                c = float(corr_matrix.iloc[i, j])
                if not np.isnan(c) and c >= 0.7:
                    strong_correlations.append({"s1": corr_services[i], "s2": corr_services[j], "r": round(c, 2)})
        strong_correlations.sort(key=lambda x: x["r"], reverse=True)

    return {
        "summary": summary_list,
        "corr_services": corr_services,
        "corr_matrix": corr_matrix_list,
        "strong_correlations": strong_correlations,
        "summary_df": summary,
        "corr_df": pivot_df.corr().round(2) if corr_services else None,
    }


def analyze_errors_and_correlations():
    """
    Interroge les erreurs stockées, construit une table croisée heure × service,
    et calcule la matrice de corrélation de Pearson pour détecter les pannes en cascade.
    """
    print("\n================================================================================")
    print("📈 ANALYSE DES ERREURS PAR SERVICE ET HEURE (Pandas Groupby)")
    print("================================================================================")

    data = get_errors_and_correlations_data()
    if not data["summary"]:
        print("Pas assez de données d'erreurs réparties pour calculer des corrélations.")
        return

    summary_df = data["summary_df"].copy()
    summary_df.columns = ["Service", "Total Erreurs", "Moyenne / Heure", "Pic Max"]
    print(tabulate(summary_df, headers="keys", tablefmt="rounded_grid", showindex=False))

    if data["corr_df"] is not None:
        print("\n================================================================================")
        print("🔗 MATRICE DE CORRÉLATION DES PANNES (Incident Cross-Correlation df.corr())")
        print("================================================================================")
        print("Permet de détecter les pannes en cascade : deux services avec un score proche de 1.0")
        print("subissent des pics d'erreurs synchronisés (ex: base de données impactant le web).\n")
        print(tabulate(data["corr_df"], headers="keys", tablefmt="rounded_grid"))

        if data["strong_correlations"]:
            print("\n⚠️ Corrélation forte détectée (Pannes dépendantes suspectées) :")
            for item in data["strong_correlations"]:
                print(f"  • {item['s1']} ⟷ {item['s2']} : r = {item['r']:.2f}")


def get_analytics_data(top_n: int = 10):
    """Point d'entrée structuré pour l'API web."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
    top_messages = get_top_messages_data(r, top_n=top_n)
    corr_data = get_errors_and_correlations_data()
    return {
        "top_messages": top_messages,
        "summary": corr_data["summary"],
        "corr_services": corr_data["corr_services"],
        "corr_matrix": corr_data["corr_matrix"],
        "strong_correlations": corr_data["strong_correlations"],
    }


def run_all_analytics():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
    analyze_top_messages(r, top_n=10)
    analyze_errors_and_correlations()


if __name__ == "__main__":
    run_all_analytics()
