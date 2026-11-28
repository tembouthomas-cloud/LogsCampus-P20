"""
Configuration centralisée du projet P20 - LogsCampus
Gère les paramètres de connexion à Cassandra, Redis, et les constantes de modélisation NoSQL.
"""

import os
from datetime import datetime, timezone
import hashlib

# ==============================================================================
# 1. PARAMÈTRES RÉSEAU ET CONNEXION
# ==============================================================================

# Hôtes Cassandra (séparés par virgule, ex: '127.0.0.1' ou 'cassandra-1,cassandra-2')
CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "127.0.0.1").split(",")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", 9042))
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "logscampus")

# Hôte Redis
REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
REDIS_DB = int(os.getenv("REDIS_DB", 0))

# ==============================================================================
# 2. NOMMAGE DES FLUX ET GROUPES REDIS STREAMS
# ==============================================================================
REDIS_STREAM_KEY = "logs_stream"
REDIS_CONSUMER_GROUP = "workers_group"

# ==============================================================================
# 3. RÉTENTION ET COMPACTION CASSANDRA
# ==============================================================================
# 14 jours de rétention par défaut = 14 * 86 400 = 1 209 600 secondes
DEFAULT_TTL_SECONDS = int(os.getenv("LOG_TTL_SECONDS", 1209600))

# ==============================================================================
# 4. INFRASTRUCTURE SIMULÉE DU CAMPUS
# ==============================================================================
SERVICES = [
    "web",
    "scolarite",
    "messagerie",
    "auth",
    "bibliotheque",
    "intranet",
    "dns",
    "proxy",
    "database",
    "wifi",
]

SERVEURS = [
    "srv-web-01",
    "srv-web-02",
    "srv-app-01",
    "srv-app-02",
    "srv-mail-01",
    "srv-mail-02",
    "srv-auth-01",
    "srv-db-01",
    "srv-db-02",
    "gw-border-01",
]

NIVEAUX = ["INFO", "WARN", "ERROR"]

# Probabilités de répartition des niveaux (80% INFO, 15% WARN, 5% ERROR)
NIVEAUX_WEIGHTS = [0.80, 0.15, 0.05]

# Messages types par niveau
MESSAGES_TEMPLATES = {
    "INFO": [
        "Requête HTTP 200 GET {path} exécutée en {lat}ms",
        "Connexion utilisateur réussie pour {uid}",
        "Bail DHCP renouvelé pour le client {ip}",
        "Synchronisation horaire NTP réussie avec le serveur ntp.campus.lan",
        "Ressource pédagogique téléchargée (taille: {size} Ko)",
        "Job de sauvegarde incrémentale terminé avec succès",
    ],
    "WARN": [
        "Temps de réponse supérieur au seuil normal ({lat}ms > 1000ms)",
        "Tentative de connexion échouée (mot de passe incorrect) pour {uid}",
        "Consommation mémoire élevée sur le processus {pid} ({mem}%)",
        "Espace disque disponible inférieur à 15% sur la partition /var/log",
        "Certificat SSL arrivant à expiration dans 7 jours",
        "File d'attente de messages saturée ({count} messages en attente)",
    ],
    "ERROR": [
        "Échec de connexion à la base de données PostgreSQL: Connection refused",
        "Erreur interne 500 sur la route {path}: NullPointerException",
        "Session TLS interrompue inopinément par le client distant",
        "Service d'authentification LDAP indisponible (délai dépassé)",
        "Transaction financière rejetée: communication passerelle bancaire interrompue",
        "Panne de disque SMART détectée sur le volume /data",
    ],
}

# ==============================================================================
# 5. FONCTIONS UTILITAIRES DE BUCKETING ET IDEMPOTENCE
# ==============================================================================

def get_hour_bucket(dt: datetime) -> datetime:
    """Tronque la date à l'heure pile (ex: 2026-11-28 14:00:00).
    Sert de clé de partition pour éviter les partitions chaudes (hot partitions)."""
    return dt.replace(minute=0, second=0, microsecond=0)


def get_day_bucket(dt: datetime) -> datetime:
    """Tronque la date au jour pile (ex: 2026-11-28 00:00:00)."""
    return dt.replace(hour=0, minute=0, second=0, microsecond=0)


def generate_natural_log_id(serveur: str, ts: datetime, seq: int) -> str:
    """
    Génère un identifiant déterministe (clé naturelle stable).
    Format : {serveur}_{timestamp_epoch_ms}_{seq}
    Garantit l'idempotence : si un lot est rejoué, le même log produit exactement
    le même log_id, ce qui déclenche un UPSERT sans duplication dans Cassandra.
    """
    ts_ms = int(ts.timestamp() * 1000)
    return f"{serveur}_{ts_ms}_{seq:06d}"
