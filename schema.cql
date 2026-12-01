-- =============================================================================
-- PROJET P20 - LOGSCAMPUS : SCHÉMA CASSANDRA COMPLET (CQL)
-- Modélisation Query-First, TTL 14 jours et Compaction TWCS
-- =============================================================================

-- 1. CRÉATION DU KEYSPACE
-- replication_factor = 1 pour développement local (1 nœud Cassandra)
-- Passez à 3 pour un vrai cluster 3 nœuds (docker compose --profile cluster up -d)
CREATE KEYSPACE IF NOT EXISTS logscampus
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE logscampus;

-- =============================================================================
-- 2. TABLE POUR LA REQUÊTE Q1 : Erreurs d'un service sur une heure
-- Clé de partition : (service, niveau, heure)
-- Clé de clustering : ts DESC (logs les plus récents en premier), log_id ASC
-- =============================================================================
CREATE TABLE IF NOT EXISTS logs_by_service_level_hour (
    service text,
    niveau text,
    heure timestamp,    -- Bucket d'une heure (ex: 2026-11-28 14:00:00+0000)
    ts timestamp,       -- Horodatage exact de l'événement
    log_id text,        -- Clé naturelle déterministe pour l'idempotence (serveur_ts_seq)
    serveur text,
    message text,
    PRIMARY KEY ((service, niveau, heure), ts, log_id)
) WITH CLUSTERING ORDER BY (ts DESC, log_id ASC)
  AND default_time_to_live = 1209600 -- 14 jours (14 * 86 400 s)
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  };

-- =============================================================================
-- 3. TABLE POUR LA REQUÊTE Q2 : Derniers journaux d'un serveur
-- Clé de partition : (serveur, jour)
-- Clé de clustering : ts DESC (affichage chronologique inversé), log_id ASC
-- =============================================================================
CREATE TABLE IF NOT EXISTS logs_by_server (
    serveur text,
    jour timestamp,     -- Bucket d'un jour (ex: 2026-11-28 00:00:00+0000)
    ts timestamp,
    log_id text,
    service text,
    niveau text,
    message text,
    PRIMARY KEY ((serveur, jour), ts, log_id)
) WITH CLUSTERING ORDER BY (ts DESC, log_id ASC)
  AND default_time_to_live = 1209600 -- 14 jours
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  };

-- =============================================================================
-- 4. TABLE POUR LA REQUÊTE Q4 : Journaux autour d'un instant (t - 5 min à t + 5 min)
-- Clé de partition : (service, heure)
-- Clé de clustering : ts ASC (pour balayer un intervalle continu t-5min à t+5min), log_id ASC
-- =============================================================================
CREATE TABLE IF NOT EXISTS logs_by_service_hour (
    service text,
    heure timestamp,    -- Bucket d'une heure
    ts timestamp,
    log_id text,
    serveur text,
    niveau text,
    message text,
    PRIMARY KEY ((service, heure), ts, log_id)
) WITH CLUSTERING ORDER BY (ts ASC, log_id ASC)
  AND default_time_to_live = 1209600 -- 14 jours
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  };
