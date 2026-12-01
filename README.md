# LogsCampus (Projet P20) – Centralisation des Journaux NoSQL avec Cassandra & Redis

[![Cassandra](https://img.shields.io/badge/Apache%20Cassandra-4.1-1f77b4.svg)](https://cassandra.apache.org/)
[![Redis](https://img.shields.io/badge/Redis-7%20Streams-red.svg)](https://redis.io/)
[![Python](https://img.shields.io/badge/Python-3.12-blue.svg)](https://python.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ed.svg)](https://www.docker.com/)

**LogsCampus (P20)** est une architecture NoSQL d'ingestion massive, de stockage durable et d'analyse temps-réel des journaux informatiques d'une université (serveurs web, messagerie, scolarité, authentification, bases de données).

Le système est conçu pour absorber des flux allant jusqu'à **10 millions d'événements** avec :
- **Redis Streams :** File d'attente d'ingestion tampon haute vélocité (`XADD`, `XREADGROUP`, `XACK`, `XAUTOCLAIM`).
- **Apache Cassandra :** Stockage distribué large-colonnes optimisé en écriture, avec **TTL de 14 jours** (1 209 600 s) et stratégie de compaction **TWCS** (*TimeWindowCompactionStrategy* sur 1 jour).
- **Index Redis en mémoire :** Structures `SET` pour le décompte idempotent d'erreurs (Q3) et `ZSET` pour la détection des services silencieux (Q5).
- **Workers Python asynchrones :** Ingestion par lots de ~500 messages, writes asynchrones et garantie absolue d'**idempotence** via des clés naturelles déterministes.
- **Banc d'essai de distribution (PACELC) :** Évaluation des performances et de la tolérance aux pannes sur 1 nœud vs cluster 3 nœuds (`RF = 3`), comparaison `ONE` vs `QUORUM` vs `ALL`.
- **Analytique (Pandas) :** Fréquence des erreurs, top 10 des messages récurrents et matrice de corrélation temporelle des incidents.

---

## 📁 Architecture du Projet

```text
LogsCampus/
├── docker-compose.yml              # Cluster Cassandra (1 à 3 nœuds) + Redis 7
├── schema.cql                      # Schéma CQL : Keyspace, tables Q1, Q2, Q4 avec TTL 14j et TWCS
├── config.py                       # Configuration unifiée (hosts, bucketing, templates de logs)
├── generator.py                    # Générateur de flux de logs (XADD) avec clés déterministes
├── worker.py                       # Worker d'ingestion (XREADGROUP, écritures Cassandra, XACK)
├── queries.py                      # Implémentation des 5 requêtes métier (Q1 à Q5)
├── test_idempotence.py             # Test formel prouvant le non-dédoublement après crash
├── benchmark_pacelc.py             # Banc d'essai automatique débit/latence et analyse PACELC
├── analytics.py                    # Analyses de données avancées (Pandas, corrélation pannes)
├── api_server.py                   # Serveur Web & API REST connecté à la maquette de supervision
├── web/
│   └── index.html                  # Interface Web interactive (5 vues : Pipeline, Q1-Q5, Analytique, Idempotence, PACELC)
├── requirements.txt                # Dépendances Python (cassandra-driver, redis, pandas, tabulate)
├── README.md                       # Guide de prise en main
└── docs/
    └── RAPPORT_P20_CASSANDRA_REDIS.md # Rapport complet de soutenance (justification des clés, TWCS, etc.)
```

---

## 🚀 Démarrage Rapide

### 1. Démarrer l'infrastructure Docker
Pour démarrer Redis et 1 nœud Cassandra de développement :
```bash
docker compose up -d redis cassandra-1
```
*Pour démarrer le cluster complet à 3 nœuds pour l'expérience PACELC :*
```bash
docker compose --profile cluster up -d
```

### 2. Initialiser le schéma Cassandra
Dès que Cassandra est prêt (attendre ~30 secondes après le démarrage des conteneurs) :
```bash
docker exec -i logscampus-cassandra-1 cqlsh -f /docker-entrypoint-initdb.d/schema.cql
```

### 3. Lancer les Workers d'ingestion
Dans un premier terminal :
```bash
python worker.py --id worker-1 --batch 500
```
*(Vous pouvez lancer plusieurs workers en parallèle dans des terminaux séparés, ils se partageront automatiquement la charge grâce au Consumer Group Redis).*

### 4. Générer des flux de logs
Dans un second terminal :
```bash
# Générer 20 000 logs de démonstration :
python generator.py --count 20000 --batch 1000
```

### 5. Lancer l'Interface Web de Supervision (Maquette connectée)
```bash
python api_server.py --port 8000
```
Ouvrez ensuite [http://127.0.0.1:8000](http://127.0.0.1:8000) dans votre navigateur. Si Cassandra ou Redis sont arrêtés, l'interface bascule automatiquement en **Mode Démo** ; dès que les conteneurs sont actifs, elle passe en **Mode Live**.

---

## 📊 Exécution des Requêtes Métier (Q1 à Q5)

Toutes les requêtes métier imposées par la fiche sont implémentées et formatées dans [`queries.py`](queries.py) :

```bash
# Exécuter une démonstration de toutes les requêtes (Q1 à Q5) :
python queries.py --all

# Ou interroger une requête spécifique :
python queries.py --q1 --service web       # Q1 : Erreurs d'un service sur une heure
python queries.py --q2 --serveur srv-web-01 # Q2 : Derniers logs d'un serveur
python queries.py --q3 --service web       # Q3 : Total exact d'erreurs (Redis SET)
python queries.py --q4 --service web       # Q4 : Logs autour d'un instant (t ± 5 min)
python queries.py --q5 --threshold 5       # Q5 : Services silencieux depuis > 5 min
```

---

## 🧪 Tests & Expériences Recommandées pour la Soutenance

### 1. Démonstration de l'Idempotence (Section 7)
Ce test simule un crash du worker avant l'envoi de l'accusé de réception (`XACK`) et montre qu'un rejeu complet n'ajoute aucun doublon grâce à l'UPSERT Cassandra et au `SET` Redis :
```bash
python test_idempotence.py
```

### 2. Banc d'essai PACELC (Section 6)
Mesure les débits d'écriture et les latences (moyenne, p95) selon le niveau de cohérence (`ONE`, `QUORUM`, `ALL`) :
```bash
python benchmark_pacelc.py --count 2000
```

### 3. Analyses de Données (Pandas) (Section 8)
Extrait le top 10 des messages les plus fréquents et calcule la matrice de corrélation des pannes en cascade :
```bash
python analytics.py
```

---

## 📖 Rapport de Soutenance
Consultez le document complet [`docs/RAPPORT_P20_CASSANDRA_REDIS.md`](docs/RAPPORT_P20_CASSANDRA_REDIS.md) qui contient toutes les justifications techniques (choix des clés composites, bucketing par heure, compaction TWCS, théorème PACELC, et les 6 pièges évités).
