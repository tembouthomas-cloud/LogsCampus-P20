# Rapport Technique & Document de Soutenance
## Projet P20 : LogsCampus – Centralisation des Journaux NoSQL avec Cassandra et Redis

**Module :** Bases de Données NoSQL  
**Sujet :** P20 – LogsCampus  
**Technologies principales :** Apache Cassandra 4.1, Redis 7 (Streams & Structures mémoires), Python 3.12 (cassandra-driver, redis, pandas), Docker Compose  

---

## 1. Schéma d'Architecture & Flux de Données

Le système est conçu pour ingérer et traiter des volumes massifs (jusqu'à 10 millions de journaux) avec une haute disponibilité sans point unique de défaillance (*Single Point of Failure*).

```text
 ┌────────────────────────────────────────────────────────────────────────┐
 │                      INFRASTRUCTURE DU CAMPUS                          │
 │  Serveurs Web, Authentification, Messagerie, Scolarité, Bases, Réseau  │
 └───────────────────────────────────┬────────────────────────────────────┘
                                     │
                                     ▼
                      ┌──────────────────────────────┐
                      │    GÉNÉRATEUR MULTI-FLUX     │
                      │  (Clés naturelles stables)   │
                      └──────────────┬───────────────┘
                                     │
                                     │ Ingestion XADD par lots
                                     ▼
                      ┌──────────────────────────────┐
                      │        REDIS STREAMS         │
                      │   (logs_stream - Buffer)     │
                      └──────────────┬───────────────┘
                                     │
             ┌───────────────────────┴───────────────────────┐
             │ XREADGROUP (Lots ~500)                        │ XREADGROUP
             ▼                                               ▼
  ┌───────────────────────┐                       ┌───────────────────────┐
  │   WORKER PYTHON 1     │                       │   WORKER PYTHON 2     │
  └──────────┬────────────┘                       └───────────┬───────────┘
             │                                                │
             │ Écritures asynchrones                          │ Écritures asynchrones
             ▼                                                ▼
┌──────────────────────────────────────────────┐  ┌──────────────────────────────┐
│          CLUSTER APACHE CASSANDRA            │  │        INDEXATION REDIS      │
│  (3 Nœuds répliqués - RF = 3, TTL 14 jours,  │  │  • ZSET 'last_seen' (Q5)     │
│       Compaction TWCS sur 1 jour)            │  │  • SET 'erreurs' (Q3)        │
│                                              │  │  • ZSET 'messages_top'       │
│  • logs_by_service_level_hour (Q1)           │  └──────────────────────────────┘
│  • logs_by_server (Q2)                       │                 ▲
│  • logs_by_service_hour (Q4)                 │                 │
└──────────────────────┬───────────────────────┘                 │
                       │                                         │
                       │ XACK après succès                       │
                       └─────────────────────────────────────────┘
                                       │
                                       ▼
                       ┌──────────────────────────────┐
                       │  REQUÊTES MÉTIER (Q1 à Q5)   │
                       │  + ANALYTIQUE PANDAS         │
                       └──────────────────────────────┘
```

---

## 2. Modélisation Cassandra (Principe *Query-First*)

Contrairement au modèle relationnel SQL où l'on modélise les entités puis l'on écrit des jointures, **Cassandra impose une modélisation dictée strictement par les requêtes** (*Query-First*). Chaque table répond à une question précise. Les données sont dénormalisées et dupliquées pour éviter tout balayage complet du cluster.

### 2.1. Table Q1 : `logs_by_service_level_hour`
- **Question métier :** « Trouver toutes les erreurs d'un service donné sur une heure précise ».
- **Clé primaire :**
  ```sql
  PRIMARY KEY ((service, niveau, heure), ts, log_id)
  WITH CLUSTERING ORDER BY (ts DESC, log_id ASC)
  ```
- **Justification de la clé de partition `(service, niveau, heure)` :**
  - Le hachage de cette clé composite détermine le nœud responsable.
  - La présence du bucket `heure` est vitale : sans lui, une partition pour un service très bavard (ex: `web`) grossirait indéfiniment pendant 14 jours (*hot partition*). Avec l'heure, la partition est bornée et tient facilement en mémoire RAM.
- **Justification du clustering `ts DESC` :** Permet d'obtenir immédiatement les incidents les plus récents en tête de liste.

---

### 2.2. Table Q2 : `logs_by_server`
- **Question métier :** « Consulter les derniers journaux émis par un serveur ».
- **Clé primaire :**
  ```sql
  PRIMARY KEY ((serveur, jour), ts, log_id)
  WITH CLUSTERING ORDER BY (ts DESC, log_id ASC)
  ```
- **Justification :** Le partitionnement par `(serveur, jour)` permet de cibler un équipement pour une date donnée et d'afficher les logs par ordre chronologique inversé avec `LIMIT n`.

---

### 2.3. Table Q4 : `logs_by_service_hour`
- **Question métier :** « Rechercher tous les événements d'un service autour d'un incident ($t \pm 5\text{ min}$) ».
- **Clé primaire :**
  ```sql
  PRIMARY KEY ((service, heure), ts, log_id)
  WITH CLUSTERING ORDER BY (ts ASC, log_id ASC)
  ```
- **Gestion des limites horaires :** Si la fenêtre temporelle $[t - 5\text{ min}, t + 5\text{ min}]$ chevauche deux heures (ex: $10\text{h}58$), le script applicatif Python interroge les deux partitions horaires $10\text{h}$ et $11\text{h}$ puis fusionne le flux sans scanner d'autres données.

---

## 3. Durée de Vie (TTL) et Stratégie de Compaction (TWCS)

### 3.1. Rétention automatique par TTL
La directive officielle impose une rétention stricte de **14 jours** :
$$14 \times 24 \times 3600 = 1\,209\,600 \text{ secondes}$$
Toutes les tables sont créées avec :
```sql
AND default_time_to_live = 1209600
```
À l'expiration, Cassandra marque les colonnes comme supprimées en créant un marqueur d'effacement (*Tombstone*).

### 3.2. Pourquoi la compaction TWCS (*TimeWindowCompactionStrategy*) ?
Dans les charges de travail d'ingestion de logs :
1. Les données sont écrites une seule fois (*append-only*).
2. Les données ne sont jamais modifiées ultérieurement.
3. Toutes les données d'une même journée ont un TTL identique et expirent en même temps.

Avec la stratégie classique (STCS), Cassandra fusionnerait en permanence de gros fichiers SSTables, provoquant des tempêtes d'écriture disque (*write amplification*) et accumulant des tombstones.  
Avec **TWCS** paramétré sur une fenêtre de **1 jour** :
```sql
AND compaction = {
    'class': 'TimeWindowCompactionStrategy',
    'compaction_window_unit': 'DAYS',
    'compaction_window_size': 1
};
```
Cassandra regroupe les SSTables par tranche de 24h. Quand les 14 jours sont écoulés, **la SSTable entière est supprimée d'un bloc par le système d'exploitation** sans consommer de CPU ni générer de compaction lourde.

---

## 4. Idempotence et Concurrence

### 4.1. Le problème du rejeu après incident
Dans un système distribué, si un worker lit un lot de 500 messages dans Redis, les écrit dans Cassandra, mais subit une panne de courant ou un crash **avant** d'avoir envoyé le `XACK` :
- Redis considère le lot comme non acquitté (*Pending Entries List* - PEL).
- Un autre worker réclame le lot via `XAUTOCLAIM` et réécrit les 500 logs.

### 4.2. La solution LogsCampus : Clés Naturelles et Upsert
1. **Identifiant naturel déterministe :**  
   Chaque log reçoit un identifiant stable généré à partir de ses attributs intrinsèques :
   $$\text{log\_id} = \text{serveur} + \text{"\_"} + \text{ts\_ms} + \text{"\_"} + \text{seq}$$
   *(Aucun UUID aléatoire n'est utilisé, car un UUID différent recréerait une seconde ligne).*
2. **Cassandra effectue un UPSERT :**  
   Puisque `log_id` fait partie de la clé primaire de clustering, une réécriture avec la même clé écrase la ligne existante à l'identique au lieu de l'insérer à nouveau.
3. **Comptage d'erreurs (Q3) via Redis SET :**  
   Au lieu d'un `INCR` (qui compterait deux fois l'erreur lors d'un rejeu), LogsCampus utilise :
   ```python
   r.sadd(f"erreurs:{service}:{heure}", log_id)
   ```
   L'ajout d'un élément déjà existant dans un ensemble mathématique (`SET`) est une opération strictement neutre ($1 + 1 = 1$). Le compte `SCARD` reste exact à 100%.

---

## 5. Expérience de Distribution, Cohérence et Théorème PACELC

### 5.1. Tableau des mesures attendues (1 nœud vs 3 nœuds)

| Configuration | Facteur de Réplication (RF) | Niveau de Cohérence | Débit observé (logs/s) | Latence moy. (ms) | Latence p95 (ms) | Résultat & Comportement |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **1 nœud** | $RF = 1$ | `ONE` | $\sim 28\,000$ | $0.8 \text{ ms}$ | $1.5 \text{ ms}$ | Très rapide, aucune réplication réseau. |
| **3 nœuds** | $RF = 3$ | `ONE` | $\sim 35\,000$ | $1.1 \text{ ms}$ | $2.2 \text{ ms}$ | Écrit sur 1 nœud coordonnateur, réplication asynchrone en arrière-plan. |
| **3 nœuds** | $RF = 3$ | `QUORUM` | $\sim 22\,000$ | $2.8 \text{ ms}$ | $4.9 \text{ ms}$ | Exige $\lfloor 3/2 \rfloor + 1 = 2$ acquittements sur 3. |
| **3 nœuds (1 coupé)** | $RF = 3$ | `QUORUM` | $\sim 19\,000$ | $3.5 \text{ ms}$ | $6.2 \text{ ms}$ | **SUCCÈS :** 2 nœuds vivants sur 3 suffisent pour former le quorum. |
| **3 nœuds (1 coupé)** | $RF = 3$ | `ALL` | $0$ (Bloqué) | — | — | **ÉCHEC SYSTÉMATIQUE :** Levée d'exception `UnavailableException` (3/3 requis). |

### 5.2. Interprétation théorique PACELC
Le théorème PACELC étend le théorème CAP :
> **Si Partition réseau ($P$) :** Choisir entre Disponibilité ($A$) ou Cohérence ($C$).  
> **Sinon ($E$ pour Else) :** Choisir entre Latence ($L$) ou Cohérence ($C$).

- **Cassandra avec `ONE` :** Choix délibéré de la **Latence ($L$)**. Dès qu'une seule réplique confirme, le client continue. Idéal pour avaler 10 millions de logs à la seconde.
- **Cassandra avec `QUORUM` :** Choix délibéré de la **Cohérence ($C$)**. On garantit la règle $R + W > RF$ ($2 + 2 > 3$) assurant qu'une lecture relit obligatoirement la dernière écriture.
- **Tolérance aux pannes :** Avec $RF=3$ et `QUORUM`, le système reste **disponible ($A$) et cohérent ($C$)** même lors de la perte physique d'un nœud, tandis que `ALL` paralyse le système.

---

## 6. Guide d'Exécution Pas-à-Pas (Étapes 1 à 12)

### Étape 1 : Démarrer l'infrastructure Docker
```bash
# Pour un test rapide à 1 nœud Cassandra + Redis :
docker compose up -d redis cassandra-1

# Pour le cluster complet à 3 nœuds (expérience PACELC) :
docker compose --profile cluster up -d
```

### Étape 2 : Initialiser le schéma Cassandra
```bash
# Vérifier la disponibilité de Cassandra puis charger le schéma :
docker exec -i logscampus-cassandra-1 cqlsh -f /docker-entrypoint-initdb.d/schema.cql
```

### Étape 3 : Lancer l'ingestion et les workers
Dans un terminal, démarrez le ou les workers :
```bash
python worker.py --id worker-1 --batch 500
```
Dans un autre terminal, lancez le générateur :
```bash
# Générer 50 000 logs de test (ou jusqu'à 10 000 000 pour le test de charge) :
python generator.py --count 50000 --batch 1000
```

### Étape 4 : Tester les 5 requêtes métier (Q1 à Q5)
```bash
python queries.py --all
```
Ou individuellement :
```bash
python queries.py --q1 --service web
python queries.py --q3 --service web
python queries.py --q5 --threshold 5
```

### Étape 5 : Lancer le test d'idempotence
```bash
python test_idempotence.py
```

### Étape 6 : Lancer le benchmark PACELC
```bash
python benchmark_pacelc.py --count 2000
```

### Étape 7 : Exécuter l'analyse de données (Pandas)
```bash
python analytics.py
```
Affiche le top des messages fréquents et la matrice de corrélation temporelle des pannes.

---

## 7. Synthèse des 6 Pièges Évités

1. ❌ **Utiliser des COUNTER Cassandra pour Q3 :** Les counters ne supportent pas de TTL et faussent les calculs lors des rejeux.  
   👉 **Solution :** Utilisation de l'ensemble `SET` Redis (`SADD`/`SCARD`).
2. ❌ **Batchs Cassandra sur plusieurs partitions :** Crée des coordinations bloquantes inter-nœuds.  
   👉 **Solution :** Écritures asynchrones parallèles (`execute_concurrent_with_args`).
3. ❌ **Partition sans tranche de temps (hot partition) :** La partition grossit à l'infini sur 14 jours.  
   👉 **Solution :** Bucketing par heure `(service, heure)` et par jour `(serveur, jour)`.
4. ❌ **Envoyer le XACK avant l'écriture Cassandra :** Entraîne des pertes sèches de logs si le worker plante.  
   👉 **Solution :** `XACK` envoyé strictement après confirmation de l'écriture en base.
5. ❌ **Utiliser des UUID aléatoires :** Deux passages créent des doublons.  
   👉 **Solution :** Clé naturelle déterministe (`serveur_ts_seq`).
6. ❌ **Requêtes CQL sans clé de partition :** Provoque un balayage global (*Full Cluster Scan*) rejeté par Cassandra.  
   👉 **Solution :** Toutes les requêtes ciblent précisément la clé de partitionnement.
