# Guide complet : Ingestion et Acquisition de données sur Databricks

Databricks structure son offre d'ingestion et d'acquisition de données autour de la suite **Databricks Lakeflow** et de la gouvernance unifiée **Unity Catalog**. Ce guide couvre l'ensemble des services disponibles, leurs cas d'usage, ainsi qu'un comparatif technique détaillé des outils d'ingestion de fichiers.

---

## Partie 1 : Services et fonctionnalités d'ingestion et d'acquisition

### 1. Ingestion managée d'applications et de bases de données (Lakeflow Connect)

**Lakeflow Connect** est le service natif et *serverless* de Databricks pour ingérer des données de manière incrémentale sans maintenir d'infrastructure tierce.

* **Connecteurs SaaS managés :** Ingestion native et incrémentale depuis des applications métiers (Salesforce, Workday, ServiceNow, HubSpot, Jira, Google Analytics 4) ainsi que des sources non structurées (SharePoint, Confluence).
  * *Cas d'usage :* Centralisation CRM/ERP pour des vues Client 360, analytics RH, ou alimentation de pipelines RAG (IA générative) avec des documents d'entreprise.
* **Connecteurs Bases de données CDC (*Change Data Capture*) :** Réplication continue des journaux de transactions via une passerelle d'ingestion (*Ingestion Gateway*) pour SQL Server, Oracle, PostgreSQL et MySQL.
  * *Cas d'usage :* Réplication quasi temps réel de bases transactionnelles critiques avec un impact minimal sur la base source et conservation de l'historique des modifications.
* **Connecteurs basés sur requêtes (*Query-based*) :** Extraction planifiée par requêtes directes sur des bases ne supportant pas le CDC (Teradata, MariaDB, Oracle, SQL Server, MySQL, PostgreSQL).
  * *Cas d'usage :* Chargements batch périodiques depuis des bases legacy ou lorsque l'activation du CDC n'est pas autorisée.
* **Zerobus Ingest :** API d'écriture directe (*push*) à haut débit permettant d'envoyer des événements directement dans le Lakehouse sans passer par un broker de messages intermédiaire.
  * *Cas d'usage :* Télémétrie IoT, événements d'applications mobiles/web ou logs applicatifs nécessitant une latence très faible et une architecture simplifiée.

### 2. Ingestion de fichiers (Stockage Cloud et local)

Pour les données déjà déposées sur un stockage objet (AWS S3, Azure ADLS, Google Cloud Storage) ou en local :

* **Auto Loader (`cloudFiles`) :** Détecte et ingère automatiquement, de manière incrémentale et *exactly-once*, les nouveaux fichiers arrivant sur le stockage cloud (JSON, CSV, Parquet, Avro, ORC, texte, binaire). Il gère l'inférence et l'évolution automatique de schéma.
  * *Cas d'usage :* Ingestion continue ou planifiée à grande échelle (millions de fichiers), logs, flux de clics (*clickstream*), données semi-structurées dont le schéma évolue fréquemment.
* **Fonction SQL `read_files` (avec Streaming Tables) :** Fonction SQL native permettant d'interroger ou d'ingérer directement des fichiers depuis le stockage cloud ou des *Unity Catalog Volumes* avec inférence de schéma.
  * *Cas d'usage :* Analystes et ingénieurs privilégiant le SQL pur pour explorer rapidement des fichiers bruts ou créer des tables de streaming déclaratives.
* **Commande SQL `COPY INTO` :** Commande idempotente permettant de charger des fichiers d'un répertoire cloud vers une table Delta.
  * *Cas d'usage :* Chargements batch simples et récurrents sur des volumes de fichiers faibles à modérés (quelques milliers de fichiers).
* **Upload via l'interface (UI) et Unity Catalog Volumes :** Chargement manuel par glisser-déposer de fichiers locaux (CSV, TSV, JSON, Excel) directement en table Delta ou dans un Volume gouverné.
  * *Cas d'usage :* Prototypage rapide, référentiels métiers statiques, fichiers ad hoc fournis par les équipes métier.

### 3. Ingestion Streaming et Pipelines Déclaratifs

* **Apache Spark Structured Streaming :** Moteur natif pour consommer des flux continus depuis des brokers de messages (Apache Kafka, Confluent, Azure Event Hubs, AWS Kinesis, Google Pub/Sub) avec garantie transactionnelle ACID sur Delta Lake.
  * *Cas d'usage :* Détection de fraude, monitoring temps réel, maintenance prédictive, agrégations en continu.
* **Lakeflow Declarative Pipelines (anciennement Delta Live Tables / DLT) :** Framework déclaratif (SQL ou Python) qui unifie l'ingestion (via Auto Loader ou Streaming) et les transformations selon l'architecture Médaillon (Bronze, Silver, Gold), tout en gérant la qualité des données (*Expectations*), le lignage et l'autoscaling.
  * *Cas d'usage :* Construction de pipelines de bout en bout fiables, gouvernés et faciles à maintenir en production.

### 4. Acquisition sans copie (*Zero-Copy*) et Partage de données

* **Lakehouse Federation :** Permet de découvrir, gouverner (via Unity Catalog) et requêter directement des bases de données et entrepôts externes (Snowflake, BigQuery, Redshift, PostgreSQL, MySQL, SQL Server, Oracle, Databricks) sans copier les données.
  * *Cas d'usage :* Requêtes ad hoc multi-sources, reporting consolidé sans coûts de stockage supplémentaires, ou migration progressive vers Databricks.
* **Delta Sharing :** Protocole open-source permettant d'acquérir en temps réel des tables, vues ou modèles IA partagés par des partenaires externes ou d'autres entités du groupe, sans copie de fichiers.
  * *Cas d'usage :* Échange sécurisé de données B2B, monétisation de données, collaboration inter-clouds.
* **Databricks Marketplace :** Place de marché intégrée (basée sur Delta Sharing) pour acquérir des jeux de données tiers (météo, finance, démographie, géospatial) prêts à l'emploi.
  * *Cas d'usage :* Enrichissement rapide de modèles de Machine Learning ou d'analyses marketing avec des données externes.

### 5. Écosystème Partenaire et Ingestion sur mesure

* **Partner Connect :** Intégration en quelques clics avec les outils leaders du marché (Fivetran, Airbyte, Informatica, Qlik, Matillion, Prophecy, etc.).
  * *Cas d'usage :* Réutilisation d'outils ETL/ELT déjà en place dans l'entreprise ou besoin de connecteurs très spécifiques non encore couverts par Lakeflow Connect.
* **Connecteurs personnalisés (Python / Scala / JDBC / REST API) :** Exécution de notebooks ou de jobs Spark pour interroger des APIs REST propriétaires, effectuer du web scraping ou lire des bases via JDBC.
  * *Cas d'usage :* Sources internes sur mesure, APIs complexes nécessitant une authentification ou une pagination personnalisée.

### Tableau récapitulatif des services

| Besoin / Source | Service recommandé | Mode | Points forts |
| :--- | :--- | :--- | :--- |
| **Applications SaaS** (Salesforce, Workday, SharePoint...) | **Lakeflow Connect (SaaS)** | Batch incrémental | Zéro code, *serverless*, gouverné par Unity Catalog |
| **Bases relationnelles** (réplication fidèle) | **Lakeflow Connect (CDC)** | Quasi temps réel | Faible charge sur la source, capture de tous les changements |
| **Fichiers sur S3 / ADLS / GCS** (gros volumes) | **Auto Loader** | Streaming / Batch | Évolution de schéma, *exactly-once*, haute scalabilité |
| **Fichiers sur stockage cloud** (approche SQL simple) | **`read_files` / `COPY INTO`** | Batch / Streaming | Syntaxe SQL pure, mise en place immédiate |
| **Brokers de messages** (Kafka, Event Hubs, Kinesis) | **Structured Streaming** | Temps réel | Latence milliseconde/seconde, transformations complexes |
| **Événements directs** (IoT, Apps) sans broker | **Zerobus Ingest** | Temps réel (*push*) | API directe haut débit, pas de Kafka à gérer |
| **Données externes sans duplication** | **Lakehouse Federation** | À la demande | *Zero-copy*, gouvernance centralisée |
| **Données partenaires / tierces** | **Delta Sharing / Marketplace** | *Zero-copy* | Accès instantané, sécurisé et multi-cloud |

---

## Partie 2 : Comparatif détaillé — Auto Loader vs `read_files` vs `COPY INTO`

Dans Databricks, **Auto Loader** est le moteur de référence pour l'ingestion incrémentale à grande échelle, **`read_files`** est la fonction SQL moderne permettant d'explorer des fichiers en batch ou de bénéficier de la puissance d'Auto Loader directement en SQL (via les *Streaming Tables*), et **`COPY INTO`** est une commande SQL batch idempotente adaptée aux volumes modestes ou aux rechargements ciblés.

### Tableau comparatif

| Critère | Auto Loader (`cloudFiles`) | `read_files` (TVF SQL) | `COPY INTO` |
| :--- | :--- | :--- | :--- |
| **Langages** | Python, Scala (et SQL via *Declarative Pipelines*) | SQL (natif) | SQL (natif) |
| **Mode d'exécution** | Streaming continu **ou** Batch planifié (`availableNow=True`) | Batch (`SELECT` classique) **ou** Streaming (`STREAM read_files`) | Batch uniquement (exécution à la demande ou planifiée) |
| **Découverte des fichiers** | *Directory Listing* incrémental (état dans RocksDB) ou *File Notification* (événements cloud) | Listing classique en batch ; **utilise Auto Loader** dans une *Streaming Table* | *Directory Listing* uniquement |
| **Scalabilité** | Millions à milliards de fichiers | Très élevée en *Streaming Table* (via Auto Loader) ; modérée en batch pur | Quelques milliers de fichiers maximum |
| **Évolution de schéma** | Complète et automatique (inférence, évolution, alertes) | Inférence automatique + évolution complète en *Streaming Table* | Basique (`mergeSchema`), schéma cible généralement préexistant |
| **Colonne `_rescued_data`** | Oui (activée par défaut pour capturer les données malformées ou inattendues) | Oui | Non supportée |
| **Rechargement d'un sous-ensemble** | Complexe (nécessite de réinitialiser le checkpoint) | Simple en batch (`SELECT`), complexe en *Streaming Table* | Très simple (possibilité de cibler des fichiers précis ou forcer le rechargement) |

### 1. Auto Loader (`cloudFiles`)

Auto Loader est une source **Apache Spark Structured Streaming** qui traite chaque nouveau fichier une seule fois (*exactly-once*) dès son arrivée dans le stockage objet. L'option `trigger(availableNow=True)` permet de traiter tous les fichiers en attente puis d'arrêter le cluster automatiquement.

```python
source_path = "/Volumes/mon_catalogue/raw/landing/commandes/"
checkpoint_path = "/Volumes/mon_catalogue/raw/checkpoints/commandes/"
schema_path = "/Volumes/mon_catalogue/raw/schemas/commandes/"

(
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(source_path)
    .writeStream
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)  # Remplacer par processingTime="1 minute" pour du continu
    .toTable("mon_catalogue.bronze.commandes")
)
```

### 2. La fonction SQL `read_files`

`read_files` est une fonction table (*Table-Valued Function*) utilisable directement dans Databricks SQL.

**Exemple 1 : Exploration ad hoc en SQL (Batch)**
```sql
SELECT *
FROM read_files(
  '/Volumes/mon_catalogue/raw/landing/commandes/',
  format => 'json',
  inferColumnTypes => true
)
LIMIT 100;
```

**Exemple 2 : Ingestion incrémentale en production (Streaming Table via Auto Loader)**
```sql
CREATE OR REFRESH STREAMING TABLE mon_catalogue.bronze.commandes
SCHEDULE EVERY 1 HOUR
AS
SELECT *
FROM STREAM read_files(
  '/Volumes/mon_catalogue/raw/landing/commandes/',
  format => 'json',
  schemaHints => 'montant DOUBLE, date_commande TIMESTAMP'
);
```

### 3. La commande `COPY INTO`

`COPY INTO` est une commande SQL idempotente qui garde en mémoire la liste des fichiers déjà chargés dans les métadonnées de la table Delta.

```sql
-- 1. La table cible doit généralement exister au préalable
CREATE TABLE IF NOT EXISTS mon_catalogue.bronze.commandes;

-- 2. Chargement incrémental
COPY INTO mon_catalogue.bronze.commandes
FROM '/Volumes/mon_catalogue/raw/landing/commandes/'
FILEFORMAT = CSV
FORMAT_OPTIONS (
  'header' = 'true',
  'inferSchema' = 'true'
)
COPY_OPTIONS (
  'mergeSchema' = 'true'
);
```

### Guide de choix rapide

* **Choisissez `STREAM read_files` (Streaming Table)** si votre équipe travaille principalement en **SQL** et souhaite une ingestion incrémentale scalable, gouvernée et sans gestion manuelle de checkpoints.
* **Choisissez Auto Loader (PySpark)** si vous avez besoin d'un **contrôle fin** sur les transformations en vol, d'une intégration dans des pipelines Python complexes, ou du mode *File Notification* pour absorber des millions de fichiers en quasi temps réel.
* **Choisissez `COPY INTO`** uniquement pour des **petits volumes** (quelques milliers de fichiers avec un schéma stable) ou pour **recharger manuellement un sous-ensemble précis de fichiers** en erreur en parallèle d'un flux Auto Loader.