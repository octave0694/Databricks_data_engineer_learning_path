# Blueprint Architecture Entreprise sur Databricks : Projet « OmniPulse »

Pour démontrer un niveau *Senior / Staff Data Engineer* ou *Platform Architect* sur Databricks, un simple pipeline Bronze-Silver-Gold en notebooks ne suffit plus. Il faut prouver la maîtrise d'une **Data Intelligence Platform** industrielle : gouvernée de bout en bout, déclarative, serverless, observée financièrement (FinOps) et déployée intégralement en *Infrastructure & Data-as-Code*.

---

## 1. Cartographie Exhaustive de l'Écosystème Databricks

La plateforme Databricks s'articule autour de couches complémentaires couvrant l'intégralité du cycle de vie de la donnée, du transactionnel jusqu'aux agents IA.

| Pilier Technologique | Services & Composants Clés | Rôle dans une Architecture Entreprise |
| :--- | :--- | :--- |
| **Gouvernance & Sécurité (Unity Catalog)** | **Metastore, Catalogs, Schemas, Volumes, External Locations**, **Row Filters & Column Masks** (PII), **ABAC** (Attribute-Based Access Control via Tags), **System Tables** (`billing`, `access.audit`, `compute`, `lakeflow`), **Lineage** (colonne & table), **Lakehouse Monitoring** (Data/ML drift), **Delta Sharing** & **Clean Rooms**, **Lakehouse Federation** (requêtage sans copie). | Point de contrôle unique pour les accès, la conformité RGPD, l'auditabilité, la qualité et le partage inter-organisations sans duplication. |
| **Stockage & Formats Ouverts** | **Delta Lake** (ACID, Time Travel, Change Data Feed - CDF, Deletion Vectors, Row Tracking), **Liquid Clustering** (`CLUSTER BY`), **Predictive Optimization** (OPTIMIZE/VACUUM auto), **Delta UniForm** (compatibilité native Apache Iceberg v3 / Hudi via Iceberg REST Catalog). | Fondation stockage performante éliminant le besoin de partitionnement rigide ou de maintenance manuelle des petits fichiers. |
| **Ingestion Unifiée (Lakeflow Connect)** | **Managed Connectors** (CDC bases de données : Postgres, MySQL, SQL Server via Ingestion Gateway ; SaaS : Salesforce, Workday, ServiceNow, GA4 ; Fichiers : SharePoint, Google Drive ; Streaming : Kafka, RabbitMQ), **Auto Loader** (`cloudFiles` / `read_files`), **Zerobus Ingest** (API push haute fréquence sans broker), **COPY INTO**, **Community/Custom Connectors** (`.whl`). | Ingestion incrémentale résiliente avec gestion automatique de l'évolution de schéma (Schema Evolution / Rescue Data) et des checkpoints. |
| **Transformation & Orchestration (Lakeflow)** | **Lakeflow Pipelines** bâtis sur **Apache Spark Declarative Pipelines (SDP)**, **Streaming Tables (ST)**, **Materialized Views (MV)** (moteur incrémental Enzyme), **AUTO CDC** (SCD Type 1 & 2, `AUTO CDC FROM SNAPSHOT`, Bitemporal CDC, Partial Updates), **Data Quality Expectations**, **Lakeflow Jobs** (Workflows : DAGs, `ForEach`, triggers sur arrivée de fichiers/tables, `if/else`, réparations de runs). | Découplage entre la logique métier déclarative (SQL/Python portable SDP) et l'infrastructure d'exécution batch/streaming. |
| **Moteur d'Exécution & Base OLTP** | **Photon Engine** (moteur vectorisé C++), **Serverless Compute** (Pipelines, Jobs, Notebooks, SQL Warehouses), **Databricks SQL (DBSQL)**, **Lakebase** (Postgres Serverless managé intégré à Unity Catalog pour l'OLTP, l'état d'agents IA et le LTAP avec Database Branching et Change Data Feed natif). | Exécution à démarrage instantané, scaling granulaire et convergence transactionnel/analytique (LTAP) sans pipeline ETL intermédiaire. |
| **Analytics, Couche Sémantique & AI/BI** | **Unity Catalog Metric Views** (couche sémantique YAML avec agrégation dynamique à la requête via `MEASURE()`), **AI/BI Dashboards** (Lakeview), **AI/BI Genie Spaces** (analyste conversationnel métier gouverné), **Genie Code** (agent de développement autonome intégré aux notebooks, Lakeflow, SQL, migration et création de Metric Views), **SQL Alerts**. | Démocratisation de la donnée (« Self-Service » fiable) garantissant qu'un KPI financier a une définition mathématique unique partout. |
| **IA Générative & Machine Learning (Mosaic AI)** | **MLflow 3** (Tracking, Evaluation, Registry dans UC), **Feature Engineering & Feature Serving**, **Vector Search**, **Model Serving** (LLM, Custom models, AI Gateway avec rate-limiting et guardrails), **Agent Framework & Agent Evaluation**, **AI Functions** (`ai_query`, `ai_extract`, `ai_mask` directement en SQL). | Enrichissement non structuré en SQL batch/streaming et déploiement d'agents RAG connectés aux données fraîches de l'entreprise. |
| **DevOps, Applications & Outillage** | **Databricks Asset Bundles (DABs)** (déploiement YAML déclaratif CI/CD, moteur `direct`, gestion des environnements dev/staging/prod), **Databricks Connect v2** (Spark Connect depuis IDE local), **Git Folders**, **Databricks CLI**, **Terraform Provider**, **Databricks Apps** (hébergement serverless d'apps Streamlit, FastAPI, React, Gradio sécurisées par SSO UC). | Industrialisation logicielle complète : tests unitaires PySpark locaux, revue de code, déploiement reproductible et interfaces métiers sur mesure. |

---

## 2. Le Projet Fil Rouge : « OmniPulse Retail & FinOps Intelligence »

### Contexte Métier Simulé
Vous êtes le *Lead Data Platform Engineer* d'**OmniPulse**, une marketplace e-commerce internationale. La direction fait face à quatre problèmes critiques :
1. **Désynchronisation opérationnelle :** Les statuts clients, commandes et litiges changent constamment (mises à jour partielles, événements arrivant dans le désordre), rendant le calcul du chiffre d'affaires net instable.
2. **Risque réglementaire (RGPD / PII) :** Les adresses emails, téléphones, CPF/identifiants clients et commentaires libres de réclamations circulent en clair dans les tables analytiques.
3. **Incohérence des KPIs :** La Finance et le Marketing ne tombent jamais d'accord sur la *Customer Lifetime Value (CLV)* ni sur le *Taux de Marge Nette* selon le grain d'analyse (jour, catégorie, vendeur).
4. **Dérive des coûts Cloud (FinOps) :** Personne ne sait combien coûte réellement chaque pipeline, dashboard ou équipe sur la plateforme Databricks, ni qui interroge les tables sensibles.

### Datasets Publics Riches et Réalistes à Combiner
Pour éviter l'aspect « jouet » d'un dataset unique statique, vous allez hybrider **3 sources réelles** via un générateur d'événements (inclus dans votre repo) qui rejoue les données de manière incrémentale :
* **Source 1 — Base Transactionnelle OLTP (PostgreSQL / Lakebase) :** **Brazilian E-Commerce Public Dataset by Olist** (Kaggle — ~100k commandes réelles sur 8 tables relationnelles : `orders`, `order_items`, `customers`, `sellers`, `payments`, `reviews`, `products`, `geolocation`). Chargez-la dans une instance Postgres (ou directement dans **Lakebase**) et simulez des `INSERT / UPDATE / DELETE` quotidiens (changements de statuts de livraison, déménagements clients, remboursements).
* **Source 2 — Clickstream & Logs Événementiels JSON (Object Storage / Volumes) :** **eCommerce Events History** (REES46 sur Kaggle — millions d'événements `view`, `cart`, `remove_from_cart`, `purchase` avec `user_session`, `product_id`, `price`) découpés en micro-batchs JSON déposés dans un Volume Unity Catalog pour alimenter **Auto Loader**.
* **Source 3 — Télémétrie Plateforme & Coûts (Natif Databricks) :** Les **Unity Catalog System Tables** réelles de votre propre workspace (`system.billing.usage`, `system.billing.list_prices`, `system.lakeflow.job_run_timeline`, `system.access.audit`, `system.query.history`) pour construire un cockpit **FinOps & Sécurité** qui audite votre propre projet en temps réel.

---

## 3. Plan d'Implémentation Étape par Étape

### Étape 1 : Fondations Unity Catalog, Sécurité PII & Gouvernance ABAC
*Prérequis : Workspace Unity Catalog avec System Tables activées.*

Structurez l'isolation multi-environnements (`omnipulse_dev`, `omnipulse_prod`) et appliquez une gouvernance *Zero-Trust* avant même d'ingérer la première ligne :
* **Catalogues, Schémas & Volumes :** Créez les schémas `00_landing` (contenant un Managed Volume `vol_raw_landing` pour les fichiers JSON/CSV), `01_bronze`, `02_silver`, `03_gold`, `04_semantic`, et `99_finops_audit`.
* **Tags & Classification PII :** Attachez des tags gouvernés Unity Catalog (`pii_level = 'confidential'`, `domain = 'commerce'`, `cost_center = 'data_platform'`) sur les colonnes sensibles (`customer_email`, `customer_unique_id`, `customer_zip_code`, `review_comment_message`).
* **Column Masking & Row-Level Security (RLS) :** Créez des fonctions SQL enregistrées dans Unity Catalog :
  * `02_silver.fn_mask_pii_string(val STRING)` utilisant `is_account_group_member('pii_readers')` pour hacher en SHA-256 ou masquer (`***@***.com`) dynamiquement les PII pour les analystes standards.
  * `03_gold.fn_rls_region_filter(state STRING)` limitant la visibilité des ventes aux responsables régionaux concernés.
* **Traitement PII sur texte libre :** Utilisez la fonction SQL native `ai_mask()` (ou une regex avancée couplée aux UDFs UC) sur les avis clients Olist (`review_comment_message`) pour anonymiser les noms et numéros de téléphone mentionnés dans les commentaires de réclamation.

### Étape 2 : Ingestion Multi-Modale avec Lakeflow Connect & Auto Loader
*Couvre le CDC base de données, l'ingestion de fichiers cloud et les snapshots partenaires.*

Mettez en place trois patterns d'ingestion complémentaires vers `01_bronze` :
* **Pattern A — Database CDC via Lakeflow Connect :** Configurez une **Unity Catalog Connection** vers votre base PostgreSQL opérationnelle (ou utilisez le Change Data Feed natif d'une instance **Lakebase** servant de backend applicatif). Déployez un pipeline d'ingestion managé **Lakeflow Connect** (Ingestion Gateway + Ingestion Pipeline serverless) qui capture en continu les changements binlog/WAL sur `orders`, `customers` et `sellers` sans impacter la production.
* **Pattern B — Streaming Fichiers via Auto Loader :** Pour le clickstream JSON et les litiges déposés dans `/Volumes/omnipulse_prod/00_landing/vol_raw_landing/clickstream_json/`, utilisez `read_files()` en SQL (ou `cloudFiles` en PySpark) avec `schemaEvolutionMode => 'addNewColumns'` et la colonne `_rescued_data` activée pour capturer les payloads JSON malformés sans interrompre le flux.
* **Pattern C — Fichiers Tarifs Fournisseurs :** Déposez des exports CSV quotidiens complets de coûts logistiques dans `/Volumes/.../carrier_snapshots_csv/` pour alimenter le pattern `AUTO CDC FROM SNAPSHOT` à l'étape suivante.

### Étape 3 : Pipeline Déclaratif (SDP) — Streaming Tables, AUTO CDC & Materialized Views
*Exécution Serverless avec Liquid Clustering et Data Quality Expectations.*

Développez votre cœur de transformation dans un **Lakeflow Spark Declarative Pipeline (SDP)** mêlant SQL et Python modulaire :
* **Streaming Tables (`01_bronze`) :** Ingestion pure *append-only* (`CREATE OR REFRESH STREAMING TABLE br_clickstream_events CLUSTER BY (event_date, event_type)`) avec métadonnées techniques (`_metadata.file_path`, `current_timestamp()`).
* **Data Quality Expectations (`02_silver`) :** Appliquez des contrats de données stricts (`CONSTRAINT valid_price EXPECT (price > 0) ON VIOLATION DROP ROW`, `CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION FAIL UPDATE`) et routez les enregistrements rejetés vers une table de quarantaine `slv_quarantine_records`.
* **AUTO CDC (SCD Type 1 & Type 2) :**
  * Sur `slv_dim_customers_scd2` : utilisez `AUTO CDC INTO` avec `STORED AS SCD TYPE 2`, `SEQUENCE BY updated_at`, et `IGNORE NULL UPDATES` (Partial Updates) pour historiser les déménagements et changements de segments clients même quand les événements arrivent dans le désordre ou avec des champs partiels.
  * Sur `slv_dim_carrier_rates_scd2` : utilisez `create_auto_cdc_from_snapshot_flow` pour déduire automatiquement les changements de tarifs transporteurs entre deux snapshots CSV journaliers.
  * Sur `slv_fact_orders` : utilisez `AUTO CDC INTO ... STORED AS SCD TYPE 1` pour maintenir l'état courant exact de chaque commande (`created` -> `approved` -> `shipped` -> `delivered` / `canceled`) et gérer les suppressions (`APPLY AS DELETE WHEN op = 'DELETE'`).
* **Materialized Views (`03_gold`) :** Construisez le modèle en étoile et les agrégats métiers (`CREATE OR REFRESH MATERIALIZED VIEW gld_fact_order_economics`, `gld_funnel_session_attribution`). Le moteur **Enzyme** rafraîchira ces vues de manière incrémentale uniquement sur les clusters impactés. Activez **Delta UniForm** (`delta.enableIcebergCompatV3 = 'true'`) sur une table Gold phare pour démontrer l'interopérabilité ouverte Apache Iceberg.

### Étape 4 : Couche Sémantique (Metric Views), AI/BI Dashboards, Genie Space & Genie Code
*Garantit une définition unique des KPIs pour la BI et les agents IA.*

Au-dessus du schéma `03_gold`, bâtissez la couche de consommation gouvernée dans `04_semantic` :
* **Accélération par Genie Code :** Utilisez **Genie Code** dans l'éditeur SQL et les notebooks (avec un fichier d'instructions personnalisées propre au repo) pour générer les tests de réconciliation SQL, diagnostiquer les plans d'exécution Photon et drafter le YAML de vos Metric Views.
* **Unity Catalog Metric Views :** Créez `sem_omnipulse_kpi_metrics` via `CREATE VIEW ... WITH METRICS LANGUAGE YAML`. Définissez les dimensions (`order_month`, `customer_state`, `loyalty_tier`, `order_status`) séparément des mesures complexes non-additives : `net_gmv`, `cancellation_rate`, `revenue_per_unique_customer`, et `net_margin_pct`. Ainsi, les ratios restent mathématiquement exacts quel que soit le `GROUP BY` choisi à l'exécution via `MEASURE()`.
* **AI/BI Dashboard (Lakeview) :** Construisez un dashboard exécutif multi-pages (*Executive GMV & Margin*, *Supply Chain SLA*, *Funnel Clickstream*) branché directement sur la Metric View et exporté en `.lvdash.json` dans Git.
* **AI/BI Genie Space :** Configurez un espace conversationnel métier pointant prioritairement sur vos Metric Views et tables Gold documentées (commentaires riches sur tables/colonnes dans UC + requêtes SQL certifiées d'exemple) pour permettre aux métiers d'interroger la donnée en langage naturel sans hallucination SQL.

### Étape 5 : Observabilité, Audit Sécurité, Cost Management & FinOps Data
*Exploitation des System Tables et Budgets Serverless.*

Montrez que vous savez opérer une plateforme en production dans le schéma `99_finops_audit` :
* **Modèle FinOps & Chargeback :** Créez des Materialized Views croisant `system.billing.usage`, `system.billing.list_prices`, `system.lakeflow.jobs` et `system.query.history`. Calculez le coût exact en dollars (`usage_quantity * pricing.default`) ventilé par `custom_tags.cost_center`, par pipeline SDP, par SQL Warehouse et par utilisateur.
* **Détection d'Anomalies de Coûts & SQL Alerts :** Configurez une **Budget Policy** serverless avec tags obligatoires, ainsi qu'une **Databricks SQL Alert** déclenchée si la consommation journalière en DBU dépasse la moyenne mobile à 7 jours de plus de $30\%$.
* **Audit Trail & Conformité PII :** Exploitez `system.access.audit` et `system.access.table_lineage` pour construire une vue `aud_sensitive_data_access` qui trace chaque requête ayant accédé aux colonnes taggées `pii_level = 'confidential'`, détecte les tentatives d'accès refusées (`PERMISSION_DENIED`) et vérifie la fraîcheur des données (SLA monitoring).

### Étape 6 : Orchestration Lakeflow Jobs & Industrialisation CI/CD avec DABs
*Déploiement automatisé multi-environnements via Databricks Asset Bundles.*

Assemblez toutes les briques dans un workflow unique piloté par **Databricks Asset Bundles (DABs)** :
* **Lakeflow Job (`wf_omnipulse_master`) :** Orchestrez un DAG complet utilisant des tâches typées :
  1. `setup_uc_governance_and_masks` (application/vérification des fonctions de masquage et RLS).
  2. `run_sdp_medallion` (`pipeline_task` exécutant le pipeline déclaratif Bronze -> Silver -> Gold).
  3. `check_data_quality_gate` (`condition_task` `if/else` vérifiant que le taux de quarantaine reste inférieur à $1\%$).
  4. `deploy_semantic_metric_views` (mise à jour de la couche sémantique YAML).
  5. `refresh_finops_and_audit_layer` (rafraîchissement des vues de coûts/audit et évaluation des SQL Alerts).
  6. `refresh_executive_dashboard` (`dashboard_task` rafraîchissant le cache du dashboard exécutif).
* **Packaging DABs (`databricks.yml`) :** Versionnez les schémas, volumes, pipelines, jobs, metric views, dashboards `.lvdash.json` et le Genie Space avec le moteur `direct`. Ajoutez une pipeline GitHub Actions exécutant `pytest` (via Databricks Connect) puis `databricks bundle validate` et `databricks bundle deploy --target prod`.

---

## 4. Spécifications Techniques & Nomenclature des Ressources

### Catalogue de Données (`omnipulse_${bundle.target}`)

| Schéma | Nom de l'Objet | Type Unity Catalog | Détails Techniques & Propriétés Clés |
| :--- | :--- | :--- | :--- |
| `00_landing` | `vol_raw_landing` | Managed Volume | Répertoires `/clickstream_json/`, `/carrier_snapshots_csv/`, `/schema_checkpoints/`. |
| `01_bronze` | `br_pg_orders_cdc` | Streaming Table | Alimentée par **Lakeflow Connect** (CDC Postgres/Lakebase). |
| `01_bronze` | `br_pg_customers_cdc` | Streaming Table | Alimentée par **Lakeflow Connect** ; contient les PII brutes restreintes au Service Principal. |
| `01_bronze` | `br_clickstream_events` | Streaming Table | **Auto Loader** `read_files()`, `CLUSTER BY (event_date)`, colonne `_rescued_data`. |
| `02_silver` | `slv_dim_customers_scd2` | Streaming Table | Cible `AUTO CDC INTO` (**SCD Type 2** + `IGNORE NULL UPDATES`) + **Column Masks** PII actifs. |
| `02_silver` | `slv_dim_carrier_rates_scd2` | Streaming Table | Cible `AUTO CDC FROM SNAPSHOT` comparant les exports CSV successifs. |
| `02_silver` | `slv_fact_orders` | Streaming Table | Cible `AUTO CDC INTO` (**SCD Type 1**), `CLUSTER BY (order_purchase_date, customer_state)`, Expectations. |
| `02_silver` | `slv_customer_reviews_clean` | Streaming Table | Nettoyage texte + masquage PII dynamique dans les avis via `ai_mask()` + sentiment via `ai_analyze_sentiment()`. |
| `02_silver` | `slv_quarantine_records` | Streaming Table | Dead-letter table capturant les lignes violant les Expectations critiques. |
| `03_gold` | `gld_fact_order_economics` | Materialized View | Table de faits enrichie (revenu, fret, marge transporteur SCD2 à la date de commande), **UniForm Iceberg** activé. |
| `03_gold` | `gld_funnel_session_attribution` | Materialized View | Jointure temporelle entre sessions clickstream et commandes finalisées + **Row Filter** régional. |
| `04_semantic` | `sem_omnipulse_kpi_metrics` | UC Metric View | Définition YAML gouvernée (`net_gmv`, `cancellation_rate`, `revenue_per_unique_customer`, `net_margin_pct`). |
| `99_finops_audit` | `fin_daily_cost_attribution` | Materialized View | Croisement `system.billing.usage` et `list_prices` ventilé par tag `cost_center`, pipeline et job. |
| `99_finops_audit` | `aud_sensitive_data_access` | Materialized View | Analyse de `system.access.audit` sur les tables taggées `pii_level = 'confidential'`. |

---

## 5. Extraits de Code de Référence

### A. Pipeline Déclaratif (SDP) — `src/sdp_core/silver_cdc_and_gold.sql`

```sql
-- 1. Ingestion Bronze avec Auto Loader & Liquid Clustering
CREATE OR REFRESH STREAMING TABLE br_clickstream_events
CLUSTER BY (event_date, event_type)
COMMENT 'Flux brut des événements de navigation e-commerce ingérés via Auto Loader'
AS SELECT
  *,
  CAST(event_time AS DATE) AS event_date,
  _metadata.file_path AS source_file,
  current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/${catalog}/00_landing/vol_raw_landing/clickstream_json/',
  format => 'json',
  schemaHints => 'event_time TIMESTAMP, event_type STRING, product_id STRING, user_id STRING, user_session STRING, price DECIMAL(10,2)',
  rescuedDataColumn => '_rescued_data'
);

-- 2. Dimension Client en SCD Type 2 avec AUTO CDC & Partial Updates
CREATE OR REFRESH STREAMING TABLE slv_dim_customers_scd2 (
  customer_id STRING NOT NULL,
  customer_unique_id STRING MASK ${catalog}.02_silver.fn_mask_pii_id,
  customer_email STRING MASK ${catalog}.02_silver.fn_mask_email,
  customer_city STRING,
  customer_state STRING,
  loyalty_tier STRING,
  __START_AT TIMESTAMP,
  __END_AT TIMESTAMP,
  CONSTRAINT valid_customer_pk EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW
)
CLUSTER BY (customer_state, customer_id)
COMMENT 'Référentiel clients historisé SCD2 avec masquage dynamique des PII';

CREATE FLOW fl_customers_cdc AS
AUTO CDC INTO slv_dim_customers_scd2
FROM STREAM(${catalog}.01_bronze.br_pg_customers_cdc)
KEYS (customer_id)
APPLY AS DELETE WHEN op = 'DELETE'
SEQUENCE BY updated_at
IGNORE NULL UPDATES
COLUMNS * EXCEPT (op, updated_at, _rescued_data)
STORED AS SCD TYPE 2;

-- 3. Couche Gold en Materialized View incrémentale compatible Iceberg (UniForm)
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.03_gold.gld_fact_order_economics
CLUSTER BY (order_date, customer_state)
TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.enableRowTracking' = 'true',
  'delta.enableIcebergCompatV3' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg',
  'pipelines.externalMetadata.enabled' = 'true'
)
COMMENT 'Unit economics par commande exposés nativement en Delta et Iceberg v3'
AS SELECT
  o.order_id,
  CAST(o.order_purchase_timestamp AS DATE) AS order_date,
  o.order_status,
  o.customer_id,
  c.customer_unique_id,
  c.customer_state,
  c.loyalty_tier,
  SUM(oi.price) AS gross_item_revenue,
  SUM(oi.freight_value) AS freight_charged,
  SUM(oi.price + oi.freight_value) - COALESCE(SUM(cr.negotiated_shipping_cost), 0) AS net_contribution_margin
FROM ${catalog}.02_silver.slv_fact_orders o
INNER JOIN ${catalog}.02_silver.slv_fact_order_items oi ON o.order_id = oi.order_id
LEFT JOIN ${catalog}.02_silver.slv_dim_customers_scd2 c
  ON o.customer_id = c.customer_id
  AND o.order_purchase_timestamp >= c.__START_AT
  AND (o.order_purchase_timestamp < c.__END_AT OR c.__END_AT IS NULL)
LEFT JOIN ${catalog}.02_silver.slv_dim_carrier_rates_scd2 cr
  ON c.customer_state = cr.destination_state
  AND o.order_purchase_timestamp >= cr.__START_AT
  AND (o.order_purchase_timestamp < cr.__END_AT OR cr.__END_AT IS NULL)
GROUP BY ALL;
```

### B. Unity Catalog Metric View — `src/semantic/sem_omnipulse_kpi_metrics.sql`

```sql
CREATE OR REPLACE VIEW ${catalog}.04_semantic.sem_omnipulse_kpi_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 0.1
source: ${catalog}.03_gold.gld_fact_order_economics
filter: order_status NOT IN ('unavailable', 'created')

dimensions:
  - name: order_month
    expr: DATE_TRUNC('MONTH', order_date)
    display_name: "Mois de Commande"
  - name: customer_state
    expr: customer_state
    display_name: "Région Client"
  - name: loyalty_tier
    expr: COALESCE(loyalty_tier, 'Standard')
    display_name: "Segment Fidélité"
  - name: order_status
    expr: order_status
    display_name: "Statut Commande"

measures:
  - name: total_orders
    expr: COUNT(DISTINCT order_id)
    display_name: "Volume de Commandes"
  - name: net_gmv
    expr: SUM(CASE WHEN order_status != 'canceled' THEN gross_item_revenue ELSE 0 END)
    display_name: "GMV Nette (€)"
  - name: cancellation_rate
    expr: COUNT(DISTINCT CASE WHEN order_status = 'canceled' THEN order_id END) * 1.0 / NULLIF(COUNT(DISTINCT order_id), 0)
    display_name: "Taux d'Annulation"
  - name: revenue_per_unique_customer
    expr: SUM(CASE WHEN order_status != 'canceled' THEN gross_item_revenue ELSE 0 END) / NULLIF(COUNT(DISTINCT customer_unique_id), 0)
    display_name: "Revenu Moyen par Client Actif (ARPU)"
  - name: net_margin_pct
    expr: SUM(net_contribution_margin) / NULLIF(SUM(gross_item_revenue), 0)
    display_name: "Taux de Marge Contributive"
$$;
```

### C. Configuration Databricks Asset Bundle — `databricks.yml`

```yaml
bundle:
  name: omnipulse_data_platform
  engine: direct

variables:
  catalog_name:
    description: "Catalogue Unity Catalog cible par environnement"
  warehouse_id:
    description: "Serverless SQL Warehouse ID pour les Dashboards, Alertes et Metric Views"
  pg_connection_name:
    description: "Nom de la Unity Catalog Connection Postgres/Lakebase"
    default: "conn_omnipulse_oltp_pg"

include:
  - resources/uc_schemas_volumes.yml
  - resources/lakeflow_connect_ingestion.yml
  - resources/sdp_core_pipeline.yml
  - resources/finops_and_alerts.yml
  - resources/aibi_dashboards_genie.yml

resources:
  pipelines:
    sdp_omnipulse_core:
      name: "[${bundle.target}] OmniPulse Core SDP (Bronze-Silver-Gold)"
      catalog: ${var.catalog_name}
      schema: 02_silver
      serverless: true
      photon: true
      channel: CURRENT
      configuration:
        catalog: ${var.catalog_name}
        pipelines.externalMetadata.enabled: "true"
      libraries:
        - file:
            path: ./src/sdp_core/silver_cdc_and_gold.sql
        - file:
            path: ./src/sdp_core/snapshot_carrier_rates.py

  jobs:
    wf_omnipulse_master:
      name: "[${bundle.target}] OmniPulse Master Orchestrator & FinOps"
      tags:
        cost_center: "commerce_data_platform"
        project: "omnipulse"
        env: ${bundle.target}
      trigger:
        periodic:
          interval: 1
          unit: HOURS
      tasks:
        - task_key: setup_uc_governance_and_masks
          sql_task:
            warehouse_id: ${var.warehouse_id}
            file:
              path: ./src/governance/01_pii_masks_and_rls.sql
              
        - task_key: run_sdp_medallion
          depends_on:
            - task_key: setup_uc_governance_and_masks
          pipeline_task:
            pipeline_id: ${resources.pipelines.sdp_omnipulse_core.id}
            full_refresh: false

        - task_key: deploy_semantic_metric_views
          depends_on:
            - task_key: run_sdp_medallion
          sql_task:
            warehouse_id: ${var.warehouse_id}
            file:
              path: ./src/semantic/sem_omnipulse_kpi_metrics.sql

        - task_key: refresh_finops_and_audit_layer
          depends_on:
            - task_key: deploy_semantic_metric_views
          sql_task:
            warehouse_id: ${var.warehouse_id}
            file:
              path: ./src/finops/refresh_cost_and_pii_audit.sql

        - task_key: refresh_executive_dashboard
          depends_on:
            - task_key: deploy_semantic_metric_views
          dashboard_task:
            warehouse_id: ${var.warehouse_id}
            dashboard_id: ${resources.dashboards.omnipulse_exec_aibi.id}

targets:
  dev:
    mode: development
    default: true
    variables:
      catalog_name: omnipulse_dev
      warehouse_id: "0123456789abcdef"

  prod:
    mode: production
    workspace:
      host: https://adb-xxxxxxxxxxxx.xx.azuredatabricks.net
    run_as:
      service_principal_name: "sp-omnipulse-prod-deployer"
    variables:
      catalog_name: omnipulse_prod
      warehouse_id: "fedcba9876543210"
```

---

## 6. Squelette Prêt à l'Emploi pour le `README.md` de votre Dépôt Git

Copiez la section ci-dessous dans le fichier `README.md` à la racine de votre projet GitHub :

---

# OmniPulse — Enterprise Data & FinOps Intelligence Platform on Databricks

[![Databricks Asset Bundles](https://img.shields.io/badge/IaC-Databricks_Asset_Bundles-FF3621?logo=databricks)](https://docs.databricks.com/en/dev-tools/bundles/index.html)
[![Unity Catalog](https://img.shields.io/badge/Governance-Unity_Catalog-00A972)](https://www.databricks.com/product/unity-catalog)
[![Spark Declarative Pipelines](https://img.shields.io/badge/ETL-Lakeflow_SDP-blue)](https://www.databricks.com/product/data-engineering)
[![CI/CD](https://img.shields.io/badge/CI%2FCD-GitHub_Actions-2088FF?logo=githubactions)](#quickstart--deployment)

> **Production-grade blueprint** demonstrating an end-to-end modern Data Platform on Databricks: multi-modal ingestion (**Lakeflow Connect & Auto Loader**), declarative incremental processing (**SDP, Streaming Tables, Materialized Views, AUTO CDC**), fine-grained PII security (**Unity Catalog Masks, RLS & AI Functions**), semantic modeling (**UC Metric Views**), conversational analytics (**AI/BI Dashboards & Genie**), and platform observability (**FinOps & Audit System Tables**), fully packaged via **Databricks Asset Bundles (DABs)**.

### Business Problem & Architecture Overview

Modern e-commerce organizations struggle with fragmented transactional state, strict GDPR/PII compliance requirements, conflicting KPI definitions across BI tools, and opaque cloud compute costs. **OmniPulse** solves these four challenges in a single unified Lakehouse architecture:

```text
[OLTP Postgres / Lakebase] ──(Lakeflow Connect CDC)──┐
[Clickstream JSON Events]  ──(Auto Loader read_files)┼──▶ [01_bronze: Streaming Tables]
[Carrier Cost Snapshots]   ──(Volume CSV Landing)────┘              │
                                                                    ▼ (Data Quality Expectations + Quarantine)
                                                          [02_silver: AUTO CDC (SCD1/SCD2, Partial Updates, Snapshot CDC)]
                                                          [          + Dynamic PII Column Masks + AI Text Redaction      ]
                                                                    │
                                                                    ▼ (Enzyme Incremental Refresh + Liquid Clustering)
                                                          [03_gold: Materialized Views + Delta UniForm (Iceberg v3)]
                                                                    │
                                                                    ▼ (YAML Semantic Layer — MEASURE() grain-agnostic KPIs)
[UC System Tables: billing, audit, lakeflow] ───────────▶ [04_semantic: UC Metric Views] & [99_finops_audit: Cost/PII Views]
                                                                    │
                                                                    ▼
                                                          [AI/BI Dashboards] + [AI/BI Genie Space] + [SQL Cost/Security Alerts]
```

### Databricks Capabilities Demonstrated

| Domain | Features Implemented in This Repository |
| :--- | :--- |
| **Unified Ingestion** | **Lakeflow Connect** (Managed PostgreSQL/Lakebase CDC), **Auto Loader** (`read_files` with Schema Evolution & `_rescued_data`), Volume-based snapshot landing. |
| **Declarative Engineering (SDP)** | **Streaming Tables**, **Materialized Views** (incremental refresh), **AUTO CDC** (`SCD TYPE 1`, `SCD TYPE 2`, `IGNORE NULL UPDATES` partial updates, `AUTO CDC FROM SNAPSHOT`), **Expectations** & Dead-Letter Quarantine. |
| **Storage Optimization** | **Delta Lake** with **Liquid Clustering** (`CLUSTER BY`), **Predictive Optimization**, and **Delta UniForm** (native Apache Iceberg v3 metadata compatibility). |
| **Data Governance & PII** | **Unity Catalog** 3-level namespace, Managed Volumes, Governed Tags, Dynamic **Column Masking**, **Row-Level Security (RLS)**, and unstructured PII redaction via `ai_mask()`. |
| **Semantic Layer & AI/BI** | **Unity Catalog Metric Views** (YAML definitions decoupling dimensions from non-additive ratios), version-controlled **AI/BI Dashboards** (`.lvdash.json`), and **Genie Spaces**. |
| **Agentic Developer Workflow** | Custom `.genie/` instructions & reusable workspace conventions optimizing **Genie Code** for SQL generation, SDP troubleshooting, and Metric View authoring. |
| **FinOps, Cost & Security Audit** | Chargeback attribution via `system.billing.usage` & `list_prices`, Serverless tag enforcement, DBU anomaly **SQL Alerts**, and sensitive column access tracking via `system.access.audit`. |
| **DataOps & Orchestration** | Multi-task **Lakeflow Jobs** (conditional gates, pipeline tasks, dashboard refresh) deployed across `dev` and `prod` via **Databricks Asset Bundles (DABs)** and GitHub Actions. |

### Repository Structure

```text
omnipulse-databricks-platform/
├── databricks.yml                       # Root Databricks Asset Bundle configuration
├── resources/                           # Modular DAB resource definitions
│   ├── uc_schemas_volumes.yml           # Catalogs, Schemas, Volumes & Grants
│   ├── lakeflow_connect_ingestion.yml   # Managed CDC ingestion gateway & pipeline definitions
│   ├── sdp_core_pipeline.yml            # Serverless Spark Declarative Pipeline config
│   ├── finops_and_alerts.yml            # SQL Alerts & FinOps monitoring jobs
│   └── aibi_dashboards_genie.yml        # AI/BI Dashboard (.lvdash.json) & Genie Space resources
├── src/
│   ├── simulator/                       # Incremental data replay engine (Olist OLTP mutations + REES46 JSON stream)
│   ├── governance/                      # UC Tags, SQL UDFs for Column Masking & Row Filters
│   ├── sdp_core/                        # Bronze/Silver/Gold SQL & Python SDP flows (AUTO CDC, MV, Expectations)
│   ├── semantic/                        # Unity Catalog Metric Views (YAML-in-SQL definitions)
│   └── finops/                          # System tables analytical queries (DBU cost attribution & PII audit)
├── dashboards/
│   ├── omnipulse_executive.lvdash.json  # Business GMV, Margin & Funnel AI/BI Dashboard
│   └── platform_finops_sec.lvdash.json  # Platform FinOps Cost & GDPR Audit AI/BI Dashboard
├── tests/
│   ├── unit/                            # PySpark local unit tests via Databricks Connect v2
│   └── dq_reconciliation/               # Post-deployment Metric View & SCD2 integrity assertions
└── .github/workflows/
    └── bundle_cicd.yml                  # Lint, Pytest, `bundle validate`, and `bundle deploy`
```

### Datasets & Incremental Replay Engine

This project combines two public real-world datasets with live platform telemetry:
1. **Transactional Core:** [Olist Brazilian E-Commerce Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (orders, items, payments, customers, sellers, reviews).
2. **Behavioral Clickstream:** [REES46 Multi-Category Store Events](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) (session views, carts, purchases).
3. **Platform Telemetry:** Databricks Unity Catalog `system.*` tables (`billing`, `lakeflow`, `access.audit`, `query.history`).

To simulate real production dynamics (late-arriving events, partial customer profile updates, order cancellations, and malformed JSON payloads), run `src/simulator/replay_workload.py` to continuously feed the OLTP source and landing volumes.

### Quickstart & Deployment

#### Prerequisites
* Databricks Workspace on AWS, Azure, or GCP with **Unity Catalog**, **Serverless Compute**, and **System Tables** enabled.
* Databricks CLI authenticated via OAuth / Service Principal.
* Python `3.11+` and `databricks-connect` for local test execution.

#### Step-by-Step Deployment

```bash
# 1. Authenticate to your Databricks workspace
databricks auth login --host https://<your-workspace-url>

# 2. Run unit tests locally using Serverless Databricks Connect
pytest tests/unit/

# 3. Validate the Databricks Asset Bundle syntax and resource graph
databricks bundle validate --target dev

# 4. Deploy all schemas, pipelines, metric views, jobs, and dashboards
databricks bundle deploy --target dev

# 5. Seed initial batch + incremental CDC mutations and trigger the master workflow
databricks bundle run wf_omnipulse_master --target dev
```

### Key Architectural Decisions (ADR Summary)

* **Why Streaming Tables + Materialized Views instead of legacy Spark scripts?** Streaming Tables handle append-only and CDC ingestion state natively without manual checkpoint management, while Materialized Views leverage the Enzyme engine to incrementally recompute complex Gold joins and aggregations at minimal DBU cost.
* **Why Liquid Clustering (`CLUSTER BY`) over Hive Partitioning?** Eliminates write amplification and small-file issues on high-cardinality filter keys (`customer_state`, `order_date`), allowing Clustering keys to evolve without rewriting historical tables.
* **Why Unity Catalog Metric Views over BI-tool calculated fields?** Centralizes ratio mathematics (such as *ARPU* and *Cancellation Rate*) inside Unity Catalog so AI/BI Dashboards, Genie conversational agents, and ad-hoc SQL queries return identical numbers at any grouping grain.
* **Why Dynamic Column Masking over physical PII Redaction Tables?** Avoids duplicating Silver/Gold tables for restricted vs. non-restricted users while preserving full end-to-end column lineage and centralizing audit logs in `system.access.audit`.

---

## 7. Conseils d'Expert pour Maximiser l'Impact du Portfolio

* **Documentez vos compromis (ADRs) :** Ajoutez un dossier `docs/adr/` (Architecture Decision Records) expliquant pourquoi vous utilisez `AUTO CDC` avec `IGNORE NULL UPDATES` plutôt qu'un `MERGE INTO` PySpark manuel, ou comment vous gérez l'ordre de déploiement entre les tables Gold et le **Genie Space** dans votre bundle DAB.
* **Ajoutez des captures d'écran des graphes natifs :** Dans votre `README.md` final, intégrez 4 captures clés :
  1. Le graphe DAG de votre pipeline **Lakeflow SDP** (avec les métriques d'Expectations).
  2. Le **Column-Level Lineage** Unity Catalog partant de Postgres jusqu'à la **Metric View**.
  3. Une réponse en langage naturel de **Genie** interrogeant votre Metric View.
  4. Votre dashboard **FinOps** affichant le coût réel en DBU de vos exécutions.