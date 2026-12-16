# Catalogue des produits Databricks (décembre 2026)

Databricks se présente comme une plateforme unifiée « Data + AI ». Les noms ont beaucoup changé : « Data Intelligence Platform » est devenu « Data + AI Platform », et l'AI Gateway est devenue « Unity AI Gateway ». Le catalogue évolue vite : certaines fonctionnalités peuvent être en preview ou renommées.

## 1. Socle données (Lakehouse)

| Produit | À quoi ça sert | Argument de vente |
|---|---|---|
| **Lakehouse / Delta Lake** | Stockage ACID sur object storage (Parquet + log transactionnel), avec time travel, MERGE et schema evolution. | Un seul socle ouvert pour BI, ML et streaming, sans dupliquer les données entre lake et warehouse. |
| **Apache Iceberg / UniForm** | Lecture des tables Delta via les clients Iceberg, et support d'Iceberg géré. | Interopérabilité : pas de verrouillage de format. |
| **Apache Spark / Photon** | Moteur de calcul distribué ; Photon est le moteur vectorisé en C++. | Les créateurs de Spark, avec un coût/performance optimisé. |
| **Compute (clusters, serverless, jobs compute)** | Exécution des notebooks, jobs et SQL, en classique ou serverless. | Pas d'infrastructure à gérer, avec autoscaling. |
| **Delta Sharing / Clean Rooms** | Partage de données entre organisations sans copie, et collaboration sur des données sensibles. | Partage ouvert, multi-cloud et multi-plateforme. |
| **Marketplace** | Place de marché de datasets, de modèles et de notebooks. | Monétiser ou acquérir des données avec le partage natif. |

## 2. Ingestion, ETL et orchestration (Lakeflow)

| Produit | À quoi ça sert | Argument de vente |
|---|---|---|
| **Lakeflow Connect** | Connecteurs managés (SaaS, bases de données) avec CDC. | Ingestion sans code, sans maintenance de connecteurs. |
| **Lakeflow Spark Declarative Pipelines** (ex-Delta Live Tables) | Pipelines batch et streaming déclaratifs avec expectations de qualité. | Vous décrivez le résultat ; la plateforme gère dépendances, retry et optimisation. |
| **Lakeflow Jobs** (ex-Workflows) | Orchestration de tâches (notebooks, SQL, dbt, Python). | Orchestrateur natif, sans Airflow à héberger. |
| **Auto Loader / Structured Streaming** | Ingestion incrémentale de fichiers et streaming. | Ingestion scalable avec inférence de schéma. |
| **Lakeflow Designer** | Création de pipelines sans code, orientée analystes. | Ouvre l'ETL aux profils non-ingénieurs. |

## 3. Entrepôt de données et BI

| Produit | À quoi ça sert | Argument de vente |
|---|---|---|
| **Databricks SQL (DBSQL)** | Entrepôt serverless pour l'analytique SQL et la BI, directement sur les tables du lakehouse. | Performance de data warehouse au prix du lake, avec une gouvernance unique. |
| **AI/BI Dashboards** | Dashboards natifs. | BI intégrée, sans outil tiers ni copie de données. |
| **Genie (AI/BI Genie)** | Questions en langage naturel sur les données. | Self-service pour les métiers, sur des données gouvernées. |
| **Databricks One** | Interface simplifiée, sans code, pour les utilisateurs métier (dashboards, Genie, apps). | Un point d'entrée unique pour les non-techniques. |
| **Metric Views** | Couche sémantique de métriques définies une fois. | Des KPI cohérents partout. |

## 4. Gouvernance

| Produit | À quoi ça sert | Argument de vente |
|---|---|---|
| **Unity Catalog** | Catalogue et gouvernance unifiés (accès, lineage, audit, découverte) pour données et assets IA, avec Delta, Iceberg et Parquet. | Une seule gouvernance sur tous les clouds et moteurs. |
| **Lakehouse Federation** | Requêtes sur des bases externes (Postgres, Snowflake, etc.) sans les déplacer. | Accès unifié sans migration. |
| **Lakehouse Monitoring / Data Quality** | Surveillance de la qualité, de la dérive et des tables. | Détection précoce des problèmes. |
| **Unity AI Gateway** | Gouvernance, quotas et audit des appels aux LLM et aux agents. | Contrôle des coûts et de la sécurité de l'IA. |

## 5. IA et ML (Mosaic AI et Agent Bricks)

| Produit | À quoi ça sert | Argument de vente |
|---|---|---|
| **Agent Bricks** | Plateforme de développement d'agents : Agent Runtime, Sandbox, mémoire et sessions, MLflow Tracing, gouvernance. | Agents de production ancrés dans vos données, sans verrouillage sur un seul framework. |
| **Model Serving** | Déploiement de modèles ML, de LLM et d'agents en endpoints. | Serving serverless, avec accès aux modèles open source et propriétaires. |
| **Foundation Model APIs / AI Functions** | Accès aux LLM, et fonctions IA appelables en SQL (ai_query, forecast, etc.). | De l'IA directement dans le SQL. |
| **Vector Search** | Base vectorielle managée pour le RAG. | RAG synchronisé avec les tables Delta et gouverné par Unity Catalog. |
| **Mosaic AI Training / Fine-tuning** | Pré-entraînement et affinage de modèles. | Modèles spécialisés sur vos données. |
| **MLflow** | Suivi d'expériences, registre de modèles, évaluation et tracing. | Standard open source de MLOps et de LLMOps. |
| **Feature Store / AutoML** | Gestion de features, et ML automatisé. | Cohérence entre entraînement et inférence, démarrage rapide. |
| **Databricks Assistant** | Assistant de code et de données dans les notebooks et le SQL. | Productivité des développeurs. |

## 6. Applications et OLTP

| Produit | À quoi ça sert | Argument de vente |
|---|---|---|
| **Lakebase** | Postgres serverless managé, calcul et stockage séparés, branching comme du code ; cible l'OLTP, les apps et les agents. | OLTP et OLAP sur le même stockage, sans pipeline de synchronisation. |
| **Databricks Apps** | Hébergement serverless d'apps (Streamlit, Dash, Flask, TypeScript/AppKit) avec gouvernance intégrée. | Déployer une app sur des données gouvernées, sans gérer l'infrastructure. |

## 7. Éditions, sécurité et services

- **Serverless et Managed Services** : automatisent l'optimisation et la maintenance du lake ; paiement à l'usage (PAYG) ou remises sur engagement.
- **Sécurité et conformité** (Compliance Security Profile, Private Link, CMK) : pour les secteurs régulés.
- **Partenariats cloud** : Azure Databricks, AWS et GCP, avec une expérience multi-cloud.
- **Formation et certifications** (Databricks Academy, Data Engineer Associate/Professional) : montée en compétence des équipes.
- **Support, Professional Services et Forward Deployed Engineering** : accompagnement de la mise en production.
- **Outils développeur** : Databricks CLI, SDK, Asset Bundles (DABs), Connect, connecteurs SQL et dbt.

## Sources

- databricks.com/product/platform, /product/lakebase, /product/artificial-intelligence/agent-bricks, /fr/product/unity-catalog, /product/pricing
- docs.databricks.com : Renamed and deprecated Databricks product names
- developers.databricks.com : Platform overview
