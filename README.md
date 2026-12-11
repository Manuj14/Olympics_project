# Olympics_project

# Paris Olympics 2024 End-to-End Azure Data Engineering Pipeline with Azure DevOps CI/CD

A production-grade, enterprise cloud data engineering project implementing a modern Medallion Architecture on Microsoft Azure and Databricks, fully integrated with Azure DevOps for Continuous Integration and Continuous Deployment (CI/CD). This repository processes multi-source Olympic games data (athletes, coaches, events, and NOC demographics) sourced from Kaggle and REST API endpoints, orchestrating dynamic data ingestion, metadata-driven validation, PySpark batch transformations, Databricks Workflows parameterization, Delta Live Tables (DLT) data quality pipelines with Change Data Capture (CDC), and Databricks Unity Catalog governance.


### End-to-End Data Flow Summary

1. **Source Layer**: Multi-source ingestion combining lookup/reference datasets (`coaches`, `events`, `nocs`/`nox`) and master Olympic athlete listings (`athletes`) sourced from Kaggle and web endpoints.
2. **Ingestion & CI/CD Layer (Azure Data Factory & Azure DevOps)**:
   - **Azure DevOps Git Integration**: ADF dev environment is linked to Azure DevOps Repos. Developers isolate work in feature branches (`feature/an`, `feature-2`), raise Pull Requests (PRs) for code reviews, merge into the `main` collaboration branch, and trigger automated ARM template generation in the `adf_publish` branch for CI/CD deployments across QA and Production.
   - **Dynamic Ingestion & Validation**: Parameterized ADF pipelines utilize `Lookup` activities to read parameterized JSON configuration files, `Get Metadata` activities to inspect directory contents (`childItems`), `For Each` loops to iterate over file arrays, `If Condition` nodes to validate file names and column counts (36 columns for `athletes`), `Set Variable` and `Append Variable` activities to log unrecognised files, and `Copy Activity` with fault tolerance enabled to land CSV data as compressed Parquet files in the Bronze container.
3. **Transformation & Cleansing Layer (Azure Databricks & PySpark)**:
   - **PySpark Cleansing**: Cleanses raw datasets by handling missing values via `fillNA` with column-specific dictionary replacements, casting data types (`cast(FloatType())` for height/weight), string parsing (`split`, `array_index`), string replacement (`regexp_replace` for nationality standardization), column renaming (`withColumnRenamed`), window ranking (`dense_rank`), and cumulative aggregations using `rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)`.
   - **Databricks Workflows (Jobs)**: Orchestrates parameterized PySpark notebooks using `dbutils.widgets` (`source_container`, `sync_container`, `folder`), cross-task parameter passing using `dbutils.jobs.taskValues.set` / `get`, dynamic ForEach loops over JSON arrays, and `If/Else` condition nodes (e.g., ISO weekday date checks).
4. **Gold Layer & Data Quality (Delta Live Tables & CDC)**:
   - **Declarative ETL Framework**: Constructs Streaming Tables, Materialized Views, and Streaming Views using Python DLT APIs (`@dlt.table`, `@dlt.view`).
   - **Data Quality Expectations**: Enforces automated data quality constraints (`@dlt.expect_all_or_drop`, `@dlt.expect_all_or_fail`, `@dlt.expect`) to quarantine or drop corrupt records missing primary keys (`code IS NOT NULL`, `event IS NOT NULL`).
   - **Change Data Capture (CDC)**: Implements Change Data Feed (CDF) upserts on master athlete data using `@dlt.apply_changes` for SCD Type 1 tracking.
   - **Unity Catalog Governance**: Secures lakehouse assets across Unity Metastores, Storage Credentials (`un_creds`), Azure Access Connectors, External Locations (`bronze_ext`, `silver_ext`, `gold_ext`), and three-level namespaces (`olympics.silver.athletes`).
5. **Serving Layer**:
   - Data is exposed via serverless Databricks SQL Warehouses (with optimized SQL caching) and Azure Synapse Analytics workspace replicas, connected directly to Power BI Desktop via downloadable Partner Connect `.pbids` files.

---

## 🛠️ Technology Stack

| Category | Technologies & Tools |
| :--- | :--- |
| **Cloud Infrastructure** | Microsoft Azure (Subscription, Resource Groups, Default Directory) |
| **Storage & Lakehouse** | Azure Data Lake Storage Gen2 (ADLS Gen2 with Hierarchical Namespace & LRS) |
| **DevOps & Version Control** | Azure DevOps Repos (Git, Feature Branching, Pull Requests, ARM Templates, CI/CD) |
| **Orchestration & Ingestion** | Azure Data Factory (ADF), Databricks Workflows (Jobs) |
| **Compute & Processing** | Azure Databricks (PySpark, Spark SQL, Serverless / All-Purpose / Job Clusters) |
| **ETL & Data Quality** | Delta Live Tables (DLT - Streaming Tables, Materialized Views, Expectations) |
| **Change Data Capture** | Delta Live Tables `@dlt.apply_changes` (Change Data Feed / SCD Type 1) |
| **Data Governance** | Databricks Unity Catalog (Metastore, Storage Credentials, External Locations) |
| **Serving & Analytics** | Databricks SQL Warehouses, Azure Synapse Analytics, Power BI (.pbids) |

---
