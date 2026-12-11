# Azure End-to-End Data Engineering Project (AdventureWorks Medallion Lakehouse)

An end-to-end cloud data engineering pipeline built on **Microsoft Azure** using the **Medallion Architecture (Bronze → Silver → Gold)** and **Star Schema** modeling—ingesting raw AdventureWorks CSV datasets dynamically from GitHub, transforming them at scale with **PySpark on Azure Databricks**, serving curated Parquet external tables via **Azure Synapse Analytics (Serverless SQL Pool)**, and delivering an interactive **Power BI** executive dashboard hosted publicly on the web.

> **Live Interactive Power BI Dashboard:** [**View Public Dashboard**](https://app.powerbi.com/view?r=eyJrIjoiZGU1YTYwYTctMTRhYS00MTFhLWI2ZDgtNTgxN2RmOTc4Mzg4IiwidCI6IjBmZmYxZGNlLTZhMzEtNDUxZi05NzU3LWUwOTI3OTBiYjgzMyJ9) *(no sign-in required)*

---

## Tech Stack & Azure Services

| Layer / Stage | Technology / Service | Resource / Artifact Name |
| :--- | :--- | :--- |
| **Data Source** | GitHub Raw Content API (`HTTP`) | `Mandeepkumarsaw/AdventureWorks-Azure-Project` (`main/Data/`, 10 `.csv` files) |
| **Orchestration & Ingestion** | Azure Data Factory (`ADF`) | `mk-aw-project` (`GittoRaw`, `DynamicGitToRaw`) |
| **Data Lake Storage** | Azure Data Lake Storage Gen2 (`ADLS Gen2`, HNS enabled) | `myazudatalake` (`parameters/`, `bronze/`, `silver/`, `gold/`) |
| **Transformation & Analytics** | Azure Databricks + Apache Spark (`PySpark`) | `db-azu-project` / `AWProjectCluster` (`15.4 LTS`, `Standard_F4as_v7`), `silver_layer` |
| **Identity & Access (IAM)** | Microsoft Entra ID + Azure RBAC | Service Principal (`awproject_app`) & System Managed Identity |
| **Serving & Data Warehouse** | Azure Synapse Analytics (`Serverless SQL Pool`) | `awproject-synapse-az` / `awdatabase` (`gold` schema, Views, CETAS) |
| **BI & Public Reporting** | Power BI Desktop & Power BI Service | `AW Executive Sales & Returns Dashboard.pbix` (Star Schema + DAX) |

---

## Architecture Overview

![Azure End-to-End Pipeline Architecture](docs/architecture.jpg)

<details>
<summary>View Mermaid Architecture Flow (Vertical)</summary>

```mermaid
flowchart TD
    SRC["GitHub Repo: Mandeepkumarsaw/AdventureWorks-Azure-Project (main/Data/*.csv)"] -->|"HTTP GET (raw.githubusercontent.com)"| ADF["Azure Data Factory: mk-aw-project (DynamicGitToRaw)"]
    PARAM["ADLS Container: parameters/git.json"] -->|"LookupGit (firstRowOnly: false)"| ADF
    ADF -->|"ForEachGit + DynamicCopy -> DelimitedText (.csv)"| BRONZE["ADLS Gen2 (myazudatalake): bronze/"]
    BRONZE -->|"OAuth 2.0 Service Principal (awproject_app)"| ADB["Azure Databricks: db-azu-project (AWProjectCluster: 15.4 LTS, Standard_F4as_v7)"]
    ADB -->|"PySpark (silver_layer) -> Columnar .parquet"| SILVER["ADLS Gen2 (myazudatalake): silver/ (8 folders)"]
    SILVER -->|"User RBAC: OPENROWSET() Views (gold.*)"| SYN["Azure Synapse: awproject-synapse-az (awdatabase Serverless SQL)"]
    SYN -->|"Managed Identity (cred_mk) + CETAS (Snappy Parquet)"| GOLD["ADLS Gen2 (myazudatalake): gold/ (8 ext* folders)"]
    GOLD -->|"Serverless SQL Endpoint + SQL Auth"| PBI["Power BI Desktop: AW Executive Sales & Returns Dashboard.pbix (Import Star Schema)"]
    PBI -->|"Publish to Web (public)"| WEB["Live Public Dashboard"]
```

</details>

---

## Dataset (`Data/` — 10 AdventureWorks CSV Files)

* **Fact Tables:** `AdventureWorks_Sales_2015.csv`, `AdventureWorks_Sales_2016.csv`, `AdventureWorks_Sales_2017.csv`, `AdventureWorks_Returns.csv`
* **Dimension Tables:** `AdventureWorks_Calendar.csv`, `AdventureWorks_Customers.csv`, `AdventureWorks_Product_Categories.csv`, `AdventureWorks_Product_Subcategories.csv`, `AdventureWorks_Products.csv`, `AdventureWorks_Territories.csv`

---

## Phase-by-Phase Pipeline Implementation

### Phase 1: Dynamic Ingestion — Source (API) → Bronze (`Azure Data Factory`)
1. **Provisioned Core Resources (`East US`):**
   * Created Resource Group `AWPROJECT`.
   * Created ADLS Gen2 storage account `myazudatalake` (`Standard`, `LRS`, **Hierarchical Namespace enabled**, `Hot` access tier) with containers `bronze`, `silver`, `gold`, and `parameters`.
   * Created Azure Data Factory `mk-aw-project` using `AutoResolveIntegrationRuntime (East US)`.
2. **Static Validation Pipeline (`GittoRaw`):**
   * Built Linked Services (`HttpLinkedService` pointing to `https://raw.githubusercontent.com` with Anonymous auth; `StorageDataLake` pointing to `myazudatalake`) and validated single-file copy to `bronze/`.
3. **Dynamic Parameterized Pipeline (`DynamicGitToRaw`):**
   * Uploaded `git.json` (array of `{ "relative_url", "p_sink_folder", "p_file_name" }`) to `parameters/git.json`.
   * **`LookupGit`** (`ds_git_parameters`, `firstRowOnly: false`) reads all 10 entries into `@activity('LookupGit').output.value`.
   * **`ForEachGit`** iterates over the array and runs **`DynamicCopy`**, passing `@item().relative_url` to source dataset **`ds_git_dynamic`** (`@dataset().relative_url`) and `@item().p_sink_folder` / `@item().p_file_name` to sink dataset **`ds_sink_dynamic`**.
   * **Result:** 12/12 pipeline items succeeded, landing all 10 raw `.csv` datasets into `myazudatalake/bronze/`.

---

### Phase 2: Transformation & Analytics — Bronze → Silver (`Azure Databricks & PySpark`)
1. **Databricks Workspace & Cluster:**
   * Deployed `db-azu-project` (`Premium`, No Public IP enabled, Managed RG `managed_db_project`).
   * Configured single-node compute **`AWProjectCluster`** (`15.4 LTS`, `Apache Spark 3.5.0`, `Scala 2.12`, `Standard_F4as_v7` — 16 GB RAM / 4 Cores, `Dedicated` access mode, Photon disabled, 25-min auto-termination).
2. **Secure Data Lake Access (OAuth 2.0 Service Principal):**
   * Registered Microsoft Entra ID application **`awproject_app`** and assigned **`Storage Blob Data Contributor`** on `myazudatalake`.
   * Authenticated Spark via `ClientCredsTokenProvider` against `myazudatalake.dfs.core.windows.net` (credentials stored securely via Databricks Secret Scopes / placeholders — never hardcoded in public scripts):
     ```python
     service_credential = dbutils.secrets.get(scope="<secret-scope>", key="<service-credential-key>")
     spark.conf.set("fs.azure.account.auth.type.myazudatalake.dfs.core.windows.net", "OAuth")
     spark.conf.set("fs.azure.account.oauth.provider.type.myazudatalake.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
     spark.conf.set("fs.azure.account.oauth2.client.id.myazudatalake.dfs.core.windows.net", "<application-client-id>")
     spark.conf.set("fs.azure.account.oauth2.client.secret.myazudatalake.dfs.core.windows.net", service_credential)
     spark.conf.set("fs.azure.account.oauth2.client.endpoint.myazudatalake.dfs.core.windows.net", "https://login.microsoftonline.com/<directory-tenant-id>/oauth2/token")
     ```
3. **PySpark Notebook (`silver_layer`):**
   * Read Bronze CSVs (`header=True`, `inferSchema=True`), merging 2015–2017 sales via wildcard `abfss://bronze@myazudatalake.dfs.core.windows.net/AdventureWorks_Sales*`.
   * Applied transformations (`month`, `year`, `week`, `day` on Calendar; `concat_ws` full name on Customers; `split` SKU/name extraction on Products; `to_timestamp`, `regexp_replace`, arithmetic columns, and `Monthly Orders Trend` visualization on Sales).
   * Wrote **8** columnar **`.parquet`** folders to `myazudatalake/silver/`:
     `AdventureWorks_Calendar`, `AdventureWorks_Customers`, `AdventureWorks_ProductCategory`, `AdventureWorks_ProductSubcategory`, `AdventureWorks_Products`, `AdventureWorks_Returns`, `AdventureWorks_Sales`, `AdventureWorks_Territory`.

---

### Phase 3: Warehousing & Serving — Silver → Gold (`Azure Synapse Analytics`)
1. **Synapse Workspace & IAM Governance:**
   * Deployed **`awproject-synapse-az`** in **`Central US`** (Resource Group `awzproject-synapse`, default storage `defaultsynapseaz` / `defaultfilesystem`).
   * Assigned **`Storage Blob Data Contributor`** on `myazudatalake` to both:
     * **`awproject-synapse-az`** (**System Managed Identity** — for CETAS External Tables)
     * **Entra ID User** — for interactive `OPENROWSET()` pass-through queries in Synapse Studio.
2. **Serverless Lakehouse Views (`awdatabase`):**
   * Created **`awdatabase`** on the **Built-in Serverless SQL Pool** and created schema **`gold`** (`Create Schema`).
   * Built 8 virtual views (`Create View Gold`) using `OPENROWSET(BULK 'https://myazudatalake.dfs.core.windows.net/silver/<folder>/', FORMAT = 'PARQUET')`.
3. **Materialized Gold External Tables via CETAS (`External Table`):**
   * Created a Database Master Key (`<strong-password>`), Database Scoped Credential **`cred_mk`** (`IDENTITY = 'Managed Identity'`), External Data Sources (**`silver_bucket`**, **`gold_bucket`**), and External File Format **`format_parquet`** (`PARQUET` with `SnappyCodec`).
   * Executed **CETAS (`CREATE EXTERNAL TABLE ... AS SELECT`)** to materialize all **8** Star Schema tables (`gold.extsales`, `gold.extcalendar`, `gold.extcategories`, `gold.extcustomers`, `gold.extproducts`, `gold.extreturns`, `gold.extsubcat`, `gold.extterritories`) as Snappy-compressed Parquet files in `myazudatalake/gold/`.

---

### Phase 4: Star Schema BI Modeling & Public Dashboard (`Power BI`)
1. **Connection & Star Schema (`AW Executive Sales & Returns Dashboard.pbix`):**
   * Connected Power BI Desktop to Synapse's **Serverless SQL endpoint** (`<workspace>-ondemand.sql.azuresynapse.net`) via **`Azure Synapse Analytics SQL`** (`Import` mode, SQL auth `<sql-admin-user>`).
   * Loaded all **8** `gold.ext*` External Tables and configured **9 active `*:1` (`Single` cross-filter)** relationships:
     * `gold extcalendar[Date]` → `gold extsales[OrderDate]` & `gold extreturns[ReturnDate]`
     * `gold extcustomers[CustomerKey]` → `gold extsales[CustomerKey]`
     * `gold extterritories[SalesTerritoryKey]` → `gold extsales[TerritoryKey]` & `gold extreturns[TerritoryKey]`
     * `gold extcategories[ProductCategoryKey]` → `gold extsubcat[ProductCategoryKey]` → `gold extproducts[ProductSubcategoryKey]` → `gold extsales[ProductKey]` & `gold extreturns[ProductKey]`
2. **DAX Measures (`gold extsales`):**
   * `Total Orders`, `Total Units Sold`, `Unique Customers`
   * `Total Revenue`, `Total Cost`, `Total Profit`, `Profit Margin`
   * `Total Returns`, `Return Rate`
3. **Dashboard Visuals & Public Hosting:**
   * Built executive KPI cards (`$24.91M` Total Revenue, `25K` Total Orders, `2.17%` Return Rate), slicers (`Year`, `Continent`, `CategoryName`), trend line chart, category returns donut chart, and revenue by country/subcategory bar charts.
   * Published to Power BI Service with **`Publish to web (public)`**: [**Live Dashboard Link**](https://app.powerbi.com/view?r=eyJrIjoiZGU1YTYwYTctMTRhYS00MTFhLWI2ZDgtNTgxN2RmOTc4Mzg4IiwidCI6IjBmZmYxZGNlLTZhMzEtNDUxZi05NzU3LWUwOTI3OTBiYjgzMyJ9).

---

## Key Challenges & Engineering Resolutions

| Phase | Failure / Challenge Encountered | Root Cause | Resolution |
| :--- | :--- | :--- | :--- |
| **Phase 1 (ADF)** | `InvalidTemplate` (`'item().p_sink_file'` property doesn't exist) | Sink property mapped to `@item().p_sink_file`, while `git.json` used `"p_file_name"` | Aligned `DynamicCopy` Sink property to `@item().p_file_name` and Source to `@item().relative_url` |
| **Phase 1 (ADF)** | `HttpRequestFailedWithClientError` (`404 Not Found`) | `git.json` contained GitHub web UI `/tree/main/` and `/blob/main/` paths | Removed `/blob/` and `/tree/` so `raw.githubusercontent.com` resolves `/main/Data/<File>.csv`, then re-uploaded `git.json` |
| **Phase 2 (Databricks)** | `AZURE_QUOTA_EXCEEDED_EXCEPTION` & SKU unavailability (`Standard_D4a_v4`, `Standard_D4s_v4`, `Standard_DS3_v2`) | Free Trial `East US` 4-vCPU cap, `0` quota on `Dav4`/`Dsv4`, and `DSv2` End-of-Life | Checked **Usage + quotas** (`Current`) in `East US`, switched to **`Simple form: OFF`**, **Single node**, and active **`Standard_F4as_v7`** (4 cores) |
| **Phase 3 (Synapse)** | Workspace deployment `BadRequest` (`Workspace request validation failed`) in `East US` | Free Trial SQL/Synapse provisioning restriction in `East US` | Deployed `awproject-synapse-az` in **`Central US`** while keeping `myazudatalake` in `East US` |
| **Phase 3 (Synapse)** | `Incorrect syntax near the keyword 'CREATE'` in `Create View Gold` | Multiple `CREATE VIEW` statements executed without `GO` batch separators, plus mismatched Silver folder names | Added `GO` between every `CREATE OR ALTER VIEW` batch and matched exact Silver names (`AdventureWorks_ProductCategory`, `AdventureWorks_ProductSubcategory`, `AdventureWorks_Territory`) |
| **Phase 3 (Synapse)** | `Content of directory '.../silver/AdventureWorks_Sales/' cannot be listed` | `df_sal` had not yet been written to `silver/` during Phase 2 | Started `AWProjectCluster`, ran `df_sal.write.format('parquet')` to `silver/AdventureWorks_Sales`, then re-ran `Create View Gold` |
| **Phase 3 (Synapse)** | `Reserved Keyword` red squiggly on `IDENTITY` in `WITH IDENTITY = 'Managed Identity'` | Known Synapse Studio T-SQL linter false positive mistaking `WITH` for a CTE | Verified exact `CREATE DATABASE SCOPED CREDENTIAL` syntax and executed cleanly |
| **Phase 4 (Power BI)** | `AnalysisServices: A connection cannot be made` | Selected `Azure Analysis Services database` instead of `Azure Synapse Analytics SQL` | Switched to `Azure Synapse Analytics SQL` with `-ondemand.sql.azuresynapse.net` |
| **Phase 4 (Power BI)** | `Invalid credentials` & personal account block (`Organizational account`) | Defaulted to `Windows` auth; Entra prompt rejects personal `@gmail.com` accounts | Used `Basic` (SQL Admin) auth—works directly with CETAS `gold.ext*` tables backed by `cred_mk` Managed Identity |
| **Phase 4 (Power BI)** | `Cannot find the CREDENTIAL '.../silver/...'` on `gold.calendar` | A virtual `gold.*` View (requiring Entra pass-through) was mixed with `gold.ext*` External Tables under SQL auth | Removed non-`ext` view queries in Power Query and materialized all 8 Star Schema tables via CETAS (`gold.ext*`) |
| **Phase 4 (Power BI)** | Duplicate `'11220'` error on `gold extcustomers[CustomerKey]` (`*:1`) | Running Databricks `.mode("append")` multiple times during testing duplicated customer Parquet rows | Deduplicated `CustomerKey` in Power Query (**Remove Duplicates**) and noted `.mode("overwrite")` for idempotent dimension writes |

---

## Security Practices

* **Zero Secrets in Source Control:** All Entra ID Client Secrets, Tenant/Client IDs, Master Key passwords, and SQL logins are omitted/parameterized (`dbutils.secrets.get(...)` and `<placeholders>`).
* **Least-Privilege RBAC:** Separate `Storage Blob Data Contributor` assignments for Databricks (`awproject_app` Service Principal), Synapse CETAS (`awproject-synapse-az` Managed Identity), and interactive queries.
