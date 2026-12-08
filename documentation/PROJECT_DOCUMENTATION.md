# End-to-End Sales Data Engineering Pipeline – Technical Documentation

## 1. Project Overview

This capstone implements a file-driven sales analytics workflow across Azure and AWS. Azure Data Factory (ADF) reacts to a new orders file in Azure Data Lake Storage Gen2 (ADLS Gen2), copies order-item data from Amazon S3 to the lake, then invokes Azure Databricks. The notebook validates orders, joins order, item, and customer data, calculates customer measures, and writes a reporting table to Azure SQL Database.

The checked-in notebook, project notes, and datasets are the primary evidence. Portal setup is documented in prose; no infrastructure-as-code or exported ADF definition is present. Thus resource configuration reflects notes, not an independently verified current cloud deployment.

## 2. Project Background

The repository contains `notebooks/sales-project.ipynb`, `Capstone project notes.txt`, datasets, and two course support PDFs. The 20-cell notebook export contains a saved run with 68,883 order rows and 68,883 distinct order IDs. This proves only what the notebook output recorded for that run.

## 3. Problem Statement

Answer: how many orders were placed by each customer, and how much did each customer spend? Inputs are orders as CSV in ADLS, order items as JSON in S3 (copied as CSV to ADLS), and customers in Azure SQL.

## 4. Project Objectives

- Ingest orders based on a storage event.
- Check duplicate order IDs and order statuses.
- Route accepted and rejected input files.
- Integrate S3, ADLS, Databricks, and Azure SQL.
- Publish customer-level reporting data to SQL.
- Store service credentials in Key Vault rather than embedding secret values.

## 5. Business Requirements

The implemented output columns are customer ID, first and last name, state, `num_orders_placed`, and `total_amount`; rows are sorted by total descending. The query counts order IDs after joining to order-item rows. If orders have multiple items, this can count item-matched rows instead of distinct orders; see Section 28.

## 6. Technical Requirements

Reproduction requires an Azure subscription with ADLS Gen2, Databricks, Data Factory, Key Vault, Azure SQL, and permissions to configure identities, linked services and triggers; AWS S3/IAM access; and Databricks compute with the SQL Server JDBC driver. Network access from compute to SQL must be allowed. Confirm quotas, regions, current service options, and firewall behavior in the target subscriptions.

## 7. Technology Stack

| Area | Technology | Role |
|---|---|---|
| Orchestration | Azure Data Factory | Storage event, copy, notebook invocation |
| Lake | ADLS Gen2 | Landing, staging, discarded and copied files |
| Compute | Azure Databricks, Spark, PySpark, Spark SQL | Validation, joins, aggregation, JDBC |
| Secrets | Azure Key Vault, Databricks secret scope | Token, SQL password, AWS keys |
| Relational storage | Azure SQL Database | Allowed statuses, customers, report |
| External data | Amazon S3 | Order-item JSON source |
| Formats | CSV, JSON | Input/copy files; no Delta writes shown |

## 8. Solution Architecture

[Architecture diagram source](diagrams/architecture.mmd)

```mermaid
flowchart LR
  S3[Amazon S3 JSON] -->|ADF copies as CSV| Lake[ADLS Gen2]
  Lake -->|BlobCreated| ADF[Azure Data Factory]
  ADF -->|filename| DBX[Databricks Spark]
  DBX -->|JDBC| SQL[Azure SQL Database]
  KV[Azure Key Vault] -.-> ADF
  KV -.-> DBX
  MI[Access Connector identity] --> Lake
```

Resource names in notes: resource group `rg-gautamvn`; storage `stgautamvn`; container `sales`; workspace `dbw-gautamvn-sales`; ADF `df-gautamvn-sales`; vault `kv-gautamvn-sales`; SQL server `sql-server-gautamvn`; database `free-sql-db-gautamvn`; bucket `gautamvn-sales-bucket`; access connector `sales-access-connector`; credential `st-credential-sales`; external location `ext-loc-sales`; secret scope `salesprojectscope`. Names are not credentials.

## 9. Overall Data Flow

[Data flow diagram source](diagrams/data-flow.mmd)

```mermaid
flowchart LR
  Orders[Landing orders CSV] --> ADF[ADF event and copy]
  S3[S3 order item JSON] --> ADF
  ADF --> DBX[Databricks notebook]
  DBX -->|valid| Stage[ADLS staging]
  DBX -->|invalid| Discard[ADLS discarded]
  SQL[(Azure SQL customers/status)] --> DBX
  DBX --> Report[(sales_reporting)]
```

1. Intended BlobCreated event for a file under `sales/landing` starts `pipeline1`.
2. ADF copies order-item JSON from S3 to ADLS as CSV and invokes the notebook with a filename parameter.
3. Databricks reads orders from `landing`, checks duplicate IDs, and compares statuses with `dbo.valid_order_status`.
4. Invalid input is intended to go to `discarded`; accepted input goes to `staging`.
5. Databricks reads order items from ADLS and customers from SQL, joins/aggregates, and overwrites `dbo.sales_reporting` through JDBC.

The notes say to connect Copy Activity to the notebook. Exact dependency conditions are not exported.

## 10. Azure Infrastructure Setup

The setup is recorded as portal steps; no ARM/Bicep/Terraform exists in the supplied files.

1. Create resource group `rg-gautamvn`.
2. Create storage `stgautamvn` with hierarchical namespace (HNS) enabled; container `sales`; directories `landing`, `staging`, `discarded`.
3. Create Databricks `dbw-gautamvn-sales`, managed resource group `rg-managed-gautamvn`; notes call tier a 14-day Premium trial and type Hybrid.
4. Create Data Factory `df-gautamvn-sales` and Key Vault `kv-gautamvn-sales`.
5. Create SQL database `free-sql-db-gautamvn` and server `sql-server-gautamvn` with SQL login authentication.
6. Create Access Connector `sales-access-connector`; grant its managed identity Storage Blob Data Contributor on the storage account. Create Unity Catalog storage credential `st-credential-sales` and external location `ext-loc-sales` for `abfss://sales@stgautamvn.dfs.core.windows.net/`.

An Azure Resource Group groups related resources. ADLS Gen2 is Blob Storage with hierarchical namespace semantics, useful for directory-based analytics operations. A Databricks Access Connector provides a managed identity; a Unity Catalog storage credential represents it, and an external location maps a governed cloud path to that credential. These differ from key-based mounts. The notebook uses a direct `abfss://` path and does not reference the named external location explicitly.

## 11. Azure Data Lake Storage Gen2 Configuration

| Path | Intended role |
|---|---|
| `sales/landing/` | Incoming orders CSV |
| `sales/staging/` | Orders accepted by notebook checks |
| `sales/discarded/` | Orders rejected by checks |
| `sales/order_items/` | Notebook expects converted order items |
| `sales/customers/customers.csv` | Customer bootstrap source per notes |

The notebook URI prefix is `abfss://sales@stgautamvn.dfs.core.windows.net/`. It reads order items at `order_items/order_items.csv`; the ADF notes instead give sink folder `sales/order-items/` (hyphen). Confirm actual deployed path. The workflow uses CSV; it does not write Delta Lake. Delta Lake offers transaction-log and table features on files, but is background only here.

## 12. Azure Databricks Workspace Setup

Notes describe two compute environments:

- ADF linked service: new Job Cluster, Databricks 13.3 LTS (Spark 3.4.1, Scala 2.12), Standard_F4, Python 3.
- Interactive compute: Runtime 18 LTS (Spark 4.1.0, Scala 2.13), single node, Standard_D4ds_v4, Photon disabled.

These runtimes differ materially. A Job Cluster is provisioned per job/run and normally terminates afterward; an interactive cluster supports development. The ADF linked service is described as using a Job Cluster. Saved output confirms a Spark Connect session but not which runtime produced it. The exported notebook is `notebooks/sales-project.ipynb`; notes also say workspace `sales-project` and activity `Notebook1`, names to reconcile when importing.

## 13. Azure Data Factory Configuration

Linked Services define service connections; datasets describe locations/formats/tables; activities perform copy or notebook execution. The notes name Key Vault `ls_AzureKeyVault1`, ADLS `ls_AzureDataLakeStorage1`, Databricks `ls_AzureDatabricks1`, S3 `AmazonS31`, and SQL `AzureSqlDatabase1_ls`.

| ADF item | Recorded configuration |
|---|---|
| S3 source | `Json1_ds`, JSON, `gautamvn-sales-bucket/order-items/order-items.json` |
| ADLS copy sink | `DelimitedText1_ds`, CSV, `sales/order-items/`, `.csv`, header enabled |
| Customer file source | `DelimitedText1_dsnew`, `sales/customers/customers.csv` |
| Customer SQL sink | `AzureSqlTable1_dsnew`, `dbo.customers`, upsert, mapped schema |
| Pipeline | `pipeline1`; parameter `filename` |
| Notebook parameter | `@pipeline().parameters.filename` as base parameter |
| Trigger | `trigger1`, Blob created, storage `stgautamvn`, container `sales`, path begins `landing`, ends `orders.csv` |
| Trigger value | `filename = @triggerBody().filename` per notes |

Notes say Copy Activity connects to Notebook Activity. Customer copy is called a “Background activity”; notes also say in a real scenario data will be available in SQL. Whether customer load is recurring or bootstrap-only is unknown; inspect actual ADF graph. ADF storage event triggers use Event Grid. A publish error said to register Event Grid resource provider; notes record registration but not a confirmed successful run.

## 14. Azure Key Vault Configuration

Recorded secret names: `databricks-access-token`, `sql-password`, `AWSAccessKeyId`, `AWSSecretKey`. Values are deliberately absent; use placeholders `<DATABRICKS_ACCESS_TOKEN>`, `<AZURE_SQL_PASSWORD>`, `<AWS_ACCESS_KEY_ID>`, and `<AWS_SECRET_ACCESS_KEY>` only.

ADF Key Vault Linked Service is `ls_AzureKeyVault1`; notes say its identity needs a Key Vault access policy to fetch secrets. ADF Databricks linked service references the token; SQL and S3 connections use their secrets. Databricks secret scope `salesprojectscope` is Key Vault backed using vault DNS URI and resource ID. Notebook reads password using `dbutils.secrets.get(scope='salesprojectscope', key='sql-password')`.

Grant least privilege, rotate credentials, and prefer managed identity/federated access instead of long-lived keys where supported. Notes specify “All workspace users” as scope manager, broader than recommended. SQL networking notes enable Azure services and a client IP firewall rule; review exposure and consider private networking. No secret value is reproduced here.

## 15. Azure SQL Database Configuration

Notes specify server `sql-server-gautamvn`, database `free-sql-db-gautamvn`, SQL login `sql-user-gvn`, with password in Key Vault. Networking: Selected networks, client IPv4 rule, and “Allow Azure services and resources to access this server.” Notebook uses JDBC port `1433`, server `<server>.database.windows.net`, database, login, runtime secret, and driver `com.microsoft.sqlserver.jdbc.SQLServerDriver`.

| Table | Role |
|---|---|
| `dbo.valid_order_status` | Allowed status reference (single `status_name VARCHAR(50)` column) |
| `dbo.customers` | Customer source loaded from ADLS by ADF per notes |
| `dbo.sales_reporting` | Notebook output |

Status-table script from notes:

```sql
CREATE TABLE valid_order_status (status_name VARCHAR(50));
INSERT INTO valid_order_status VALUES
 ('ON_HOLD'), ('PAYMENT_REVIEW'), ('PROCESSING'), ('CLOSED'),
 ('SUSPECTED_FRAUD'), ('COMPLETE'), ('PENDING'), ('CANCELED'), ('PENDING_PAYMENT');
SELECT * FROM valid_order_status;
```

JDBC (Java Database Connectivity) is how Spark reads/writes relational tables here. Notebook `write.jdbc(..., mode='overwrite')` replaces the report rather than upserting it. No incremental merge or idempotent publication is shown.

## 16. AWS S3 Configuration

Notes specify bucket `gautamvn-sales-bucket`, public access blocking disabled, and `order-items` folder. Policy `adf-s3-policy` grants `GetObject`, `GetObjectVersion`, `ListAllMyBuckets`, `ListBucket`, `GetBucketLocation`, with “All resources.” IAM user `adf-s3-user` is attached to it and creates an access key. Key Vault secrets feed ADF Amazon S3 Linked Service `AmazonS31`.

The S3 dataset says `order-items.json`, but local file is `order_items.json`; verify object key. Block public access unless needed, scope IAM actions/resources to the exact bucket, and prefer short-lived/federated credentials. Recorded configuration uses long-lived keys across clouds.

## 17. Cross-Cloud Integration (AWS to Azure)

ADF authenticates to S3 using Key Vault-sourced key pair, reads JSON, then writes delimited CSV in ADLS. Databricks consumes the ADLS copy; the notebook does not directly access S3. Confirm field mapping, nested JSON behavior, types, null handling, and headers in ADF because the exported source files do not include JSON schema or mapping.

## 18. Linked Services and Dataset Configuration

Linked Services hold connection settings, datasets describe file/table and format, and activities execute tasks. Pipeline parameters pass run-specific values; storage event triggers start a pipeline from matching events. Event Grid delivers the notification. Configuration is summarized in Section 13. Never commit credentials or connection strings containing secrets. Verify deployed linked services and activity dependencies before relying on notes.

## 19. Databricks Notebook Implementation

The 20-cell export is `notebooks/sales-project.ipynb`. Logical walkthrough:

| Cells | Behavior, purpose, input → output |
|---|---|
| 0 | Gets `filename` from `dbutils.widgets.get`; prints it. This is supplied by ADF. A commented local value exists. |
| 1–4 | `%fs ls` inspects ADLS root/landing; sets storage URI prefix. |
| 5–6 | Reads `landing/<filename>` as headered CSV with `inferSchema=True`; previews rows. |
| 7 | Counts rows and distinct `order_id`. If unequal, attempts to move the whole file to discarded and exits; otherwise creates temp view `orders`. |
| 8–9 | Sets SQL server/database/login and scope names; retrieves SQL password from `salesprojectscope`; prepares JDBC URL/properties. |
| 10–11 | Reads `dbo.valid_order_status` using JDBC and creates temp view `valid_status`. |
| 12–14 | Spark SQL selects statuses not in reference table. If any, attempts move to discarded and exits; else moves input to staging. |
| 15 | Reads `order_items/order_items.csv` as headered CSV, previews, creates `order_items` view. |
| 16 | Reads `dbo.customers` through JDBC; creates `customers` view. |
| 17 | Re-reads accepted file from staging and recreates `orders` view. |
| 18 | Joins customer, orders, items; groups by customer, counts order IDs, sums subtotals rounded to 3 decimals, sorts descending. |
| 19 | Writes `resultDf` to `dbo.sales_reporting` through JDBC in overwrite mode. |

PySpark DataFrames are distributed tabular datasets. `createOrReplaceTempView` gives a DataFrame a session-scoped name for Spark SQL. `spark.read.jdbc` and `DataFrame.write.jdbc` exchange rows with SQL. `inferSchema=True` infers types rather than enforcing a contract. The notebook uses Spark SQL for filtering and aggregation. It does not write Delta Lake.

Validation is file-level: one duplicate or invalid status rejects the entire file; no row-level quarantine is created. `filenameWithoutExtension` from notes is not present in the exported notebook. No explicit null/schema checks appear.

## 20. Data Ingestion Workflow

1. Place an orders CSV in `sales/landing/` matching the event trigger filter.
2. Event Grid notifies ADF and trigger parameter is intended to populate `filename`.
3. ADF copies order-item JSON from S3 to CSV in ADLS.
4. ADF invokes Databricks with the filename base parameter.
5. Notebook validates the file and moves it to staging on acceptance.
6. Notebook reads item/customer data, transforms, and writes SQL output.

Notes mention uploading `orders.csv` during setup but the final use case and saved notebook run say `orders_new.csv`. Trigger ends-with `orders.csv` can match either name; the event payload field passed into the widget needs validation.

## 21. Data Validation and Quality Checks

[Validation workflow source](diagrams/validation-workflow.mmd)

```mermaid
flowchart TD
  A[Orders in landing] --> B{Duplicate IDs?}
  B -->|yes| X[Attempt discard and exit]
  B -->|no| C{Invalid status?}
  C -->|yes| X
  C -->|no| D[Move to staging]
```

| Check | Implemented behavior | Caveat |
|---|---|---|
| Duplicate order ID | Compare row count to distinct IDs; reject whole file if different | Null/duplicate semantics aren't defined separately |
| Status validity | `NOT IN` against SQL status list; reject file if any match | Null status may yield unknown and not be selected |
| Routing | Accepted to staging; rejected intended for discarded | Destination syntax differs by code branch; verify actual path |
| Schema | CSV inferred | No explicit contract or malformed-row strategy |

No checks are shown for missing customers, orphan items, negative values, date range, or reconciliation.

## 22. Data Transformation and Business Logic

[Databricks workflow source](diagrams/databricks-workflow.mmd)

```mermaid
flowchart LR
  O[Orders] --> J[Join customer, orders, items]
  I[Order items] --> J
  C[Customers] --> J
  J --> A[Group and aggregate]
  A --> W[Overwrite SQL report]
```

The query inner-joins customer ID and order ID, groups by customer ID/name/state, computes `COUNT(orders.order_id)` and `ROUND(SUM(order_items.order_item_subtotal), 3)`, and sorts by total descending. Inner joins omit unmatched records. Multiple item rows repeat the order ID, potentially inflating order count. Subtotal excludes any tax/shipping/discount/refund adjustments not represented in the query.

## 23. SQL Queries and Reporting

Notebook query:

```sql
SELECT customers.customer_id, customers.customer_fname,
       customers.customer_lname, customers.customer_state,
       COUNT(orders.order_id) AS num_orders_placed,
       ROUND(SUM(order_items.order_item_subtotal), 3) AS total_amount
FROM customers, orders, order_items
WHERE customers.customer_id = orders.customer_id
  AND orders.order_id = order_items.order_item_order_id
GROUP BY customers.customer_id, customers.customer_fname,
         customers.customer_lname, customers.customer_state
ORDER BY total_amount DESC
```

This is an implicit inner join using comma-separated tables and WHERE predicates. `dbo.sales_reporting` is overwritten per run. No upsert, transaction boundary, watermark, or retry-safe merge is present. The ADF customer sink's upsert note is a separate operation; its key configuration is absent.

## 24. Pipeline Orchestration

[ADF pipeline diagram source](diagrams/adf-pipeline.mmd)

```mermaid
flowchart LR
  E[Storage event] --> P[filename parameter]
  P --> CP[Copy S3 JSON to ADLS CSV]
  CP --> N[Databricks notebook]
  P --> N
```

ADF coordinates storage event, copy, and notebook. The filename pipeline parameter is passed to the notebook base parameter. Verify the trigger payload property: notes specify `@triggerBody().filename`, but the event payload export is absent. Confirm success/failure dependencies, especially whether notebook execution waits for S3 copy completion.

## 25. Security and Secret Management

[Security diagram source](diagrams/security-architecture.mmd)

```mermaid
flowchart LR
  KV[Key Vault] --> ADF[ADF linked services]
  KV --> DBX[Databricks secret scope]
  MI[Access Connector identity] --> Lake[ADLS Gen2]
  DBX -->|JDBC| SQL[Azure SQL]
```

ADF uses Key Vault references for linked-service secrets. Databricks uses a Key Vault-backed scope for SQL password. ADLS Unity Catalog access uses the Access Connector managed identity in the notes. Grant minimum permissions and rotate keys/tokens.

Security observations in supplied files/notes:

- Notebook contains SQL server/database/login identifiers, but fetches password from secret scope. No actual password is in the notebook.
- Values in setup notes are masked as `****`; none are reproduced.
- `customers.csv` contains names, username/password columns, street address, city, state, and postal code. Sample username/password entries are placeholders. Treat real data as sensitive; review rights and anonymize before publishing.
- S3 public access block is noted as disabled and IAM resource scope as “All resources”; tighten both.
- Secret scope manager is recorded as “All workspace users”; restrict it.
- SQL firewall notes permit Azure services and personal client IP; review exposure and prefer private networking where practical.

## 26. Monitoring and Error Handling

Notebook prints/displays diagnostics and calls `dbutils.notebook.exit` with JSON-like errors for duplicate IDs and invalid status. It does not persist run metrics, rejected rows, or structured error details. ADF run history is the apparent monitoring surface, but no alerts, retries, or Log Analytics configuration is included. Do not present these as implemented.

## 27. Troubleshooting and Known Limitations

| Source observation | Cause/workaround supported by notes | Uncertainty |
|---|---|---|
| Trigger publish error asked to register Event Grid provider | Notes say register EventGrid in subscription Resource Providers | Successful publish/run not recorded |
| SQL connectivity “sometimes worked and sometimes did not” | Check firewall/client IP, Azure services access, credentials, network and JDBC setup | Exact error and confirmed fix absent |
| ADF could not fetch Key Vault secrets until policy created | Notes instruct adding policy for Data Factory resource | Identity mode and exact grants absent |
| Dynamic filename | Notes bind pipeline parameter, notebook base parameter, and `@triggerBody().filename` | Actual payload property/widget config unverified |
| File not found for item data | Notebook expects underscore directory/file; ADF notes use hyphen path/key | Actual deployed object/destination unknown |
| Discarded move behavior | Duplicate branch uses literal relative `discarded`; status branch builds full URI | Directory semantics and actual outcome unverified |
| Runtime discrepancy | ADF job cluster 13.3 vs interactive 18 LTS | Export doesn't prove which runtime ran notebook |
| Customer upsert | Notes say upsert | Key and conflict handling not recorded |

## 28. Implementation Notes and Known Limitations

1. **Order count may be inflated:** count runs after item join; use distinct order IDs or aggregate orders before the join if unique orders are intended.
2. **Path mismatch:** notebook reads `sales/order_items/order_items.csv`, but ADF notes say `sales/order-items/`; S3 key filename also differs by hyphen/underscore.
3. **Duplicate move destination:** duplicate branch calls `dbutils.fs.mv(source, "discarded".format(storage_path))`; there is no formatting placeholder and destination is relative. It differs from the full URI used in the status branch and appears erroneous.
4. **Null statuses:** SQL `NOT IN` can evaluate unknown for NULL; add explicit null test if nulls should be invalid.
5. **Overwrite reporting:** each run replaces prior output; no merge or atomic publish is shown.
6. **Trigger uncertainty:** event body property `filename` is not verified from an actual payload.
7. **Schema inference:** type inference can drift and malformed-row handling is unspecified.
8. **Inner joins:** unmatched records are omitted without reconciliation.
9. **No Delta:** files are CSV/JSON and SQL; no Delta format in notebook.
10. **Portal-only provisioning:** no IaC or reproducible environment export is present.
11. **Security posture:** broad S3 scope, disabled public access blocking, broad secret-scope management, and public SQL firewall options are recorded.
12. **No production-readiness claim:** auditability, retries, observability, private networking, deployment automation and retention are not evidenced.

## 29. Step-by-Step Project Implementation Guide

The following translates recorded notes into a reproduction sequence. Check subscription quotas, region, permissions, names, and current Azure/AWS portal controls. These steps do not assert that the cloud resources are active now.

### A. Provision storage and compute

1. Create an Azure Resource Group.
2. Create ADLS Gen2 storage with HNS enabled; create `sales/` and `landing/`, `staging/`, `discarded/`, and order-item directories.
3. Create Databricks workspace. Create Access Connector identity and grant only required storage roles.
4. Create Unity Catalog storage credential and external location if using the documented governed path.
5. Create ADF, Key Vault, SQL Server and database. Restrict SQL network access.

### B. Secrets and permissions

6. Put `<DATABRICKS_ACCESS_TOKEN>`, `<AZURE_SQL_PASSWORD>`, `<AWS_ACCESS_KEY_ID>`, and `<AWS_SECRET_ACCESS_KEY>` in Key Vault under names in Section 14.
7. Grant ADF identity only secret retrieval required by linked services.
8. Create Key Vault-backed Databricks scope and limit access.
9. Scope S3 policy to bucket/object ARNs; keep public access blocked.
10. Ensure Databricks can access required ADLS paths and SQL network route.

### C. SQL and data

11. Create `dbo.valid_order_status` using Section 15 SQL.
12. Prepare `dbo.customers`; use ADF copy from `sales/customers/customers.csv` only if desired, and verify schema/upsert key.
13. Upload order-item JSON to S3 and confirm exact object key.
14. Place orders CSV in `sales/landing/` using the event trigger filename filter.

### D. ADF

15. Create Key Vault, ADLS, Databricks, S3 and SQL linked services using secret references.
16. Create S3 JSON source and ADLS CSV sink; verify mapping/conversion and final path.
17. Create customer file source and SQL sink if needed; determine whether it is a bootstrap or recurring load.
18. Create `filename` pipeline parameter and pass as notebook base parameter.
19. Add copy and notebook activities with an explicit success dependency.
20. Create BlobCreated trigger; register Event Grid provider if prompted.
21. Test the actual event payload and correct filename expression to its real property.

### E. Databricks and run

22. Import notebook and ensure ADF supplies the expected widget.
23. Align copied CSV directory/name with `order_items/order_items.csv` expected in code.
24. Verify JDBC driver/runtime, Key Vault scope lookup, and SQL firewall access.
25. Run a small non-sensitive sample; inspect validation and file movement.
26. Check `dbo.sales_reporting` schema and row counts. Remember report overwrite and joined-row count behavior.
27. Inspect ADF run history, notebook logs, and SQL results. Follow your retention process for test data.

### F. GitHub preparation

28. Review customer dataset rights and PII; exclude raw datasets from public repository without permission/anonymization.
29. Scan files for secrets, connection strings and personal data; rotate any credential that was exposed.
30. The existing root README was preserved. Review `documentation/README.md` and manually merge its content into root README if desired.

## 30. Configuration Reference

| Setting | Recorded value |
|---|---|
| ADLS root | `abfss://sales@stgautamvn.dfs.core.windows.net/` |
| Notebook parameter | `filename` |
| Input / accepted path | `landing/<filename>` / `staging/<filename>` |
| Rejected path | Intended `discarded/<filename>`; duplicate branch differs |
| Items expected | `order_items/order_items.csv` |
| JDBC port / driver | `1433` / `com.microsoft.sqlserver.jdbc.SQLServerDriver` |
| Secret scope/key | `salesprojectscope` / `sql-password` |
| SQL tables | `dbo.valid_order_status`, `dbo.customers`, `dbo.sales_reporting` |

## 31. Screenshots and Evidence

Add sanitized screenshots of resources, ADLS directories, ADF activities/trigger, secret names (never values), Databricks run, SQL schema/output, and S3 object/policy. Mask subscription, tenant, account IDs, personal data, URLs containing secrets, and credentials. See [images/README.md](images/README.md). No empty images are included.

## 32. Future Enhancements

Use explicit schemas, row-level quarantine and reason codes; correct distinct order counting; unify object/path contracts; publish via idempotent merge or versioned output; add run audit, retry, alerting and metrics; use least privilege/private networking; add infrastructure as code; establish data retention and anonymization requirements.

## 33. Glossary

| Term | Meaning |
|---|---|
| ADLS Gen2 | Azure Blob Storage with hierarchical namespace for analytics |
| ADF | Azure Data Factory, integration/orchestration service |
| HNS | Hierarchical namespace: directory/file semantics in storage |
| IAM | AWS Identity and Access Management |
| JDBC | Java Database Connectivity for SQL data access |
| Linked Service | ADF connection definition |
| Dataset | ADF description of a file, table, location and format |
| Activity | ADF operation such as copy or notebook execution |
| Temporary View | Session-scoped SQL name over a Spark DataFrame |
| Storage Credential | Unity Catalog object representing cloud storage credentials |
| External Location | Unity Catalog governed cloud path plus storage credential |
| Secret Scope | Databricks interface for protected values |
| Job Cluster | Databricks compute provisioned for a job run |
| Interactive Cluster | Databricks compute for interactive work |
| Delta Lake | Transaction-log table format; background only, not implemented here |
| Upsert | Insert/update matching records using a key; not used in notebook report write |
| Overwrite | Replace prior output with the current write |

## 34. Source Files and Evidence Boundary

- `Capstone project notes.txt`: resource names, portal steps, issue notes, intended workflow.
- `notebooks/sales-project.ipynb`: source code and limited saved run output.
- `datasets/`: input/sample data; customer file may contain PII.
- `Support Documents/`: supplied course PDFs, retained unchanged.

Current cloud state, exact deployed ADF JSON, event payload, S3 object key, successful end-to-end run, and final SQL table contents are not independently shown by the local files. Verify them during reproduction.


