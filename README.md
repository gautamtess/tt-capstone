# TrendyTech Sales Data Engineering Capstone

> A course capstone demonstrating file-based ingestion, cloud orchestration, Spark validation/transformation, and SQL reporting across Azure and AWS.

## Project Overview

Orders arrive as CSV in Azure Data Lake Storage Gen2 (ADLS Gen2); order-item JSON comes from Amazon S3 and is copied to ADLS as CSV; customer data is read from Azure SQL. Azure Data Factory (ADF) orchestrates work and Azure Databricks builds a customer-level reporting table.

## Business Problem

How many orders did each customer place, and how much did each spend? The notebook groups by customer and sums order-item subtotals. Its current order count follows the item join and can overcount; see Limitations.

## Project Objectives

- Orchestrate on file arrival with an ADF Storage Event Trigger.
- Validate duplicate IDs and order statuses.
- Route accepted/rejected files through ADLS.
- Integrate S3, ADLS, Databricks, Key Vault, and Azure SQL.
- Publish customer-level reporting to SQL.

## Solution Overview

ADF handles the storage event, copies order-item data from S3 to ADLS, and invokes a Databricks notebook with a filename parameter. The notebook checks orders, joins customer/order/item data, aggregates by customer, and overwrites `dbo.sales_reporting` through JDBC.

## Architecture Diagram

[Architecture source](diagrams/architecture.mmd)

```mermaid
flowchart LR
  S3[S3 JSON] -->|ADF copy| Lake[ADLS Gen2]
  Lake -->|event| ADF[Azure Data Factory]
  ADF --> DBX[Databricks]
  DBX -->|JDBC| SQL[Azure SQL]
  KV[Key Vault] -.-> ADF
  KV -.-> DBX
```

## Technology Stack

| Service | Role |
|---|---|
| Azure Data Factory | Event orchestration, copy, notebook invocation |
| ADLS Gen2 | Landing, staging, discarded and copied files |
| Azure Databricks / Apache Spark | PySpark, Spark SQL, validation and aggregation |
| Azure Key Vault | Databricks token, SQL password and AWS credential references |
| Azure SQL Database | Status reference, customer source, final report |
| Amazon S3 | Order-item JSON source |

## Data Sources

- Orders CSV in `sales/landing/` (saved notebook run reports `orders_new.csv`).
- Order-item JSON in S3, copied to CSV in ADLS by ADF.
- Customer records in `dbo.customers`; setup notes describe an ADLS CSV load.
- Allowed statuses in `dbo.valid_order_status`.

## Data Engineering Workflow

1. BlobCreated event triggers ADF.
2. ADF copies S3 JSON to ADLS CSV.
3. ADF passes filename to Databricks.
4. Notebook validates duplicate IDs and status values.
5. Accepted orders move to staging; invalid files are intended for discarded.
6. Spark joins and aggregates orders, items and customers.
7. JDBC writes the result to Azure SQL.

## Data Validation and Transformation

The notebook compares row count with distinct `order_id`, then checks status against SQL reference data. Any detected issue rejects the whole file. The query inner-joins on customer and order IDs, groups by customer, counts joined order rows, and sums subtotal rounded to three decimals.

## Final Business Output

`dbo.sales_reporting`: customer ID, first/last name, state, `num_orders_placed`, and `total_amount`. Notebook write uses overwrite mode.

## Project Structure

```text
.
├── datasets/                 # Source/sample datasets
├── notebooks/
│   └── sales-project.ipynb   # Notebook export
├── Support Documents/        # Course PDFs
├── Capstone project notes.txt
├── README.md                 # Existing short file, preserved
└── documentation/
    ├── PROJECT_DOCUMENTATION.md
    ├── README.md             # This GitHub-ready README
    ├── diagrams/
    └── images/
```

## Prerequisites

Azure subscription with ADF, ADLS Gen2, Databricks, Key Vault and Azure SQL access; AWS S3/IAM access; permissions for linked services, identities, and triggers; SQL Server JDBC driver available to Databricks.

## Setup Instructions

See the detailed [project documentation](PROJECT_DOCUMENTATION.md#29-step-by-step-project-implementation-guide). Setup is described through notes/portal steps; this repository snapshot contains no infrastructure-as-code deployment files. Verify current service settings in your accounts.

## Configuration and Secrets

Key Vault secret names recorded in notes: `databricks-access-token`, `sql-password`, `AWSAccessKeyId`, `AWSSecretKey`. Store values in Key Vault with least-privilege grants. Do not commit secrets or customer PII. The notebook contains SQL host/database/login identifiers and retrieves the password through a Databricks secret scope.

## Execution Instructions

Configure ADF filename pipeline/notebook parameters, verify the real event payload property, align the S3 and ADLS paths with the notebook, then place an orders CSV in landing. Follow the guide for linked services, SQL tables, activity dependencies and validation. Exact deployed ADF graph/current cloud resources are not included locally.

## Expected Results

A write to `dbo.sales_reporting` after validation. Saved notebook output shows 68,883 rows and 68,883 distinct IDs in one run; this does not prove a current cloud run or final output correctness.

## Documentation

- [Full technical documentation and implementation guide](PROJECT_DOCUMENTATION.md)
- [Architecture source](diagrams/architecture.mmd)
- [Data flow source](diagrams/data-flow.mmd)
- [Validation workflow source](diagrams/validation-workflow.mmd)
- [ADF pipeline source](diagrams/adf-pipeline.mmd)
- [Databricks workflow source](diagrams/databricks-workflow.mmd)
- [Security architecture source](diagrams/security-architecture.mmd)

## Screenshots

See [images/README.md](images/README.md) for suggested evidence. Add sanitized screenshots only; mask account IDs, personal data, URLs containing secrets, and credentials. No empty image files are included.

## Security Considerations

Notes record disabled S3 public access blocking, an IAM policy with broad resources, a secret scope managed by all workspace users, and SQL firewall access for Azure services. Tighten these before reuse. Customer data includes names and addresses; do not publish it without permission and anonymization.

## Limitations

- `COUNT(order_id)` after item join can overcount orders with multiple items.
- Notebook expects `order_items/order_items.csv`; ADF notes say `order-items/`, and S3 key spelling also differs.
- Duplicate-file move destination differs from the status-rejection branch.
- Null statuses may evade the `NOT IN` filter.
- Reporting write overwrites; it is not an upsert.
- No automated infrastructure, durable audit/error table, or monitoring setup is shown.
- Local files do not prove current cloud state or a successful end-to-end run.

## Future Enhancements

Use explicit schemas, row-level quarantine, distinct order counts, aligned path contracts, idempotent publishing, managed identities/scoped permissions, private networking, monitoring, and infrastructure as code.

## Acknowledgements

Course capstone built from the supplied project notes, Databricks notebook, datasets, and course support materials.


