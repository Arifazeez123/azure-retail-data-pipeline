# Azure Data Factory orchestration

Configure four parallel Copy Data activities. Paths below are relative to the retail container.

| Source | Destination | Format |
|---|---|---|
| dbo.products | bronze/dbo.products.parquet | Parquet |
| dbo.stores | bronze/dbo.stores.parquet | Parquet |
| dbo.transactions | bronze/dbo.transactions.parquet | Parquet |
| [Customer file](https://raw.githubusercontent.com/teena-akumenbyq/DE_Batch_4/main/customers%20%281%29.json) | bronze/teena-akumenbyq/customers.json | JSON array |

For customers use anonymous HTTP GET. Keep a single JSON array under that prefix. The Silver notebook searches subfolders recursively, so retaining old copies can mix snapshots.

Create a Databricks serverless job with two notebook tasks. Set the storage_account parameter on each task. Run Gold only after Silver succeeds. Give the job identity access to the external location and the target catalog and schema.

In ADF, use an Azure Databricks linked service with the factory managed identity and Serverless selected. Grant the identity permission to run the job. Connect all four success dependencies to one Databricks Job activity and select the job. Debug and verify both tasks before publishing. The pipeline can run manually.
