# Azure retail sales pipeline

**Muhammed Arif** · Azure Data Factory · ADLS Gen2 · Azure Databricks · PySpark · Delta Lake · Power BI

This project combines retail transactions from Azure SQL with customer data from GitHub. It tracks sales across five stores and reconciles the transaction totals with the figures shown in Power BI.

| Sales | Units sold | Transactions | Average order value |
|---:|---:|---:|---:|
| 134,570.74 | 101 | 30 | 4,485.69 |

![Retail sales dashboard showing store rankings, category mix, monthly sales and product details](powerbi/dashboard.webp)

Electronics accounted for 74.15% of sales. Tech World Outlet led the five stores with 42,186.91 in sales.

## Pipeline

```mermaid
flowchart TD
    A[Azure SQL • three tables] --> C[ADF • four parallel copies]
    B[GitHub • customer JSON] --> C
    C --> D[Bronze • ADLS Gen2]
    D --> E[Silver • joined transactions]
    E --> F[Gold • four Delta tables]
    F --> G[Power BI • Import]
```

ADF starts a serverless Databricks job once all four copies succeed. Silver removes duplicate IDs, filters invalid transactions and checks for unmatched customers. A left join retains sales when customer details are missing. Gold aggregates sales by date, product and store and creates separate store, category and customer summaries.

## Run the project

1. Run [the sample SQL](sql/azure_sql_setup.sql) in an empty Azure SQL database. The sample contains 10 products, 5 stores and 30 transactions from the Project 3 exercise.
2. Create an ADLS Gen2 container named `retail` and configure Databricks external location access. Follow the [ADF setup](adf/README.md) for the SQL and [customer JSON](https://github.com/teena-akumenbyq/DE_Batch_4/blob/main/customers%20%281%29.json) copies.
3. Import [Silver](notebooks/01_bronze_to_silver.py) and [Gold](notebooks/02_silver_to_gold.py) as Databricks source notebooks. Use the same current catalog for both. Set `storage_account` to the account name alone in both tasks. Use a dedicated project location. Each run overwrites the output Delta paths.
4. Run the pipeline and execute [the validation queries](sql/validate_gold.sql). Both summary results should match the first three figures above. The sample run had zero unmatched customer IDs.
5. In Power BI Desktop, connect to the Databricks SQL warehouse in Import mode. Select the four Gold tables in the `retail` schema. Create [the four measures](powerbi/measures.dax) separately on `gold_sales_summary`. Use the transaction date, category and location for slicers. Average order value divides sales by transaction count so groups with different order counts are weighted correctly.

## Delta tables

| Table in retail | One row per |
|---|---|
| silver_retail_transactions | Transaction |
| gold_sales_summary | Date, product and store |
| gold_store_performance | Store |
| gold_category_performance | Category |
| gold_customer_spend | Customer |

The repository includes the notebook source, setup and validation SQL, orchestration instructions, DAX and a dashboard screenshot. The ADF deployment export and Power BI report file are outside this package.
