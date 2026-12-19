-- Run in Databricks SQL using the same catalog as the notebooks.
SELECT COUNT(*) AS transactions, SUM(quantity) AS units,
       ROUND(SUM(total_amount), 2) AS sales
FROM retail.silver_retail_transactions;

SELECT SUM(number_of_transactions) AS transactions,
       SUM(total_quantity_sold) AS units,
       ROUND(SUM(total_sales_amount), 2) AS sales
FROM retail.gold_sales_summary;

SELECT store_name, location, total_sales
FROM retail.gold_store_performance ORDER BY total_sales DESC;
