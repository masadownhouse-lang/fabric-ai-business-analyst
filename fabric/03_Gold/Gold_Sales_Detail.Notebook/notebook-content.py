# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "42fe6a59-535b-49eb-89be-e58388ee0ee2",
# META       "default_lakehouse_name": "gold_lakehouse",
# META       "default_lakehouse_workspace_id": "0c94de57-e2a9-43b8-b434-39b714e56a44",
# META       "known_lakehouses": [
# META         {
# META           "id": "42fe6a59-535b-49eb-89be-e58388ee0ee2"
# META         },
# META         {
# META           "id": "c7365c89-ac0d-40cd-b656-3251515fc0eb"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************


import builtins
from pyspark.sql import functions as F

print("=" * 65)
print("BUILDING GOLD SALES DETAIL")
print("=" * 65)

# 1. Read Silver Sales
df_sales = spark.read.table(
    "silver_lakehouse.dbo.f_sales_invoice_line"
)

# 2. Create Gold Sales Detail
df_gold_sales_detail = (
    df_sales
    .withColumn("InvoiceDate", F.to_date("InvoiceDate"))
    .withColumn(
        "InvoiceDateKey",
        F.date_format("InvoiceDate", "yyyyMMdd").cast("int")
    )
    .select(
        "SalesInvoiceNumber",
        "SalesInvoiceLineNumber",
        "InvoiceDate",
        "InvoiceDateKey",
        "CustomerKey",
        "ItemKey",
        "LotKey",
        "WarehouseKey",
        "Quantity",
        "UnitPrice",
        "DiscountAmount",
        "NetAmount"
    )
)

# 3. Row validation
source_rows = df_sales.count()
gold_rows = df_gold_sales_detail.count()

print("\nROW VALIDATION")
print("Silver Sales:", source_rows)
print("Gold Sales Detail:", gold_rows)

if source_rows != gold_rows:
    raise ValueError("Sales row count mismatch")

# 4. Duplicate validation
duplicates = (
    df_gold_sales_detail
    .groupBy("SalesInvoiceNumber", "SalesInvoiceLineNumber")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("Duplicate invoice lines:", duplicates)

if duplicates > 0:
    raise ValueError("Duplicate sales invoice lines found")

# 5. Revenue validation
silver_revenue = float(
    df_sales.agg(F.sum("NetAmount")).first()[0]
)

gold_revenue = float(
    df_gold_sales_detail.agg(F.sum("NetAmount")).first()[0]
)

difference = builtins.abs(silver_revenue - gold_revenue)

print("\nREVENUE VALIDATION")
print("Silver Revenue:", builtins.round(silver_revenue, 2))
print("Gold Revenue:", builtins.round(gold_revenue, 2))
print("Difference:", difference)

if difference >= 0.01:
    raise ValueError("Sales revenue reconciliation failed")

print("Revenue reconciliation PASSED")

# 6. Write Gold table
(
    df_gold_sales_detail.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_sales_detail")
)

# 7. Final validation
df_saved = spark.read.table("gold_sales_detail")

print("\n" + "=" * 65)
print("GOLD SALES DETAIL CREATED")
print("=" * 65)
print("Target table: gold_sales_detail")
print("Rows written:", df_saved.count())
print("Status: SUCCESS")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
