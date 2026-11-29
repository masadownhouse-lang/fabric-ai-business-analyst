# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "55392c9d-8525-440b-8e37-cfddce4bb5e4",
# META       "default_lakehouse_name": "bronze_lakehouse",
# META       "default_lakehouse_workspace_id": "0c94de57-e2a9-43b8-b434-39b714e56a44",
# META       "known_lakehouses": [
# META         {
# META           "id": "55392c9d-8525-440b-8e37-cfddce4bb5e4"
# META         },
# META         {
# META           "id": "c7365c89-ac0d-40cd-b656-3251515fc0eb"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "333b832c-6a0a-9cc3-480c-7bfa96ab53d2",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import *
from pyspark.sql.window import Window

print("Generating General Ledger Entries...")

# READ DATA

df_sales = spark.read.table(
    "silver_lakehouse.dbo.f_sales_invoice_line"
)

df_item = spark.read.table(
    "silver_lakehouse.dbo.d_item"
)

# ENRICH SALES WITH ITEM COSTS

df_sales_enriched = (
    df_sales.alias("s")
    .join(
        df_item.alias("i"),
        col("s.ItemKey") == col("i.ItemKey"),
        "left"
    )
    .drop(df_item["ItemKey"])
)

# REVENUE

sales_gl = (
    df_sales_enriched
    .withColumn(
        "PostingDate",
        to_date(col("InvoiceDate"))
    )
    .withColumn(
        "AccountKey",
        lit(1)
    )
    .withColumn(
        "DocumentType",
        lit("SALE")
    )
    .withColumn(
        "DocumentNumber",
        col("SalesInvoiceNumber")
    )
    .withColumn(
        "Amount",
        round(col("NetAmount"), 2)
    )
    .select(
        "PostingDate",
        "DocumentNumber",
        "DocumentType",
        "AccountKey",
        "CustomerKey",
        "ItemKey",
        "Amount"
    )
    .withColumn(
        "SupplierKey",
        lit(None).cast("int")
    )
)

# COGS

cogs_gl = (
    df_sales_enriched
    .withColumn(
        "PostingDate",
        to_date(col("InvoiceDate"))
    )
    .withColumn(
        "AccountKey",
        lit(7)
    )
    .withColumn(
        "DocumentType",
        lit("COGS")
    )
    .withColumn(
        "DocumentNumber",
        concat(
            lit("COGS-"),
            col("SalesInvoiceNumber")
        )
    )
    .withColumn(
        "Amount",
        round(
            col("Quantity")
            * col("StandardCost")
            * -1,
            2
        )
    )
    .select(
        "PostingDate",
        "DocumentNumber",
        "DocumentType",
        "AccountKey",
        "CustomerKey",
        "ItemKey",
        "Amount"
    )
    .withColumn(
        "SupplierKey",
        lit(None).cast("int")
    )
)

# OPERATING EXPENSES

opex_gl = (
    df_sales_enriched
    .withColumn(
        "PostingDate",
        to_date(col("InvoiceDate"))
    )
    .withColumn(
        "AccountKey",
        lit(18)
    )
    .withColumn(
        "DocumentType",
        lit("OPEX")
    )
    .withColumn(
        "DocumentNumber",
        concat(
            lit("OPEX-"),
            col("SalesInvoiceNumber")
        )
    )
    .withColumn(
        "Amount",
        round(
            col("NetAmount") * -0.05,
            2
        )
    )
    .select(
        "PostingDate",
        "DocumentNumber",
        "DocumentType",
        "AccountKey",
        "CustomerKey",
        "ItemKey",
        "Amount"
    )
    .withColumn(
        "SupplierKey",
        lit(None).cast("int")
    )
)

# UNION

df_gl = (
    sales_gl
    .unionByName(cogs_gl)
    .unionByName(opex_gl)
)

# GL ENTRY NUMBER

window_spec = Window.orderBy(
    "PostingDate",
    "DocumentNumber",
    "DocumentType",
    "ItemKey"
)

df_gl = (
    df_gl
    .withColumn(
        "GLEntryNumber",
        row_number().over(window_spec)
    )
)

# FINAL STRUCTURE

df_gl = (
    df_gl.select(
        "GLEntryNumber",
        "PostingDate",
        "DocumentNumber",
        "DocumentType",
        "AccountKey",
        "CustomerKey",
        "SupplierKey",
        "ItemKey",
        "Amount"
    )
)

# WRITE TABLE

spark.sql("""
DROP TABLE IF EXISTS f_gl_entry
""")

(
    df_gl.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("f_gl_entry")
)

# SUMMARY

row_count = df_gl.count()

print("=" * 60)
print("GL GENERATION COMPLETED")
print("=" * 60)
print(f"Rows Generated : {row_count}")
print("=" * 60)

display(
    df_gl.groupBy("AccountKey")
    .agg(
        round(sum("Amount"), 2).alias("Amount")
    )
    .orderBy("AccountKey")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
