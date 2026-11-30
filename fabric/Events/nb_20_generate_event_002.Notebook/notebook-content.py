# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "c7365c89-ac0d-40cd-b656-3251515fc0eb",
# META       "default_lakehouse_name": "silver_lakehouse",
# META       "default_lakehouse_workspace_id": "0c94de57-e2a9-43b8-b434-39b714e56a44",
# META       "known_lakehouses": [
# META         {
# META           "id": "c7365c89-ac0d-40cd-b656-3251515fc0eb"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

from pyspark.sql.functions import *

print("Applying Event 002 - Promotion Campaign")

affected_items = [21,22,23,24]

df_sales = spark.read.table(
    "f_sales_invoice_line"
)

original_rows = df_sales.count()

df_sales_updated = (
    df_sales
    .withColumn(
        "Quantity",
        when(
            (
                col("ItemKey").isin(affected_items)
            )
            &
            (
                to_date(col("InvoiceDate"))
                >= lit("2026-05-01")
            )
            &
            (
                to_date(col("InvoiceDate"))
                <= lit("2026-07-31")
            ),
            round(
                col("Quantity") * 1.25
            ).cast("int")
        )
        .otherwise(
            col("Quantity")
        )
    )
)

df_sales_updated = (
    df_sales_updated
    .withColumn(
        "DiscountAmount",
        when(
            (
                col("ItemKey").isin(affected_items)
            )
            &
            (
                to_date(col("InvoiceDate"))
                >= lit("2026-05-01")
            )
            &
            (
                to_date(col("InvoiceDate"))
                <= lit("2026-07-31")
            ),
            round(
                col("DiscountAmount") * 1.10,
                2
            )
        )
        .otherwise(
            col("DiscountAmount")
        )
    )
)

df_sales_updated = (
    df_sales_updated
    .withColumn(
        "NetAmount",
        round(
            (
                col("Quantity")
                * col("UnitPrice")
            )
            - col("DiscountAmount"),
            2
        )
    )
)

spark.sql("""
DROP TABLE IF EXISTS f_sales_invoice_line
""")

(
    df_sales_updated.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("f_sales_invoice_line")
)

print("=" * 60)
print("EVENT 002 APPLIED")
print("=" * 60)
print("Event : Promotion Campaign")
print("Volume Impact : +25%")
print("Discount Impact : +10%")
print(f"Rows Updated : {original_rows}")
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
