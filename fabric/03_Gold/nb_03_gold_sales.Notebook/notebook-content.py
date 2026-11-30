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


from pyspark.sql.functions import *

print("Generating Gold Sales...")

# ============================================================
# 1. READ SILVER TABLES
# ============================================================

df_sales = spark.read.table(
    "silver_lakehouse.dbo.f_sales_invoice_line"
)

df_item = spark.read.table(
    "silver_lakehouse.dbo.d_item"
)

df_customer = spark.read.table(
    "silver_lakehouse.dbo.d_customer"
)

# ============================================================
# 2. SOURCE ROW COUNT
# ============================================================

sales_source_count = df_sales.count()

print(f"Source Sales Rows: {sales_source_count}")

# ============================================================
# 3. CHECK DIMENSION DUPLICATES
# ============================================================

def check_duplicate_keys(df, key, table_name):

    duplicates = (
        df.groupBy(key)
        .count()
        .filter(col("count") > 1)
    )

    duplicate_count = duplicates.count()

    if duplicate_count > 0:

        print(f"ERROR: Duplicate keys found in {table_name}")

        display(duplicates)

        raise ValueError(
            f"Duplicate keys detected in {table_name}. "
            f"Join aborted to prevent row multiplication."
        )

    print(f"{table_name}: No duplicate keys found")


check_duplicate_keys(df_item, "ItemKey", "d_item")

check_duplicate_keys(df_customer, "CustomerKey", "d_customer")

# ============================================================
# 4. JOIN DIMENSIONS
# ============================================================

df_gold = (
    df_sales.alias("s")
    .join(
        df_item.alias("i"),
        col("s.ItemKey") == col("i.ItemKey"),
        "left"
    )
    .join(
        df_customer.alias("c"),
        col("s.CustomerKey") == col("c.CustomerKey"),
        "left"
    )
)

# ============================================================
# 5. VALIDATE JOIN ROW COUNT
# ============================================================

sales_join_count = df_gold.count()

if sales_join_count != sales_source_count:

    raise ValueError(
        f"Join row count mismatch! "
        f"Source: {sales_source_count}, "
        f"After Join: {sales_join_count}"
    )

print("Join row count validation passed.")

# ============================================================
# 6. MONTHLY SALES MODEL
# ============================================================

df_gold = (
    df_gold
    .withColumn(
        "InvoiceDate",
        to_date(col("InvoiceDate"))
    )
    .withColumn(
        "SalesYear",
        year(col("InvoiceDate"))
    )
    .withColumn(
        "SalesMonth",
        month(col("InvoiceDate"))
    )
)

# ============================================================
# 7. AGGREGATE
# ============================================================

df_gold = (
    df_gold
    .groupBy(
        "SalesYear",
        "SalesMonth",
        "Country",
        "Segment",
        "CategoryLevel1",
        "CategoryLevel2"
    )
    .agg(
        sum("Quantity").alias("Quantity"),
        round(sum("NetAmount"), 2).alias("Revenue"),
        round(sum("DiscountAmount"), 2).alias("DiscountAmount")
    )
)

# ============================================================
# 8. WRITE GOLD
# ============================================================

(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_sales")
)

# ============================================================
# 9. SUMMARY
# ============================================================

row_count = df_gold.count()

print("=" * 60)
print("GOLD SALES COMPLETED")
print("=" * 60)
print(f"Source Rows     : {sales_source_count}")
print(f"Joined Rows     : {sales_join_count}")
print(f"Gold Rows       : {row_count}")
print("=" * 60)

display(df_gold)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
