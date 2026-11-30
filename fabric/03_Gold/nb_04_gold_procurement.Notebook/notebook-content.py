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
# META           "id": "c7365c89-ac0d-40cd-b656-3251515fc0eb"
# META         },
# META         {
# META           "id": "42fe6a59-535b-49eb-89be-e58388ee0ee2"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************


from pyspark.sql.functions import *

print("Starting Gold Procurement generation...")

# =====================================================
# 1. READ SILVER TABLES
# =====================================================

df_purchase = spark.read.table(
    "silver_lakehouse.dbo.f_purchase_invoice_line"
)

df_supplier = spark.read.table(
    "silver_lakehouse.dbo.d_supplier"
)

df_item = spark.read.table(
    "silver_lakehouse.dbo.d_item"
)

df_warehouse = spark.read.table(
    "silver_lakehouse.dbo.d_warehouse"
)

# =====================================================
# 2. DATA QUALITY CHECKS
# =====================================================

source_count = df_purchase.count()

print(f"Source purchase rows: {source_count}")

# Check dimension key uniqueness

def check_duplicate_keys(df, key, table_name):

    duplicates = (
        df.groupBy(key)
        .count()
        .filter(col("count") > 1)
    )

    duplicate_count = duplicates.count()

    if duplicate_count > 0:
        raise ValueError(
            f"Duplicate keys found in {table_name}: "
            f"{duplicate_count}"
        )

check_duplicate_keys(
    df_supplier, "SupplierKey", "d_supplier"
)

check_duplicate_keys(
    df_item, "ItemKey", "d_item"
)

check_duplicate_keys(
    df_warehouse, "WarehouseKey", "d_warehouse"
)

# =====================================================
# 3. ENRICH DATA
# =====================================================

df_gold = (
    df_purchase.alias("p")

    .join(
        df_supplier.alias("s"),
        col("p.SupplierKey") == col("s.SupplierKey"),
        "left"
    )

    .join(
        df_item.alias("i"),
        col("p.ItemKey") == col("i.ItemKey"),
        "left"
    )

    .join(
        df_warehouse.alias("w"),
        col("p.WarehouseKey") == col("w.WarehouseKey"),
        "left"
    )
)

# =====================================================
# 4. CREATE GOLD FACT
# =====================================================

df_gold = df_gold.select(

    # Invoice information
    col("p.PurchaseInvoiceNumber"),
    col("p.PurchaseInvoiceLineNumber"),

    # Date information
    col("p.InvoiceDate"),

    year(col("p.InvoiceDate")).alias("PurchaseYear"),

    month(col("p.InvoiceDate")).alias("PurchaseMonth"),

    date_format(
        col("p.InvoiceDate"),
        "yyyyMMdd"
    ).cast("int").alias("PurchaseDateKey"),

    # Supplier dimension
    col("p.SupplierKey"),
    col("s.SupplierName"),

    # Item dimension
    col("p.ItemKey"),
    col("i.ItemNumber"),
    col("i.ItemName"),
    col("i.Brand"),
    col("i.CategoryLevel1"),
    col("i.CategoryLevel2"),

    # Warehouse dimension
    col("p.WarehouseKey"),
    col("w.WarehouseName"),

    # Measures
    col("p.Quantity"),
    col("p.UnitCost"),
    col("p.LineAmount")
)

# =====================================================
# 5. DATA QUALITY: ROW COUNT CHECK
# =====================================================

gold_count = df_gold.count()

if source_count != gold_count:
    raise ValueError(
        f"Row count mismatch! "
        f"Source: {source_count}, Gold: {gold_count}"
    )

# =====================================================
# 6. WRITE GOLD DELTA TABLE
# =====================================================

(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_procurement")
)

# =====================================================
# 7. LOAD SUMMARY
# =====================================================

print("=" * 60)
print("GOLD PROCUREMENT LOAD SUMMARY")
print("=" * 60)

print(f"Source Rows     : {source_count}")
print(f"Gold Rows       : {gold_count}")
print(f"Target Table    : gold_procurement")
print(f"Load Status     : SUCCESS")

print("=" * 60)

display(df_gold)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
