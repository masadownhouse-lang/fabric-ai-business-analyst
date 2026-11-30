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
from pyspark.sql.types import IntegerType

print("Starting Gold Purchasing generation...")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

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

print("Silver tables loaded successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =====================================================
# 2. DATA QUALITY CHECKS
# =====================================================

source_count = df_purchase.count()

print(f"Source purchase rows: {source_count}")


# CHECK DIMENSION KEY UNIQUENESS

def check_duplicate_keys(df, key, table_name):

    duplicates = (
        df.groupBy(key)
        .count()
        .filter(col("count") > 1)
    )

    duplicate_count = duplicates.count()

    if duplicate_count > 0:

        print(f"Duplicate keys detected in {table_name}")

        display(duplicates)

        raise ValueError(
            f"Duplicate keys found in {table_name}: "
            f"{duplicate_count}"
        )


check_duplicate_keys(
    df_supplier,
    "SupplierKey",
    "d_supplier"
)

check_duplicate_keys(
    df_item,
    "ItemKey",
    "d_item"
)

check_duplicate_keys(
    df_warehouse,
    "WarehouseKey",
    "d_warehouse"
)

print("Dimension key checks passed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =====================================================
# 3. ENRICH PURCHASE DATA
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

print("JOIN operations completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =====================================================
# 4. CREATE GOLD PURCHASING FACT
# =====================================================

df_gold = df_gold.select(

    # Invoice information

    col("p.PurchaseInvoiceNumber"),

    col("p.PurchaseInvoiceLineNumber"),

    # Date information

    to_date(
        col("p.InvoiceDate")
    ).alias("InvoiceDate"),

    year(
        col("p.InvoiceDate")
    ).alias("PurchaseYear"),

    month(
        col("p.InvoiceDate")
    ).alias("PurchaseMonth"),

    date_format(
        col("p.InvoiceDate"),
        "yyyyMMdd"
    ).cast("int").alias("PurchaseDateKey"),

    # Supplier

    col("p.SupplierKey"),

    col("s.SupplierName"),

    # Item

    col("p.ItemKey"),

    col("i.ItemNumber"),

    col("i.ItemName"),

    col("i.Brand"),

    col("i.CategoryLevel1"),

    col("i.CategoryLevel2"),

    # Warehouse

    col("p.WarehouseKey"),

    col("w.WarehouseName"),

    # Measures

    col("p.Quantity"),

    col("p.UnitCost"),

    col("p.LineAmount")
)

print("Gold Purchasing structure created.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =====================================================
# 5. VALIDATE ROW COUNT
# =====================================================

gold_count = df_gold.count()

if source_count != gold_count:

    raise ValueError(
        f"Row count mismatch! "
        f"Source: {source_count}, "
        f"Gold: {gold_count}"
    )

print("Row count validation passed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =====================================================
# 6. VALIDATE DIMENSION COVERAGE
# =====================================================

print("=" * 60)
print("DIMENSION COVERAGE")
print("=" * 60)


# SUPPLIER

missing_supplier = (
    df_gold
    .filter(
        col("SupplierKey").isNotNull()
        & col("SupplierName").isNull()
    )
    .count()
)


# ITEM

missing_item = (
    df_gold
    .filter(
        col("ItemKey").isNotNull()
        & col("ItemName").isNull()
    )
    .count()
)


# WAREHOUSE

missing_warehouse = (
    df_gold
    .filter(
        col("WarehouseKey").isNotNull()
        & col("WarehouseName").isNull()
    )
    .count()
)


print(f"Missing Supplier matches : {missing_supplier}")
print(f"Missing Item matches    : {missing_item}")
print(f"Missing Warehouse matches: {missing_warehouse}")

print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =====================================================
# 7. WRITE GOLD PURCHASING
# =====================================================

(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_purchasing")
)

print("Gold Purchasing table written successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# =====================================================
# 8. LOAD SUMMARY
# =====================================================

print("=" * 60)
print("GOLD PURCHASING LOAD SUMMARY")
print("=" * 60)

print(f"Source Rows          : {source_count}")
print(f"Gold Rows            : {gold_count}")
print(f"Missing Supplier      : {missing_supplier}")
print(f"Missing Item         : {missing_item}")
print(f"Missing Warehouse    : {missing_warehouse}")
print("Target Table         : gold_purchasing")
print("Load Status          : SUCCESS")

print("=" * 60)

display(df_gold)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
