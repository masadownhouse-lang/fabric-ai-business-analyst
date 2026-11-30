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


from pyspark.sql.functions import (
    col, lit, count, sum, round,
    year, month, abs as spark_abs
)

print("=" * 60)
print("STARTING GOLD INVENTORY GENERATION")
print("=" * 60)

# --------------------------------------------------
# 1. READ SILVER TABLES
# --------------------------------------------------

df_snapshot = spark.read.table(
    "silver_lakehouse.dbo.f_inventory_snapshot"
)

df_item = spark.read.table(
    "silver_lakehouse.dbo.d_item"
)

df_lot = spark.read.table(
    "silver_lakehouse.dbo.d_lot_inventory"
)

df_warehouse = spark.read.table(
    "silver_lakehouse.dbo.d_warehouse"
)
# Rename duplicate IsActive columns
df_item = df_item.withColumnRenamed(
    "IsActive", "ItemIsActive"
)

df_warehouse = df_warehouse.withColumnRenamed(
    "IsActive", "WarehouseIsActive"
)
source_rows = df_snapshot.count()

print(f"Silver Snapshot Rows: {source_rows}")

# --------------------------------------------------
# 2. CHECK REQUIRED COLUMNS
# --------------------------------------------------

required_snapshot_columns = [
    "ItemKey",
    "LotKey",
    "WarehouseKey",
    "QuantityOnHand",
    "UnitCost",
    "InventoryValue"
]

for column_name in required_snapshot_columns:
    if column_name not in df_snapshot.columns:
        raise Exception(
            f"Missing required snapshot column: {column_name}"
        )

# --------------------------------------------------
# 3. CHECK DUPLICATE DIMENSION KEYS
# --------------------------------------------------

def check_duplicate_keys(df, key, table_name):

    duplicates = (
        df.groupBy(key)
        .count()
        .filter(col("count") > 1)
        .count()
    )

    if duplicates > 0:
        raise Exception(
            f"{table_name}: {duplicates} duplicate keys found!"
        )

    print(f"{table_name}: Duplicate check passed")


check_duplicate_keys(df_item, "ItemKey", "d_item")
check_duplicate_keys(df_lot, "LotKey", "d_lot_inventory")
check_duplicate_keys(df_warehouse, "WarehouseKey", "d_warehouse")

# --------------------------------------------------
# 4. CHECK SNAPSHOT GRAIN
# --------------------------------------------------

duplicate_snapshot_rows = (
    df_snapshot
    .groupBy("ItemKey", "WarehouseKey", "LotKey")
    .count()
    .filter(col("count") > 1)
    .count()
)

if duplicate_snapshot_rows > 0:
    raise Exception(
        f"Snapshot contains {duplicate_snapshot_rows} duplicate keys!"
    )

print("Snapshot grain check passed")

# --------------------------------------------------
# 5. PREPARE DIMENSIONS
# --------------------------------------------------

def select_available_columns(df, key, optional_columns):

    selected = [col(key)]

    for column_name in optional_columns:
        if column_name in df.columns:
            selected.append(col(column_name))

    return df.select(*selected)


df_item_dim = select_available_columns(
    df_item,
    "ItemKey",
    [
        "ItemNumber",
        "ItemName",
        "Brand",
        "CategoryLevel1",
        "CategoryLevel2",
        "UnitOfMeasure",
        "ShelfLifeDays",
        "StandardCost",
        "ListPrice",
        "IsActive"
    ]
).withColumn("_ItemMatch", lit(1))


df_lot_dim = df_lot.select(
    col("LotKey"),
    col("ItemKey").alias("LotItemKey"),
    *[
        col(c) for c in [
            "LotNumber",
            "ProductionDate",
            "ExpiryDate",
            "RecallFlag",
            "RecallDate",
            "RecallReason"
        ]
        if c in df_lot.columns
    ]
).withColumn("_LotMatch", lit(1))


df_warehouse_dim = select_available_columns(
    df_warehouse,
    "WarehouseKey",
    [
        "WarehouseCode",
        "WarehouseName",
        "Country",
        "City",
        "WarehouseType",
        "IsActive"
    ]
).withColumn("_WarehouseMatch", lit(1))

# --------------------------------------------------
# 6. PREPARE SNAPSHOT FACT
# --------------------------------------------------

snapshot_columns = [
    "ItemKey",
    "LotKey",
    "WarehouseKey",
    "QuantityOnHand",
    "UnitCost",
    "InventoryValue"
]

for optional_column in [
    "SnapshotDate",
    "DaysToExpiry",
    "ExpiryStatus"
]:
    if optional_column in df_snapshot.columns:
        snapshot_columns.append(optional_column)

df_gold = df_snapshot.select(*snapshot_columns)

# --------------------------------------------------
# 7. JOIN DIMENSIONS
# --------------------------------------------------

df_gold = (
    df_gold
    .join(df_item_dim, "ItemKey", "left")
    .join(df_lot_dim, "LotKey", "left")
    .join(df_warehouse_dim, "WarehouseKey", "left")
)

# --------------------------------------------------
# 8. QUALITY CHECKS
# --------------------------------------------------

gold_rows = df_gold.count()

missing_item = (
    df_gold.filter(col("_ItemMatch").isNull()).count()
)

missing_lot = (
    df_gold.filter(col("_LotMatch").isNull()).count()
)

missing_warehouse = (
    df_gold.filter(col("_WarehouseMatch").isNull()).count()
)

wrong_lot_item = (
    df_gold
    .filter(
        col("LotItemKey").isNotNull() &
        (col("ItemKey") != col("LotItemKey"))
    )
    .count()
)

negative_quantity = (
    df_gold
    .filter(col("QuantityOnHand") < 0)
    .count()
)

missing_unit_cost = (
    df_gold.filter(col("UnitCost").isNull()).count()
)

missing_inventory_value = (
    df_gold.filter(col("InventoryValue").isNull()).count()
)

print("=" * 60)
print("GOLD INVENTORY QUALITY CHECK")
print("=" * 60)

print(f"Source Rows          : {source_rows}")
print(f"Gold Rows            : {gold_rows}")
print(f"Missing Item         : {missing_item}")
print(f"Missing Lot          : {missing_lot}")
print(f"Missing Warehouse    : {missing_warehouse}")
print(f"Wrong Lot / Item     : {wrong_lot_item}")
print(f"Negative Quantity    : {negative_quantity}")
print(f"Missing UnitCost     : {missing_unit_cost}")
print(f"Missing InventoryValue: {missing_inventory_value}")

if source_rows != gold_rows:
    raise Exception("Row count mismatch!")

if any([
    missing_item,
    missing_lot,
    missing_warehouse,
    wrong_lot_item,
    negative_quantity,
    missing_unit_cost,
    missing_inventory_value
]):
    raise Exception("Gold Inventory quality check FAILED!")

print("Quality checks passed!")

# --------------------------------------------------
# 9. ADD DATE ATTRIBUTES
# --------------------------------------------------

if "SnapshotDate" in df_gold.columns:

    df_gold = (
        df_gold
        .withColumn(
            "SnapshotYear",
            year(col("SnapshotDate"))
        )
        .withColumn(
            "SnapshotMonth",
            month(col("SnapshotDate"))
        )
    )

# --------------------------------------------------
# 10. REMOVE INTERNAL VALIDATION COLUMNS
# --------------------------------------------------

df_gold = df_gold.drop(
    "_ItemMatch",
    "_LotMatch",
    "_WarehouseMatch",
    "LotItemKey"
)

# --------------------------------------------------
# 11. WRITE GOLD TABLE
# --------------------------------------------------

target_table = "gold_inventory"

(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)

print(f"{target_table} written successfully!")

# --------------------------------------------------
# 12. FINAL LOAD SUMMARY
# --------------------------------------------------

df_gold_check = spark.read.table(target_table)

final_rows = df_gold_check.count()

total_quantity = (
    df_gold_check
    .agg(sum("QuantityOnHand"))
    .first()[0]
)

total_inventory_value = (
    df_gold_check
    .agg(sum("InventoryValue"))
    .first()[0]
)

print("=" * 60)
print("GOLD INVENTORY LOAD SUMMARY")
print("=" * 60)

print(f"Source Rows          : {source_rows}")
print(f"Gold Rows            : {final_rows}")
print(f"Total Quantity       : {total_quantity}")
print(f"Inventory Value      : {total_inventory_value}")
print(f"Target Table         : {target_table}")
print("Load Status          : SUCCESS")
print("=" * 60)

# --------------------------------------------------
# 13. INVENTORY BY WAREHOUSE
# --------------------------------------------------

print("GOLD INVENTORY BY WAREHOUSE")

df_gold_check.groupBy(
    "Country",
    "WarehouseName"
).agg(
    sum("QuantityOnHand").alias("QuantityOnHand"),
    round(sum("InventoryValue"), 2).alias("InventoryValue")
).orderBy(
    "Country",
    "WarehouseName"
).show(truncate=False)

# --------------------------------------------------
# 14. INVENTORY BY EXPIRY STATUS
# --------------------------------------------------

if "ExpiryStatus" in df_gold_check.columns:

    print("GOLD INVENTORY BY EXPIRY STATUS")

    df_gold_check.groupBy(
        "ExpiryStatus"
    ).agg(
        count("*").alias("Rows"),
        sum("QuantityOnHand").alias("QuantityOnHand"),
        round(sum("InventoryValue"), 2).alias("InventoryValue")
    ).orderBy(
        "ExpiryStatus"
    ).show(truncate=False)

# --------------------------------------------------
# 15. DISPLAY GOLD INVENTORY
# --------------------------------------------------

display(df_gold_check)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
