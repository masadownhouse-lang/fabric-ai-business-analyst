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
from pyspark.sql.window import Window

print("Starting Silver Inventory Generation...")

# ============================================================
# 1. READ CORRECTED SOURCE TABLES
# ============================================================

df_purchase = spark.read.table(
    "silver_lakehouse.dbo.f_purchase_invoice_line_inventory"
)

df_sales = spark.read.table(
    "silver_lakehouse.dbo.f_sales_invoice_line_inventory"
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

# ============================================================
# 2. SOURCE COUNTS
# ============================================================

purchase_count = df_purchase.count()
sales_count = df_sales.count()

print(f"Purchase Source Rows: {purchase_count}")
print(f"Sales Source Rows   : {sales_count}")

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

        print(f"ERROR: Duplicate keys in {table_name}")
        duplicates.show(100, False)

        raise ValueError(
            f"Duplicate keys detected in {table_name}"
        )

    print(f"{table_name}: Duplicate check passed")


check_duplicate_keys(df_item, "ItemKey", "d_item")
check_duplicate_keys(df_lot, "LotKey", "d_lot_inventory")
check_duplicate_keys(df_warehouse, "WarehouseKey", "d_warehouse")

# ============================================================
# 4. PREPARE DIMENSION LOOKUPS
# ============================================================

df_item_lookup = df_item.select(
    "ItemKey",
    col("StandardCost").cast("double").alias("StandardCost"),
    lit(1).alias("_ItemMatch")
)

df_lot_lookup = df_lot.select(
    "LotKey",
    col("ItemKey").alias("LotItemKey"),
    "ExpiryDate"
)

df_warehouse_lookup = df_warehouse.select(
    "WarehouseKey",
    lit(1).alias("_WarehouseMatch")
)

# ============================================================
# 5. ENRICH PURCHASE TRANSACTIONS
# ============================================================

df_purchase_enriched = (
    df_purchase
    .join(df_item_lookup, "ItemKey", "left")
    .join(df_lot_lookup, "LotKey", "left")
    .join(df_warehouse_lookup, "WarehouseKey", "left")
)

# ============================================================
# 6. ENRICH SALES TRANSACTIONS
# ============================================================

df_sales_enriched = (
    df_sales
    .join(df_item_lookup, "ItemKey", "left")
    .join(df_lot_lookup, "LotKey", "left")
    .join(df_warehouse_lookup, "WarehouseKey", "left")
)

# ============================================================
# 7. VALIDATE SOURCE DIMENSION MATCHES
# ============================================================

def validate_inventory_source(df, source_name, expected_count):

    missing_item = df.filter(
        col("_ItemMatch").isNull()
    ).count()

    missing_lot = df.filter(
        col("LotItemKey").isNull()
    ).count()

    missing_warehouse = df.filter(
        col("_WarehouseMatch").isNull()
    ).count()

    wrong_lot_item = df.filter(
        col("LotItemKey") != col("ItemKey")
    ).count()

    missing_date = df.filter(
        col("InvoiceDate").isNull()
    ).count()

    actual_count = df.count()

    print("=" * 60)
    print(f"{source_name} VALIDATION")
    print("=" * 60)
    print(f"Source Rows       : {actual_count}")
    print(f"Missing Item      : {missing_item}")
    print(f"Missing Lot       : {missing_lot}")
    print(f"Missing Warehouse : {missing_warehouse}")
    print(f"Wrong Lot / Item  : {wrong_lot_item}")
    print(f"Missing Date      : {missing_date}")

    if actual_count != expected_count:
        raise ValueError(
            f"{source_name}: Row count changed during joins"
        )

    if (
        missing_item > 0
        or missing_lot > 0
        or missing_warehouse > 0
        or wrong_lot_item > 0
        or missing_date > 0
    ):
        raise ValueError(
            f"{source_name}: Dimension validation failed"
        )


validate_inventory_source(
    df_purchase_enriched,
    "PURCHASE",
    purchase_count
)

validate_inventory_source(
    df_sales_enriched,
    "SALES",
    sales_count
)

# ============================================================
# 8. PURCHASE RECEIPTS
# ============================================================

purchase_transactions = (
    df_purchase_enriched

    .withColumn(
        "TransactionDate",
        to_date(col("InvoiceDate"))
    )

    .withColumn(
        "TransactionType",
        lit("PURCHASE RECEIPT")
    )

    .withColumn(
        "DocumentNumber",
        col("PurchaseInvoiceNumber")
    )

    .withColumn(
        "DocumentLineNumber",
        col("PurchaseInvoiceLineNumber")
    )

    .withColumn(
        "Quantity",
        col("Quantity").cast("double")
    )

    # Preserve original purchase invoice cost
    .withColumn(
        "SourceUnitCost",
        col("UnitCost").cast("double")
    )

    # Inventory valuation uses standard cost
    .withColumn(
        "UnitCost",
        col("StandardCost")
    )

    .withColumn(
        "TransactionSort",
        lit(1)
    )

    .withColumn(
        "InventoryValue",
        round(
            col("Quantity") * col("StandardCost"),
            2
        )
    )

    .select(
        "TransactionDate",
        "TransactionType",
        "DocumentNumber",
        "DocumentLineNumber",
        "ItemKey",
        "WarehouseKey",
        "LotKey",
        "SupplierKey",
        lit(None).cast("int").alias("CustomerKey"),
        "Quantity",
        "UnitCost",
        "SourceUnitCost",
        "InventoryValue",
        "TransactionSort"
    )
)

# ============================================================
# 9. SALES SHIPMENTS
# ============================================================

sales_transactions = (
    df_sales_enriched

    .withColumn(
        "TransactionDate",
        to_date(col("InvoiceDate"))
    )

    .withColumn(
        "TransactionType",
        lit("SALES SHIPMENT")
    )

    .withColumn(
        "DocumentNumber",
        col("SalesInvoiceNumber")
    )

    .withColumn(
        "DocumentLineNumber",
        col("SalesInvoiceLineNumber")
    )

    .withColumn(
        "Quantity",
        col("Quantity").cast("double") * -1
    )

    .withColumn(
        "UnitCost",
        col("StandardCost")
    )

    .withColumn(
        "SourceUnitCost",
        lit(None).cast("double")
    )

    .withColumn(
        "TransactionSort",
        lit(2)
    )

    .withColumn(
        "InventoryValue",
        round(
            col("Quantity") * col("StandardCost"),
            2
        )
    )

    .select(
        "TransactionDate",
        "TransactionType",
        "DocumentNumber",
        "DocumentLineNumber",
        "ItemKey",
        "WarehouseKey",
        "LotKey",
        lit(None).cast("int").alias("SupplierKey"),
        "CustomerKey",
        "Quantity",
        "UnitCost",
        "SourceUnitCost",
        "InventoryValue",
        "TransactionSort"
    )
)

# ============================================================
# 10. UNION TRANSACTIONS
# ============================================================

df_transactions = (
    purchase_transactions
    .unionByName(sales_transactions)
)

source_transaction_count = df_transactions.count()

print(f"Purchase Transactions : {purchase_count}")
print(f"Sales Transactions    : {sales_count}")
print(f"Total Transactions    : {source_transaction_count}")

if source_transaction_count != purchase_count + sales_count:
    raise ValueError("Source transaction count mismatch")

# ============================================================
# 11. CALCULATE REQUIRED OPENING STOCK
# ============================================================

window_spec = (
    Window
    .partitionBy(
        "ItemKey",
        "WarehouseKey",
        "LotKey"
    )
    .orderBy(
        "TransactionDate",
        "TransactionSort",
        "DocumentNumber",
        "DocumentLineNumber"
    )
    .rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow
    )
)

df_running = (
    df_transactions
    .withColumn(
        "RunningQuantity",
        sum("Quantity").over(window_spec)
    )
)

df_opening = (
    df_running
    .groupBy(
        "ItemKey",
        "WarehouseKey",
        "LotKey"
    )
    .agg(
        min("RunningQuantity").alias("MinimumBalance"),
        min("TransactionDate").alias("FirstTransactionDate"),
        max("UnitCost").alias("UnitCost")
    )
    .withColumn(
        "OpeningQuantity",
        greatest(
            -col("MinimumBalance"),
            lit(0)
        )
    )
    .filter(
        col("OpeningQuantity") > 0
    )
)

# ============================================================
# 12. CREATE SYNTHETIC OPENING STOCK
# ============================================================

opening_transactions = (
    df_opening

    .withColumn(
        "TransactionDate",
        date_sub(col("FirstTransactionDate"), 1)
    )

    .withColumn(
        "TransactionType",
        lit("OPENING STOCK")
    )

    .withColumn(
        "DocumentNumber",
        concat(
            lit("OPENING-"),
            col("ItemKey").cast("string"),
            lit("-"),
            col("WarehouseKey").cast("string"),
            lit("-"),
            col("LotKey").cast("string")
        )
    )

    .withColumn(
        "DocumentLineNumber",
        lit(1)
    )

    .withColumn(
        "Quantity",
        col("OpeningQuantity").cast("double")
    )

    .withColumn(
        "SourceUnitCost",
        lit(None).cast("double")
    )

    .withColumn(
        "SupplierKey",
        lit(None).cast("int")
    )

    .withColumn(
        "CustomerKey",
        lit(None).cast("int")
    )

    .withColumn(
        "InventoryValue",
        round(
            col("OpeningQuantity") * col("UnitCost"),
            2
        )
    )

    .withColumn(
        "TransactionSort",
        lit(0)
    )

    .select(
        "TransactionDate",
        "TransactionType",
        "DocumentNumber",
        "DocumentLineNumber",
        "ItemKey",
        "WarehouseKey",
        "LotKey",
        "SupplierKey",
        "CustomerKey",
        "Quantity",
        "UnitCost",
        "SourceUnitCost",
        "InventoryValue",
        "TransactionSort"
    )
)

opening_count = opening_transactions.count()

# ============================================================
# 13. FINAL INVENTORY TRANSACTION TABLE
# ============================================================

df_inventory_internal = (
    df_transactions
    .unionByName(opening_transactions)
)

final_window = Window.orderBy(
    "TransactionDate",
    "TransactionSort",
    "DocumentNumber",
    "DocumentLineNumber",
    "ItemKey",
    "WarehouseKey",
    "LotKey"
)

df_inventory_internal = (
    df_inventory_internal

    .withColumn(
        "InventoryTransactionKey",
        row_number().over(final_window)
    )

    .withColumn(
        "TransactionDateKey",
        date_format(
            col("TransactionDate"),
            "yyyyMMdd"
        ).cast("int")
    )
)

# ============================================================
# 14. VALIDATE RUNNING INVENTORY BALANCES
# ============================================================

# IMPORTANT:
# Use the exact same event ordering as opening stock calculation.

balance_window = (
    Window
    .partitionBy(
        "ItemKey",
        "WarehouseKey",
        "LotKey"
    )
    .orderBy(
        "TransactionDate",
        "TransactionSort",
        "DocumentNumber",
        "DocumentLineNumber"
    )
    .rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow
    )
)

df_balance_check = (
    df_inventory_internal
    .withColumn(
        "RunningBalance",
        sum("Quantity").over(balance_window)
    )
)

negative_balance_count = (
    df_balance_check
    .filter(col("RunningBalance") < -0.000001)
    .count()
)

if negative_balance_count > 0:

    df_balance_check.filter(
        col("RunningBalance") < -0.000001
    ).show(100, False)

    raise ValueError(
        "Negative inventory balances detected"
    )

print("Inventory balance validation passed.")

# ============================================================
# 15. PREPARE FINAL TRANSACTION TABLE
# ============================================================

df_inventory = df_inventory_internal.select(
    "InventoryTransactionKey",
    "TransactionDate",
    "TransactionDateKey",
    "TransactionType",
    "DocumentNumber",
    "DocumentLineNumber",
    "ItemKey",
    "WarehouseKey",
    "LotKey",
    "SupplierKey",
    "CustomerKey",
    "Quantity",
    "UnitCost",
    "SourceUnitCost",
    "InventoryValue"
)

# ============================================================
# 16. WRITE INVENTORY TRANSACTIONS
# ============================================================

(
    df_inventory.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("f_inventory_transaction")
)

print("f_inventory_transaction written successfully.")

# ============================================================
# 17. GENERATE CURRENT INVENTORY SNAPSHOT
# ============================================================

df_snapshot = (
    df_inventory

    .filter(
        col("TransactionDate") <= current_date()
    )

    .groupBy(
        "ItemKey",
        "WarehouseKey",
        "LotKey"
    )

    .agg(
        sum("Quantity").alias("QuantityOnHand"),
        max("UnitCost").alias("UnitCost")
    )

    .filter(
        col("QuantityOnHand") > 0
    )

    .withColumn(
        "InventoryValue",
        round(
            col("QuantityOnHand") * col("UnitCost"),
            2
        )
    )
)

# ============================================================
# 18. ENRICH SNAPSHOT WITH LOT INFORMATION
# ============================================================

df_snapshot = (
    df_snapshot

    .join(
        df_lot.select(
            "LotKey",
            "LotNumber",
            "ExpiryDate",
            "RecallFlag",
            "RecallDate",
            "RecallReason"
        ),
        "LotKey",
        "left"
    )

    .join(
        df_item.select(
            "ItemKey",
            "ItemNumber",
            "ItemName",
            "Brand",
            "CategoryLevel1",
            "CategoryLevel2",
            "UnitOfMeasure"
        ),
        "ItemKey",
        "left"
    )

    .join(
        df_warehouse.select(
            "WarehouseKey",
            "WarehouseCode",
            "WarehouseName",
            "Country",
            "City"
        ),
        "WarehouseKey",
        "left"
    )

    .withColumn(
        "SnapshotDate",
        current_date()
    )

    .withColumn(
        "DaysToExpiry",
        datediff(
            col("ExpiryDate"),
            current_date()
        )
    )

    .withColumn(
        "ExpiryStatus",
        when(
            col("RecallFlag") == True,
            lit("RECALL")
        )
        .when(
            col("ExpiryDate").isNull(),
            lit("UNKNOWN")
        )
        .when(
            col("DaysToExpiry") < 0,
            lit("EXPIRED")
        )
        .when(
            col("DaysToExpiry") <= 30,
            lit("EXPIRING SOON")
        )
        .otherwise(
            lit("OK")
        )
    )

    .select(
        "SnapshotDate",
        "ItemKey",
        "ItemNumber",
        "ItemName",
        "Brand",
        "CategoryLevel1",
        "CategoryLevel2",
        "UnitOfMeasure",
        "WarehouseKey",
        "WarehouseCode",
        "WarehouseName",
        "Country",
        "City",
        "LotKey",
        "LotNumber",
        "ExpiryDate",
        "DaysToExpiry",
        "ExpiryStatus",
        "RecallFlag",
        "RecallDate",
        "RecallReason",
        "QuantityOnHand",
        "UnitCost",
        "InventoryValue"
    )
)

# ============================================================
# 19. SNAPSHOT VALIDATION
# ============================================================

snapshot_count = df_snapshot.count()

negative_snapshot_count = (
    df_snapshot
    .filter(col("QuantityOnHand") < 0)
    .count()
)

missing_snapshot_cost = (
    df_snapshot
    .filter(col("UnitCost").isNull())
    .count()
)

missing_snapshot_lot = (
    df_snapshot
    .filter(col("LotNumber").isNull())
    .count()
)

missing_snapshot_item = (
    df_snapshot
    .filter(col("ItemNumber").isNull())
    .count()
)

missing_snapshot_warehouse = (
    df_snapshot
    .filter(col("WarehouseCode").isNull())
    .count()
)

print("=" * 60)
print("SNAPSHOT VALIDATION")
print("=" * 60)

print(f"Snapshot Rows          : {snapshot_count}")
print(f"Negative Quantity      : {negative_snapshot_count}")
print(f"Missing UnitCost       : {missing_snapshot_cost}")
print(f"Missing Lot            : {missing_snapshot_lot}")
print(f"Missing Item           : {missing_snapshot_item}")
print(f"Missing Warehouse      : {missing_snapshot_warehouse}")

if (
    negative_snapshot_count > 0
    or missing_snapshot_cost > 0
    or missing_snapshot_lot > 0
    or missing_snapshot_item > 0
    or missing_snapshot_warehouse > 0
):
    raise ValueError("Inventory snapshot validation failed")

# ============================================================
# 20. WRITE INVENTORY SNAPSHOT
# ============================================================

(
    df_snapshot.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("f_inventory_snapshot")
)

print("f_inventory_snapshot written successfully.")

# ============================================================
# 21. FINAL SUMMARY
# ============================================================

final_transaction_count = df_inventory.count()

total_inventory_value = (
    df_snapshot
    .agg(
        round(
            sum("InventoryValue"),
            2
        ).alias("TotalInventoryValue")
    )
    .first()["TotalInventoryValue"]
)

print("=" * 60)
print("SILVER INVENTORY LOAD SUMMARY")
print("=" * 60)

print(f"Purchase Source Rows : {purchase_count}")
print(f"Sales Source Rows    : {sales_count}")
print(f"Opening Stock Rows   : {opening_count}")
print(f"Transaction Rows     : {final_transaction_count}")
print(f"Snapshot Rows        : {snapshot_count}")
print(f"Negative Balances    : {negative_balance_count}")
print(f"Inventory Value      : {total_inventory_value}")

print("Target 1             : f_inventory_transaction")
print("Target 2             : f_inventory_snapshot")
print("Load Status          : SUCCESS")

print("=" * 60)

# ============================================================
# 22. DISPLAY TRANSACTION DISTRIBUTION
# ============================================================

print("INVENTORY TRANSACTION DISTRIBUTION")

display(
    df_inventory
    .groupBy("TransactionType")
    .agg(
        count("*").alias("Rows"),
        sum("Quantity").alias("Quantity"),
        round(
            sum("InventoryValue"),
            2
        ).alias("InventoryValue")
    )
    .orderBy("TransactionType")
)

# ============================================================
# 23. DISPLAY SNAPSHOT BY WAREHOUSE
# ============================================================

print("INVENTORY SNAPSHOT BY WAREHOUSE")

display(
    df_snapshot
    .groupBy(
        "Country",
        "WarehouseName"
    )
    .agg(
        count("*").alias("ItemsAndLots"),
        round(
            sum("QuantityOnHand"),
            2
        ).alias("QuantityOnHand"),
        round(
            sum("InventoryValue"),
            2
        ).alias("InventoryValue")
    )
    .orderBy("Country", "WarehouseName")
)

# ============================================================
# 24. DISPLAY FINAL SNAPSHOT
# ============================================================

display(df_snapshot)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, sum, count, countDistinct
)

df_snapshot = spark.read.table(
    "silver_lakehouse.dbo.f_inventory_snapshot"
)

df_transaction = spark.read.table(
    "silver_lakehouse.dbo.f_inventory_transaction"
)

print("SNAPSHOT TOTALS")
df_snapshot.select(
    count("*").alias("SnapshotRows"),
    sum("QuantityOnHand").alias("TotalQuantity"),
    sum("InventoryValue").alias("TotalInventoryValue")
).show()

print("TRANSACTION GROUPS")
df_transaction.groupBy("TransactionType").agg(
    count("*").alias("Rows"),
    sum("Quantity").alias("Quantity"),
    sum(col("Quantity") * col("UnitCost")).alias("InventoryValue")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
