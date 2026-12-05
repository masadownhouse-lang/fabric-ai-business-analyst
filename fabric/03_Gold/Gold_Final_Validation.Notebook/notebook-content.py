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


from pyspark.sql.functions import (
    col, count, sum as spark_sum, countDistinct
)

print("=" * 65)
print("NORDIC FOODS GROUP - GOLD LAYER FINAL VALIDATION")
print("=" * 65)

# ------------------------------------------------------------
# 1. READ GOLD TABLES
# ------------------------------------------------------------

df_sales = spark.read.table(
    "gold_lakehouse.dbo.gold_sales"
)

df_purchasing = spark.read.table(
    "gold_lakehouse.dbo.gold_purchasing"
)

df_financials = spark.read.table(
    "gold_lakehouse.dbo.gold_financials"
)

df_inventory = spark.read.table(
    "gold_lakehouse.dbo.gold_inventory"
)

# ------------------------------------------------------------
# 2. ROW COUNTS
# ------------------------------------------------------------

tables = [
    ("gold_sales", df_sales),
    ("gold_purchasing", df_purchasing),
    ("gold_financials", df_financials),
    ("gold_inventory", df_inventory)
]

print("\nGOLD TABLE ROW COUNTS")
print("-" * 65)

for name, df in tables:
    print(f"{name:<25}: {df.count():>10,}")

# ------------------------------------------------------------
# 3. INVENTORY VALIDATION
# ------------------------------------------------------------

print("\nINVENTORY VALIDATION")
print("-" * 65)

df_inventory.select(
    count("*").alias("Rows"),
    spark_sum("QuantityOnHand").alias("TotalQuantity"),
    spark_sum("InventoryValue").alias("InventoryValue")
).show()

# ------------------------------------------------------------
# 4. PURCHASING VALIDATION
# ------------------------------------------------------------

print("\nPURCHASING VALIDATION")
print("-" * 65)

df_purchasing.select(
    count("*").alias("Rows"),
    countDistinct(
        "PurchaseInvoiceNumber",
        "PurchaseInvoiceLineNumber"
    ).alias("UniqueInvoiceLines"),
    spark_sum("LineAmount").alias("TotalPurchases")
).show()

# ------------------------------------------------------------
# 5. FINANCIALS VALIDATION
# ------------------------------------------------------------

print("\nFINANCIALS VALIDATION")
print("-" * 65)

df_financials.groupBy(
    "AccountGroup"
).agg(
    count("*").alias("Rows"),
    spark_sum("Amount").alias("TotalAmount")
).orderBy(
    "AccountGroup"
).show(truncate=False)

# ------------------------------------------------------------
# 6. SALES VALIDATION
# ------------------------------------------------------------

print("\nSALES VALIDATION")
print("-" * 65)

df_sales.printSchema()

df_sales.select(
    count("*").alias("Rows"),
    spark_sum("Quantity").alias("TotalQuantity"),
    spark_sum("Revenue").alias("TotalRevenue"),
    spark_sum("DiscountAmount").alias("TotalDiscount")
).show()

# ------------------------------------------------------------
# 7. INVENTORY EXPIRY RISK
# ------------------------------------------------------------

print("\nINVENTORY EXPIRY RISK")
print("-" * 65)

df_inventory.groupBy(
    "ExpiryStatus"
).agg(
    count("*").alias("Rows"),
    spark_sum("QuantityOnHand").alias("Quantity"),
    spark_sum("InventoryValue").alias("InventoryValue")
).orderBy(
    "ExpiryStatus"
).show(truncate=False)

# ------------------------------------------------------------
# 8. FINAL STATUS
# ------------------------------------------------------------

print("=" * 65)
print("GOLD LAYER FINAL VALIDATION COMPLETED")
print("=" * 65)



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import sum, col

df_sales_source = spark.read.table(
    "silver_lakehouse.dbo.f_sales_invoice_line"
)

df_gl = spark.read.table(
    "gold_lakehouse.dbo.gold_financials"
)

print("SALES SOURCE REVENUE")
df_sales_source.select(
    sum("NetAmount").alias("NetAmount"),
    sum("DiscountAmount").alias("DiscountAmount")
).show()

print("GOLD FINANCIAL REVENUE")
df_gl.filter(
    col("AccountGroup") == "Revenue"
).select(
    sum("Amount").alias("Revenue")
).show()

print("GOLD SALES REVENUE")
df_sales.select(
    sum("Revenue").alias("Revenue")
).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import (
    col, sum as spark_sum, count
)

df_sales = spark.read.table(
    "silver_lakehouse.dbo.f_sales_invoice_line"
)

df_gl = spark.read.table(
    "silver_lakehouse.dbo.f_gl_entry"
)

print("SALES SOURCE SAMPLE")

df_sales.filter(
    col("SalesInvoiceNumber") == "SI-00000591"
).show(truncate=False)

print("GL REVENUE SAMPLE")

df_gl.filter(
    (col("DocumentNumber") == "SI-00000591") &
    (col("AccountKey") == 1)
).show(truncate=False)

print("GL REVENUE ROWS")

df_gl.filter(
    col("AccountKey") == 1
).orderBy(
    "GLEntryNumber"
).select(
    "GLEntryNumber",
    "DocumentNumber",
    "ItemKey",
    "Amount"
).show(20, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F
from pyspark.sql.window import Window

print("=" * 70)
print("REBUILDING SILVER GL FROM SALES")
print("=" * 70)

# --------------------------------------------------
# 1. READ SOURCE TABLES
# --------------------------------------------------

df_sales = spark.read.table(
    "silver_lakehouse.dbo.f_sales_invoice_line"
)

df_item = spark.read.table(
    "silver_lakehouse.dbo.d_item"
)

print("Sales rows:", df_sales.count())
print("Item rows:", df_item.count())

# --------------------------------------------------
# 2. VALIDATE ITEM DIMENSION
# --------------------------------------------------

duplicate_items = (
    df_item
    .groupBy("ItemKey")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicate_items > 0:
    raise ValueError(
        f"Duplicate ItemKeys found: {duplicate_items}"
    )

df_item_cost = df_item.select(
    "ItemKey",
    F.col("StandardCost").cast("double").alias("StandardCost")
)

# --------------------------------------------------
# 3. JOIN SALES WITH ITEM COST
# --------------------------------------------------

df_enriched = (
    df_sales
    .join(df_item_cost, on="ItemKey", how="left")
)

sales_rows = df_sales.count()
enriched_rows = df_enriched.count()

missing_cost = (
    df_enriched
    .filter(F.col("StandardCost").isNull())
    .count()
)

print("\nSOURCE VALIDATION")
print("Sales rows:", sales_rows)
print("Enriched rows:", enriched_rows)
print("Missing StandardCost:", missing_cost)

if sales_rows != enriched_rows:
    raise ValueError("Sales row count changed after Item join.")

if missing_cost > 0:
    raise ValueError("Missing StandardCost values found.")

# --------------------------------------------------
# 4. PREPARE COMMON GL COLUMNS
# --------------------------------------------------

base = df_enriched.select(
    F.col("InvoiceDate").cast("date").alias("PostingDate"),
    F.col("SalesInvoiceNumber").alias("DocumentNumber"),
    F.lit("SALE").alias("DocumentType"),
    F.col("CustomerKey").cast("int").alias("CustomerKey"),
    F.col("ItemKey").cast("int").alias("ItemKey"),
    F.col("Quantity").cast("double").alias("Quantity"),
    F.col("NetAmount").cast("double").alias("NetAmount"),
    F.col("StandardCost").cast("double").alias("StandardCost")
)

# --------------------------------------------------
# 5. CREATE REVENUE
# --------------------------------------------------

df_revenue = base.select(
    "PostingDate",
    "DocumentNumber",
    "DocumentType",
    F.lit(1).cast("int").alias("AccountKey"),
    "CustomerKey",
    F.lit(None).cast("int").alias("SupplierKey"),
    "ItemKey",
    F.col("NetAmount").alias("Amount")
)

# --------------------------------------------------
# 6. CREATE COGS
# --------------------------------------------------

df_cogs = base.select(
    "PostingDate",
    "DocumentNumber",
    "DocumentType",
    F.lit(7).cast("int").alias("AccountKey"),
    "CustomerKey",
    F.lit(None).cast("int").alias("SupplierKey"),
    "ItemKey",
    (
        F.col("Quantity") * F.col("StandardCost") * -1
    ).alias("Amount")
)

# --------------------------------------------------
# 7. CREATE OPERATING EXPENSES
# --------------------------------------------------

df_opex = base.select(
    "PostingDate",
    "DocumentNumber",
    "DocumentType",
    F.lit(18).cast("int").alias("AccountKey"),
    "CustomerKey",
    F.lit(None).cast("int").alias("SupplierKey"),
    "ItemKey",
    (
        F.col("NetAmount") * -0.05
    ).alias("Amount")
)

# --------------------------------------------------
# 8. UNION ALL ACCOUNT GROUPS
# --------------------------------------------------

df_gl = (
    df_revenue
    .unionByName(df_cogs)
    .unionByName(df_opex)
)

# Add unique GL entry number
window_spec = Window.orderBy(
    "DocumentNumber",
    "AccountKey",
    "PostingDate",
    "CustomerKey",
    "ItemKey",
    "Amount"
)

df_gl = (
    df_gl
    .withColumn(
        "GLEntryNumber",
        F.row_number().over(window_spec).cast("int")
    )
    .withColumn(
        "PostingYear",
        F.year("PostingDate").cast("int")
    )
    .withColumn(
        "PostingMonth",
        F.month("PostingDate").cast("int")
    )
    .select(
        "GLEntryNumber",
        "PostingDate",
        "DocumentNumber",
        "DocumentType",
        "AccountKey",
        "CustomerKey",
        "SupplierKey",
        "ItemKey",
        F.col("Amount").cast("double").alias("Amount"),
        "PostingYear",
        "PostingMonth"
    )
)

# --------------------------------------------------
# 9. VALIDATE ROW COUNTS
# --------------------------------------------------

actual_rows = df_gl.count()
expected_rows = sales_rows * 3

print("\nGL ROW VALIDATION")
print("Expected rows:", expected_rows)
print("Actual rows:", actual_rows)

if actual_rows != expected_rows:
    raise ValueError("GL row count validation failed.")

# --------------------------------------------------
# 10. VALIDATE ACCOUNT GROUPS
# --------------------------------------------------

print("\nACCOUNT GROUP VALIDATION")

df_gl.groupBy("AccountKey").agg(
    F.count("*").alias("Rows"),
    F.round(F.sum("Amount"), 2).alias("TotalAmount")
).orderBy("AccountKey").show(truncate=False)

# --------------------------------------------------
# 11. REVENUE RECONCILIATION
# --------------------------------------------------

sales_revenue = (
    df_sales
    .agg(F.sum("NetAmount").alias("Total"))
    .first()["Total"]
)

rebuilt_revenue = (
    df_gl
    .filter(F.col("AccountKey") == 1)
    .agg(F.sum("Amount").alias("Total"))
    .first()["Total"]
)

difference = abs(float(sales_revenue) - float(rebuilt_revenue))

print("\nREVENUE RECONCILIATION")
print("Sales NetAmount:", round(float(sales_revenue), 2))
print("Rebuilt GL Revenue:", round(float(rebuilt_revenue), 2))
print("Difference:", difference)

if difference >= 0.01:
    raise ValueError("Revenue reconciliation failed. Write stopped.")

print("Revenue reconciliation PASSED")

# --------------------------------------------------
# 12. WRITE NEW TABLE ONLY AFTER VALIDATION
# --------------------------------------------------

target_table = "f_gl_entry_rebuilt"

(
    df_gl.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)

# --------------------------------------------------
# 13. FINAL VALIDATION
# --------------------------------------------------

df_saved = spark.read.table(target_table)

print("\n" + "=" * 70)
print("GL REBUILD COMPLETED")
print("=" * 70)

print("Target table:", target_table)
print("Rows written:", df_saved.count())

df_saved.groupBy("AccountKey").agg(
    F.count("*").alias("Rows"),
    F.round(F.sum("Amount"), 2).alias("TotalAmount")
).orderBy("AccountKey").show(truncate=False)

print("STATUS: SUCCESS")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql.functions import *
from pyspark.sql.types import IntegerType

print("Starting Gold Financials generation...")

# ============================================================
# 1. READ SILVER TABLES
# ============================================================

df_gl = spark.read.table("silver_lakehouse.dbo.f_gl_entry_rebuilt")

df_coa = spark.read.table(
    "silver_lakehouse.dbo.d_chart_of_accounts"
)

# ============================================================
# 2. SOURCE ROW COUNT
# ============================================================

gl_source_count = df_gl.count()

print(f"Source GL Rows: {gl_source_count}")

# ============================================================
# 3. NORMALIZE ACCOUNTKEY DATATYPE
# ============================================================

df_gl = df_gl.withColumn(
    "AccountKey",
    col("AccountKey").cast(IntegerType())
)

df_coa = df_coa.withColumn(
    "AccountKey",
    col("AccountKey").cast(IntegerType())
)

# ============================================================
# 4. CHECK CHART OF ACCOUNTS DUPLICATES
# ============================================================

duplicates = (
    df_coa
    .groupBy("AccountKey")
    .count()
    .filter(col("count") > 1)
)

duplicate_count = duplicates.count()

if duplicate_count > 0:

    print("ERROR: Duplicate AccountKey values found!")

    display(duplicates)

    raise ValueError(
        "Duplicate AccountKey values in d_chart_of_accounts. "
        "Join aborted to prevent GL row multiplication."
    )

print("Chart of Accounts duplicate check passed.")

# ============================================================
# 5. DATE ATTRIBUTES
# ============================================================

df_gl = (
    df_gl
    .withColumn(
        "PostingDate",
        to_date(col("PostingDate"))
    )
    .withColumn(
        "PostingDateKey",
        date_format(
            col("PostingDate"),
            "yyyyMMdd"
        ).cast(IntegerType())
    )
    .withColumn(
        "PostingYear",
        year(col("PostingDate"))
    )
    .withColumn(
        "PostingMonth",
        month(col("PostingDate"))
    )
)

# ============================================================
# 6. JOIN CHART OF ACCOUNTS
# ============================================================

df_gold = (
    df_gl.alias("gl")
    .join(
        df_coa.alias("coa"),
        on="AccountKey",
        how="left"
    )
)

# ============================================================
# 7. VALIDATE JOIN ROW COUNT
# ============================================================

gl_join_count = df_gold.count()

if gl_join_count != gl_source_count:

    raise ValueError(
        f"GL join row count mismatch! "
        f"Source: {gl_source_count}, "
        f"After Join: {gl_join_count}"
    )

print("GL join row count validation passed.")

# ============================================================
# 8. HANDLE MISSING COA MATCHES
# ============================================================

df_gold = (
    df_gold
    .withColumn(
        "AccountName",
        coalesce(
            col("AccountName"),
            lit("UNKNOWN ACCOUNT")
        )
    )
    .withColumn(
        "AccountGroup",
        coalesce(
            col("AccountGroup"),
            lit("UNKNOWN GROUP")
        )
    )
    .withColumn(
        "AccountCategory",
        coalesce(
            col("AccountCategory"),
            lit("UNKNOWN CATEGORY")
        )
    )
)

# ============================================================
# 9. SELECT FINAL GOLD STRUCTURE
# ============================================================

df_gold = df_gold.select(
    "GLEntryNumber",

    "PostingDate",
    "PostingDateKey",
    "PostingYear",
    "PostingMonth",

    "DocumentNumber",
    "DocumentType",

    "CustomerKey",
    "SupplierKey",
    "ItemKey",

    "AccountKey",
    "AccountNumber",
    "AccountName",
    "AccountGroup",
    "AccountCategory",

    "Amount"
)

# ============================================================
# 10. ACCOUNT GROUP DISTRIBUTION
# ============================================================

print("=" * 60)
print("ACCOUNT GROUP DISTRIBUTION")
print("=" * 60)

display(
    df_gold
    .groupBy("AccountGroup")
    .agg(
        count("*").alias("Rows"),
        round(sum("Amount"), 2).alias("Amount")
    )
    .orderBy("AccountGroup")
)

# ============================================================
# 11. UNKNOWN ACCOUNT DIAGNOSTICS
# ============================================================

print("=" * 60)
print("UNKNOWN ACCOUNT DIAGNOSTICS")
print("=" * 60)

unknown_accounts = (
    df_gold
    .filter(
        col("AccountGroup") == "UNKNOWN GROUP"
    )
    .groupBy(
        "AccountKey",
        "AccountNumber",
        "AccountName"
    )
    .agg(
        count("*").alias("Rows"),
        round(sum("Amount"), 2).alias("Amount")
    )
    .orderBy("AccountKey")
)

unknown_count = (
    df_gold
    .filter(
        col("AccountGroup") == "UNKNOWN GROUP"
    )
    .count()
)

print(f"Unknown GL Rows: {unknown_count}")

display(unknown_accounts)

# ============================================================
# 12. WRITE GOLD
# ============================================================

(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_financials")
)

# ============================================================
# 13. SUMMARY
# ============================================================

row_count = df_gold.count()

account_groups = (
    df_gold
    .select("AccountGroup")
    .distinct()
    .count()
)

print("=" * 60)
print("GOLD FINANCIALS LOAD SUMMARY")
print("=" * 60)

print(f"Source GL Rows       : {gl_source_count}")
print(f"Joined GL Rows       : {gl_join_count}")
print(f"Gold Rows            : {row_count}")
print(f"Account Groups       : {account_groups}")
print(f"Unknown Account Rows : {unknown_count}")
print("Load Status          : SUCCESS")

print("=" * 60)

display(df_gold)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from pyspark.sql import functions as F

tables = [
    "gold_sales",
    "gold_purchasing",
    "gold_financials",
    "gold_inventory"
]

print("=" * 70)
print("NORDIC FOODS - GOLD SEMANTIC MODEL SCHEMA CHECK")
print("=" * 70)

for table_name in tables:
    print("\n" + "=" * 70)
    print("TABLE:", table_name)
    print("=" * 70)

    df = spark.read.table(f"gold_lakehouse.dbo.{table_name}")

    print("Rows:", df.count())
    print("\nCOLUMNS:")
    for field in df.schema.fields:
        print(f"{field.name:30} {field.dataType}")

print("\nSCHEMA CHECK COMPLETED")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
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

# CELL ********************


from pyspark.sql import functions as F

print("=" * 70)
print("BUILDING GOLD DIMENSIONS")
print("=" * 70)

# Source table, target table, primary key
dimensions = [
    ("d_date", "gold_d_date", "DateKey"),
    ("d_item", "gold_d_item", "ItemKey"),
    ("d_customer", "gold_d_customer", "CustomerKey"),
    ("d_supplier", "gold_d_supplier", "SupplierKey"),
    ("d_warehouse", "gold_d_warehouse", "WarehouseKey"),
    ("d_lot_inventory", "gold_d_lot", "LotKey"),
    ("d_chart_of_accounts", "gold_d_chart_of_accounts", "AccountKey")
]

results = []

for source_name, target_name, key in dimensions:

    print("\n" + "-" * 70)
    print("SOURCE:", source_name)
    print("TARGET:", target_name)
    print("KEY:", key)

    # Read Silver dimension
    df = spark.read.table(
        f"silver_lakehouse.dbo.{source_name}"
    )

    source_rows = df.count()

    # Validate primary key exists
    if key not in df.columns:
        raise ValueError(
            f"Missing key {key} in {source_name}. "
            f"Available columns: {df.columns}"
        )

    # Validate null keys
    null_keys = (
        df.filter(F.col(key).isNull()).count()
    )

    # Validate duplicate keys
    duplicate_keys = (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print("Source rows:", source_rows)
    print("Null keys:", null_keys)
    print("Duplicate keys:", duplicate_keys)

    if null_keys > 0:
        raise ValueError(f"Null keys found in {source_name}")

    if duplicate_keys > 0:
        raise ValueError(f"Duplicate keys found in {source_name}")

    # Write Gold dimension
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_name)
    )

    # Validate saved table
    df_saved = spark.read.table(target_name)

    gold_rows = df_saved.count()

    if source_rows != gold_rows:
        raise ValueError(
            f"Row count mismatch in {target_name}"
        )

    print("Gold rows:", gold_rows)
    print("STATUS: SUCCESS")

    results.append(
        (target_name, source_rows, gold_rows, "SUCCESS")
    )

# Final summary
print("\n" + "=" * 70)
print("GOLD DIMENSIONS LOAD SUMMARY")
print("=" * 70)

for target, source_count, gold_count, status in results:
    print(
        f"{target:30} "
        f"Source: {source_count:6} "
        f"Gold: {gold_count:6} "
        f"{status}"
    )

print("\nALL GOLD DIMENSIONS CREATED SUCCESSFULLY")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

checks = [
    ("gold_sales_detail", "InvoiceDateKey", "gold_d_date", "DateKey"),
    ("gold_purchasing", "PurchaseDateKey", "gold_d_date", "DateKey"),
    ("gold_financials", "PostingDateKey", "gold_d_date", "DateKey"),

    ("gold_sales_detail", "CustomerKey", "gold_d_customer", "CustomerKey"),
    ("gold_sales_detail", "ItemKey", "gold_d_item", "ItemKey"),
    ("gold_sales_detail", "LotKey", "gold_d_lot", "LotKey"),
    ("gold_sales_detail", "WarehouseKey", "gold_d_warehouse", "WarehouseKey"),

    ("gold_purchasing", "SupplierKey", "gold_d_supplier", "SupplierKey"),
    ("gold_purchasing", "ItemKey", "gold_d_item", "ItemKey"),
    ("gold_purchasing", "WarehouseKey", "gold_d_warehouse", "WarehouseKey"),

    ("gold_financials", "AccountKey", "gold_d_chart_of_accounts", "AccountKey"),
    ("gold_financials", "ItemKey", "gold_d_item", "ItemKey"),
    ("gold_financials", "CustomerKey", "gold_d_customer", "CustomerKey"),
    ("gold_financials", "SupplierKey", "gold_d_supplier", "SupplierKey"),

    ("gold_inventory", "ItemKey", "gold_d_item", "ItemKey"),
    ("gold_inventory", "LotKey", "gold_d_lot", "LotKey"),
    ("gold_inventory", "WarehouseKey", "gold_d_warehouse", "WarehouseKey")
]

print("=" * 75)
print("GOLD RELATIONSHIP KEY VALIDATION")
print("=" * 75)

errors = 0

for fact_name, fact_key, dim_name, dim_key in checks:

    fact = spark.read.table(fact_name)
    dim = spark.read.table(dim_name)

    fact_keys = (
        fact.select(F.col(fact_key).alias("JoinKey"))
        .filter(F.col("JoinKey").isNotNull())
        .distinct()
    )

    dim_keys = (
        dim.select(F.col(dim_key).alias("JoinKey"))
        .filter(F.col("JoinKey").isNotNull())
        .distinct()
    )

    missing = fact_keys.join(dim_keys, "JoinKey", "left_anti").count()

    if missing == 0:
        status = "PASS"
    else:
        status = "FAIL"
        errors += 1

    print(
        f"{fact_name:22} -> {dim_name:28} "
        f"Missing keys: {missing:5}  {status}"
    )

print("=" * 75)

if errors == 0:
    print("ALL RELATIONSHIP KEYS VALIDATED SUCCESSFULLY")
else:
    print(f"VALIDATION FAILED: {errors} relationship(s) have missing keys")

print("RELATIONSHIP VALIDATION COMPLETED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
