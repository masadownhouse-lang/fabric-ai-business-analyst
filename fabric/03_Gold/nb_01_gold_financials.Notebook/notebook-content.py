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
# META     },
# META     "environment": {
# META       "environmentId": "333b832c-6a0a-9cc3-480c-7bfa96ab53d2",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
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
