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
