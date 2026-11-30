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

print("Applying Event 001 - Purchase Price Increase")

affected_items = [1,2,3,4,5,6]

df_item = spark.read.table(
    "d_item"
)

df_item_updated = (
    df_item
    .withColumn(
        "StandardCost",
        when(
            col("ItemKey").isin(affected_items),
            round(
                col("StandardCost") * 1.15,
                2
            )
        )
        .otherwise(
            col("StandardCost")
        )
    )
)

spark.sql("""
DROP TABLE IF EXISTS d_item
""")

(
    df_item_updated.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("d_item")
)

print("=" * 60)
print("EVENT 001 APPLIED")
print("=" * 60)
print("Event : Purchase Price Increase")
print("Cost Impact : +15%")
print("=" * 60)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
