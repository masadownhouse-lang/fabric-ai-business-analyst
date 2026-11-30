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

from pyspark.sql import Row

print("Creating Event Registry...")

events = [

    Row(
        EventKey = 1,
        EventName = "Purchase Price Increase",
        EventCategory = "Cost",
        StartDate = "2026-02-01",
        EndDate = "2026-12-31",
        ImpactArea = "Standard Cost",
        ImpactDescription = "Raw material inflation increases product costs"
    ),

    Row(
        EventKey = 2,
        EventName = "Promotion Campaign",
        EventCategory = "Marketing",
        StartDate = "2026-05-01",
        EndDate = "2026-07-31",
        ImpactArea = "Sales Volume",
        ImpactDescription = "Summer campaign increases product demand"
    ),

    Row(
        EventKey = 3,
        EventName = "Demand Drop",
        EventCategory = "Demand",
        StartDate = "2026-08-01",
        EndDate = "2026-10-31",
        ImpactArea = "Revenue",
        ImpactDescription = "Ready Meals demand declines by 35 percent"
    ),

    Row(
        EventKey = 4,
        EventName = "Campaign Success",
        EventCategory = "Growth",
        StartDate = "2026-04-01",
        EndDate = "2026-06-30",
        ImpactArea = "Revenue",
        ImpactDescription = "Soft Drinks campaign drives higher sales"
    )

]

df_event = spark.createDataFrame(events)

(
    df_event.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("d_event")
)

print("=" * 60)
print("EVENT REGISTRY CREATED")
print("=" * 60)
print(f"Rows Written : {df_event.count()}")
print("=" * 60)

display(df_event)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
