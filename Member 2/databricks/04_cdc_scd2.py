# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

raw = spark.read.json(f"{LANDING}/cdc/cdc_changes.json")
events = raw.select(F.col("business_key").alias("patient_id"), "operation",
    F.col("source_sequence").cast("int").alias("seq"),
    F.to_timestamp("event_timestamp").alias("event_ts"), F.col("payload.city").alias("city"))

# starting version of every patient is sequence 0, read from the first batch
base = (table("bronze_patients").filter("batch_id = 'B001'").dropDuplicates(["patient_id"])
        .select("patient_id", F.lit("INSERT").alias("operation"), F.lit(0).alias("seq"),
                F.to_timestamp("registration_date").alias("event_ts"), "city"))
later = (table("bronze_patients").filter("batch_id <> 'B001'").dropDuplicates(["patient_id"])
         .join(base.select("patient_id"), "patient_id", "left_anti")
         .select("patient_id", F.lit("INSERT").alias("operation"), F.lit(0).alias("seq"),
                 F.to_timestamp("registration_date").alias("event_ts"), "city"))

# replayed events collapse here
history = base.unionByName(later).unionByName(events).dropDuplicates(["patient_id", "seq"])
save(history, "cdc_history")

# COMMAND ----------

# order by source_sequence, so a late older event can never overwrite a newer one
w = Window.partitionBy("patient_id").orderBy("seq")
dim = (table("cdc_history")
       .withColumn("effective_from", F.col("event_ts"))
       .withColumn("effective_to", F.lead("event_ts").over(w))
       .withColumn("current_flag", F.col("effective_to").isNull())
       .withColumn("is_deleted", F.col("operation") == "DELETE")   # soft delete
       .select("patient_id", "city", "seq", "effective_from", "effective_to", "current_flag", "is_deleted"))
save(dim, "dim_patient_scd2")

# COMMAND ----------

bad = table("dim_patient_scd2").filter("current_flag").groupBy("patient_id").count().filter("count > 1").count()
assert bad == 0, "more than one current row"
display(table("dim_patient_scd2").filter("patient_id = 'P00001'").orderBy("seq"))

# historical query: attributes valid on 2026-06-04
display(spark.sql(f"""SELECT * FROM {DB}.dim_patient_scd2 WHERE patient_id = 'P00001'
  AND effective_from <= '2026-06-04' AND (effective_to > '2026-06-04' OR effective_to IS NULL)"""))
