# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

TS = {"patients": ["registration_date", "updated_at"], "appointments": ["appointment_datetime", "updated_at"],
      "visits": ["visit_datetime"], "billing": ["bill_date", "updated_at"], "payments": ["payment_datetime"]}
MONEY = ["gross_amount", "discount_amount", "net_amount", "payment_amount"]

def standardise(df, s):
    for c in df.columns:
        if c not in ("ingested_at",):
            df = df.withColumn(c, F.trim(F.col(c)))
    for c in TS.get(s, []):
        df = df.withColumn(c, F.expr(f"try_cast({c} as timestamp)"))
    for c in MONEY:
        if c in df.columns:
            df = df.withColumn(c, F.expr(f"try_cast({c} as double)"))
    if "appointment_status" in df.columns:
        st = F.upper(F.regexp_replace("appointment_status", "[ -]", "_"))
        df = df.withColumn("appointment_status", F.when(st == "DONE", "COMPLETED").otherwise(st))
    return df

def reason(df, s):
    r = F.when(F.col(KEYS[s]).isNull(), "null key")
    for c in TS.get(s, []):
        r = r.when(F.col(c).isNull(), f"bad timestamp {c}")
    for c in MONEY:
        if c in df.columns:
            r = r.when(F.col(c).isNull() | (F.col(c) < 0), f"bad amount {c}")
    if s in ("appointments", "visits"):
        ids = [x[0] for x in table("silver_clinics").select("clinic_id").collect()]
        r = r.when(~F.col("clinic_id").isin(ids) | F.col("clinic_id").isNull(), "unknown clinic")
    parent = {"visits": ("appointments", "appointment_id"), "billing": ("visits", "visit_id"),
              "payments": ("billing", "bill_id")}.get(s)
    if parent:
        p, k = parent
        df = df.join(table(f"silver_{p}").select(k, F.lit(1).alias("_p")).distinct(), k, "left")
        r = r.when(F.col("_p").isNull(), f"missing parent {p}")
    return df.withColumn("reason", r).drop("_p")

quarantine = []
for s in ["clinics", "patients", "appointments", "visits", "billing", "payments"]:   # parents first
    batches = sorted(x[0] for x in table(f"bronze_{s}").select("batch_id").distinct().collect())
    for b in batches:
        df = reason(standardise(table(f"bronze_{s}").filter(F.col("batch_id") == b), s), s)
        bad = df.filter("reason IS NOT NULL")
        quarantine.append(bad.select(F.lit(s).alias("source"), "batch_id", "source_file",
                          F.col(KEYS[s]).alias("record_key"), "reason"))
        good = df.filter("reason IS NULL").drop("reason")
        order = F.col(ORDER[s]).desc() if ORDER[s] else F.col(KEYS[s])
        w = Window.partitionBy(KEYS[s]).orderBy(order)
        good = good.withColumn("_n", F.row_number().over(w)).filter("_n = 1").drop("_n")
        upsert(good, f"silver_{s}", KEYS[s], ORDER[s])
    print(s, table(f"silver_{s}").count())

q = quarantine[0]
for d in quarantine[1:]:
    q = q.unionByName(d)
save(q, "quarantine")       # rebuilt each run, so reruns never duplicate
display(table("quarantine").groupBy("source", "reason").count())

# COMMAND ----------

# Spark performance decision: broadcast the 10 row clinic table
table("silver_appointments").join(F.broadcast(table("silver_clinics")), "clinic_id").explain()
