
# Databricks notebook source
# MAGIC %run ./00_config

# COMMAND ----------

from datetime import datetime
from pyspark.sql import functions as F, Window

# STEP 1: GENERATE QUALITY SCORECARD

rows = []

for s, k in KEYS.items():
    bronze = table(f"bronze_{s}")
    q = table("quarantine").filter(F.col("source") == s)

    seen = None

    for b in sorted(
        x[0] for x in bronze.select("batch_id").distinct().collect()
    ):
        part = bronze.filter(F.col("batch_id") == b)

        total = part.count()
        rejected = q.filter(F.col("batch_id") == b).count()

        ok = (
            part.select(F.trim(k).alias(k))
            .join(
                q.filter(F.col("batch_id") == b)
                .select(F.col("record_key").alias(k)),
                k,
                "left_anti"
            )
            .filter(F.col(k).isNotNull())
        )

        accepted = ok.distinct().count()

        late = (
            0 if seen is None
            else ok.distinct().join(seen, k, "left_semi").count()
        )

        keys = ok.distinct()
        seen = keys if seen is None else seen.unionByName(keys).distinct()

        rows.append((
            s, b, total, accepted, rejected,
            total - accepted - rejected, late
        ))

score = spark.createDataFrame(
    rows,
    "source string, batch_id string, total int, accepted int, "
    "rejected int, duplicate int, late int"
)

save(score, "scorecard")
display(score)

# COMMAND ----------

# STEP 2: DUPLICATE VALIDATION AND COUNT RECONCILIATION

failures = []
checks = []

for s, k in KEYS.items():

    silver = table(f"silver_{s}")

    if silver.count() != silver.select(k).distinct().count():
        failures.append(f"duplicate keys in {s}")

    good = (
        table(f"bronze_{s}")
        .select(F.trim(k).alias(k))
        .distinct()
        .join(
            table("quarantine")
            .filter(F.col("source") == s)
            .select(F.col("record_key").alias(k)),
            k,
            "left_anti"
        )
        .filter(F.col(k).isNotNull())
        .count()
    )

    checks.append((
        f"count_{s}",
        float(good),
        float(silver.count())
    ))

# STEP 3: BILLING RECONCILIATION

w = Window.partitionBy("bill_id").orderBy(
    F.col("updated_at").desc()
)

src = (
    table("bronze_billing")
    .withColumn("_n", F.row_number().over(w))
    .filter("_n = 1")
    .join(
        table("quarantine")
        .filter("source = 'billing'")
        .select(F.col("record_key").alias("bill_id")),
        "bill_id",
        "left_anti"
    )
)

src_net = src.agg(
    F.sum(F.col("net_amount").cast("double"))
).first()[0]

silver_net = table("silver_billing").agg(
    F.sum("net_amount")
).first()[0]

checks.append((
    "billing_net",
    float(src_net or 0),
    float(silver_net or 0)
))

# STEP 4: NET AMOUNT VALIDATION

wrong = table("silver_billing").filter(
    "abs(gross_amount - discount_amount - net_amount) > 0.01"
).count()

if wrong:
    failures.append(
        f"{wrong} bills where net is not gross minus discount"
    )

# STEP 5: CREATE RECONCILIATION AND GATE LOG

for name, source_value, target_value in checks:
    if abs(source_value - target_value) > 0.01:
        failures.append(
            f"{name} mismatch {source_value} vs {target_value}"
        )

save(
    spark.createDataFrame(
        checks,
        "check string, source_value double, target_value double"
    ),
    "reconciliation"
)

status = "BLOCKED" if failures else "PASSED"

save(
    spark.createDataFrame(
        [(
            str(datetime.now()),
            status,
            "; ".join(failures)
        )],
        "run_at string, status string, detail string"
    ),
    "gate_log",
    "append"
)

display(table("reconciliation"))
display(table("gate_log"))

# COMMAND ----------

# STEP 6: BLOCK GOLD IF QUALITY CHECKS FAIL

if failures:
    raise Exception("GATE BLOCKED: " + "; ".join(failures))

# STEP 7: CREATE GOLD TABLES

a, v, b, p, c = (
    table(f"silver_{x}")
    for x in ["appointments", "visits", "billing", "payments", "clinics"]
)

save(
    a.join(c, "clinic_id")
    .groupBy(
        F.to_date("appointment_datetime").alias("day"),
        "clinic_id",
        "city",
        "booking_channel"
    )
    .count(),
    "gold_daily_appointments"
)

save(
    a.groupBy("clinic_id").agg(
        *[
            F.round(
                F.avg((F.col("appointment_status") == s).cast("int")) * 100,
                2
            ).alias(n)
            for s, n in [
                ("COMPLETED", "completion_pct"),
                ("CANCELLED", "cancel_pct"),
                ("NO_SHOW", "noshow_pct")
            ]
        ]
    ),
    "gold_appointment_rates"
)

bv = b.join(
    v.select("visit_id", "clinic_id", "patient_id"),
    "visit_id"
)

save(
    bv.groupBy(
        "clinic_id",
        F.date_format("bill_date", "yyyy-MM").alias("month")
    ).agg(
        F.sum("gross_amount").alias("gross"),
        F.sum("discount_amount").alias("discount"),
        F.sum("net_amount").alias("net"),
        F.max("batch_id").alias("last_batch")
    ),
    "gold_monthly_revenue"
)

paid = (
    p.filter("upper(payment_status) = 'SUCCESS'")
    .groupBy("bill_id")
    .agg(F.sum("payment_amount").alias("paid"))
)

save(
    b.join(paid, "bill_id", "left")
    .fillna(0, ["paid"])
    .select(
        "bill_id",
        "net_amount",
        "paid",
        F.when(F.col("paid") == 0, "UNPAID")
        .when(F.col("paid") < F.col("net_amount"), "PARTIAL")
        .when(F.col("paid") > F.col("net_amount"), "OVERPAID")
        .otherwise("PAID").alias("pay_state"),
        "bill_status",
        "batch_id"
    ),
    "gold_bill_reconciliation"
)

save(
    v.groupBy("patient_id")
    .count()
    .withColumnRenamed("count", "visit_count"),
    "gold_visit_frequency"
)

ops = (
    a.groupBy("clinic_id")
    .agg(F.count("*").alias("appointments"))
    .join(
        v.groupBy("clinic_id")
        .agg(F.count("*").alias("visits")),
        "clinic_id",
        "left"
    )
    .join(
        bv.groupBy("clinic_id")
        .agg(F.sum("net_amount").alias("net_revenue")),
        "clinic_id",
        "left"
    )
)

save(ops, "gold_clinic_scorecard")

save(
    table("silver_patients")
    .select(
        F.sha2("patient_id", 256).alias("patient_hash"),
        F.lit("MASKED").alias("full_name"),
        F.year("registration_date").alias("registration_year"),
        "city"
    ),
    "gold_patient_masked"
)

print("GOLD PUBLISHED")
