# Databricks notebook source
# Shared by all three members. Do not rename tables or paths.
from pyspark.sql import functions as F, Window

DB = "workspace.carebridge"
ROOT = "/Volumes/workspace/carebridge/lake"
LANDING = f"{ROOT}/landing"

KEYS = {"clinics": "clinic_id", "patients": "patient_id", "appointments": "appointment_id",
        "visits": "visit_id", "billing": "bill_id", "payments": "payment_id"}
# column that orders two versions of the same key; also the watermark column
ORDER = {"clinics": None, "patients": "updated_at", "appointments": "updated_at",
         "visits": "visit_datetime", "billing": "updated_at", "payments": "payment_datetime"}

def setup():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DB}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {DB}.lake")

def exists(t):
    return spark.catalog.tableExists(f"{DB}.{t}")

def table(t):
    return spark.table(f"{DB}.{t}")

def save(df, t, mode="overwrite"):
    w = df.write.format("delta").mode(mode)
    w = w.option("overwriteSchema" if mode == "overwrite" else "mergeSchema", "true")
    w.saveAsTable(f"{DB}.{t}")

def upsert(df, t, key, order_col):
    if not exists(t):
        return save(df, t)
    df.createOrReplaceTempView("updates")
    newer = f"AND s.{order_col} > t.{order_col}" if order_col else ""
    spark.sql(f"""MERGE INTO {DB}.{t} t USING updates s ON t.{key} = s.{key}
        WHEN MATCHED {newer} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
