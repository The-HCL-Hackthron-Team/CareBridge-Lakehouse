"""Member 2: Silver, CDC and SCD Type 2 on Delta tables, fed by Member 1 Bronze."""
import json
import sqlite3
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

HERE = Path(__file__).resolve().parents[1]
M1 = HERE.parent / "Member 1"
LAKE = HERE / "data"

KEYS = {"clinics": "clinic_id", "patients": "patient_id", "appointments": "appointment_id",
        "visits": "visit_id", "billing": "bill_id", "payments": "payment_id"}
ORDER = {"clinics": None, "patients": "updated_at", "appointments": "updated_at",
         "visits": "visit_datetime", "billing": "updated_at", "payments": "payment_datetime"}
TIMES = {"patients": ["registration_date", "updated_at"],
         "appointments": ["appointment_datetime", "updated_at"], "visits": ["visit_datetime"],
         "billing": ["bill_date", "updated_at"], "payments": ["payment_datetime"]}
MONEY = ["gross_amount", "discount_amount", "net_amount", "payment_amount"]
PARENT = {"visits": ("appointments", "appointment_id"), "billing": ("visits", "visit_id"),
          "payments": ("billing", "bill_id")}


def path(name):
    return str(LAKE / name)


def read(name, version=None):
    return DeltaTable(path(name), version=version).to_pandas()


def write(df, name, **options):
    write_deltalake(path(name), pa.Table.from_pandas(df, preserve_index=False),
                    mode="overwrite", schema_mode="overwrite", **options)


def bronze(source):
    db = M1 / "data" / "lake" / "bronze" / "ingestion_state.db"
    con = sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True)
    rows = con.execute(f"SELECT batch_id, source_file, record_json FROM bronze_{source} "
                       "ORDER BY record_id").fetchall()
    con.close()
    return pd.DataFrame([{**json.loads(r), "batch_id": b, "source_file": f} for b, f, r in rows])


def standardise(df, source):
    df = df.copy()
    for col in df.columns:
        df[col] = df[col].str.strip().replace("", None)
    for col in TIMES.get(source, []):
        df[col] = pd.to_datetime(df[col], format="%Y-%m-%d %H:%M:%S", errors="coerce")
    for col in MONEY:
        if col in df:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    if "appointment_status" in df:
        status = df["appointment_status"].str.upper().str.replace(r"[ -]", "_", regex=True)
        df["appointment_status"] = status.replace("DONE", "COMPLETED")
    return df


def rejection_reasons(df, source, silver):
    reason = pd.Series(None, index=df.index, dtype="object")

    def flag(mask, text):
        reason[mask & reason.isna()] = text

    flag(df[KEYS[source]].isna(), "null key")
    for col in TIMES.get(source, []):
        flag(df[col].isna(), f"bad timestamp {col}")
    for col in MONEY:
        if col in df:
            flag(df[col].isna() | (df[col] < 0), f"bad amount {col}")
    if source in ("appointments", "visits"):
        flag(~df["clinic_id"].isin(silver["clinics"]), "unknown clinic")
    if source in PARENT:
        parent, key = PARENT[source]
        flag(~df[key].isin(silver[parent]), f"missing parent {parent}")
    return reason


def upsert(df, name, key, order):
    if not DeltaTable.is_deltatable(path(name)):
        return write(df, name)
    merger = DeltaTable(path(name)).merge(
        pa.Table.from_pandas(df, preserve_index=False),
        predicate=f"t.{key} = s.{key}", source_alias="s", target_alias="t")
    if order:  # an older row never overwrites a newer one
        merger = merger.when_matched_update_all(predicate=f"s.{order} > t.{order}")
    merger.when_not_matched_insert_all().execute()


def build_silver():
    silver_keys, quarantine = {}, []
    for source, key in KEYS.items():  # parents come first
        data = bronze(source)
        for batch in sorted(data["batch_id"].unique()):
            part = data[data["batch_id"] == batch].dropna(axis=1, how="all")
            part = standardise(part, source)
            reason = rejection_reasons(part, source, silver_keys)
            bad = part[reason.notna()]
            quarantine += [{"source": source, "batch_id": batch, "source_file": f,
                            "record_key": k, "reason": r}
                           for f, k, r in zip(bad["source_file"], bad[key], reason[reason.notna()])]
            good = part[reason.isna()]
            if ORDER[source]:
                good = good.sort_values(ORDER[source], ascending=False, kind="stable")
            upsert(good.drop_duplicates(key), f"silver_{source}", key, ORDER[source])
        silver_keys[source] = set(read(f"silver_{source}")[key])
    write(pd.DataFrame(quarantine), "quarantine")


def cdc_events():
    text = (M1 / "data" / "lake" / "landing" / "cdc" / "cdc_changes.json").read_text()
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def build_history():
    patients = bronze("patients").sort_values("batch_id", kind="stable").drop_duplicates("patient_id")
    base = pd.DataFrame({"patient_id": patients["patient_id"], "operation": "INSERT", "seq": 0,
                         "event_ts": pd.to_datetime(patients["registration_date"]),
                         "city": patients["city"]})
    events = pd.DataFrame([{"patient_id": e["business_key"], "operation": e["operation"],
                            "seq": e["source_sequence"],
                            "event_ts": pd.Timestamp(e["event_timestamp"]),
                            "city": e["payload"].get("city")} for e in cdc_events()])
    history = pd.concat([base, events]).drop_duplicates(["patient_id", "seq"])
    history = history.sort_values(["patient_id", "seq"]).reset_index(drop=True)
    write(history, "cdc_history")

    # source_sequence decides the order, so a late older event stays historical
    dim = history.rename(columns={"event_ts": "effective_from"})
    dim["effective_to"] = dim.groupby("patient_id")["effective_from"].shift(-1)
    dim["current_flag"] = dim["effective_to"].isna()
    dim["is_deleted"] = dim["operation"] == "DELETE"  # soft delete
    write(dim[["patient_id", "city", "seq", "effective_from", "effective_to",
               "current_flag", "is_deleted"]], "dim_patient_scd2")


def as_of(patient_id, date):
    dim = read("dim_patient_scd2")
    when = pd.Timestamp(date)
    return dim[(dim["patient_id"] == patient_id) & (dim["effective_from"] <= when)
               & ((dim["effective_to"] > when) | dim["effective_to"].isna())]
