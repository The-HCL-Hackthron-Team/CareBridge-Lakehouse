"""Run: python -m member2.cli demo"""
import shutil
import sys

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from . import pipeline as p


def save(name, text):
    (p.HERE / "evidence" / f"{name}.txt").write_text(text + "\n", encoding="utf-8")
    print(f"--- {name}\n{text}")


def history(patient):
    dim = p.read("dim_patient_scd2")
    return dim[dim["patient_id"] == patient].sort_values("seq").to_string(index=False)


def state():
    dim = p.read("dim_patient_scd2")
    return len(dim), int(dim["current_flag"].sum()), dim["patient_id"].nunique()


def demo():
    shutil.rmtree(p.LAKE, ignore_errors=True)
    p.build_silver()
    save("silver_counts", "\n".join(f"{s:13}{len(p.read('silver_' + s))}" for s in p.KEYS))
    q = p.read("quarantine")
    save("quarantine", q[["source", "batch_id", "record_key", "reason"]].to_string(index=False))

    p.build_history()
    save("scd2_history", history("P00001"))
    save("point_in_time", p.as_of("P00001", "2026-06-04").to_string(index=False))
    save("soft_delete", history("P00200"))

    before, silver_before = state(), len(p.read("silver_billing"))
    p.build_silver()
    p.build_history()
    after = state()
    assert before == after and after[1] == after[2]
    save("drill2_duplicate_replay",
         f"first run  rows={before[0]} current={before[1]} billing={silver_before}\n"
         f"replay     rows={after[0]} current={after[1]} billing={len(p.read('silver_billing'))}")
    order = [e["source_sequence"] for e in p.cdc_events() if e["business_key"] == "P00001"]
    save("drill3_out_of_order", f"arrival order of source_sequence: {order}\n" + history("P00001"))
    extensions()


def extensions():
    demo_path = p.path("schema_demo")
    write_deltalake(demo_path, pa.table({"id": [1], "name": ["a"]}), mode="overwrite",
                    schema_mode="overwrite")
    try:
        write_deltalake(demo_path, pa.table({"id": ["x"], "name": ["b"]}), mode="append")
        refused = "NOT REFUSED"
    except Exception as error:
        refused = f"REFUSED: {error}"
    write_deltalake(demo_path, pa.table({"id": [2], "name": ["b"], "extra": ["new"]}),
                    mode="append", schema_mode="merge")
    save("schema_enforcement_evolution",
         refused + "\n" + p.read("schema_demo").sort_values("id").to_string(index=False))

    # time travel and change feed on a copy, so Silver stays clean
    bills = p.read("silver_billing")[["bill_id", "net_amount", "bill_status"]]
    p.write(bills, "cdf_demo", configuration={"delta.enableChangeDataFeed": "true"})
    table = DeltaTable(p.path("cdf_demo"))
    start = table.version()
    table.update(predicate="bill_id = 'B000001'", new_values={"bill_status": "CHECKED"})

    def status(version):
        frame = p.read("cdf_demo", version)
        return frame.loc[frame["bill_id"] == "B000001", "bill_status"].iloc[0]

    save("time_travel", f"version {start}: {status(start)}\n"
                        f"version {table.version()}: {status(table.version())}")
    changes = pa.table(table.load_cdf(starting_version=table.version()).read_all()).to_pandas()
    save("change_feed", changes[["bill_id", "bill_status", "_change_type"]].to_string(index=False))

    appts = p.read("silver_appointments")[["appointment_id", "clinic_id"]]
    for i in range(8):
        write_deltalake(p.path("optimise_demo"), pa.Table.from_pandas(appts.iloc[i::8], preserve_index=False),
                        mode="overwrite" if i == 0 else "append")
    table = DeltaTable(p.path("optimise_demo"))
    before = len(table.file_uris())
    table.optimize.z_order(["clinic_id"])
    save("optimise", f"data files before: {before}\ndata files after:  {len(table.file_uris())}")


if __name__ == "__main__":
    if sys.argv[1:] != ["demo"]:
        sys.exit("usage: python -m member2.cli demo")
    demo()
