# CareBridge — Member 2: Transformation, CDC and History

Covers Mission C, Mission D, drill 2, drill 3 and extensions B, C and D.

**Deployed:** nothing in Azure. **Simulated:** Databricks, using Python, pandas and real Delta tables through delta-rs on local disk.

## Run

Needs Python 3.10 or later. Run from the `Member 2` folder. It reads Member 1's Bronze data, so keep both folders side by side.

```powershell
pip install -r requirements.txt
python -m member2.cli demo
python -m unittest discover -s tests -v
```

## What is built

| Output in `data/` | Content |
|---|---|
| `silver_*` | Trimmed, typed, validated, one row per business key, merged batch by batch |
| `quarantine` | Rejected rows with source, batch, file, key and reason |
| `cdc_history` | One row per patient and source sequence |
| `dim_patient_scd2` | SCD Type 2 with effective_from, effective_to, current_flag and is_deleted |

The `_demo` folders are only for the extension evidence.

## Decisions

- Latest row wins by timestamp. An older row never overwrites a newer one.
- Deletes are soft deletes, so audit history and old reports still work.
- History is ordered by source_sequence, so late events stay historical.
- Performance: the local evidence is file compaction with Z-order, from 8 files to 1. The Databricks version also broadcasts the small clinic table.
- Tables are not partitioned because the data is small.

## Databricks version

The `databricks/` folder has the PySpark notebooks. They expect Bronze tables inside Databricks and have not been run there.

## Evidence

Real outputs are in `evidence/`. Take your own screenshots while running the commands.

## Viva

| Question | Answer |
|---|---|
| What is CDC? | Capturing inserts, updates and deletes from the source. |
| What is SCD Type 2? | A new row for each change, with effective dates and a current flag. |
| How are duplicates handled? | One row per business key, and one history row per key and sequence. |
| How is out-of-order data handled? | History sorts by source_sequence, not arrival time. |
| What does MERGE do? | Updates matched rows and inserts new ones in one atomic step. |
| What is time travel? | Reading an older table version. VACUUM removes old files. |
