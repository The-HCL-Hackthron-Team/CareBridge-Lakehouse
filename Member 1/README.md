# CareBridge — Member 1: Storage, Data, and Ingestion

This project is scoped to the Member 1 assignment in `Member1_Storage_Ingestion.pdf`:

- Lakehouse folder layout and immutable landing files
- Fixed-seed synthetic data for batches B001/B002 and CDC hand-off file
- Metadata-driven, restartable full and incremental ingestion into raw Bronze
- Run logs, watermarks, source checksums, and schema-drift detection
- ADF configuration/design, access-role matrix, and dev/test/prod deployment notes
- Failure drill 1 (failed batch does not advance its watermark) and drill 4 (renamed column is rejected)

**Azure Databricks and Azure Data Factory are not deployed here.** This is a runnable local Python/SQLite equivalent, and `config/adf_pipeline.json` is the ADF design record. No credentials, real patient data, or Azure resources are needed. The Silver and Gold folders are established as downstream zones; their transformation and analytics belong to other team members and are intentionally not implemented here.

## Run it (Windows PowerShell)

Requires Python 3.10+ and no third-party runtime dependencies.

```powershell
python -m carebridge.cli demo
python -m carebridge.cli status
python -m unittest discover -s tests -v
```

The demo generates the fixed-seed files and runs B001 as the initial load and B002 as the incremental load. The expected generated counts are:

| Batch | Clinics | Patients | Appointments | Visits | Billing | Payments |
|---|---:|---:|---:|---:|---:|---:|
| B001 | 10 | 4,040 | 15,703 | 12,405 | 7,001 | 6,275 |
| B002 | — | 50 | 320 | — | 100 | — |
| CDC hand-off | — | — | — | — | — | 223 events |

Individual commands:

```powershell
python -m carebridge.cli generate
python -m carebridge.cli ingest --date 2026-06-01 --batch B001
python -m carebridge.cli ingest --date 2026-06-02 --batch B002 --source billing
python -m carebridge.cli drill-watermark
python -m carebridge.cli drill-schema
```

Add `--root C:\path\to\project` before a command to use another project directory.

## Storage layout

`generate` creates source files under:

```text
data/lake/landing/source=<source>/ingest_date=<date>/batch_id=<batch>/<source>.csv
data/lake/landing/cdc/cdc_changes.json
```

`Lakehouse` also creates `data/lake/bronze`, `data/lake/silver`, and `data/lake/gold`. The local Bronze tables and ingestion metadata live in `data/lake/bronze/ingestion_state.db`. B001/B002 landing files are retained unchanged; table partitioning is deliberately not used for these small training datasets. The source/date/batch folder layout gives replay and lineage without creating many small table files.

Bronze rows are stored as JSON strings in source-specific `bronze_<source>` tables, with `batch_id`, `ingested_at`, and `source_file`. The payload remains untyped text so ingestion does not silently alter source values. SHA-256 checksums and retained-file status are stored in `file_manifest`.

## Ingestion contract

`config/sources.json` is the source metadata. It describes formats, load type, key, required columns, and watermark column; source file paths are resolved from the explicit date and batch parameters rather than hard-coded into the ingestion loop. `ingest_batch` iterates configured sources, skips missing batch files, and handles each configured source the same way.

- B001 is the initial load. B002 reads only rows whose configured watermark is greater than the last successful watermark for that source. Billing corrections use `updated_at`.
- Bronze rows, the successful `run_log` record, source manifest, and watermark update commit together in one SQLite transaction. A failed attempt cannot advance a watermark.
- A batch with a successful run is skipped on replay. Failed batches can be retried safely.
- Two bounded attempts are the default. Schema drift is not retried: missing configured columns are explicitly logged as failed and nothing is loaded.
- `run_log` records run ID, source, batch ID, start/end, status, rows read/written, attempt, SHA-256, source path, and error message. `watermarks` records only committed watermarks.
- Incremental filtering is strict `watermark_column > last_successful_watermark`, matching the assignment. Late billing corrections are included when their `updated_at` is later than the previous successful watermark.

Run the failure evidence drills:

```powershell
python -m carebridge.cli drill-watermark
python -m carebridge.cli drill-schema
```

The watermark drill injects two failures for B003, confirms no B003 watermark or Bronze rows were committed, then replays successfully. The schema drill renames `net_amount` to `net_amt` in B004 and confirms the required-column check rejects it before loading. The original generated inputs remain available in the Landing zone.

## Azure Data Factory design (simulated)

`config/adf_pipeline.json` captures the design to reproduce in Azure:

1. Use one ADLS Gen2 linked service authenticated with the Data Factory managed identity, not an account key.
2. Use `ds_config` for the metadata JSON and parameterized `ds_csv` with container/folder/file.
3. Configure `pl_ingest` parameters `ingest_date` and `batch_id`; Lookup all metadata rows, then ForEach.
4. Copy each source to its batch-specific Bronze destination. Set retry count 2 and retry interval 30 seconds.
5. Add success and failure logging with pipeline run ID, source, timestamps, status, row counts, and error.
6. The demo metadata lists patients, appointments, and billing for ADF; the local loop supports all six CSV sources.

In the ADF expression/config file, folders follow `source=<source>/ingest_date=<date>/batch_id=<batch>`. The pipeline is marked **Simulated**, not deployed.

## Access design

| Identity | Landing | Bronze | Silver | Gold |
|---|---|---|---|---|
| Ingestion: Data Factory managed identity | Write | Write | No access | No access |
| Transformation: Databricks identity | Read | Read | Write | Write |
| Analysts: Microsoft Entra ID group | No access | No access | No access | Read masked outputs only |

Use Azure RBAC for service-level access and ADLS ACLs for folder-level access. Store secrets in Key Vault and use managed identities; never commit keys, passwords, or tokens. Azure RBAC, ADLS ACLs, Key Vault, and the ADF pipeline are design-only in this local project.

## Deployment and evidence

For the assignment's Databricks Free Edition/Azure Databricks workflow, import the project files into one workspace and keep shared project objects under `workspace.carebridge`. Run config/setup before data generation and ingestion; the shared config is consumed by the package rather than run as a standalone notebook. The same generator seed produces the same synthetic batches in each workspace. For dev/test/prod promotion, keep database/root settings in environment-specific configuration and promote through a Databricks Git folder and pull request. Never commit secrets.

Capture screenshots for the assignment's evidence items: B001/B002 counts and landing folder tree; `run_log` and `watermarks`; the ADF pipeline canvas/Monitor tab if actually deployed; access role matrix; and watermark/schema-drift drills before/after. Label each resource **Deployed** or **Simulated** accurately.
