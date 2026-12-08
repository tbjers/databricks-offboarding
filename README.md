# Databricks Offboarding Inventory

A Databricks notebook that inventories a workspace before migrating to a self-hosted Ubuntu server. For every job, all-purpose cluster and SQL warehouse it reports:

- **Cost**: DBUs and list-price cost over a lookback window, plus an estimated monthly cost
- **Ownership**: owner, run-as, creator and the users who use it
- **Code**: which notebooks, files, wheels and JARs it runs
- **Capabilities**: AI/ML libraries, GPU requirements, and actual CPU/RAM utilization
- **Lock-in**: Databricks-specific features and imports the code depends on, such as `dbutils`, `%run`, Auto Loader, DLT, `ai_query`, Feature Store, model serving and secret scopes

Results are written to Delta tables and an Excel workbook inside the workspace.

## Files

| File | Purpose |
|---|---|
| `databricks_offboarding_inventory.py` | The notebook (Databricks notebook source format) |
| `README.md` | This file |

## Requirements

- Unity Catalog enabled workspace (built for GCP; mostly cloud-agnostic)
- Workspace admin
- Read access to the system tables: `system.billing`, `system.lakeflow`, `system.compute`, `system.query`, `system.access`
- A small **dedicated (single-user)** cluster on DBR 14.3 LTS or newer
- An output catalog that only you can read (see below)

## Setup

### 1. Create an admin-only output catalog

The outputs contain billing data, audit-derived user activity, and every user's notebook paths, so do not write them to a broadly shared catalog such as `main`. The notebook refuses to run if anyone else has read or write grants on the target.

```sql
SHOW GRANTS ON METASTORE;                    -- need CREATE CATALOG (or ask a metastore admin)

CREATE CATALOG IF NOT EXISTS offboarding_admin
  COMMENT 'Databricks offboarding inventory - admin only';
-- If the metastore has no default storage:
-- CREATE CATALOG offboarding_admin MANAGED LOCATION 'gs://<bucket>/offboarding_admin';

SHOW GRANTS ON CATALOG offboarding_admin;    -- should return no rows
```

Optional but recommended: in Catalog Explorer, open `offboarding_admin` → **Workspaces** and bind the catalog to this workspace only.

### 2. Import the notebook

Workspace → Import → select `databricks_offboarding_inventory.py`. It opens as a notebook.

### 3. Configure

Edit the configuration cell:

| Setting | Default | Notes |
|---|---|---|
| `LOOKBACK_DAYS` | `90` | Window for cost, runs, utilization, query history and audit data |
| `OUTPUT_CATALOG` | `main` | **Change this** to your admin-only catalog |
| `OUTPUT_SCHEMA` | `offboarding` | Created by the notebook; must not already exist |
| `OUTPUT_VOLUME` | `exports` | Managed volume for the Excel file |
| `ALLOW_EXISTING_SCHEMA` | `False` | Set `True` only after checking the schema's grants |
| `ALLOWED_READERS` | `set()` | Account-level groups/users, other than you, allowed to have grants |
| `SCAN_WORKSPACE_ROOTS` | `["/"]` | Folders to walk for notebooks/files |
| `SCAN_LIBRARY_ARTIFACTS` | `True` | Download and inspect wheels/JARs attached to jobs and clusters |
| `ALLOWED_GCS_BUCKETS` | `[]` | GCS buckets that artifacts may be fetched from |
| `TARGET_CORES` / `TARGET_RAM_GB` | `16` / `64` | **Set to the real server specs**; used for flags |
| `TARGET_GPU_VRAM_GB` | `16` | RTX 5080 |

### 4. Run

Attach the dedicated cluster and choose **Run all**. Sections that fail, such as a system table you can't read, are logged to the `errors` output, and the run continues.

### 5. Get the results

- **Excel**: Catalog Explorer → `<catalog>` → `<schema>` → Volumes → `exports` → download `databricks_inventory_<timestamp>.xlsx`
- **Delta**: tables named `<catalog>.<schema>.offboard_*`, overwritten on each run, each with a `snapshot_ts` column

## Output sheets / tables

| Sheet | Contents |
|---|---|
| `README` | Run parameters and column definitions |
| `migration_summary` | One row per job, all-purpose cluster, warehouse, and deleted resource with spend. Includes cost, owner, compute, p95 cores/RAM used, lock-in level, AI/ML libs and flags. **Start here.** |
| `flags` | Each migration issue with severity: HIGH, MEDIUM, LOW or INFO |
| `cost_by_resource` | DBUs and list cost per resource |
| `cost_monthly` | Cost by month, product and SKU |
| `jobs`, `job_tasks`, `job_runs` | Job definitions, tasks, compute, libraries and run statistics |
| `git_sourced_code` | Job code that lives in external Git repos, and whether it was matched to a Git folder |
| `clusters`, `cluster_notebooks` | All-purpose clusters and the notebooks/users attached to them (from audit logs) |
| `warehouses`, `warehouse_users` | SQL warehouses and per-user query counts and hours |
| `libraries` | Every library attached to jobs and clusters |
| `code_scan` | Per notebook, file, wheel and JAR: lock-in features, imports, tables, storage paths, secret scopes and widgets |
| `errors` | Non-fatal errors |

### Lock-in levels

| Level | Meaning | Examples |
|---|---|---|
| `NONE` | Portable as-is | Plain Python or pandas |
| `LOW` | Minor changes | Implicit `spark` session, `%sql` cells, Delta maintenance commands, ML runtime libraries |
| `MEDIUM` | Moderate rework | `dbutils`, `%run`, `display()`, `/Volumes` or `dbfs:` paths, secret scopes, streaming |
| `HIGH` | Databricks-only feature that needs redesign | Auto Loader, DLT, `ai_query`, Feature Store, Vector Search, model serving, `TorchDistributor`, `databricks.*` imports |

## Security and privacy

- **No outbound data**: the notebook sends nothing outside the workspace. Its only internet access is the pinned `%pip install`. To avoid PyPI entirely, stage vetted wheels in a Volume and install with `--no-index --find-links`.
- **Code masking**: no source code is written to outputs. The code scan emits feature names, counts, line numbers and identifiers only: table names, `%run` targets, secret scope names (never values), widget names, pip package names and storage roots.
- **Credential redaction**: credentials in URLs (`user:token@`), token query parameters, and known token formats (GitHub, GitLab, Databricks PATs, Slack) are redacted from every output string.
- **Excel safety**: cells that start with `=`, `+`, `-` or `@` are forced to text, which prevents formula injection from job or cluster names.
- **Fail-closed checks**: the run stops if:
  - the SDK points to a different host or uses non-native auth
  - the output schema already exists
  - anyone other than you or `ALLOWED_READERS` has read/write grants on the catalog, schema or volume
  - the volume is not managed
- **Artifact fetching**: wheels/JARs are fetched only from `dbfs:/`, `/Volumes/`, `/Workspace/` or allowlisted GCS buckets. Size and zip-bomb limits apply, and files are deleted from the driver after scanning.

## Caveats

- **`list_cost` is DBUs × Databricks list price.** It excludes negotiated discounts and the GCP VM, disk and network charges that Google bills separately. For full cost, join your GCP billing export on the `ClusterId` / `JobId` labels.
- **Jobs on all-purpose clusters:** their cost is attributed to the cluster, not the job.
- **GPU memory use is not in system tables.** GPU nodes larger than 16 GB VRAM are flagged for manual verification, for example with `nvidia-smi` or `torch.cuda.max_memory_allocated()`.
- **p95 utilization** comes from `system.compute.node_timeline` and is a rough estimate: it sums per-node p95s across nodes. Serverless compute has no node-level data.
- **Git-sourced job code** is scanned only if a Git folder with the same remote exists in the workspace. The checked-out branch may differ from the one the job uses.
- **Untested against a live workspace:** the system-table queries, SDK calls and grant/volume checks have not been run against a real workspace yet. Check the `errors` sheet after the first run.

## License

[MIT No Attribution (MIT-0)](LICENSE)
