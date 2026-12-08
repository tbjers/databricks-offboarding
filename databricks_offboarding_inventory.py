# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks offboarding inventory
# MAGIC
# MAGIC Builds a cost + ownership + code-dependency inventory of this workspace to plan a move to a
# MAGIC single on-prem Ubuntu box (1x RTX 5080, 16 GB VRAM).
# MAGIC
# MAGIC **Run on:** a small *dedicated / single-user* UC cluster (DBR 14.3 LTS+). You must be a workspace admin
# MAGIC and able to read `system.billing`, `system.lakeflow`, `system.compute`, `system.query`, `system.access`.
# MAGIC Every system-table section is optional; failures are logged to the `errors` sheet and the run continues.
# MAGIC
# MAGIC **Outputs**
# MAGIC * Delta tables `<OUTPUT_CATALOG>.<OUTPUT_SCHEMA>.offboard_*` (overwritten each run)
# MAGIC * `/Volumes/<OUTPUT_CATALOG>/<OUTPUT_SCHEMA>/<OUTPUT_VOLUME>/databricks_inventory_<ts>.xlsx`
# MAGIC
# MAGIC **Masking:** no source code is written to the outputs. The code scan emits feature names, counts, line
# MAGIC numbers and identifiers only (table names, `%run` targets, secret *scope* names, widget names, pip packages,
# MAGIC storage roots).
# MAGIC
# MAGIC **Supply chain:** the `%pip` cell is the only internet access. Versions are pinned; to avoid PyPI entirely, put vetted
# MAGIC wheels in a Volume and use `%pip install --no-index --find-links /Volumes/<cat>/<schema>/<vol>/wheels openpyxl==3.1.5 databricks-sdk==0.173.0`.
# MAGIC
# MAGIC **Cost caveat:** `list_cost` is DBUs × Databricks *list* price. It excludes negotiated discounts and the GCP
# MAGIC VM/disk/network bill, which Google charges separately (join your GCP billing export on the
# MAGIC `ClusterId`/`JobId` labels if you need that).

# COMMAND ----------

# MAGIC %pip install -q --only-binary=:all: openpyxl==3.1.5 databricks-sdk==0.173.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# ---------------------------------------------------------------- configuration
LOOKBACK_DAYS = 90

OUTPUT_CATALOG = "main"          # must exist and you need CREATE SCHEMA / CREATE VOLUME on it
OUTPUT_SCHEMA = "offboarding"
OUTPUT_VOLUME = "exports"
TABLE_PREFIX = "offboard_"
# The output schema must be NEW (or explicitly allowed) and readable only by these principals.
# Results include billing, audit-derived user activity and every user's notebook paths.
ALLOW_EXISTING_SCHEMA = False
ALLOWED_READERS = set()           # account-level groups/users besides yourself allowed to hold grants on the catalog/schema
WRITE_DELTA = True
WRITE_EXCEL = True

# Code scan
SCAN_WORKSPACE_ROOTS = ["/"]      # full walk; code referenced by jobs is scanned regardless
EXCLUDE_SEGMENTS = {".Trash", "__pycache__", ".ipynb_checkpoints", "node_modules", ".git", ".venv"}
SCAN_FILE_EXTS = {".py", ".sql", ".scala", ".r", ".ipynb"}
MAX_FILES_TO_SCAN = 20000
MAX_FILE_BYTES = 8 * 1024 * 1024
SCAN_LIBRARY_ARTIFACTS = True     # download wheels/JARs referenced by jobs & clusters and inspect them
API_WORKERS = 8
# Artifacts referenced by job/cluster configs are only fetched from these locations (no attacker-chosen URIs).
ARTIFACT_ALLOWED_PREFIXES = ("dbfs:/", "/Volumes/", "/Workspace/")
ALLOWED_GCS_BUCKETS = []          # e.g. ["my-company-artifacts"] to also allow gs://my-company-artifacts/...
MAX_ARTIFACT_BYTES = 200 * 1024 * 1024
MAX_UNZIPPED_BYTES = 1024 * 1024 * 1024

# Target server, used only for flagging. Adjust CPU/RAM to the real box.
TARGET_CORES = 16
TARGET_RAM_GB = 64
TARGET_GPU_VRAM_GB = 16           # RTX 5080

# COMMAND ----------

import base64, collections, datetime as dt, hashlib, io, json, math, os, re, shutil, sys, tempfile, zipfile
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ExportFormat

for _ident in (OUTPUT_CATALOG, OUTPUT_SCHEMA, OUTPUT_VOLUME, TABLE_PREFIX):
    assert re.fullmatch(r"\w+", _ident), f"invalid identifier: {_ident!r}"

w = WorkspaceClient()
# Refuse to run if the SDK was redirected (env vars / ~/.databrickscfg) to another host or auth method.
_ws_url = spark.conf.get("spark.databricks.workspaceUrl")
assert w.config.auth_type == "runtime", f"unexpected SDK auth_type {w.config.auth_type!r}; unset DATABRICKS_* env vars"
assert w.config.host.rstrip("/").endswith(_ws_url), f"SDK host {w.config.host} != this workspace {_ws_url}"

ME = spark.sql("SELECT current_user()").first()[0]
_schema_exists = spark.sql(f"SHOW SCHEMAS IN `{OUTPUT_CATALOG}` LIKE '{OUTPUT_SCHEMA}'").count() > 0
assert ALLOW_EXISTING_SCHEMA or not _schema_exists, (
    f"{OUTPUT_CATALOG}.{OUTPUT_SCHEMA} already exists; pick a new schema or set ALLOW_EXISTING_SCHEMA=True after checking its grants")


READ_PRIVS = {"SELECT", "READ_VOLUME", "READ VOLUME", "ALL_PRIVILEGES", "ALL PRIVILEGES", "MANAGE",
              "MODIFY", "WRITE_VOLUME", "WRITE VOLUME"}


def check_grants(securable):
    """Fail closed if anyone other than me / ALLOWED_READERS holds privileges that would let them read outputs."""
    bad = []
    for row in spark.sql(f"SHOW GRANTS ON {securable}").collect():
        g = {k.lower(): v for k, v in row.asDict().items()}
        who, priv = g.get("principal"), str(g.get("actiontype", "")).upper()
        if priv in READ_PRIVS and who != ME and who not in ALLOWED_READERS:
            bad.append(f"{who}:{priv}")
    assert not bad, f"{securable} has grants for other principals ({', '.join(sorted(set(bad))[:20])}). " \
                    f"Use an admin-only catalog or add them to ALLOWED_READERS."


check_grants(f"CATALOG `{OUTPUT_CATALOG}`")
if _schema_exists:
    check_grants(f"SCHEMA `{OUTPUT_CATALOG}`.`{OUTPUT_SCHEMA}`")
WORKSPACE_ID = str(w.get_workspace_id())
SNAPSHOT_TS = dt.datetime.now(dt.timezone.utc).replace(microsecond=0, tzinfo=None)
ERRORS = []
SQL_ARGS = {"ws": WORKSPACE_ID, "days": LOOKBACK_DAYS}
MONTH_FACTOR = 30.44 / LOOKBACK_DAYS


def ev(x):
    """Enum -> value."""
    return getattr(x, "value", x)


_REDACT = [
    (re.compile(r"(\b[A-Za-z][\w+.-]*://)[^/@\s'\"]+@"), r"\1***@"),                       # user:token@host
    (re.compile(r"([?&](?:token|access_token|api_key|key|sig|signature|password|pwd|secret|sv|se|sp)=)[^&\s'\"]+", re.I), r"\1***"),
    (re.compile(r"\b(?:ghp|gho|ghs|ghu|github_pat|glpat|dapi|xox[bpas])[-_]?[A-Za-z0-9_\-]{10,}"), "***"),
]


def redact(s):
    for rx, sub in _REDACT:
        s = rx.sub(sub, s)
    return s


def note_error(stage, ident, exc):
    ERRORS.append({"stage": stage, "id": redact(str(ident))[:300], "error": redact(f"{type(exc).__name__}: {exc}")[:800]})


def try_sql(stage, query):
    try:
        return spark.sql(query, args=SQL_ARGS).toPandas()
    except Exception as e:
        note_error(stage, "sql", e)
        return pd.DataFrame()


def pmap(fn, items, workers=API_WORKERS):
    items = list(items)
    if not items:
        return []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        return list(ex.map(fn, items))


def from_ms(ms):
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).replace(tzinfo=None)


def norm_ws_path(p):
    if p and p.startswith("/Workspace/"):
        return p[len("/Workspace"):]
    return p


def is_ws_path(p):
    return bool(p) and p.startswith("/") and not p.startswith(("/Volumes/", "/dbfs/"))


print(f"workspace_id={WORKSPACE_ID} snapshot={SNAPSHOT_TS} lookback={LOOKBACK_DAYS}d")

# COMMAND ----------

# MAGIC %md ## 1. Cost and usage from system tables

# COMMAND ----------

def _fields(table, col):
    try:
        return set(spark.table(table).schema[col].dataType.fieldNames())
    except Exception as e:
        note_error("schema", f"{table}.{col}", e)
        return set()


UM = _fields("system.billing.usage", "usage_metadata")
IM = _fields("system.billing.usage", "identity_metadata")
PF = _fields("system.billing.usage", "product_features")
PR = _fields("system.billing.list_prices", "pricing")


def _f(struct, fields, name, cast="STRING"):
    return f"{struct}.{name}" if name in fields else f"CAST(NULL AS {cast})"


PRICE_EXPR = ("coalesce(p.pricing.effective_list.default, p.pricing.default)"
              if "effective_list" in PR else "p.pricing.default")

USAGE_CTE = f"""
WITH u AS (
  SELECT
    usage_date, sku_name, cloud, usage_unit, usage_quantity, usage_end_time, billing_origin_product,
    {_f('usage_metadata', UM, 'job_id')}          AS job_id,
    {_f('usage_metadata', UM, 'warehouse_id')}    AS warehouse_id,
    {_f('usage_metadata', UM, 'dlt_pipeline_id')} AS pipeline_id,
    {_f('usage_metadata', UM, 'cluster_id')}      AS cluster_id,
    {_f('usage_metadata', UM, 'notebook_id')}     AS notebook_id,
    {_f('usage_metadata', UM, 'endpoint_name')}   AS endpoint_name,
    {_f('usage_metadata', UM, 'job_name')}        AS job_name,
    {_f('usage_metadata', UM, 'notebook_path')}   AS notebook_path,
    {_f('usage_metadata', UM, 'node_type')}       AS node_type,
    {_f('identity_metadata', IM, 'run_as')}       AS run_as,
    {_f('identity_metadata', IM, 'owned_by')}     AS owned_by,
    {_f('product_features', PF, 'is_serverless', 'BOOLEAN')} AS is_serverless,
    {_f('product_features', PF, 'is_photon', 'BOOLEAN')}     AS is_photon
  FROM system.billing.usage
  WHERE workspace_id = :ws AND usage_date >= date_sub(current_date(), :days)
),
t AS (
  SELECT *,
    CASE
      WHEN job_id IS NOT NULL THEN 'JOB'
      WHEN warehouse_id IS NOT NULL THEN 'SQL_WAREHOUSE'
      WHEN pipeline_id IS NOT NULL THEN 'PIPELINE'
      WHEN cluster_id IS NOT NULL THEN 'CLUSTER'
      WHEN notebook_id IS NOT NULL THEN 'SERVERLESS_NOTEBOOK'
      WHEN endpoint_name IS NOT NULL THEN 'SERVING_ENDPOINT'
      ELSE coalesce(billing_origin_product, 'OTHER')
    END AS resource_type,
    coalesce(job_id, warehouse_id, pipeline_id, cluster_id, notebook_id, endpoint_name, 'unattributed') AS resource_id
  FROM u
),
priced AS (
  SELECT t.*, t.usage_quantity * {PRICE_EXPR} AS list_cost, p.currency_code
  FROM t LEFT JOIN system.billing.list_prices p
    ON t.sku_name = p.sku_name AND t.cloud = p.cloud AND t.usage_unit = p.usage_unit
   AND t.usage_end_time >= p.price_start_time
   AND (p.price_end_time IS NULL OR t.usage_end_time < p.price_end_time)
)
"""

cost_df = try_sql("cost_by_resource", USAGE_CTE + """
SELECT resource_type, resource_id,
  round(sum(CASE WHEN usage_unit = 'DBU' THEN usage_quantity END), 2) AS dbus,
  round(sum(list_cost), 2) AS list_cost,
  first(currency_code, true) AS currency,
  min(usage_date) AS first_usage, max(usage_date) AS last_usage,
  count(DISTINCT usage_date) AS active_days,
  concat_ws(', ', collect_set(sku_name)) AS skus,
  concat_ws(', ', collect_set(run_as)) AS billed_run_as,
  concat_ws(', ', collect_set(owned_by)) AS billed_owned_by,
  max(job_name) AS billed_job_name,
  max(notebook_path) AS billed_notebook_path,
  concat_ws(', ', collect_set(node_type)) AS billed_node_types,
  coalesce(max(CAST(is_serverless AS INT)), 0) = 1 AS any_serverless,
  coalesce(max(CAST(is_photon AS INT)), 0) = 1 AS any_photon
FROM priced GROUP BY resource_type, resource_id
ORDER BY list_cost DESC NULLS LAST
""")
if not cost_df.empty:
    cost_df["est_monthly_cost"] = (cost_df["list_cost"].fillna(0) * MONTH_FACTOR).round(2)

cost_monthly_df = try_sql("cost_monthly", USAGE_CTE + """
SELECT date_trunc('MONTH', usage_date) AS month, resource_type, billing_origin_product, sku_name,
  round(sum(CASE WHEN usage_unit = 'DBU' THEN usage_quantity END), 2) AS dbus,
  round(sum(list_cost), 2) AS list_cost
FROM priced GROUP BY ALL ORDER BY month, list_cost DESC
""")

job_runs_df = try_sql("job_runs", """
WITH r AS (
  SELECT job_id, run_id, min(period_start_time) AS s, max(period_end_time) AS e,
         max_by(result_state, period_end_time) AS rs
  FROM system.lakeflow.job_run_timeline
  WHERE workspace_id = :ws AND period_start_time >= date_sub(current_date(), :days)
  GROUP BY job_id, run_id)
SELECT job_id, count(*) AS runs,
  sum(CASE WHEN rs = 'SUCCEEDED' THEN 1 ELSE 0 END) AS runs_succeeded,
  round(avg((unix_timestamp(e) - unix_timestamp(s)) / 60.0), 1) AS avg_run_minutes,
  round(max((unix_timestamp(e) - unix_timestamp(s)) / 60.0), 1) AS max_run_minutes,
  max(s) AS last_run_start
FROM r GROUP BY job_id
""")

job_history_df = try_sql("job_history", """
SELECT job_id, max_by(name, change_time) AS name, max_by(delete_time, change_time) AS delete_time,
       max_by(run_as, change_time) AS run_as, max_by(creator_id, change_time) AS creator_id
FROM system.lakeflow.jobs WHERE workspace_id = :ws GROUP BY job_id
""")

cluster_history_df = try_sql("cluster_history", """
SELECT cluster_id, max_by(cluster_name, change_time) AS cluster_name, max_by(owned_by, change_time) AS owned_by,
       max_by(cluster_source, change_time) AS cluster_source, max_by(driver_node_type, change_time) AS driver_node_type,
       max_by(worker_node_type, change_time) AS worker_node_type, max_by(worker_count, change_time) AS worker_count,
       max_by(max_autoscale_workers, change_time) AS max_autoscale_workers,
       max_by(dbr_version, change_time) AS dbr_version, max_by(delete_time, change_time) AS delete_time
FROM system.compute.clusters WHERE workspace_id = :ws GROUP BY cluster_id
""")

# Real utilization (per cluster/node type); rolled up later. GPU utilization is not in system tables.
util_df = try_sql("node_utilization", """
SELECT cluster_id, node_type, driver,
  count(DISTINCT instance_id) AS instances_seen,
  round(avg(cpu_user_percent + cpu_system_percent), 1) AS avg_cpu_pct,
  round(percentile_approx(cpu_user_percent + cpu_system_percent, 0.95), 1) AS p95_cpu_pct,
  round(avg(mem_used_percent), 1) AS avg_mem_pct,
  round(percentile_approx(mem_used_percent, 0.95), 1) AS p95_mem_pct,
  round(count(*) / 60.0, 1) AS node_hours
FROM system.compute.node_timeline
WHERE workspace_id = :ws AND start_time >= date_sub(current_date(), :days)
GROUP BY cluster_id, node_type, driver
""")

job_compute_df = try_sql("job_compute_ids", """
SELECT DISTINCT job_id, explode(compute_ids) AS cluster_id
FROM system.lakeflow.job_task_run_timeline
WHERE workspace_id = :ws AND period_start_time >= date_sub(current_date(), :days)
""")

warehouse_users_df = try_sql("warehouse_users", """
SELECT compute.warehouse_id AS warehouse_id, executed_by, count(*) AS queries,
  round(sum(total_duration_ms) / 3600000.0, 2) AS total_hours, max(start_time) AS last_query,
  concat_ws(', ', collect_set(client_application)) AS clients
FROM system.query.history
WHERE workspace_id = :ws AND start_time >= date_sub(current_date(), :days) AND compute.warehouse_id IS NOT NULL
GROUP BY ALL ORDER BY queries DESC
""")

cluster_notebooks_df = try_sql("cluster_notebooks", """
SELECT request_params['clusterId'] AS cluster_id,
       coalesce(request_params['path'], request_params['notebookId']) AS notebook,
       user_identity.email AS user, count(*) AS attaches, max(event_time) AS last_attach
FROM system.access.audit
WHERE workspace_id = :ws AND service_name = 'notebook' AND action_name = 'attachNotebook'
  AND event_date >= date_sub(current_date(), :days)
GROUP BY ALL ORDER BY attaches DESC
""")

print(f"cost rows={len(cost_df)} errors so far={len(ERRORS)}")

# COMMAND ----------

# MAGIC %md ## 2. Compute helpers (node types, GPUs)

# COMMAND ----------

NODE_TYPES = {}
try:
    for nt in w.clusters.list_node_types().node_types or []:
        NODE_TYPES[nt.node_type_id] = {"cores": nt.num_cores or 0,
                                       "mem_gb": round((nt.memory_mb or 0) / 1024, 1),
                                       "gpus": nt.num_gpus or 0}
except Exception as e:
    note_error("node_types", "", e)

# GCP GPU families -> (model, VRAM GB per GPU). Order matters (most specific first).
GCP_GPU_FAMILIES = [("a3-", "H100", 80), ("a2-ultragpu", "A100 80GB", 80), ("a2-", "A100 40GB", 40),
                    ("g2-", "L4", 24), ("n1-", "T4/V100 (check)", 16)]


def gpu_info(node, gpus):
    if not gpus:
        return None, None
    for prefix, model, vram in GCP_GPU_FAMILIES:
        if (node or "").startswith(prefix):
            return model, vram
    return "unknown GPU", None


def describe_compute(spec):
    """Works for ClusterSpec and ClusterDetails."""
    if spec is None:
        return {}
    node = spec.node_type_id
    drv = spec.driver_node_type_id or node
    a = spec.autoscale
    wmin = a.min_workers if a else (spec.num_workers or 0)
    wmax = a.max_workers if a else (spec.num_workers or 0)
    nt, dn = NODE_TYPES.get(node, {}), NODE_TYPES.get(drv, {})
    conf = spec.spark_conf or {}
    sv = spec.spark_version or ""
    gpus = max(nt.get("gpus", 0), dn.get("gpus", 0))
    model, vram = gpu_info(node if nt.get("gpus") else drv, gpus)
    return {
        "node_type": node, "driver_node_type": drv,
        "workers_min": wmin, "workers_max": wmax,
        "single_node": bool(spec.is_single_node) or conf.get("spark.databricks.cluster.profile") == "singleNode" or wmax == 0,
        "cores_total": (dn.get("cores") or 0) + wmax * (nt.get("cores") or 0),
        "ram_gb_total": round((dn.get("mem_gb") or 0) + wmax * (nt.get("mem_gb") or 0), 1),
        "gpus_per_node": gpus, "gpu_model": model, "gpu_vram_gb_each": vram,
        "gpu_nodes": (wmax + 1) if nt.get("gpus") else (1 if gpus else 0),
        "spark_version": sv,
        "ml_runtime": "-ml-" in sv or bool(spec.use_ml_runtime),
        "gpu_runtime": "gpu" in sv,
        "photon": "photon" in sv or ev(spec.runtime_engine) == "PHOTON",
        "access_mode": ev(spec.data_security_mode),
        "instance_pool": spec.instance_pool_id,
        "init_scripts": len(spec.init_scripts or []),
        "docker_image": bool(spec.docker_image),
    }


def compute_str(c):
    if not c:
        return ""
    if c.get("serverless"):
        return "serverless"
    s = f"{c.get('node_type')} x{c.get('workers_min')}-{c.get('workers_max')} ({c.get('cores_total')}c/{c.get('ram_gb_total')}GB)"
    if c.get("gpus_per_node"):
        s += f" GPU {c.get('gpus_per_node')}x{c.get('gpu_model')}"
    return s


def lib_entry(lib):
    if lib.whl: return ("whl", lib.whl)
    if lib.jar: return ("jar", lib.jar)
    if lib.egg: return ("egg", lib.egg)
    if lib.requirements: return ("requirements", lib.requirements)
    if lib.pypi: return ("pypi", lib.pypi.package)
    if lib.maven: return ("maven", lib.maven.coordinates)
    if lib.cran: return ("cran", lib.cran.package)
    return ("other", str(lib))


def get_acl(obj_type, obj_id):
    try:
        p = w.permissions.get(obj_type, str(obj_id))
    except Exception as e:
        note_error(f"perms:{obj_type}", obj_id, e)
        return {"owners": [], "managers": []}
    owners, managers = [], []
    for a in p.access_control_list or []:
        who = a.user_name or a.service_principal_name or (f"group:{a.group_name}" if a.group_name else None)
        levels = {ev(x.permission_level) for x in (a.all_permissions or [])}
        if "IS_OWNER" in levels:
            owners.append(who)
        elif "CAN_MANAGE" in levels:
            managers.append(who)
    return {"owners": owners, "managers": managers}

# COMMAND ----------

# MAGIC %md ## 3. Inventory: jobs, clusters, warehouses

# COMMAND ----------

LIB_ROWS = []                                   # libraries attached to jobs/clusters
WS_CODE_REFS = collections.defaultdict(set)     # workspace path -> {"job:123", ...}
EXT_CODE_REFS = collections.defaultdict(set)    # dbfs:/gs:/Volumes python files -> refs
GIT_CODE_REFS = []                              # code that lives in an external Git repo
ARTIFACT_REFS = collections.defaultdict(set)    # whl/jar uri -> refs
JOB_CODE = collections.defaultdict(list)        # job_id -> [("ws"|"ext"|"git"|"artifact", key)]

try:
    REPOS = [{"path": r.path, "url": (r.url or ""), "branch": r.branch} for r in w.repos.list()]
except Exception as e:
    note_error("repos", "", e)
    REPOS = []


def _norm_url(u):
    u = (u or "").lower().rstrip("/")
    return u[:-4] if u.endswith(".git") else u


def iter_tasks(tasks):
    for t in tasks or []:
        yield t
        if t.for_each_task and t.for_each_task.task:
            yield from iter_tasks([t.for_each_task.task])


def task_entry(t, s):
    kind, entry, source = "other", None, None
    if t.notebook_task:
        kind, entry, source = "notebook", t.notebook_task.notebook_path, ev(t.notebook_task.source)
    elif t.spark_python_task:
        kind, entry, source = "python_file", t.spark_python_task.python_file, ev(t.spark_python_task.source)
    elif t.python_wheel_task:
        kind, entry = "python_wheel", f"{t.python_wheel_task.package_name}:{t.python_wheel_task.entry_point}"
    elif t.spark_jar_task:
        kind, entry = "jar", t.spark_jar_task.main_class_name
    elif t.spark_submit_task:
        params = t.spark_submit_task.parameters or []
        kind, entry = "spark_submit", next((p for p in params if p.endswith((".py", ".jar"))), "")
    elif t.sql_task:
        st = t.sql_task
        if st.file:
            kind, entry, source = "sql_file", st.file.path, ev(st.file.source)
        elif st.query:
            kind, entry = "sql_saved_query", st.query.query_id
        elif st.dashboard:
            kind, entry = "sql_dashboard", st.dashboard.dashboard_id
        elif st.alert:
            kind, entry = "sql_alert", st.alert.alert_id
    elif t.dbt_task:
        kind, entry, source = "dbt", t.dbt_task.project_directory or "(root)", ev(t.dbt_task.source)
    elif t.pipeline_task:
        kind, entry = "dlt_pipeline", t.pipeline_task.pipeline_id
    elif t.run_job_task:
        kind, entry = "run_job", str(t.run_job_task.job_id)
    elif t.condition_task:
        kind = "condition"
    elif t.for_each_task:
        kind = "for_each"
    if source is None and s.git_source and kind in ("notebook", "python_file", "sql_file", "dbt"):
        source = "GIT"
    return kind, entry, source


jobs_rows, task_rows = [], []
try:
    all_jobs = list(w.jobs.list(expand_tasks=True))
except Exception as e:
    note_error("jobs.list", "", e)
    all_jobs = []

# jobs.list truncates at 100 tasks; refetch those
for i, j in enumerate(all_jobs):
    if j.has_more:
        try:
            all_jobs[i] = w.jobs.get(j.job_id)
        except Exception as e:
            note_error("jobs.get", j.job_id, e)

job_acls = dict(zip([j.job_id for j in all_jobs], pmap(lambda j: get_acl("jobs", j.job_id), all_jobs)))

for j in all_jobs:
    s = j.settings
    jid = str(j.job_id)
    ref = f"job:{jid}"
    job_clusters = {jc.job_cluster_key: jc.new_cluster for jc in (s.job_clusters or [])}
    envs = {e.environment_key: e.spec for e in (s.environments or [])}
    run_as = (s.run_as.user_name or s.run_as.service_principal_name) if s.run_as else None
    git = s.git_source
    computes, kinds, entries = [], set(), []

    for t in iter_tasks(s.tasks):
        kind, entry, source = task_entry(t, s)
        kinds.add(kind)
        if t.existing_cluster_id:
            ckind, cref, comp = "all_purpose", t.existing_cluster_id, {}
        elif t.job_cluster_key:
            ckind, cref, comp = "job_cluster", t.job_cluster_key, describe_compute(job_clusters.get(t.job_cluster_key))
        elif t.new_cluster:
            ckind, cref, comp = "job_cluster", "new_cluster", describe_compute(t.new_cluster)
        elif t.sql_task:
            ckind, cref, comp = "sql_warehouse", t.sql_task.warehouse_id, {}
        elif t.dbt_task and t.dbt_task.warehouse_id:
            ckind, cref, comp = "sql_warehouse", t.dbt_task.warehouse_id, {}
        elif kind in ("dlt_pipeline", "run_job", "condition", "for_each"):
            ckind, cref, comp = "", "", {}
        else:
            ckind, cref, comp = "serverless", t.environment_key or "", {"serverless": True}
        if comp:
            computes.append(comp)

        libs = [lib_entry(l) for l in (t.libraries or [])]
        if t.environment_key and envs.get(t.environment_key):
            libs += [("env_dep", d) for d in (envs[t.environment_key].dependencies or [])]
        for ltype, lval in libs:
            LIB_ROWS.append({"owner_type": "JOB", "owner_id": jid, "owner_name": s.name, "task_key": t.task_key,
                             "lib_type": ltype, "library": lval})
            if ltype in ("whl", "jar", "egg"):
                ARTIFACT_REFS[lval].add(ref)
                JOB_CODE[jid].append(("artifact", lval))

        if entry and kind in ("notebook", "python_file", "sql_file", "dbt"):
            if source == "GIT":
                GIT_CODE_REFS.append({"job_id": jid, "task_key": t.task_key, "path": entry,
                                      "git_url": git.git_url if git else None,
                                      "git_ref": (git.git_branch or git.git_tag or git.git_commit) if git else None})
                JOB_CODE[jid].append(("git", (git.git_url if git else "", entry)))
            elif kind != "dbt" and is_ws_path(entry):
                WS_CODE_REFS[norm_ws_path(entry)].add(ref)
                JOB_CODE[jid].append(("ws", norm_ws_path(entry)))
            elif kind != "dbt":
                EXT_CODE_REFS[entry].add(ref)
                JOB_CODE[jid].append(("ext", entry))
        if entry:
            entries.append(f"{kind}:{entry}")

        task_rows.append({"job_id": jid, "job_name": s.name, "task_key": t.task_key, "task_kind": kind,
                          "entry_point": entry, "code_source": source, "compute_kind": ckind, "compute_ref": cref,
                          "compute": compute_str(comp), "gpus_per_node": comp.get("gpus_per_node"),
                          "spark_version": comp.get("spark_version"), "libraries": [f"{a}:{b}" for a, b in libs],
                          "depends_on": [d.task_key for d in (t.depends_on or [])], "disabled": bool(t.disabled)})

    sched = ""
    if s.schedule:
        sched = f"cron {s.schedule.quartz_cron_expression} {s.schedule.timezone_id} ({ev(s.schedule.pause_status)})"
    elif s.continuous:
        sched = f"continuous ({ev(s.continuous.pause_status)})"
    elif s.trigger:
        tr = s.trigger
        sched = "trigger:" + ",".join(k for k in ("file_arrival", "table_update", "periodic", "job_completion", "model")
                                      if getattr(tr, k, None)) + f" ({ev(tr.pause_status)})"
    acl = job_acls.get(j.job_id, {})
    big = max(computes, key=lambda c: (c.get("gpus_per_node") or 0, c.get("cores_total") or 0), default={})
    jobs_rows.append({
        "job_id": jid, "job_name": s.name,
        "owner": acl.get("owners"), "managers": acl.get("managers"),
        "creator": j.creator_user_name, "run_as": run_as,
        "created": from_ms(j.created_time) if j.created_time else None,
        "schedule": sched, "task_count": len(list(iter_tasks(s.tasks))), "task_kinds": sorted(kinds),
        "git_url": git.git_url if git else None,
        "git_ref": (git.git_branch or git.git_tag or git.git_commit) if git else None,
        "largest_compute": compute_str(big), "max_cores": big.get("cores_total"), "max_ram_gb": big.get("ram_gb_total"),
        "gpu": big.get("gpu_model"), "gpu_vram_gb": big.get("gpu_vram_gb_each"), "gpus_per_node": big.get("gpus_per_node"),
        "gpu_nodes": big.get("gpu_nodes"),
        "ml_runtime": any(c.get("ml_runtime") for c in computes), "photon": any(c.get("photon") for c in computes),
        "serverless": any(c.get("serverless") for c in computes),
        "spark_versions": sorted({c.get("spark_version") for c in computes if c.get("spark_version")}),
        "entry_points": entries, "tags": s.tags,
    })

jobs_df = pd.DataFrame(jobs_rows)
tasks_df = pd.DataFrame(task_rows)
print(f"jobs={len(jobs_df)} tasks={len(tasks_df)}")

# COMMAND ----------

SKIP_CLUSTER_SOURCES = {"JOB", "PIPELINE", "PIPELINE_MAINTENANCE", "MODELS"}
cluster_rows, CLUSTER_COMPUTE = [], {}
try:
    clusters = [c for c in w.clusters.list() if ev(c.cluster_source) not in SKIP_CLUSTER_SOURCES]
except Exception as e:
    note_error("clusters.list", "", e)
    clusters = []


def _cluster_extra(c):
    acl = get_acl("clusters", c.cluster_id)
    libs = []
    try:
        libs = [lib_entry(s.library) for s in w.libraries.cluster_status(c.cluster_id) if s.library]
    except Exception as e:
        note_error("cluster_libraries", c.cluster_id, e)
    return acl, libs


for c, (acl, libs) in zip(clusters, pmap(_cluster_extra, clusters)):
    comp = describe_compute(c)
    CLUSTER_COMPUTE[c.cluster_id] = comp
    for ltype, lval in libs:
        LIB_ROWS.append({"owner_type": "CLUSTER", "owner_id": c.cluster_id, "owner_name": c.cluster_name,
                         "task_key": None, "lib_type": ltype, "library": lval})
        if ltype in ("whl", "jar", "egg"):
            ARTIFACT_REFS[lval].add(f"cluster:{c.cluster_id}")
    cluster_rows.append({
        "cluster_id": c.cluster_id, "cluster_name": c.cluster_name, "source": ev(c.cluster_source),
        "state": ev(c.state), "creator": c.creator_user_name, "single_user": c.single_user_name,
        "managers": acl["managers"], "autotermination_min": c.autotermination_minutes,
        "compute": compute_str(comp), **comp,
        "libraries": [f"{a}:{b}" for a, b in libs], "custom_tags": c.custom_tags,
        "last_restarted": from_ms(c.last_restarted_time) if c.last_restarted_time else None,
    })
clusters_df = pd.DataFrame(cluster_rows)

# fill compute for job tasks pinned to all-purpose clusters
if not tasks_df.empty:
    m = tasks_df["compute_kind"] == "all_purpose"
    tasks_df.loc[m, "compute"] = tasks_df.loc[m, "compute_ref"].map(
        lambda cid: "all-purpose " + compute_str(CLUSTER_COMPUTE.get(cid, {})))

wh_rows = []
try:
    whs = list(w.warehouses.list())
except Exception as e:
    note_error("warehouses.list", "", e)
    whs = []
for wh, acl in zip(whs, pmap(lambda x: get_acl("warehouses", x.id), whs)):
    wh_rows.append({
        "warehouse_id": wh.id, "warehouse_name": wh.name, "owner": acl["owners"], "managers": acl["managers"],
        "creator": wh.creator_name, "size": wh.cluster_size, "min_clusters": wh.min_num_clusters,
        "max_clusters": wh.max_num_clusters, "type": ev(wh.warehouse_type),
        "serverless": bool(wh.enable_serverless_compute), "auto_stop_min": wh.auto_stop_mins, "state": ev(wh.state),
    })
warehouses_df = pd.DataFrame(wh_rows)
print(f"clusters={len(clusters_df)} warehouses={len(warehouses_df)}")

# COMMAND ----------

# MAGIC %md ## 4. Code scanner (no code is emitted, only features/identifiers/line numbers)

# COMMAND ----------

LEVELS = {"NONE": 0, "LOW": 1, "MEDIUM": 2, "HIGH": 3}
STDLIB = set(getattr(sys, "stdlib_module_names", ())) | {"__future__"}
AI_ML_MODULES = {
    "torch", "torchvision", "torchaudio", "tensorflow", "keras", "transformers", "sklearn", "xgboost", "lightgbm",
    "catboost", "mlflow", "langchain", "langchain_community", "langchain_openai", "langgraph", "llama_index",
    "openai", "anthropic", "sentence_transformers", "vllm", "spacy", "nltk", "prophet", "statsmodels", "pmdarima",
    "sktime", "optuna", "hyperopt", "shap", "accelerate", "peft", "trl", "datasets", "diffusers", "onnx",
    "onnxruntime", "jax", "flax", "gensim", "faiss", "chromadb", "tiktoken", "huggingface_hub", "bitsandbytes",
    "deepspeed", "ray", "cv2", "timm", "ultralytics", "gluonts", "darts", "neuralprophet", "pytorch_lightning",
    "lightning", "sentencepiece", "tokenizers", "safetensors", "petastorm", "horovod", "einops", "dspy",
}
GPU_MODULES = {"cupy", "cudf", "cuml", "cugraph", "tensorrt", "bitsandbytes", "vllm", "flash_attn", "xformers",
               "triton", "pynvml", "nvidia"}
DBX_MODULE_PREFIXES = ("databricks", "dbruntime", "dlt", "sparkdl", "pyspark.dbutils", "pyspark.databricks",
                       "com.databricks", "mlflow.deployments")
NON_PY_TOP = {"com", "org", "io", "java", "javax", "scala", "net"}

# (feature, category, lock-in level, regex, case-insensitive)
RULES = [
    ("display()", "databricks", "MEDIUM", r"(?<![\w.])display(?:HTML)?\s*\(", False),
    ("auto_loader", "databricks", "HIGH", r"['\"]cloudFiles", False),
    ("dlt", "databricks", "HIGH", r"^\s*import\s+dlt\b|@dlt\.|\bdlt\.(?:read|table|view|expect)|\bAPPLY\s+CHANGES\b|"
                                  r"\bCREATE\s+(?:OR\s+REFRESH\s+)?(?:STREAMING\s+(?:LIVE\s+)?TABLE|LIVE\s+TABLE|MATERIALIZED\s+VIEW)\b", True),
    ("ai_sql_functions", "databricks", "HIGH", r"\bai_(?:query|analyze_sentiment|classify|extract|fix_grammar|gen|mask|"
                                               r"similarity|summarize|translate|forecast|parse_document)\s*\(", True),
    ("vector_search", "databricks", "HIGH", r"\bvector_search\b|VectorSearchClient", False),
    ("model_serving", "databricks", "HIGH", r"serving-endpoints|mlflow\.deployments|get_deploy_client|serving_endpoints", False),
    ("feature_store", "databricks", "HIGH", r"FeatureStoreClient|FeatureEngineeringClient|databricks\.feature_(?:store|engineering)", False),
    ("automl", "databricks", "HIGH", r"databricks\.automl|\bautoml\.(?:classify|regress|forecast)", False),
    ("distributed_ml", "databricks", "HIGH", r"TorchDistributor|DeepspeedTorchDistributor|HorovodRunner|"
                                             r"spark_tensorflow_distributor|SparkXGB\w*|xgboost\.spark", False),
    ("dbr_context", "databricks", "HIGH", r"getContext\(\)|\.entry_point\b|\bdbruntime\b|['\"]spark\.databricks\.", False),
    ("read_files_sql", "databricks", "MEDIUM", r"\bread_files\s*\(", True),
    ("uc_sql_functions", "databricks", "MEDIUM", r"\b(?:current_metastore|is_account_group_member|is_member)\s*\(", True),
    ("sql_secret()", "databricks", "MEDIUM", r"\bsecret\s*\(\s*['\"]", True),
    ("uc_grants_ddl", "databricks", "MEDIUM", r"\b(?:GRANT|REVOKE)\s+[\w ,]+\s+ON\s+|\bCREATE\s+(?:CATALOG|VOLUME)\b|\bSHOW\s+GRANTS\b", True),
    ("volumes_path", "storage", "MEDIUM", r"/Volumes/", False),
    ("dbfs_path", "storage", "MEDIUM", r"dbfs:/|/dbfs/", False),
    ("workspace_path", "storage", "MEDIUM", r"/Workspace/", False),
    ("gcs_path", "storage", "LOW", r"gs://", False),
    ("delta_api", "delta", "LOW", r"\bDeltaTable\b|format\(\s*['\"]delta['\"]|\bUSING\s+DELTA\b|\bMERGE\s+INTO\b|"
                                  r"\b(?:VERSION|TIMESTAMP)\s+AS\s+OF\b|readChangeFeed|\btable_changes\s*\(", True),
    ("delta_maintenance", "delta", "LOW", r"\b(?:OPTIMIZE|VACUUM)\s+`?\w+`?\.\S+|\bZORDER\s+BY\b|\bDESCRIBE\s+HISTORY\b|\bRESTORE\s+TABLE\b", True),
    ("streaming", "spark", "MEDIUM", r"\breadStream\b|\bwriteStream\b|foreachBatch", False),
    ("rdd_api", "spark", "LOW", r"\.rdd\b|\bsc\.parallelize|sparkContext", False),
    ("pandas_udf", "spark", "LOW", r"pandas_udf|applyInPandas|mapInPandas", False),
    ("pyspark_pandas", "spark", "LOW", r"pyspark\.pandas|databricks\.koalas", False),
    ("spark_ml", "ai_ml", "LOW", r"\bpyspark\.ml\b", False),
    ("mlflow", "ai_ml", "LOW", r"\bmlflow\.\w+", False),
    ("gpu_cuda", "gpu", "MEDIUM", r"\bcuda\b|torch\.device\(|device_map\s*=|\bcupy\b|\bcudf\b", True),
]
RULES_C = [(f, cat, lvl, re.compile(rx, re.I if ci else 0)) for f, cat, lvl, rx, ci in RULES]

MAGIC_RE = re.compile(r"^\s*(?:#|--|//)\s*MAGIC\s+%(\w+)\s*(.*)$")
MAGIC_PREFIX_RE = re.compile(r"^\s*(?:#|--|//)\s*MAGIC ?")
PY_IMPORT_RE = re.compile(r"^\s*(?:from\s+([A-Za-z_][\w.]*)\s+import\b|import\s+([A-Za-z_][\w.]*(?:\s+as\s+\w+)?"
                          r"(?:\s*,\s*[A-Za-z_][\w.]*(?:\s+as\s+\w+)?)*)\s*;?\s*$)")
DBUTILS_RE = re.compile(r"\bdbutils\.(\w+)(?:\.(\w+))?")
SECRET_RE = re.compile(r"dbutils\.secrets\.get(?:Bytes)?\(\s*(?:scope\s*=\s*)?[fr]?['\"]([\w.\-{}]{1,128})['\"]")
SQL_SECRET_RE = re.compile(r"(?<![\w.])secret\s*\(\s*['\"]([\w.\-]{1,128})['\"]\s*,", re.I)  # secret('scope', 'key')
WIDGET_RE = re.compile(r"(?:dbutils\.widgets\.(?:text|dropdown|combobox|multiselect|get)|getArgument)\(\s*(?:name\s*=\s*)?['\"]([^'\"]+)['\"]")
TBL = r"`?[\w{}$]+`?\.`?[\w{}$]+`?\.`?[\w{}$]+`?"
TABLE_SQL_RE = re.compile(rf"\b(?:FROM|JOIN|INTO|UPDATE|TABLE|USING)\s+({TBL})", re.I)
TABLE_API_RE = re.compile(rf"\b(?:table|saveAsTable|insertInto|toTable|read_table|forName)\(\s*(?:spark\s*,\s*)?[fr]?['\"]({TBL})['\"]")
STORAGE_RE = re.compile(r"(gs://[\w\-.]+|s3a?://[\w\-.]+|abfss://[^/\s'\"]+|/Volumes/[\w{}]+/[\w{}]+/[\w{}]+|"
                        r"dbfs:/[\w\-{}]+(?:/[\w\-{}]+)?|/dbfs/[\w\-{}]+(?:/[\w\-{}]+)?)")
IMPLICIT_SPARK_RE = re.compile(r"(?<![\w.])spark\.(?:sql|read|readStream|table|createDataFrame|range|conf|catalog|udf)\b")
SPARK_SESSION_RE = re.compile(r"SparkSession\.builder|\.getOrCreate\(\)|DatabricksSession")
PYSPARK_RE = re.compile(r"\bpyspark\b|(?<![\w.])spark\.")
PIP_VALUE_OPTS = {"-i", "--index-url", "--extra-index-url", "-f", "--find-links", "--trusted-host", "-r",
                  "--requirement", "-c", "--constraint", "-e", "--editable", "--target", "-t", "--proxy", "--cert",
                  "--client-cert"}
PIP_TOKEN_OK = re.compile(r"[A-Za-z0-9_.\-\[\]=<>!~,]{1,200}")
MAGIC_LEVEL = {"run": "MEDIUM", "sql": "LOW", "scala": "MEDIUM", "r": "LOW", "sh": "LOW", "fs": "MEDIUM", "pip": "LOW"}
DBUTILS_LEVEL = {"notebook": "MEDIUM", "jobs": "MEDIUM", "fs": "MEDIUM", "secrets": "MEDIUM",
                 "widgets": "MEDIUM", "library": "LOW", "credentials": "HIGH", "data": "LOW", "preview": "MEDIUM"}


def new_scan():
    return {"lines": 0, "lockin": "NONE", "features": collections.defaultdict(list), "cats": {},
            "dbutils": collections.Counter(), "magics": collections.Counter(), "run_targets": set(),
            "pip": set(), "dbx_imports": set(), "ai_ml": set(), "gpu": set(), "third_party": set(),
            "tables": set(), "storage": set(), "secret_scopes": set(), "widgets": set(),
            "implicit_spark": False, "uses_spark": False, "explicit_session": False}


def _bump(r, lvl):
    if LEVELS[lvl] > LEVELS[r["lockin"]]:
        r["lockin"] = lvl


def _hit(r, feature, cat, lvl, ln):
    r["features"][feature].append(ln)
    r["cats"][feature] = cat
    if cat in ("databricks", "storage", "spark", "delta"):
        _bump(r, lvl)
    if cat == "gpu":
        r["gpu"].add(feature)


def scan_text(text, language=None, r=None):
    r = r or new_scan()
    lines = text.splitlines()
    r["lines"] += len(lines)
    if (language or "").upper() == "SQL":
        _hit(r, "sql_notebook", "spark", "LOW", 1)
    if (language or "").upper() == "SCALA":
        _hit(r, "scala_notebook", "spark", "MEDIUM", 1)
    for ln, raw in enumerate(lines, 1):
        m = MAGIC_RE.match(raw)
        if m:
            magic, arg = m.group(1).lower(), m.group(2).strip()
            if magic not in ("md", "md-sandbox", "python"):
                r["magics"][magic] += 1
                _bump(r, MAGIC_LEVEL.get(magic, "LOW"))
                if magic == "run" and arg:
                    r["run_targets"].add(arg.split()[0])
                if magic == "pip" and arg:
                    toks = arg.split()
                    if toks and toks[0] == "install":
                        skip = False
                        for t in toks[1:]:
                            if skip:
                                skip = False
                                continue
                            if t in PIP_VALUE_OPTS:
                                skip = True
                                continue
                            if t.startswith("-"):
                                continue
                            t = redact(t)
                            if PIP_TOKEN_OK.fullmatch(t) or "***" in t:
                                r["pip"].add(t)
            continue
        body = MAGIC_PREFIX_RE.sub("", raw)
        s = body.strip()
        if not s or s.startswith(("#", "--", "//")):   # skip comments to cut false positives
            continue
        im = PY_IMPORT_RE.match(body)
        if im:
            mods = [im.group(1)] if im.group(1) else [x.strip().split()[0] for x in im.group(2).split(",")]
            for mod in mods:
                top = mod.split(".")[0]
                if mod.startswith(DBX_MODULE_PREFIXES):
                    r["dbx_imports"].add(mod)
                    _bump(r, "HIGH")
                if top in AI_ML_MODULES:
                    r["ai_ml"].add(top)
                if top in GPU_MODULES:
                    r["gpu"].add(top)
                if top not in STDLIB and top not in NON_PY_TOP and top != "pyspark" and not mod.startswith(DBX_MODULE_PREFIXES):
                    r["third_party"].add(top)
                if top == "pyspark":
                    r["uses_spark"] = True
            continue
        for mm in DBUTILS_RE.finditer(body):
            sub = mm.group(1)
            key = f"{sub}.{mm.group(2)}" if mm.group(2) and sub in ("notebook", "jobs") else sub
            r["dbutils"][key] += 1
            _hit(r, f"dbutils.{key}", "databricks", DBUTILS_LEVEL.get(sub, "MEDIUM"), ln)
        for f, cat, lvl, rx in RULES_C:
            if rx.search(body):
                _hit(r, f, cat, lvl, ln)
        r["secret_scopes"].update(SECRET_RE.findall(body))
        if (language or "").upper() == "SQL" or MAGIC_PREFIX_RE.match(raw):
            r["secret_scopes"].update(SQL_SECRET_RE.findall(body))
        r["widgets"].update(WIDGET_RE.findall(body))
        for t in TABLE_SQL_RE.findall(body) + TABLE_API_RE.findall(body):
            r["tables"].add(t.replace("`", "").lower())
        r["storage"].update(STORAGE_RE.findall(body))
        if IMPLICIT_SPARK_RE.search(body):
            r["implicit_spark"] = True
        if SPARK_SESSION_RE.search(body):
            r["explicit_session"] = True
        if PYSPARK_RE.search(body):
            r["uses_spark"] = True
    if r["ai_ml"]:
        r["cats"].setdefault("ai_ml_libs", "ai_ml")
    return r


def finalize(r):
    implicit = r["implicit_spark"] and not r["explicit_session"]
    if implicit:
        _bump(r, "LOW")
    feats = r["features"]
    by_cat = collections.defaultdict(list)
    for f in feats:
        by_cat[r["cats"].get(f, "other")].append(f)
    return {
        "lines": r["lines"],
        "lockin_level": r["lockin"],
        "databricks_features": sorted(by_cat["databricks"]),
        "evidence_lines": "; ".join(f"{f}@L{','.join(map(str, sorted(set(v))[:5]))}"
                                    for f, v in sorted(feats.items()) if r["cats"].get(f) == "databricks" and v),
        "magics": dict(r["magics"]), "run_targets": sorted(r["run_targets"]), "pip_installs": sorted(r["pip"]),
        "databricks_imports": sorted(r["dbx_imports"]), "ai_ml_libs": sorted(r["ai_ml"]),
        "gpu_signals": sorted(r["gpu"]), "uses_spark": r["uses_spark"], "implicit_spark_session": implicit,
        "spark_features": sorted(by_cat["spark"]), "delta_features": sorted(by_cat["delta"]),
        "storage_features": sorted(by_cat["storage"]), "third_party_imports": sorted(r["third_party"]),
        "uc_tables": sorted(r["tables"]), "storage_roots": sorted(r["storage"]),
        "secret_scopes": sorted(r["secret_scopes"]), "widget_params": sorted(r["widgets"]),
    }


def merge_scans(results):
    """Merge finalized scan dicts (for job rollups)."""
    out = {"lockin_level": "NONE", "lines": 0}
    list_keys = ["databricks_features", "run_targets", "pip_installs", "databricks_imports", "ai_ml_libs", "gpu_signals",
                 "spark_features", "delta_features", "storage_features", "third_party_imports", "uc_tables",
                 "storage_roots", "secret_scopes", "widget_params"]
    sets = {k: set() for k in list_keys}
    out["uses_spark"] = False
    for r in results:
        if not r:
            continue
        out["lines"] += r.get("lines") or 0
        if LEVELS.get(r.get("lockin_level") or "NONE", 0) > LEVELS[out["lockin_level"]]:
            out["lockin_level"] = r["lockin_level"]
        out["uses_spark"] |= bool(r.get("uses_spark"))
        for k in list_keys:
            sets[k].update(r.get(k) or [])
    out.update({k: sorted(v) for k, v in sets.items()})
    return out


JAR_DBX_RE = re.compile(rb"com/databricks/[\w/$]+")
JAR_ML_RE = re.compile(rb"ml/dmlc/xgboost|org/tensorflow|ai/djl|ai/onnxruntime|org/deeplearning4j|com/johnsnowlabs")


def _check_zip(z):
    total = sum(i.file_size for i in z.infolist())
    if total > MAX_UNZIPPED_BYTES:
        raise ValueError(f"uncompressed size {total} exceeds MAX_UNZIPPED_BYTES")


def scan_wheel(data):
    r = new_scan()
    reqs = []
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        _check_zip(z)
        for n in z.namelist():
            if n.endswith(".py"):
                scan_text(z.read(n).decode("utf-8", "replace"), "PYTHON", r)
            elif n.endswith(".dist-info/METADATA"):
                for line in z.read(n).decode("utf-8", "replace").splitlines():
                    if line.startswith("Requires-Dist:"):
                        reqs.append(redact(line.split(":", 1)[1].strip().split(";")[0].strip()))
    out = finalize(r)
    out["evidence_lines"] = ""  # line numbers meaningless across files
    out["pip_installs"] = sorted(set(out["pip_installs"]) | set(reqs))
    for req in reqs:
        top = re.split(r"[<>=!~\[ ]", req)[0].replace("-", "_").lower()
        if top.startswith("databricks"):
            out["databricks_imports"] = sorted(set(out["databricks_imports"]) | {req})
            out["lockin_level"] = "HIGH"
        if top in AI_ML_MODULES or top in {"scikit_learn", "opencv_python"}:
            out["ai_ml_libs"] = sorted(set(out["ai_ml_libs"]) | {top})
    return out


def scan_jar(data):
    dbx, ml, spark_ = set(), set(), False
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        _check_zip(z)
        for n in z.namelist():
            if not n.endswith(".class") or n.startswith("com/databricks/"):
                continue
            b = z.read(n)
            for m in JAR_DBX_RE.findall(b):
                dbx.add(".".join(m.decode().split("/")[:4]))
            for m in JAR_ML_RE.findall(b):
                ml.add(m.decode().replace("/", "."))
            spark_ |= b"org/apache/spark" in b
    out = finalize(new_scan())
    out.update({"databricks_imports": sorted(dbx), "ai_ml_libs": sorted(ml), "uses_spark": spark_,
                "lockin_level": "HIGH" if dbx else ("LOW" if spark_ else "NONE")})
    return out

# COMMAND ----------

# MAGIC %md ## 5. Collect and scan code

# COMMAND ----------

REPO_BY_PATH = {r["path"]: r for r in REPOS}


def repo_for(path):
    best = None
    for rp in REPO_BY_PATH:
        if path == rp or path.startswith(rp + "/"):
            if best is None or len(rp) > len(best):
                best = rp
    return best


def _lang_from_ext(p):
    return {".py": "PYTHON", ".sql": "SQL", ".scala": "SCALA", ".r": "R", ".ipynb": "PYTHON"}.get(os.path.splitext(p)[1].lower())


def _list_dir(p):
    try:
        return list(w.workspace.list(p))
    except Exception as e:
        note_error("workspace.list", p, e)
        return []


TARGETS = {}   # path -> {"type", "language", "size"}
frontier = list(SCAN_WORKSPACE_ROOTS)
while frontier and len(TARGETS) < MAX_FILES_TO_SCAN:
    nxt = []
    for items in pmap(_list_dir, frontier):
        for o in items:
            if EXCLUDE_SEGMENTS.intersection(o.path.split("/")):
                continue
            t = ev(o.object_type)
            if t in ("DIRECTORY", "REPO"):
                nxt.append(o.path)
            elif t == "NOTEBOOK":
                TARGETS[o.path] = {"type": "NOTEBOOK", "language": ev(o.language), "size": o.size}
            elif t == "FILE" and os.path.splitext(o.path)[1].lower() in SCAN_FILE_EXTS:
                TARGETS[o.path] = {"type": "FILE", "language": _lang_from_ext(o.path), "size": o.size}
    frontier = nxt
print(f"workspace objects to scan: {len(TARGETS)}")

# Job code in external Git: try to resolve against a Git folder with the same remote
for g in GIT_CODE_REFS:
    match = next((r for r in REPOS if g["git_url"] and _norm_url(r["url"]) == _norm_url(g["git_url"])), None)
    g["resolved_git_folder"] = match["path"] if match else None
    g["git_folder_branch"] = match["branch"] if match else None
    if match:
        rel = g["path"].lstrip("/")
        for cand in (f"{match['path']}/{rel}", f"{match['path']}/{rel}.py", f"{match['path']}/{rel}.sql"):
            if cand in TARGETS:
                g["resolved_path"] = cand
                WS_CODE_REFS[cand].add(f"job:{g['job_id']}")
                break

# job-referenced workspace paths that the walk did not reach (outside roots / cap)
for p in WS_CODE_REFS:
    TARGETS.setdefault(p, {"type": "NOTEBOOK" if not os.path.splitext(p)[1] else "FILE",
                           "language": _lang_from_ext(p), "size": None})

CLUSTER_NB_REFS = collections.defaultdict(set)
if not cluster_notebooks_df.empty:
    for row in cluster_notebooks_df.itertuples():
        if row.notebook and str(row.notebook).startswith("/"):
            CLUSTER_NB_REFS[norm_ws_path(row.notebook)].add(f"cluster:{row.cluster_id}")


def _export(path, otype):
    fmt = ExportFormat.SOURCE if otype == "NOTEBOOK" else ExportFormat.AUTO
    resp = w.workspace.export(path, format=fmt)
    return base64.b64decode(resp.content or b"").decode("utf-8", "replace")


def scan_ws(item):
    path, meta = item
    row = {"path": path, "kind": meta["type"], "language": meta["language"], "git_folder": repo_for(path)}
    try:
        if meta.get("size") and meta["size"] > MAX_FILE_BYTES:
            raise ValueError(f"skipped: {meta['size']} bytes")
        row.update(finalize(scan_text(_export(path, meta["type"]), meta["language"])))
    except Exception as e:
        row["error"] = f"{type(e).__name__}: {e}"[:300]
    return row


ARTIFACT_DIR = tempfile.mkdtemp(prefix="offboard_")   # 0700, unpredictable name


def artifact_allowed(uri):
    if uri.startswith(ARTIFACT_ALLOWED_PREFIXES):
        return True
    m = re.match(r"gs://([^/]+)/", uri)
    return bool(m and m.group(1) in ALLOWED_GCS_BUCKETS)


def fetch_bytes(uri):
    if not artifact_allowed(uri):
        raise PermissionError("location not in ARTIFACT_ALLOWED_PREFIXES/ALLOWED_GCS_BUCKETS; not fetched")
    if uri.startswith("/Workspace/"):
        st = w.workspace.get_status(norm_ws_path(uri))
        if st.size and st.size > MAX_ARTIFACT_BYTES:
            raise ValueError(f"too large: {st.size} bytes")
        with w.workspace.download(norm_ws_path(uri), format=ExportFormat.AUTO) as f:
            return f.read(MAX_ARTIFACT_BYTES + 1)
    info = dbutils.fs.ls(uri)
    if len(info) != 1 or info[0].size > MAX_ARTIFACT_BYTES:
        raise ValueError("not a single file or too large")
    local = os.path.join(ARTIFACT_DIR, hashlib.sha1(uri.encode()).hexdigest()[:16])
    try:
        dbutils.fs.cp(uri, "file:" + local)
        with open(local, "rb") as f:
            return f.read()
    finally:
        if os.path.exists(local):
            os.remove(local)


def scan_external(item):
    uri, kind = item
    row = {"path": uri, "kind": kind, "language": "PYTHON" if kind == "FILE_EXTERNAL" else None, "git_folder": None}
    try:
        data = fetch_bytes(uri)
        if kind == "WHEEL" or uri.endswith((".whl", ".egg")):
            row.update(scan_wheel(data))
        elif kind == "JAR":
            row.update(scan_jar(data))
        else:
            row.update(finalize(scan_text(data.decode("utf-8", "replace"), _lang_from_ext(uri))))
    except Exception as e:
        row["error"] = f"{type(e).__name__}: {e}"[:300]
    return row


scan_rows = pmap(scan_ws, list(TARGETS.items()))
ext_items = [(u, "FILE_EXTERNAL") for u in EXT_CODE_REFS]
if SCAN_LIBRARY_ARTIFACTS:
    ext_items += [(u, "JAR" if u.endswith(".jar") else "WHEEL") for u in ARTIFACT_REFS]
scan_rows += pmap(scan_external, ext_items, workers=4)

for row in scan_rows:
    refs = WS_CODE_REFS.get(row["path"], set()) | EXT_CODE_REFS.get(row["path"], set()) | \
           ARTIFACT_REFS.get(row["path"], set()) | CLUSTER_NB_REFS.get(row["path"], set())
    row["referenced_by"] = sorted(refs)

SCAN_BY_PATH = {r["path"]: r for r in scan_rows}
code_df = pd.DataFrame(scan_rows)
print(f"scanned={len(code_df)} errors={int(code_df['error'].notna().sum()) if 'error' in code_df else 0}")

# COMMAND ----------

# MAGIC %md ## 6. Roll up, flag, and build the migration summary

# COMMAND ----------

FLAGS = []


def flag(rtype, rid, name, severity, issue, detail=""):
    FLAGS.append({"resource_type": rtype, "resource_id": str(rid), "resource_name": name,
                  "severity": severity, "issue": issue, "detail": detail})


HIGH_CODE_FEATURES = {f for f, cat, lvl, _, _ in RULES if lvl == "HIGH"}


def _lookup(df, key, val):
    if df is None or df.empty or key not in df:
        return {}
    m = df[df[key].astype(str) == str(val)]
    return m.iloc[0].to_dict() if len(m) else {}


COST_IDX = {} if cost_df.empty else {(r["resource_type"], str(r["resource_id"])): r for r in cost_df.to_dict("records")}
USED_COST = set()


def cost_for(rtype, rid):
    USED_COST.add((rtype, str(rid)))
    return COST_IDX.get((rtype, str(rid)), {})


# utilization: estimate p95 cores/RAM actually used per cluster
UTIL = {}
if not util_df.empty:
    for r in util_df.to_dict("records"):
        nt = NODE_TYPES.get(r["node_type"], {})
        u = UTIL.setdefault(str(r["cluster_id"]), {"p95_cores_used": 0.0, "p95_ram_gb_used": 0.0, "node_hours": 0.0,
                                                   "avg_cpu_pct": [], "p95_mem_pct": []})
        nodes = 1 if r["driver"] else max(1, int(r["instances_seen"] or 1))
        u["p95_cores_used"] += (r["p95_cpu_pct"] or 0) / 100 * (nt.get("cores") or 0) * nodes
        u["p95_ram_gb_used"] += (r["p95_mem_pct"] or 0) / 100 * (nt.get("mem_gb") or 0) * nodes
        u["node_hours"] += r["node_hours"] or 0
        u["avg_cpu_pct"].append(r["avg_cpu_pct"] or 0)
        u["p95_mem_pct"].append(r["p95_mem_pct"] or 0)


def util_for(cluster_ids):
    us = [UTIL[c] for c in cluster_ids if c in UTIL]
    if not us:
        return {}
    return {"p95_cores_used": round(max(u["p95_cores_used"] for u in us), 1),
            "p95_ram_gb_used": round(max(u["p95_ram_gb_used"] for u in us), 1),
            "node_hours": round(sum(u["node_hours"] for u in us), 1)}


JOB_CLUSTERS = collections.defaultdict(set)
if not job_compute_df.empty:
    for r in job_compute_df.to_dict("records"):
        JOB_CLUSTERS[str(r["job_id"])].add(str(r["cluster_id"]))


def compute_flags(rtype, rid, name, gpu_model, vram, gpus, gpu_nodes, cores, ram, util, serverless, photon, ml_rt):
    if gpus:
        if vram and vram > TARGET_GPU_VRAM_GB:
            flag(rtype, rid, name, "HIGH", "GPU VRAM exceeds target",
                 f"{gpu_model} {vram}GB/GPU vs {TARGET_GPU_VRAM_GB}GB on target; verify actual VRAM use (nvidia-smi / torch.cuda.max_memory_allocated)")
        if (gpus or 0) > 1 or (gpu_nodes or 0) > 1:
            flag(rtype, rid, name, "HIGH", "Multi-GPU or multi-node GPU", f"{gpus} GPU/node x {gpu_nodes} nodes; target has 1 GPU")
        if not vram:
            flag(rtype, rid, name, "MEDIUM", "GPU in use, VRAM unknown", gpu_model or "")
    need_cores = util.get("p95_cores_used") if util else cores
    need_ram = util.get("p95_ram_gb_used") if util else ram
    basis = "p95 observed" if util else "provisioned"
    if need_cores and need_cores > TARGET_CORES:
        flag(rtype, rid, name, "MEDIUM", "CPU above target", f"{need_cores} cores ({basis}) vs {TARGET_CORES}")
    if need_ram and need_ram > TARGET_RAM_GB:
        flag(rtype, rid, name, "MEDIUM", "RAM above target", f"{need_ram} GB ({basis}) vs {TARGET_RAM_GB}")
    if serverless:
        flag(rtype, rid, name, "MEDIUM", "Serverless compute", "No cluster spec; size from utilization/runtime")
    if photon:
        flag(rtype, rid, name, "LOW", "Photon enabled", "Expect slower execution on OSS Spark")
    if ml_rt:
        flag(rtype, rid, name, "LOW", "Databricks ML runtime", "Pre-installed libs; capture `pip freeze` from a running cluster")


def code_flags(rtype, rid, name, scan):
    for f in sorted(set(scan.get("databricks_features") or []) & HIGH_CODE_FEATURES):
        flag(rtype, rid, name, "HIGH", f"Databricks-only feature: {f}")
    if scan.get("databricks_imports"):
        flag(rtype, rid, name, "HIGH", "Databricks imports/packages", ", ".join(scan["databricks_imports"][:10]))
    dbu = [f for f in (scan.get("databricks_features") or []) if f.startswith("dbutils.")]
    if dbu:
        flag(rtype, rid, name, "MEDIUM", "dbutils usage", ", ".join(dbu))
    if scan.get("run_targets"):
        flag(rtype, rid, name, "MEDIUM", "%run notebook includes", f"{len(scan['run_targets'])} targets")
    if scan.get("secret_scopes"):
        flag(rtype, rid, name, "MEDIUM", "Databricks secret scopes", ", ".join(scan["secret_scopes"]))
    if scan.get("storage_features"):
        flag(rtype, rid, name, "MEDIUM", "Databricks/cloud storage paths", ", ".join(scan["storage_features"]))
    if scan.get("ai_ml_libs") or scan.get("gpu_signals"):
        flag(rtype, rid, name, "INFO", "AI/ML workload",
             ", ".join((scan.get("ai_ml_libs") or []) + (scan.get("gpu_signals") or [])))


summary = []

# --- jobs
for j in jobs_rows:
    jid = j["job_id"]
    scans, unscanned = [], []
    for kind, key in JOB_CODE.get(jid, []):
        if kind == "git":
            g = next((g for g in GIT_CODE_REFS if g["job_id"] == jid and g["path"] == key[1]), {})
            if g.get("resolved_path"):
                scans.append(SCAN_BY_PATH.get(g["resolved_path"]))
            else:
                unscanned.append(f"git:{key[1]}")
        else:
            s_ = SCAN_BY_PATH.get(key)
            if s_ and not s_.get("error"):
                scans.append(s_)
            else:
                unscanned.append(key)
    # include %run targets one level deep
    for s_ in list(scans):
        for tgt in (s_ or {}).get("run_targets") or []:
            if tgt.startswith("/"):
                scans.append(SCAN_BY_PATH.get(norm_ws_path(tgt)))
    roll = merge_scans(scans)
    c = cost_for("JOB", jid)
    runs = _lookup(job_runs_df, "job_id", jid)
    util = util_for(JOB_CLUSTERS.get(jid, set()))
    name = j["job_name"]
    compute_flags("JOB", jid, name, j["gpu"], j["gpu_vram_gb"], j["gpus_per_node"], j["gpu_nodes"],
                  j["max_cores"], j["max_ram_gb"], util, j["serverless"], j["photon"], j["ml_runtime"])
    code_flags("JOB", jid, name, roll)
    kinds = set(j["task_kinds"])
    if "dlt_pipeline" in kinds:
        flag("JOB", jid, name, "HIGH", "Runs a DLT/Lakeflow pipeline", "Rewrite as plain Spark/dbt jobs")
    if kinds & {"sql_saved_query", "sql_dashboard", "sql_alert"}:
        flag("JOB", jid, name, "MEDIUM", "Databricks SQL query/dashboard/alert task")
    if "dbt" in kinds:
        flag("JOB", jid, name, "LOW", "dbt task", "Swap dbt-databricks adapter")
    if "jar" in kinds or "spark_submit" in kinds:
        flag("JOB", jid, name, "MEDIUM", "JVM/spark-submit task", "Needs Spark runtime on target")
    if j["schedule"].startswith("continuous"):
        flag("JOB", jid, name, "MEDIUM", "Continuous (always-on) job")
    if unscanned:
        flag("JOB", jid, name, "INFO", "Code not scanned", ", ".join(unscanned[:5]))
    summary.append({
        "resource_type": "JOB", "resource_id": jid, "name": name, "status": "active",
        "owner": j["owner"], "run_as": j["run_as"], "creator": j["creator"],
        "dbus": c.get("dbus"), "list_cost": c.get("list_cost"), "est_monthly_cost": c.get("est_monthly_cost"),
        "runs": runs.get("runs"), "avg_run_minutes": runs.get("avg_run_minutes"), "last_run": runs.get("last_run_start"),
        "schedule": j["schedule"], "compute": j["largest_compute"], "gpu": j["gpu"],
        "p95_cores_used": util.get("p95_cores_used"), "p95_ram_gb_used": util.get("p95_ram_gb_used"),
        "entry_points": j["entry_points"], "lockin_level": roll["lockin_level"],
        "databricks_features": roll["databricks_features"], "databricks_imports": roll["databricks_imports"],
        "ai_ml_libs": roll["ai_ml_libs"], "gpu_signals": roll["gpu_signals"], "uses_spark": roll["uses_spark"],
        "uc_tables": roll["uc_tables"], "third_party_imports": roll["third_party_imports"],
    })

# --- all-purpose clusters
for cr in cluster_rows:
    cid = cr["cluster_id"]
    nbs = [p for p, refs in CLUSTER_NB_REFS.items() if f"cluster:{cid}" in refs]
    roll = merge_scans([SCAN_BY_PATH.get(p) for p in nbs])
    c = cost_for("CLUSTER", cid)
    util = util_for({cid})
    name = cr["cluster_name"]
    compute_flags("CLUSTER", cid, name, cr.get("gpu_model"), cr.get("gpu_vram_gb_each"), cr.get("gpus_per_node"),
                  cr.get("gpu_nodes"), cr.get("cores_total"), cr.get("ram_gb_total"), util, False, cr.get("photon"),
                  cr.get("ml_runtime"))
    code_flags("CLUSTER", cid, name, roll)
    users = []
    if not cluster_notebooks_df.empty:
        users = sorted(set(cluster_notebooks_df.loc[cluster_notebooks_df["cluster_id"] == cid, "user"].dropna()))
    summary.append({
        "resource_type": "CLUSTER", "resource_id": cid, "name": name, "status": cr["state"],
        "owner": cr["single_user"] or cr["creator"], "run_as": cr["single_user"], "creator": cr["creator"],
        "users": users, "dbus": c.get("dbus"), "list_cost": c.get("list_cost"),
        "est_monthly_cost": c.get("est_monthly_cost"), "compute": cr["compute"], "gpu": cr.get("gpu_model"),
        "p95_cores_used": util.get("p95_cores_used"), "p95_ram_gb_used": util.get("p95_ram_gb_used"),
        "entry_points": nbs[:50], "lockin_level": roll["lockin_level"],
        "databricks_features": roll["databricks_features"], "databricks_imports": roll["databricks_imports"],
        "ai_ml_libs": roll["ai_ml_libs"], "gpu_signals": roll["gpu_signals"], "uses_spark": roll["uses_spark"],
        "uc_tables": roll["uc_tables"], "third_party_imports": roll["third_party_imports"],
    })

# --- SQL warehouses
for wr in wh_rows:
    wid = wr["warehouse_id"]
    c = cost_for("SQL_WAREHOUSE", wid)
    users = warehouse_users_df[warehouse_users_df["warehouse_id"] == wid] if not warehouse_users_df.empty else pd.DataFrame()
    nq = int(users["queries"].sum()) if len(users) else 0
    flag("SQL_WAREHOUSE", wid, wr["warehouse_name"], "MEDIUM", "SQL warehouse needs a replacement SQL engine",
         f"{len(users)} users, {nq} queries in {LOOKBACK_DAYS}d; repoint BI/JDBC clients")
    if wr["serverless"]:
        flag("SQL_WAREHOUSE", wid, wr["warehouse_name"], "LOW", "Serverless warehouse")
    summary.append({
        "resource_type": "SQL_WAREHOUSE", "resource_id": wid, "name": wr["warehouse_name"], "status": wr["state"],
        "owner": wr["owner"], "creator": wr["creator"], "users": sorted(users["executed_by"].dropna()) if len(users) else [],
        "dbus": c.get("dbus"), "list_cost": c.get("list_cost"), "est_monthly_cost": c.get("est_monthly_cost"),
        "runs": nq, "compute": f"{wr['size']} x{wr['min_clusters']}-{wr['max_clusters']} {wr['type']}",
    })

# --- spend with no live object (deleted jobs/clusters, serverless notebooks, other products)
for (rtype, rid), c in COST_IDX.items():
    if (rtype, rid) in USED_COST:
        continue
    hist = {}
    if rtype == "JOB":
        hist = _lookup(job_history_df, "job_id", rid)
        name = hist.get("name") or c.get("billed_job_name")
    elif rtype == "CLUSTER":
        hist = _lookup(cluster_history_df, "cluster_id", rid)
        name = hist.get("cluster_name")
    else:
        name = c.get("billed_notebook_path") or rid
    summary.append({
        "resource_type": rtype, "resource_id": rid, "name": name,
        "status": "deleted" if hist.get("delete_time") is not None and not pd.isna(hist.get("delete_time")) else "not in API (deleted/other)",
        "owner": hist.get("owned_by") or c.get("billed_owned_by") or c.get("billed_run_as"),
        "run_as": c.get("billed_run_as"), "dbus": c.get("dbus"), "list_cost": c.get("list_cost"),
        "est_monthly_cost": c.get("est_monthly_cost"), "compute": c.get("billed_node_types"),
    })

summary_df = pd.DataFrame(summary)
if not summary_df.empty:
    summary_df = summary_df.sort_values("list_cost", ascending=False, na_position="last")
    sev = pd.DataFrame(FLAGS)
    if not sev.empty:
        rank = sev.assign(r=sev["severity"].map({"HIGH": 3, "MEDIUM": 2, "LOW": 1, "INFO": 0}))
        top = rank.groupby(["resource_type", "resource_id"]).agg(
            worst_flag=("r", "max"), flag_count=("issue", "count"),
            flags=("issue", lambda s: "; ".join(dict.fromkeys(s)))).reset_index()
        top["worst_flag"] = top["worst_flag"].map({3: "HIGH", 2: "MEDIUM", 1: "LOW", 0: "INFO"})
        summary_df = summary_df.merge(top, on=["resource_type", "resource_id"], how="left")
    # move flag columns forward
    front = [c for c in ["resource_type", "resource_id", "name", "status", "owner", "run_as", "list_cost",
                         "est_monthly_cost", "dbus", "worst_flag", "lockin_level", "flags"] if c in summary_df]
    summary_df = summary_df[front + [c for c in summary_df.columns if c not in front]]

flags_df = pd.DataFrame(FLAGS)
libs_df = pd.DataFrame(LIB_ROWS)
git_df = pd.DataFrame(GIT_CODE_REFS)
errors_df = pd.DataFrame(ERRORS)
print(f"summary={len(summary_df)} flags={len(flags_df)} errors={len(errors_df)}")

# COMMAND ----------

# MAGIC %md ## 7. Write Delta tables and Excel

# COMMAND ----------

from pyspark.sql import types as T


def _str(v):
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, (list, tuple, set)):
        return redact(", ".join(str(x) for x in v))
    if isinstance(v, dict):
        return redact(", ".join(f"{k}={x}" for k, x in v.items())) if v else None
    if v is pd.NaT:
        return None
    return redact(str(v))


def to_spark(pdf):
    fields, convs = [], []
    for c in pdf.columns:
        s = pdf[c]
        if pd.api.types.is_bool_dtype(s):
            fields.append(T.StructField(c, T.BooleanType())); convs.append(lambda v: None if pd.isna(v) else bool(v))
        elif pd.api.types.is_integer_dtype(s):
            fields.append(T.StructField(c, T.LongType())); convs.append(lambda v: None if pd.isna(v) else int(v))
        elif pd.api.types.is_float_dtype(s):
            fields.append(T.StructField(c, T.DoubleType())); convs.append(lambda v: None if pd.isna(v) else float(v))
        elif pd.api.types.is_datetime64_any_dtype(s):
            fields.append(T.StructField(c, T.TimestampType())); convs.append(lambda v: None if pd.isna(v) else v.to_pydatetime())
        else:
            fields.append(T.StructField(c, T.StringType())); convs.append(_str)
    rows = [tuple(f(v) for f, v in zip(convs, rec)) for rec in pdf.itertuples(index=False, name=None)]
    return spark.createDataFrame(rows, T.StructType(fields))


SHEETS = {
    "migration_summary": summary_df,
    "flags": flags_df,
    "cost_by_resource": cost_df,
    "cost_monthly": cost_monthly_df,
    "jobs": jobs_df,
    "job_tasks": tasks_df,
    "job_runs": job_runs_df,
    "git_sourced_code": git_df,
    "clusters": clusters_df,
    "cluster_notebooks": cluster_notebooks_df,
    "warehouses": warehouses_df,
    "warehouse_users": warehouse_users_df,
    "libraries": libs_df,
    "code_scan": code_df,
    "errors": errors_df,
}

if not _schema_exists:
    spark.sql(f"CREATE SCHEMA `{OUTPUT_CATALOG}`.`{OUTPUT_SCHEMA}` COMMENT 'offboarding inventory - admin only'")
check_grants(f"SCHEMA `{OUTPUT_CATALOG}`.`{OUTPUT_SCHEMA}`")

if WRITE_DELTA:
    for name, pdf in SHEETS.items():
        if pdf is None or pdf.empty:
            continue
        try:
            (to_spark(pdf.assign(snapshot_ts=SNAPSHOT_TS)).write.mode("overwrite").option("overwriteSchema", "true")
             .saveAsTable(f"`{OUTPUT_CATALOG}`.`{OUTPUT_SCHEMA}`.`{TABLE_PREFIX}{name}`"))
        except Exception as e:
            note_error("write_delta", name, e)
    print(f"Delta tables written to {OUTPUT_CATALOG}.{OUTPUT_SCHEMA}.{TABLE_PREFIX}*")

# COMMAND ----------

from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.utils import get_column_letter


def _cell(v):
    s = _str(v)
    if s is None:
        return None
    s = ILLEGAL_CHARACTERS_RE.sub("", s)[:32000]
    return "'" + s if s[:1] in ("=", "+", "-", "@", "\t", "\r") else s   # block formula injection


def excel_safe(pdf):
    out = pdf.copy()
    for c in out.columns:
        s = out[c]
        if isinstance(s.dtype, pd.DatetimeTZDtype):
            out[c] = s.dt.tz_localize(None)
        elif s.dtype == object:
            out[c] = s.map(_cell)
    return out


def write_excel(sheets, path):
    readme = pd.DataFrame([
        ("workspace_id", WORKSPACE_ID), ("snapshot_utc", str(SNAPSHOT_TS)), ("lookback_days", LOOKBACK_DAYS),
        ("target", f"{TARGET_CORES} cores / {TARGET_RAM_GB} GB RAM / {TARGET_GPU_VRAM_GB} GB VRAM"),
        ("list_cost", "DBUs x Databricks list price. Excludes discounts and GCP VM/disk/network charges."),
        ("est_monthly_cost", f"list_cost / {LOOKBACK_DAYS} days x 30.44"),
        ("lockin_level", "NONE/LOW/MEDIUM/HIGH: how much Databricks-specific code must change"),
        ("p95_*_used", "From system.compute.node_timeline; better sizing signal than provisioned size"),
        ("masking", "No source code included: features, counts, line numbers and identifiers only"),
    ], columns=["item", "value"])
    with pd.ExcelWriter(path, engine="openpyxl") as xw:
        for name, pdf in {"README": readme, **sheets}.items():
            pdf = excel_safe(pdf if pdf is not None and not pdf.empty else pd.DataFrame({"note": ["no data"]}))
            pdf.to_excel(xw, sheet_name=name[:31], index=False)
            ws = xw.sheets[name[:31]]
            ws.freeze_panes = "A2"
            ws.auto_filter.ref = ws.dimensions
            for i, col in enumerate(pdf.columns, 1):
                lens = pdf[col].astype(str).str.len()
                width = max(len(str(col)) + 2, int(lens.quantile(0.9)) + 2 if len(lens) else 10)
                letter = get_column_letter(i)
                ws.column_dimensions[letter].width = min(60, max(10, width))
                if "cost" in str(col):
                    for cell in ws[letter][1:]:
                        cell.number_format = '"$"#,##0.00'


if WRITE_EXCEL:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{OUTPUT_CATALOG}`.`{OUTPUT_SCHEMA}`.`{OUTPUT_VOLUME}`")
    _vol = {k.lower(): v for k, v in spark.sql(
        f"DESCRIBE VOLUME `{OUTPUT_CATALOG}`.`{OUTPUT_SCHEMA}`.`{OUTPUT_VOLUME}`").first().asDict().items()}
    assert str(_vol.get("volume_type", "")).upper() == "MANAGED", f"output volume must be MANAGED, got {_vol.get('volume_type')}"
    check_grants(f"VOLUME `{OUTPUT_CATALOG}`.`{OUTPUT_SCHEMA}`.`{OUTPUT_VOLUME}`")
    fname = f"databricks_inventory_{SNAPSHOT_TS:%Y%m%d_%H%M%S}.xlsx"
    local = os.path.join(ARTIFACT_DIR, fname)
    write_excel({**SHEETS, "errors": pd.DataFrame(ERRORS)}, local)
    target = f"/Volumes/{OUTPUT_CATALOG}/{OUTPUT_SCHEMA}/{OUTPUT_VOLUME}/{fname}"
    try:
        dbutils.fs.cp(f"file:{local}", target)
    finally:
        os.remove(local)
    print(f"Excel written: {target}\nDownload: Catalog Explorer > {OUTPUT_CATALOG} > {OUTPUT_SCHEMA} > Volumes > {OUTPUT_VOLUME}")

if ERRORS:
    print(f"{len(ERRORS)} non-fatal errors; see the 'errors' sheet/table")

shutil.rmtree(ARTIFACT_DIR, ignore_errors=True)
