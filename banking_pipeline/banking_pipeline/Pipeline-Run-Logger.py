# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Pipeline Run Logger
# MAGIC
# MAGIC Audit task of the `banking-data-pipeline` job. Writes one row per job run into `catalog_rahul1.analytics.pipeline_run_log` (status, task outcomes, error message). Used by the SQL alerts and the job-monitoring queries. When called with `run_status=FAILED` it re-raises the failure so the job run is still marked **Failed**.

# COMMAND ----------

# DBTITLE 1,Read job parameters
# Parameters supplied by the job through dynamic value references:
#   run_status = SUCCEEDED | FAILED (fixed per logger task)
#   job_id     = {{job.id}}
#   run_id     = {{job.run_id}}
#   run_start  = {{job.start_time.iso_datetime}}
dbutils.widgets.text("catalog", "catalog_rahul1")
dbutils.widgets.text("schema", "analytics")
dbutils.widgets.text("run_status", "SUCCEEDED")
dbutils.widgets.text("job_id", "")
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("run_start", "")

CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
RUN_STATUS = dbutils.widgets.get("run_status").upper()
JOB_ID = dbutils.widgets.get("job_id")
RUN_ID = dbutils.widgets.get("run_id")
RUN_START = dbutils.widgets.get("run_start")

assert RUN_STATUS in ("SUCCEEDED", "FAILED"), f"Unexpected run_status: {RUN_STATUS}"
LOG_TABLE = f"{CATALOG}.{SCHEMA}.pipeline_run_log"
print("Logging", RUN_STATUS, "for job", JOB_ID or "<interactive>", "run", RUN_ID or "<interactive>")


# COMMAND ----------

# DBTITLE 1,Collect task outcomes from the Jobs API
# Use the Databricks SDK (pre-installed, auto-authenticated) to read the state of every
# upstream task in this run, so the log shows exactly which task failed and why.
import json
from databricks.sdk import WorkspaceClient

task_outcomes, failed_tasks, error_message = [], [], None
if RUN_ID:
    run = WorkspaceClient().jobs.get_run(int(RUN_ID))
    for t in run.tasks or []:
        result = t.state.result_state.value if t.state and t.state.result_state else "RUNNING"
        task_outcomes.append({"task_key": t.task_key, "result_state": result})
        if result in ("FAILED", "TIMEDOUT", "CANCELED"):
            failed_tasks.append(t.task_key)
            error_message = (t.state.state_message or "")[:1000]

print(json.dumps(task_outcomes, indent=2))
print("Failed tasks:", failed_tasks)


# COMMAND ----------

# DBTITLE 1,Append run record to pipeline_run_log
# Append one audit row (DataFrame write = no SQL string building, no injection risk).
from pyspark.sql.functions import current_timestamp, to_timestamp, lit
from pyspark.sql.types import StructType, StructField, StringType

log_schema = StructType([
    StructField("job_id", StringType()), StructField("run_id", StringType()),
    StructField("run_status", StringType()), StructField("run_start", StringType()),
    StructField("failed_tasks", StringType()), StructField("task_outcomes", StringType()),
    StructField("error_message", StringType()),
])
log_df = (spark.createDataFrame([(JOB_ID or None, RUN_ID or None, RUN_STATUS, RUN_START or None,
                                  ",".join(failed_tasks) or None, json.dumps(task_outcomes), error_message)], log_schema)
          .withColumn("run_started_at", to_timestamp("run_start"))
          .withColumn("logged_at", current_timestamp())
          .drop("run_start"))

log_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(LOG_TABLE)
display(spark.table(LOG_TABLE).orderBy("logged_at", ascending=False).limit(5))


# COMMAND ----------

# DBTITLE 1,Propagate failure to the job
# The failure logger is a leaf task. Job status is decided by leaf tasks, so it must fail
# itself after logging - otherwise the run would show "Succeeded with failures" and the
# on_failure email would not be sent.
if RUN_STATUS == "FAILED":
    raise Exception(f"Banking pipeline run {RUN_ID} failed. Failed tasks: {failed_tasks}. {error_message or ''}")
print("Run logged successfully")
