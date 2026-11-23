# Databricks notebook source
# MAGIC """
# MAGIC Sailfish - Silver Layer Execution
# MAGIC
# MAGIC Built with 💜 by Databricks Forward Deployed Engineering
# MAGIC
# MAGIC Copyright © Databricks, Inc.
# MAGIC """

# COMMAND ----------

dbutils.widgets.text("bronze_database", "", "1. Bronze Database")
dbutils.widgets.text("silver_database", "", "2. Silver Database")
dbutils.widgets.dropdown("continuous", "False", ["True", "False"], "3. Run Continuously")
dbutils.widgets.text("preset_file", "", "4. Preset File")
dbutils.widgets.text("checkpoints_location", "", "5. Checkpoints Location")
dbutils.widgets.text("quarantine_catalog", "", "6. Quarantine Catalog (blank = sailfish)")
dbutils.widgets.text("quarantine_database", "", "7. Quarantine Database (blank = data_ops)")
dbutils.widgets.text("quarantine_table", "", "8. Quarantine Table (blank = quarantine)")

# COMMAND ----------

bronze_database = dbutils.widgets.get("bronze_database")
silver_database = dbutils.widgets.get("silver_database")
preset_file = dbutils.widgets.get("preset_file")
checkpoints_location = dbutils.widgets.get("checkpoints_location")
is_continuous = dbutils.widgets.get("continuous") == "True"

if preset_file == "" or checkpoints_location == "":
    raise Exception("Please fill in: preset_file, checkpoints_location")

if silver_database == "":
    raise Exception("Please fill in: silver_database")

# Note: bronze_database validation happens after loading config to check if any silver table needs it

# COMMAND ----------

from typing import Dict, Any

from dsl import load_config_file, make_silver_table, is_quarantine, make_quarantine_table
from utils import sanitize_string_for_flow_name, get_quarantine_table_name

# COMMAND ----------

config_data = load_config_file(preset_file)

# COMMAND ----------

# Validate bronze_database requirement: only needed if any silver table doesn't use fully qualified input
sl_conf = config_data.get('silver', {})
silver_tables_need_bronze_db = False
for tr_conf in sl_conf.get('transform', []):
    input_table = tr_conf.get("input")
    if not input_table or '.' not in input_table:
        # This silver table doesn't have a fully qualified input, needs bronze_database
        silver_tables_need_bronze_db = True
        break

if silver_tables_need_bronze_db and bronze_database == "":
    raise Exception(
        "bronze_database is required because at least one silver table doesn't specify a fully qualified 'input' path. "
        "Either add 'input: catalog.database.table' to each silver table in YAML, or provide 'bronze_database' parameter."
    )

bronze_table_name = f"{bronze_database}.`{config_data.get('bronze', {}).get('name') or config_data['name']}`" if bronze_database else None

def create_silver_table(tr_conf: Dict[str, Any]):
    tr_name = tr_conf.get("name") or config_data["name"]
    tbl_name = f"{silver_database}.`{tr_name}`"
    
    # Support fully qualified table names (catalog.database.table or database.table) in input field
    # If input is specified and contains dots, treat it as a fully qualified name; otherwise use default bronze_table_name
    input_table = tr_conf.get("input")
    if input_table and '.' in input_table:
        # Fully qualified name - use directly
        bronze_input = input_table
    else:
        # Use default bronze table name (backward compatible)
        if not bronze_table_name:
            raise Exception(f"Silver table '{tr_name}' requires either a fully qualified 'input: catalog.database.table' path, or 'bronze_database' parameter must be provided.")
        bronze_input = bronze_table_name
    
    if is_quarantine(tr_conf):
        # Record-contract rejects: append to the ONE shared quarantine table (created by
        # notebooks/guardrails/quarantine_setup.py), not a per-preset silver table. Gold can't read it.
        qdf = make_quarantine_table(bronze_input, tr_conf, config_data["name"])
        qwriter = qdf.writeStream \
            .option("checkpointLocation", f"{checkpoints_location}/quarantine-{sanitize_string_for_flow_name(tr_name)}") \
            .queryName(f"quarantine-{sanitize_string_for_flow_name(tr_name)}")
        if not is_continuous:
            qwriter = qwriter.trigger(availableNow=True)
        return qwriter.toTable(get_quarantine_table_name(catalog=dbutils.widgets.get("quarantine_catalog"), database=dbutils.widgets.get("quarantine_database"), table=dbutils.widgets.get("quarantine_table")))

    df = make_silver_table(bronze_input, tr_conf)
    writer = df.writeStream \
        .option("checkpointLocation", f"{checkpoints_location}/silver-{sanitize_string_for_flow_name(tr_name)}") \
        .queryName(f"silver-{sanitize_string_for_flow_name(tr_name)}")

    cluster_by = tr_conf.get("clusterBy", ["time"])
    if cluster_by:
        writer = writer.clusterBy(*cluster_by)
    if not is_continuous:
        writer = writer.trigger(availableNow=True)

    stream = writer.toTable(tbl_name)
    return stream

# COMMAND ----------

silver_streams = [create_silver_table(tr_conf) for tr_conf in sl_conf.get('transform', [])]

# COMMAND ----------

if not is_continuous:
    print("Waiting for Silver streams to finish...")
    for s in silver_streams:
        s.awaitTermination()  # blocks until done; raises StreamingQueryException if the stream failed
    print("✅ Silver streams completed")
else:
    spark.streams.awaitAnyTermination()

