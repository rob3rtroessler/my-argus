# Databricks notebook source
# MAGIC %md
# MAGIC # Core - Run & Response Tables
# MAGIC 
# MAGIC Creates the **core tables** for Argus AI optimization flow.
# MAGIC 
# MAGIC ## Tables Created
# MAGIC 
# MAGIC | Table | Purpose |
# MAGIC |-------|---------|
# MAGIC | `bronze_run` | Each "GO ARGUS" invocation (input context) |
# MAGIC | `bronze_response` | Raw AI response (output) |
# MAGIC 
# MAGIC ## Data Flow
# MAGIC 
# MAGIC ```
# MAGIC bronze_run (input)
# MAGIC      │
# MAGIC      ▼ [AI Call]
# MAGIC bronze_response (output)
# MAGIC      │
# MAGIC      ▼ [Parse]
# MAGIC bronze_decision (in decisions/init.py)
# MAGIC ```
# MAGIC 
# MAGIC ## Run Order
# MAGIC 
# MAGIC ```
# MAGIC 1. users/init.py + defaults.py
# MAGIC 2. spheres/init.py + defaults.py
# MAGIC 3. tasks/init.py + defaults.py
# MAGIC 4. core/init.py             ← THIS NOTEBOOK
# MAGIC 5. decisions/init.py        (decision table)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "decisions"

TABLES = {
    'run': f"{CATALOG}.{SCHEMA}.bronze_run",
    'response': f"{CATALOG}.{SCHEMA}.bronze_response",
}

print(f"📦 Catalog: {CATALOG}")
print(f"📁 Schema: {SCHEMA}")
print(f"📋 Tables:")
for name, table in TABLES.items():
    print(f"   - {table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Catalog and Schema

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"✓ {CATALOG}.{SCHEMA} ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset Tables (Development)
# MAGIC 
# MAGIC ⚠️ This drops and recreates tables. All data will be lost!

# COMMAND ----------

for name, table in TABLES.items():
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    print(f"  Dropped (if existed): {table}")
print("✓ Tables reset")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run Table
# MAGIC 
# MAGIC Each row = one "GO ARGUS" invocation.
# MAGIC 
# MAGIC **Key Fields:**
# MAGIC - `run_id`: Unique identifier for this run
# MAGIC - `user_id`: Who initiated the run
# MAGIC - `status`: active → processing → completed/failed
# MAGIC - `input_context`: Full JSON sent to AI (the INPUT source of truth)
# MAGIC 
# MAGIC **Counts (for quick analytics):**
# MAGIC - task_count, event_count, message_count, optimization_count

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['run']} (
    -- Identity
    run_id              STRING NOT NULL,
    user_id             INT NOT NULL,
    
    -- Status (active, processing, completed, failed)
    status              STRING,
    
    -- Timing
    started_at          TIMESTAMP,
    completed_at        TIMESTAMP,
    
    -- Context (full JSON sent to AI - the INPUT source of truth)
    input_context       STRING,
    
    -- Counts (for quick analytics without parsing JSON)
    task_count          INT,
    event_count         INT,
    message_count       INT,
    optimization_count  INT,
    
    -- AI call metadata
    ai_model            STRING,
    prompt_tokens       INT,
    completion_tokens   INT,
    total_tokens        INT,
    estimated_cost_usd  DECIMAL(10, 6),
    ai_response_time_ms INT,
    
    -- Error handling
    error_message       STRING,
    
    -- Audit
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    
    CONSTRAINT pk_run PRIMARY KEY (run_id)
)
USING DELTA
COMMENT 'Argus AI runs - each GO ARGUS invocation (input side)'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['run']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Response Table
# MAGIC 
# MAGIC Stores the **raw AI response** for each run.
# MAGIC 
# MAGIC One response per run (1:1 relationship with bronze_run).
# MAGIC 
# MAGIC **Key Fields:**
# MAGIC - `run_id`: Links to the run that triggered this response
# MAGIC - `raw_response`: Full JSON from OpenAI (the OUTPUT source of truth)
# MAGIC - `session_summary`: AI-generated summary (extracted for quick access)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['response']} (
    -- Identity
    response_id         STRING NOT NULL,
    run_id              STRING NOT NULL,
    user_id             INT NOT NULL,
    
    -- Raw response (the OUTPUT source of truth)
    raw_response        STRING,
    
    -- Extracted summary (for quick access without parsing JSON)
    session_summary     STRING,
    warnings            ARRAY<STRING>,
    decision_count      INT,
    
    -- Timing
    received_at         TIMESTAMP,
    parsed_at           TIMESTAMP,
    
    -- Audit
    created_at          TIMESTAMP,
    
    CONSTRAINT pk_response PRIMARY KEY (response_id)
)
USING DELTA
COMMENT 'Argus AI responses - raw output from OpenAI'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['response']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Views

# COMMAND ----------

# View: Runs with response summary
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_run AS
SELECT 
    r.run_id,
    r.user_id,
    r.status,
    r.started_at,
    r.completed_at,
    r.task_count,
    r.optimization_count,
    r.ai_model,
    r.total_tokens,
    r.estimated_cost_usd,
    r.ai_response_time_ms,
    r.error_message,
    resp.session_summary,
    resp.decision_count,
    r.created_at
FROM {TABLES['run']} r
LEFT JOIN {TABLES['response']} resp ON r.run_id = resp.run_id
ORDER BY r.created_at DESC
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_run")

# COMMAND ----------

# View: AI usage analytics
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_ai_usage AS
SELECT 
    r.user_id,
    DATE(r.started_at) as date,
    COUNT(*) as run_count,
    SUM(r.total_tokens) as total_tokens,
    SUM(r.estimated_cost_usd) as total_cost_usd,
    AVG(r.ai_response_time_ms) as avg_response_time_ms,
    SUM(resp.decision_count) as total_decisions,
    SUM(CASE WHEN r.status = 'completed' THEN 1 ELSE 0 END) as completed_count,
    SUM(CASE WHEN r.status = 'failed' THEN 1 ELSE 0 END) as failed_count
FROM {TABLES['run']} r
LEFT JOIN {TABLES['response']} resp ON r.run_id = resp.run_id
WHERE r.status IN ('completed', 'failed')
GROUP BY r.user_id, DATE(r.started_at)
ORDER BY date DESC
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_ai_usage")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Setup

# COMMAND ----------

print("📊 Tables created:")
for name, table in TABLES.items():
    try:
        count = spark.sql(f"SELECT COUNT(*) as cnt FROM {table}").collect()[0].cnt
        print(f"   ✓ {table}: {count} rows")
    except Exception as e:
        print(f"   ✗ {table}: Error - {e}")

# COMMAND ----------

print("\n📋 Views created:")
views = ["v_run", "v_ai_usage"]
for view in views:
    try:
        spark.sql(f"SELECT 1 FROM {CATALOG}.{SCHEMA}.{view} LIMIT 1")
        print(f"   ✓ {CATALOG}.{SCHEMA}.{view}")
    except Exception as e:
        print(f"   ✗ {CATALOG}.{SCHEMA}.{view}: Error - {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next Steps
# MAGIC 
# MAGIC After running this notebook:
# MAGIC 
# MAGIC 1. ✅ `bronze_run` table created (input)
# MAGIC 2. ✅ `bronze_response` table created (output)
# MAGIC 3. ✅ Views available
# MAGIC 4. 🔜 Run `decisions/init.py` to create `bronze_decision` table
