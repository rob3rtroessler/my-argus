# Databricks notebook source
# MAGIC %md
# MAGIC # Decisions - Table Initialization
# MAGIC 
# MAGIC Creates the **decision** table for Argus AI.
# MAGIC 
# MAGIC ## Table Created
# MAGIC 
# MAGIC | Table | Purpose |
# MAGIC |-------|---------|
# MAGIC | `bronze_decision` | Parsed decisions for user review (accept/reject) |
# MAGIC 
# MAGIC ## Data Flow
# MAGIC 
# MAGIC ```
# MAGIC bronze_run (input)         ← core/init.py
# MAGIC      │
# MAGIC      ▼ [AI Call]
# MAGIC bronze_response (output)   ← core/init.py
# MAGIC      │
# MAGIC      ▼ [Parse]
# MAGIC bronze_decision            ← THIS NOTEBOOK
# MAGIC ```
# MAGIC 
# MAGIC ## Run Order
# MAGIC 
# MAGIC ```
# MAGIC 1. users/init.py + defaults.py
# MAGIC 2. spheres/init.py + defaults.py
# MAGIC 3. tasks/init.py + defaults.py
# MAGIC 4. core/init.py             (run + response tables - MUST RUN FIRST)
# MAGIC 5. decisions/init.py        ← THIS NOTEBOOK
# MAGIC ```
# MAGIC 
# MAGIC **Note:** Run `core/init.py` first to create `bronze_run` and `bronze_response` tables.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "decisions"

RUN_TABLE = f"{CATALOG}.{SCHEMA}.bronze_run"
RESPONSE_TABLE = f"{CATALOG}.{SCHEMA}.bronze_response"
DECISION_TABLE = f"{CATALOG}.{SCHEMA}.bronze_decision"

print(f"📦 Catalog: {CATALOG}")
print(f"📁 Schema: {SCHEMA}")
print(f"📋 Tables:")
print(f"   - {RUN_TABLE} (created by core/init.py)")
print(f"   - {RESPONSE_TABLE} (created by core/init.py)")
print(f"   - {DECISION_TABLE} (this notebook)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Core Tables Exist

# COMMAND ----------

try:
    spark.sql(f"SELECT 1 FROM {RUN_TABLE} LIMIT 1")
    print(f"✓ {RUN_TABLE} exists")
except Exception as e:
    print(f"⚠️ {RUN_TABLE} does not exist!")
    print(f"   Run core/init.py first.")
    raise Exception("bronze_run table must exist")

try:
    spark.sql(f"SELECT 1 FROM {RESPONSE_TABLE} LIMIT 1")
    print(f"✓ {RESPONSE_TABLE} exists")
except Exception as e:
    print(f"⚠️ {RESPONSE_TABLE} does not exist!")
    print(f"   Run core/init.py first.")
    raise Exception("bronze_response table must exist")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset Table (Development)
# MAGIC 
# MAGIC ⚠️ This drops and recreates the table. All decision data will be lost!

# COMMAND ----------

spark.sql(f"DROP TABLE IF EXISTS {DECISION_TABLE}")
print(f"  Dropped (if existed): {DECISION_TABLE}")
print("✓ Table reset")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Decision Table
# MAGIC 
# MAGIC Stores **parsed decisions** extracted from the AI response.
# MAGIC 
# MAGIC Each row = one decision for user to review.
# MAGIC 
# MAGIC **Decision Types:**
# MAGIC - `optimize`: Improve an existing task/event/message
# MAGIC - `create`: Suggest a new task/event
# MAGIC - `archive`: Suggest archiving/completing something
# MAGIC 
# MAGIC **User Actions:**
# MAGIC - `pending`: Awaiting review
# MAGIC - `accepted`: User approved, apply changes
# MAGIC - `rejected`: User declined
# MAGIC - `modified`: User accepted with modifications

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DECISION_TABLE} (
    -- Identity
    decision_id         STRING NOT NULL,
    run_id              STRING NOT NULL,
    response_id         STRING NOT NULL,
    user_id             INT NOT NULL,
    
    -- Decision details
    action              STRING NOT NULL,          -- optimize, create, archive
    entity_type         STRING NOT NULL,          -- task, event, message
    entity_id           STRING,                   -- null for create actions
    scope_id            STRING,                   -- which scope this relates to
    
    -- AI reasoning
    certainty           DECIMAL(3, 2),            -- 0.00 to 1.00
    reasoning_summary   STRING,
    
    -- Proposed entity (full JSON, ready to save)
    proposed_entity     STRING,
    
    -- Changes (JSON array of field/from/to)
    changes             STRING,
    
    -- User response (pending, accepted, rejected, modified)
    user_action         STRING,
    user_modified_entity STRING,                  -- If user modified the proposal
    user_feedback       STRING,                   -- Optional feedback
    actioned_at         TIMESTAMP,
    
    -- Applied tracking
    applied             BOOLEAN,                  -- Was this decision applied to the entity?
    applied_at          TIMESTAMP,
    
    -- Audit
    created_at          TIMESTAMP,
    
    CONSTRAINT pk_decision PRIMARY KEY (decision_id)
)
USING DELTA
COMMENT 'AI decisions for user review - accept, reject, or modify'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {DECISION_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Views

# COMMAND ----------

# View: Runs with decision summary
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_run_summary AS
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
    resp.session_summary,
    resp.decision_count,
    -- Count decisions by user action
    COUNT(CASE WHEN d.user_action = 'accepted' THEN 1 END) as accepted_count,
    COUNT(CASE WHEN d.user_action = 'rejected' THEN 1 END) as rejected_count,
    COUNT(CASE WHEN d.user_action = 'pending' THEN 1 END) as pending_count,
    COUNT(CASE WHEN d.applied = true THEN 1 END) as applied_count
FROM {RUN_TABLE} r
LEFT JOIN {RESPONSE_TABLE} resp ON r.run_id = resp.run_id
LEFT JOIN {DECISION_TABLE} d ON r.run_id = d.run_id
GROUP BY r.run_id, r.user_id, r.status, r.started_at, r.completed_at,
         r.task_count, r.optimization_count, r.ai_model, r.total_tokens,
         r.estimated_cost_usd, r.ai_response_time_ms, resp.session_summary, resp.decision_count
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_run_summary")

# COMMAND ----------

# View: Pending decisions for review
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_pending_decision AS
SELECT 
    d.*,
    resp.session_summary,
    r.started_at as run_started_at
FROM {DECISION_TABLE} d
JOIN {RESPONSE_TABLE} resp ON d.response_id = resp.response_id
JOIN {RUN_TABLE} r ON d.run_id = r.run_id
WHERE d.user_action = 'pending'
ORDER BY d.created_at DESC
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_pending_decision")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Setup

# COMMAND ----------

print("📊 Tables:")
for table in [RUN_TABLE, RESPONSE_TABLE, DECISION_TABLE]:
    try:
        count = spark.sql(f"SELECT COUNT(*) as cnt FROM {table}").collect()[0].cnt
        print(f"   ✓ {table}: {count} rows")
    except Exception as e:
        print(f"   ✗ {table}: Error - {e}")

# COMMAND ----------

print("\n📋 Views:")
views = ["v_run", "v_run_summary", "v_pending_decision", "v_ai_usage"]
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
# MAGIC 1. ✅ `bronze_decision` table created
# MAGIC 2. ✅ Views `v_run_summary` and `v_pending_decision` created
# MAGIC 3. 🔜 Test the "GO ARGUS" flow in the app
