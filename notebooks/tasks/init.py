# Databricks notebook source
# MAGIC %md
# MAGIC # Tasks - Table Initialization
# MAGIC 
# MAGIC Creates tables for **task management** in Argus.
# MAGIC 
# MAGIC ## Tables Created
# MAGIC 
# MAGIC | Table | Purpose |
# MAGIC |-------|---------|
# MAGIC | `bronze_tasks` | User tasks with sphere/scope classification |
# MAGIC 
# MAGIC ## Run Order
# MAGIC 
# MAGIC ```
# MAGIC 1. users/init.py + defaults.py
# MAGIC 2. spheres/init.py + defaults.py
# MAGIC 3. tasks/init.py        ← THIS NOTEBOOK
# MAGIC 4. tasks/defaults.py
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "tasks"

TABLES = {
    'tasks': f"{CATALOG}.{SCHEMA}.bronze_tasks",
}

print(f"📦 Catalog: {CATALOG}")
print(f"📁 Schema: {SCHEMA}")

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

# COMMAND ----------

# Drop old tables (without bronze_ prefix) if they exist
OLD_TABLES = [f"{CATALOG}.{SCHEMA}.tasks"]
for table in OLD_TABLES:
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    print(f"  Dropped (if existed): {table}")

# Drop current tables to reset
for table in TABLES.values():
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    print(f"  Dropped (if existed): {table}")

print("✓ Tables reset")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tasks Table
# MAGIC 
# MAGIC **Core Fields:**
# MAGIC - `task_id`: Auto-increment primary key
# MAGIC - `user_id`: Owner of the task
# MAGIC - `title`, `description`: Task content
# MAGIC - `status`: pending, in_progress, completed, cancelled
# MAGIC - `priority`: low, medium, high, urgent
# MAGIC - `energy_level`: high_focus, medium, low_energy (for AI scheduling)
# MAGIC 
# MAGIC **Scheduling:**
# MAGIC - `due_date`: Deadline
# MAGIC - `scheduled_start`, `scheduled_end`: Calendar arrangement
# MAGIC - `recurrence_rule`: RRULE for recurring tasks
# MAGIC 
# MAGIC **Dependencies & Hierarchy:**
# MAGIC - `parent_task_id`: For subtasks
# MAGIC - `blocked_by_task_ids`: JSON array of blocking task IDs
# MAGIC 
# MAGIC **AI & Context:**
# MAGIC - `ai_generated`, `ai_reasoning`: AI-suggested tasks
# MAGIC - `related_message_ids`, `related_note_ids`, `related_event_ids`: Links for AI context

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['tasks']} (
    task_id             BIGINT GENERATED ALWAYS AS IDENTITY,
    user_id             BIGINT NOT NULL,
    
    -- Content
    title               STRING NOT NULL,
    description         STRING,
    
    -- Status & Priority
    status              STRING NOT NULL,           -- pending, in_progress, completed, cancelled
    priority            STRING,                    -- low, medium, high, urgent
    estimated_minutes   INT,                       -- Time estimate for the task
    energy_level        STRING,                    -- high_focus, medium, low_energy (for AI scheduling)
    
    -- Classification (optional)
    sphere_id           STRING,                    -- FK to spheres.bronze_spheres
    scope_id            STRING,                    -- FK to spheres.bronze_scopes
    
    -- Scheduling
    due_date            DATE,                      -- Deadline
    scheduled_start     TIMESTAMP,                 -- When task is arranged in calendar
    scheduled_end       TIMESTAMP,                 -- End of scheduled block
    recurrence_rule     STRING,                    -- RRULE for recurring tasks
    
    -- Dependencies
    parent_task_id      BIGINT,                    -- Self-reference for subtasks
    blocked_by_task_ids STRING,                    -- JSON array of task_ids that block this
    
    -- Related items (for AI context)
    related_message_ids STRING,                    -- JSON array of gmail message_ids
    related_note_ids    STRING,                    -- JSON array of note/zettel IDs
    related_event_ids   STRING,                    -- JSON array of calendar event IDs
    
    -- AI & Optimization fields
    ai_generated        BOOLEAN,                   -- Was this task AI-suggested?
    ai_reasoning        STRING,                    -- Current/latest AI reasoning (for display)
    optimization_status STRING,                    -- manual_init, ai_optimized, manual_override, ai_acknowledged
    reasoning_history   STRING,                    -- JSON array of all changes (see defaults.py for schema)
    last_ai_optimization_at TIMESTAMP,             -- When AI last optimized this task
    
    -- Metadata
    tags                STRING,                    -- JSON array of tags
    source              STRING,                    -- Where task came from: manual, email, calendar, ai
    source_id           STRING,                    -- ID in source system (e.g., gmail message_id)
    
    -- Timestamps
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    completed_at        TIMESTAMP,
    
    CONSTRAINT tasks_pk PRIMARY KEY (task_id)
)
USING DELTA
COMMENT 'User tasks with sphere/scope classification and AI scheduling support'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

print(f"✓ {TABLES['tasks']} created")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 60)
print(f"TASKS SCHEMA READY ({CATALOG}.{SCHEMA})")
print("=" * 60)

print(f"\n📋 Tables:")
tables = spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}").collect()
for t in tables:
    print(f"  ✓ {t['tableName']}")

# COMMAND ----------

# Show table schema
print(f"\n📊 {TABLES['tasks']} schema:")
display(spark.sql(f"DESCRIBE {TABLES['tasks']}"))
