# Databricks notebook source
# MAGIC %md
# MAGIC # Argus - Master Initialization
# MAGIC 
# MAGIC This notebook sets up the complete Argus database structure.
# MAGIC 
# MAGIC ## Structure (Medallion Architecture)
# MAGIC 
# MAGIC ```
# MAGIC dev (catalog)
# MAGIC ├── users/                        # Identity & accounts
# MAGIC │   ├── bronze_users
# MAGIC │   └── bronze_user_email_accounts
# MAGIC │
# MAGIC ├── spheres/                      # Organization (spheres + scopes)
# MAGIC │   ├── bronze_spheres, bronze_sphere_members
# MAGIC │   ├── bronze_scopes, bronze_scope_members
# MAGIC │   ├── bronze_related_spheres, bronze_related_scopes
# MAGIC │   ├── bronze_scope_sphere_relations
# MAGIC │   └── view_bronze_* (convenience views)
# MAGIC │
# MAGIC ├── messages/                     # Email sync & classification
# MAGIC │   ├── bronze_gmail_messages
# MAGIC │   └── bronze_gmail_labels
# MAGIC │
# MAGIC ├── tasks/                        # Task management
# MAGIC │   └── bronze_tasks
# MAGIC │
# MAGIC ├── notes/                        # Notes (future)
# MAGIC └── calendar/                     # Calendar sync (future)
# MAGIC ```
# MAGIC 
# MAGIC **Naming Convention:**
# MAGIC - `bronze_*` = raw/source data tables
# MAGIC - `silver_*` = cleaned/enriched tables (future)
# MAGIC - `gold_*` = aggregated/analytics tables (future)
# MAGIC - `view_bronze_*` = convenience views on bronze layer
# MAGIC 
# MAGIC ## Usage
# MAGIC 
# MAGIC **Option 1: Run this notebook** (creates everything)
# MAGIC 
# MAGIC **Option 2: Run individual notebooks**
# MAGIC ```
# MAGIC 1. users/init.py → users/defaults.py
# MAGIC 2. spheres/init.py → spheres/defaults.py
# MAGIC 3. tasks/init.py → tasks/defaults.py
# MAGIC 4. messages/init.py
# MAGIC 4. messages/setup.py (authorize Gmail)
# MAGIC 5. messages/sync.py (fetch emails)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# Environment: "dev" or "prod"
CATALOG = "dev"

print(f"🎯 Environment: {CATALOG}")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Create Catalog

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"USE CATALOG {CATALOG}")
print(f"✓ Catalog: {CATALOG}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create Schemas

# COMMAND ----------

SCHEMAS = ['users', 'spheres', 'messages', 'tasks', 'notes', 'calendar']

for schema in SCHEMAS:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
    print(f"✓ Schema: {CATALOG}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Run Domain Init Notebooks
# MAGIC 
# MAGIC Each notebook creates its tables.

# COMMAND ----------

# Run users init
dbutils.notebook.run("users/init", timeout_seconds=300, arguments={"catalog": CATALOG})
print("✓ users/init.py completed")

# COMMAND ----------

# Run spheres init
dbutils.notebook.run("spheres/init", timeout_seconds=300, arguments={"catalog": CATALOG})
print("✓ spheres/init.py completed")

# COMMAND ----------

# Run messages init
dbutils.notebook.run("messages/init", timeout_seconds=300, arguments={"catalog": CATALOG})
print("✓ messages/init.py completed")

# COMMAND ----------

# Run tasks init
dbutils.notebook.run("tasks/init", timeout_seconds=300, arguments={"catalog": CATALOG})
print("✓ tasks/init.py completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Load Default Data (Optional)
# MAGIC 
# MAGIC Uncomment to load Robert's default data.

# COMMAND ----------

# # Load default users
# dbutils.notebook.run("users/defaults", timeout_seconds=300, arguments={"catalog": CATALOG})
# print("✓ users/defaults.py completed")

# COMMAND ----------

# # Load default spheres/scopes
# dbutils.notebook.run("spheres/defaults", timeout_seconds=300, arguments={"catalog": CATALOG})
# print("✓ spheres/defaults.py completed")

# COMMAND ----------

# # Load default tasks
# dbutils.notebook.run("tasks/defaults", timeout_seconds=300, arguments={"catalog": CATALOG})
# print("✓ tasks/defaults.py completed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 60)
print(f"ARGUS INITIALIZATION COMPLETE ({CATALOG})")
print("=" * 60)

print(f"\n📊 Schemas in {CATALOG}:")
schemas_df = spark.sql(f"SHOW SCHEMAS IN {CATALOG}")
display(schemas_df)

# COMMAND ----------

print("\n📋 Tables by schema:")
for schema in SCHEMAS:
    tables = spark.sql(f"SHOW TABLES IN {CATALOG}.{schema}").collect()
    if tables:
        print(f"\n{CATALOG}.{schema}:")
        for t in tables:
            print(f"  ✓ {t['tableName']}")
    else:
        print(f"\n{CATALOG}.{schema}: (no tables yet)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next Steps
# MAGIC 
# MAGIC 1. **Load defaults**: Uncomment and run the defaults cells above
# MAGIC 2. **Authorize Gmail**: Run `messages/setup.py`
# MAGIC 3. **Sync emails**: Run `messages/sync.py`
