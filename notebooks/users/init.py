# Databricks notebook source
# MAGIC %md
# MAGIC # Users - Table Initialization
# MAGIC 
# MAGIC This notebook creates tables for **user management** in Argus.
# MAGIC 
# MAGIC ## Tables Created
# MAGIC 
# MAGIC | Table | Purpose |
# MAGIC |-------|---------|
# MAGIC | `users` | User profiles and preferences |
# MAGIC | `user_email_accounts` | Gmail accounts linked to users |
# MAGIC 
# MAGIC ## Run Order
# MAGIC 
# MAGIC ```
# MAGIC 1. users/init.py        ← THIS NOTEBOOK (run first)
# MAGIC 2. users/defaults.py
# MAGIC 3. spheres_scopes/init.py
# MAGIC 4. spheres_scopes/defaults.py
# MAGIC 5. emails/init.py
# MAGIC ...
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# Accept catalog from parent notebook or default to "dev"
dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "users"

TABLES = {
    'users': f"{CATALOG}.{SCHEMA}.bronze_users",
    'user_email_accounts': f"{CATALOG}.{SCHEMA}.bronze_user_email_accounts",
}

print(f"📦 Catalog: {CATALOG}")
print(f"📁 Schema: {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Catalog and Schema (if needed)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"✓ {CATALOG}.{SCHEMA} ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset Tables (Development)
# MAGIC 
# MAGIC Drop old tables (with or without bronze_ prefix) before creating new ones.

# COMMAND ----------

# Drop old tables (without bronze_ prefix) if they exist
OLD_TABLES = [
    f"{CATALOG}.{SCHEMA}.users",
    f"{CATALOG}.{SCHEMA}.user_email_accounts",
]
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
# MAGIC ## 1. Users Table
# MAGIC 
# MAGIC Core user profile information.
# MAGIC 
# MAGIC **Key Fields:**
# MAGIC - `user_id`: Auto-increment integer ID
# MAGIC - `username`: Unique string identifier (e.g., `robert`, `sarah`)
# MAGIC - `primary_email`: Main email (user can link multiple accounts)
# MAGIC - `display_name`: Name shown in the UI
# MAGIC - `preferences`: JSON blob for UI preferences AND AI settings

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['users']} (
    user_id             BIGINT GENERATED ALWAYS AS IDENTITY,
    username            STRING NOT NULL,
    primary_email       STRING NOT NULL,
    display_name        STRING,
    avatar_url          STRING,
    timezone            STRING,
    preferences         STRING,       -- JSON: UI prefs, theme, AI config, etc.
    is_active           BOOLEAN,
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    last_login_at       TIMESTAMP,
    
    CONSTRAINT users_pk PRIMARY KEY (user_id)
    -- Note: UNIQUE constraint on username enforced at application level
    -- (Databricks requires spark.databricks.sql.dsv2.unique.enabled = true)
)
USING DELTA
COMMENT 'User profiles and preferences'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['users']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. User Email Accounts Table
# MAGIC 
# MAGIC Maps users to their connected Gmail accounts.
# MAGIC A user can have multiple email accounts (personal, work, school).
# MAGIC 
# MAGIC **Key Fields:**
# MAGIC - `user_id`: References users table (BIGINT)
# MAGIC - `account_id`: Short identifier (e.g., `personal`, `work`)
# MAGIC - `email`: The actual Gmail address
# MAGIC - `token_path`: Where OAuth token is stored
# MAGIC - `is_primary`: Which account is the main one

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['user_email_accounts']} (
    user_id             BIGINT NOT NULL,  -- FK to users.user_id
    account_id          STRING NOT NULL,  -- personal, work, harvard, etc.
    email               STRING NOT NULL,
    token_path          STRING,           -- Path to OAuth token file
    is_primary          BOOLEAN,
    is_active           BOOLEAN,
    sync_enabled        BOOLEAN,          -- Include in sync jobs
    last_sync_at        TIMESTAMP,
    created_at          TIMESTAMP,
    
    CONSTRAINT user_email_accounts_pk PRIMARY KEY (user_id, account_id)
)
USING DELTA
COMMENT 'Gmail accounts linked to users for email sync'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['user_email_accounts']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 60)
print("USERS INITIALIZATION COMPLETE")
print("=" * 60)
print("\nTables created:")
for name, table in TABLES.items():
    print(f"  ✓ {table}")

print("\n→ Next: Run users/defaults.py to add your user data")
