# Databricks notebook source
# MAGIC %md
# MAGIC # Messages - Table Initialization
# MAGIC 
# MAGIC Creates tables for storing Gmail data synced from user accounts.
# MAGIC 
# MAGIC ## Tables Created
# MAGIC 
# MAGIC | Table | Purpose |
# MAGIC |-------|---------|
# MAGIC | `gmail_messages` | Email messages from all synced accounts |
# MAGIC | `gmail_labels` | Gmail labels mapped to Argus spheres/scopes |
# MAGIC 
# MAGIC ## Data Flow
# MAGIC 
# MAGIC ```
# MAGIC Gmail API → sync.py → gmail_messages / gmail_labels tables
# MAGIC ```
# MAGIC 
# MAGIC ## Run Order
# MAGIC 
# MAGIC ```
# MAGIC 1. users/init.py + defaults.py (creates user_email_accounts)
# MAGIC 2. messages/init.py  ← THIS NOTEBOOK
# MAGIC 3. messages/setup.py (one-time OAuth for each account)
# MAGIC 4. messages/sync.py  (fetch emails - run manually or scheduled)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# Accept catalog from parent notebook or default to "dev"
dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "messages"

TABLES = {
    'gmail_messages': f"{CATALOG}.{SCHEMA}.bronze_gmail_messages",
    'gmail_labels': f"{CATALOG}.{SCHEMA}.bronze_gmail_labels",
}

print(f"📦 Catalog: {CATALOG}")
print(f"📁 Schema: {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset Tables (Development)

# COMMAND ----------

# Drop old tables (without bronze_ prefix) if they exist
OLD_TABLES = [
    f"{CATALOG}.{SCHEMA}.gmail_messages",
    f"{CATALOG}.{SCHEMA}.gmail_labels",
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
# MAGIC ## 1. Gmail Messages Table
# MAGIC 
# MAGIC Stores email messages fetched from Gmail.
# MAGIC 
# MAGIC **Key Fields:**
# MAGIC - `user_id`, `account_id`, `message_id`: Composite primary key
# MAGIC - Gmail metadata: subject, from, to, date, labels, etc.
# MAGIC - AI fields: `sphere_id`, `scope_id`, `ai_classification`, `ai_summary`
# MAGIC 
# MAGIC **Note:** Gmail remains source of truth for email state.
# MAGIC Delta Lake stores AI enrichments and classifications.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['gmail_messages']} (
    -- Keys
    user_id             BIGINT NOT NULL,  -- FK to users.user_id
    account_id          STRING NOT NULL,
    message_id          STRING NOT NULL,
    thread_id           STRING,
    
    -- Gmail metadata
    label_ids           STRING,           -- JSON array of Gmail label IDs
    snippet             STRING,
    subject             STRING,
    from_email          STRING,
    to_email            STRING,
    cc_email            STRING,
    date_header         STRING,
    in_reply_to         STRING,
    references          STRING,
    internal_date       TIMESTAMP,
    body_text           STRING,
    size_estimate       BIGINT,
    
    -- Gmail flags
    is_unread           BOOLEAN,
    is_important        BOOLEAN,
    is_starred          BOOLEAN,
    
    -- Argus AI enrichment (our source of truth)
    sphere_id           STRING,           -- Classified sphere
    scope_id            STRING,           -- Classified scope
    ai_classification   STRING,           -- JSON: classification details
    ai_summary          STRING,           -- AI-generated summary
    ai_action_items     STRING,           -- JSON: extracted action items
    ai_priority         DOUBLE,           -- AI-calculated priority score
    ai_sentiment        STRING,           -- positive/negative/neutral
    
    -- Tracking
    sync_id             STRING,           -- Which sync batch
    fetched_at          TIMESTAMP,
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    
    CONSTRAINT gmail_messages_pk PRIMARY KEY (user_id, account_id, message_id)
)
USING DELTA
COMMENT 'Gmail messages synced from user accounts'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['gmail_messages']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gmail Labels Table
# MAGIC 
# MAGIC Maps Gmail labels to Argus spheres and scopes.
# MAGIC 
# MAGIC **Gmail Label Hierarchy:**
# MAGIC - `Work` (depth=0) → mapped to sphere
# MAGIC - `Work/Argus` (depth=1) → mapped to scope
# MAGIC - `Work/Argus/Urgent` (depth=2) → sub-scope or tag
# MAGIC 
# MAGIC **Key Fields:**
# MAGIC - `is_sphere`, `is_scope`: Whether this label maps to Argus entities
# MAGIC - `sphere_name`, `scope_name`: Derived names for mapping
# MAGIC - `messages_total`, `messages_unread`: Gmail stats

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['gmail_labels']} (
    -- Keys
    user_id             BIGINT NOT NULL,  -- FK to users.user_id
    account_id          STRING NOT NULL,
    label_id            STRING NOT NULL,
    
    -- Gmail metadata
    name                STRING NOT NULL,
    label_type          STRING,           -- system | user
    message_list_visibility STRING,
    label_list_visibility STRING,
    color               STRING,           -- Gmail label color
    
    -- Hierarchy parsing
    depth               INT,              -- 0=top-level, 1=child, etc.
    parent_name         STRING,           -- Parent label name
    leaf_name           STRING,           -- Just the final part
    
    -- Argus mapping
    is_sphere           BOOLEAN,          -- Maps to a sphere?
    is_scope            BOOLEAN,          -- Maps to a scope?
    sphere_name         STRING,           -- Derived sphere name
    scope_name          STRING,           -- Derived scope name
    sphere_id           STRING,           -- Linked Argus sphere
    scope_id            STRING,           -- Linked Argus scope
    
    -- Stats from Gmail
    messages_total      BIGINT,
    messages_unread     BIGINT,
    threads_total       BIGINT,
    threads_unread      BIGINT,
    
    -- Tracking
    fetched_at          TIMESTAMP,
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    
    CONSTRAINT gmail_labels_pk PRIMARY KEY (user_id, account_id, label_id)
)
USING DELTA
COMMENT 'Gmail labels mapped to Argus spheres and scopes'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['gmail_labels']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 60)
print("EMAILS INITIALIZATION COMPLETE")
print("=" * 60)
print("\nTables created:")
for name, table in TABLES.items():
    print(f"  ✓ {table}")

print("\n→ Next steps:")
print("   1. Run emails/setup.py to authorize your Gmail accounts")
print("   2. Run emails/sync.py to fetch emails")
