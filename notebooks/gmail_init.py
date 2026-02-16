# Databricks notebook source
# MAGIC %md
# MAGIC # Argus Table Initialization
# MAGIC 
# MAGIC **Run once** to create all tables for multi-user Argus:
# MAGIC 
# MAGIC | Table | Purpose |
# MAGIC |-------|---------|
# MAGIC | `users` | User profiles |
# MAGIC | `user_email_accounts` | Which Gmail accounts belong to which user |
# MAGIC | `gmail_messages` | Email content + AI processing |
# MAGIC | `gmail_labels` | Label mappings (spheres/scopes) |
# MAGIC 
# MAGIC **Architecture:** Multi-user ready with `user_id` on all tables.

# COMMAND ----------

# Configuration
CATALOG = "dev"
SCHEMA = "argus"

TABLES = {
    "users": f"{CATALOG}.{SCHEMA}.users",
    "user_email_accounts": f"{CATALOG}.{SCHEMA}.user_email_accounts",
    "gmail_messages": f"{CATALOG}.{SCHEMA}.gmail_messages",
    "gmail_labels": f"{CATALOG}.{SCHEMA}.gmail_labels",
}

print("Will create:")
for name, table in TABLES.items():
    print(f"  - {table}")

# COMMAND ----------

# Create schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"✓ Schema ready: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Users Table
# MAGIC 
# MAGIC Core user profiles. Each user gets a unique `user_id`.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['users']} (
    -- Identity
    user_id             STRING NOT NULL     COMMENT 'Unique user identifier (e.g., robert, sarah)',
    
    -- Profile
    display_name        STRING              COMMENT 'Display name',
    email               STRING              COMMENT 'Primary email (for notifications)',
    timezone            STRING DEFAULT 'America/New_York' COMMENT 'User timezone',
    
    -- Settings
    settings            STRING              COMMENT 'JSON blob of user preferences',
    
    -- Status
    is_active           BOOLEAN DEFAULT true,
    created_at          TIMESTAMP DEFAULT current_timestamp(),
    updated_at          TIMESTAMP,
    last_login_at       TIMESTAMP,
    
    -- Constraints
    CONSTRAINT users_pk PRIMARY KEY (user_id)
)
USING DELTA
COMMENT 'Argus user profiles'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

print(f"✓ Created: {TABLES['users']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## User Email Accounts Table
# MAGIC 
# MAGIC Maps users to their Gmail accounts. One user can have multiple accounts.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['user_email_accounts']} (
    -- Identity
    user_id             STRING NOT NULL     COMMENT 'FK to users.user_id',
    account_id          STRING NOT NULL     COMMENT 'Account identifier (e.g., personal, work)',
    
    -- Gmail Info
    email_address       STRING NOT NULL     COMMENT 'Full email address',
    account_type        STRING DEFAULT 'gmail' COMMENT 'gmail | workspace',
    
    -- Token Storage
    token_path          STRING              COMMENT 'Path to OAuth token file',
    token_expires_at    TIMESTAMP           COMMENT 'When token expires',
    
    -- Sync Settings
    sync_enabled        BOOLEAN DEFAULT true,
    sync_labels         BOOLEAN DEFAULT true COMMENT 'Also sync labels for this account',
    last_sync_at        TIMESTAMP,
    last_sync_status    STRING              COMMENT 'success | error | partial',
    last_sync_error     STRING,
    
    -- Tracking
    created_at          TIMESTAMP DEFAULT current_timestamp(),
    updated_at          TIMESTAMP,
    
    -- Constraints
    CONSTRAINT user_email_accounts_pk PRIMARY KEY (user_id, account_id)
)
USING DELTA
COMMENT 'User Gmail account mappings'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

print(f"✓ Created: {TABLES['user_email_accounts']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gmail Labels Table

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['gmail_labels']} (
    -- Multi-user identity
    user_id             STRING NOT NULL     COMMENT 'FK to users.user_id',
    account_id          STRING NOT NULL     COMMENT 'Gmail account identifier',
    label_id            STRING NOT NULL     COMMENT 'Gmail label ID',
    
    -- Label Info (from Gmail API)
    name                STRING NOT NULL     COMMENT 'Full label name (e.g., Work/Projects)',
    label_type          STRING              COMMENT 'system | user',
    message_list_visibility STRING,
    label_list_visibility STRING,
    
    -- Parsed Hierarchy
    depth               INT                 COMMENT 'Nesting depth (0=top level sphere)',
    parent_name         STRING              COMMENT 'Parent label name',
    leaf_name           STRING              COMMENT 'Just the last segment',
    
    -- Argus Mapping
    is_sphere           BOOLEAN DEFAULT false COMMENT 'Is this a top-level sphere?',
    is_scope            BOOLEAN DEFAULT false COMMENT 'Is this a scope under a sphere?',
    sphere_name         STRING              COMMENT 'Derived sphere name',
    scope_name          STRING              COMMENT 'Derived scope name',
    color               STRING              COMMENT 'Display color (hex)',
    
    -- Stats (from Gmail)
    messages_total      BIGINT,
    messages_unread     BIGINT,
    threads_total       BIGINT,
    threads_unread      BIGINT,
    
    -- Tracking
    fetched_at          TIMESTAMP,
    created_at          TIMESTAMP DEFAULT current_timestamp(),
    updated_at          TIMESTAMP,
    
    -- Constraints
    CONSTRAINT gmail_labels_pk PRIMARY KEY (user_id, account_id, label_id)
)
USING DELTA
COMMENT 'Gmail label mappings per user'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

print(f"✓ Created: {TABLES['gmail_labels']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gmail Messages Table

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['gmail_messages']} (
    -- Multi-user identity
    user_id             STRING NOT NULL     COMMENT 'FK to users.user_id',
    account_id          STRING NOT NULL     COMMENT 'Gmail account identifier',
    message_id          STRING NOT NULL     COMMENT 'Gmail message ID',
    thread_id           STRING              COMMENT 'Gmail thread ID',
    
    -- Email Content
    subject             STRING,
    from_email          STRING,
    to_email            STRING,
    cc_email            STRING,
    body_text           STRING              COMMENT 'Plain text body (max 10KB)',
    snippet             STRING,
    
    -- Gmail Metadata
    label_ids           ARRAY<STRING>,
    internal_date       TIMESTAMP,
    date_header         STRING,
    size_estimate       INT,
    is_unread           BOOLEAN,
    is_important        BOOLEAN,
    is_starred          BOOLEAN,
    
    -- Threading
    in_reply_to         STRING,
    references          STRING,
    
    -- Sync Tracking
    fetched_at          TIMESTAMP,
    sync_id             STRING,
    
    -- AI Classification
    classification_status STRING DEFAULT 'pending',
    scope_id            STRING,
    sphere_id           STRING,
    priority            INT,
    action_type         STRING,
    action_urgency      STRING,
    
    -- AI Outputs
    ai_summary          STRING,
    ai_key_points       ARRAY<STRING>,
    ai_action_items     ARRAY<STRING>,
    ai_sentiment        STRING,
    ai_draft_id         STRING,
    ai_confidence       DOUBLE,
    processed_at        TIMESTAMP,
    processed_by        STRING,
    
    -- Change Tracking
    created_at          TIMESTAMP DEFAULT current_timestamp(),
    updated_at          TIMESTAMP,
    
    -- Constraints  
    CONSTRAINT gmail_messages_pk PRIMARY KEY (user_id, account_id, message_id)
)
USING DELTA
COMMENT 'Gmail messages per user with AI processing fields'
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
)
CLUSTER BY (user_id, account_id, internal_date)
""")

print(f"✓ Created: {TABLES['gmail_messages']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Initial Users
# MAGIC 
# MAGIC Add yourself and your partner.

# COMMAND ----------

# Add users (modify these for your setup)
from pyspark.sql.functions import current_timestamp

users_data = [
    ("robert", "Robert Roessler", "rob3rtroessler@gmail.com"),
    # ("partner", "Partner Name", "partner@email.com"),  # Uncomment when ready
]

for user_id, display_name, email in users_data:
    spark.sql(f"""
        MERGE INTO {TABLES['users']} AS target
        USING (SELECT '{user_id}' as user_id, '{display_name}' as display_name, '{email}' as email) AS source
        ON target.user_id = source.user_id
        WHEN NOT MATCHED THEN INSERT (user_id, display_name, email)
        VALUES (source.user_id, source.display_name, source.email)
    """)
    print(f"✓ User ready: {user_id}")

# COMMAND ----------

# Add Robert's email accounts
accounts_data = [
    ("robert", "personal", "rob3rtroessler@gmail.com"),
    ("robert", "work", "rroessler@codametrix.com"),
    ("robert", "harvard", "robertroessler@g.harvard.edu"),
]

TOKEN_BASE = "/Workspace/Users/rob3rtroessler@gmail.com/notebooks"

for user_id, account_id, email_address in accounts_data:
    token_path = f"{TOKEN_BASE}/gmail_token_{user_id}_{account_id}.json"
    
    spark.sql(f"""
        MERGE INTO {TABLES['user_email_accounts']} AS target
        USING (SELECT 
            '{user_id}' as user_id, 
            '{account_id}' as account_id, 
            '{email_address}' as email_address,
            '{token_path}' as token_path
        ) AS source
        ON target.user_id = source.user_id AND target.account_id = source.account_id
        WHEN NOT MATCHED THEN INSERT (user_id, account_id, email_address, token_path)
        VALUES (source.user_id, source.account_id, source.email_address, source.token_path)
    """)
    print(f"✓ Account ready: {user_id}/{account_id} ({email_address})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Setup

# COMMAND ----------

print("👤 Users:")
display(spark.sql(f"SELECT * FROM {TABLES['users']}"))

# COMMAND ----------

print("📧 Email Accounts:")
display(spark.sql(f"SELECT * FROM {TABLES['user_email_accounts']}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Adding Your Partner Later
# MAGIC 
# MAGIC When ready, run:
# MAGIC 
# MAGIC ```python
# MAGIC # Add partner as user
# MAGIC spark.sql("""
# MAGIC     INSERT INTO dev.argus.users (user_id, display_name, email)
# MAGIC     VALUES ('partner', 'Partner Name', 'partner@email.com')
# MAGIC """)
# MAGIC 
# MAGIC # Add partner's email accounts
# MAGIC spark.sql("""
# MAGIC     INSERT INTO dev.argus.user_email_accounts (user_id, account_id, email_address, token_path)
# MAGIC     VALUES ('partner', 'main', 'partner@gmail.com', '/path/to/token.json')
# MAGIC """)
# MAGIC ```
# MAGIC 
# MAGIC Then run `gmail_setup` for their accounts.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Row-Level Security (Future)
# MAGIC 
# MAGIC When you're ready to enforce access controls:
# MAGIC 
# MAGIC ```sql
# MAGIC -- Create filter function
# MAGIC CREATE FUNCTION argus.user_row_filter(row_user_id STRING)
# MAGIC RETURN row_user_id = current_user() OR is_account_group_member('argus_admins');
# MAGIC 
# MAGIC -- Apply to tables
# MAGIC ALTER TABLE dev.argus.gmail_messages SET ROW FILTER argus.user_row_filter ON (user_id);
# MAGIC ALTER TABLE dev.argus.gmail_labels SET ROW FILTER argus.user_row_filter ON (user_id);
# MAGIC ```
# MAGIC 
# MAGIC This ensures users only see their own data.
