# Databricks notebook source
# MAGIC %md
# MAGIC # Users - Default Data
# MAGIC 
# MAGIC Populates user tables with default data for development.
# MAGIC 
# MAGIC **Users created:**
# MAGIC - `robert` - Robert Roessler
# MAGIC - `sherry` - Sherry Pan
# MAGIC 
# MAGIC **Run after:** `users/init.py`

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
# MAGIC ## Users
# MAGIC 
# MAGIC Primary user + test user for development.
# MAGIC 
# MAGIC **Note:** `user_id` is auto-increment, so we use `username` for matching.

# COMMAND ----------

import json

USERS = [
    {
        'username': 'robert',
        'primary_email': 'rob3rtroessler@gmail.com',
        'display_name': 'Robert Roessler',
        'timezone': 'America/New_York',
        'preferences': json.dumps({
            "theme": "light",
            "sidebar_collapsed": False,
            "ai": {
                "default_model": "gpt-4",
                "verbose_reasoning": True
            }
        }),
        'is_active': True,
    },
    {
        'username': 'sherry',
        'primary_email': 's1h1erry@gmail.com',
        'display_name': 'Sherry Pan',
        'timezone': 'America/New_York',
        'preferences': json.dumps({
            "theme": "light",
            "sidebar_collapsed": False,
            "ai": {
                "default_model": "gpt-4",
                "verbose_reasoning": True
            }
        }),
        'is_active': True,
    },
]

for user in USERS:
    # Escape single quotes in JSON
    prefs_escaped = user['preferences'].replace("'", "''")
    
    spark.sql(f"""
        MERGE INTO {TABLES['users']} AS target
        USING (SELECT 
            '{user['username']}' as username,
            '{user['primary_email']}' as primary_email,
            '{user['display_name']}' as display_name,
            '{user['timezone']}' as timezone,
            '{prefs_escaped}' as preferences,
            {str(user['is_active']).lower()} as is_active,
            current_timestamp() as created_at
        ) AS source
        ON target.username = source.username
        WHEN MATCHED THEN UPDATE SET
            primary_email = source.primary_email,
            display_name = source.display_name,
            timezone = source.timezone,
            preferences = source.preferences,
            is_active = source.is_active,
            updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (username, primary_email, display_name, timezone, preferences, is_active, created_at)
        VALUES (source.username, source.primary_email, source.display_name, source.timezone, source.preferences, source.is_active, source.created_at)
    """)
    print(f"  ✓ {user['display_name']} ({user['username']})")

print(f"✓ {len(USERS)} users upserted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Robert's Email Accounts
# MAGIC 
# MAGIC Your three Gmail accounts for email sync.

# COMMAND ----------

# Get Robert's user_id
robert_id = spark.sql(f"SELECT user_id FROM {TABLES['users']} WHERE username = 'robert'").collect()[0]['user_id']
print(f"Robert's user_id: {robert_id}")

ROBERT_EMAIL_ACCOUNTS = [
    {
        'account_id': 'personal',
        'email': 'rob3rtroessler@gmail.com',
        'is_primary': True,
        'sync_enabled': True,
    },
    {
        'account_id': 'work',
        'email': 'rroessler@codametrix.com',
        'is_primary': False,
        'sync_enabled': True,
    },
    {
        'account_id': 'harvard',
        'email': 'robertroessler@g.harvard.edu',
        'is_primary': False,
        'sync_enabled': True,
    },
]

TOKEN_BASE = '/Workspace/Users/rob3rtroessler@gmail.com/tokens'

for account in ROBERT_EMAIL_ACCOUNTS:
    token_path = f"{TOKEN_BASE}/gmail_token_{robert_id}_{account['account_id']}.json"
    
    spark.sql(f"""
        MERGE INTO {TABLES['user_email_accounts']} AS target
        USING (SELECT 
            {robert_id} as user_id,
            '{account['account_id']}' as account_id,
            '{account['email']}' as email,
            '{token_path}' as token_path,
            {str(account['is_primary']).lower()} as is_primary,
            true as is_active,
            {str(account['sync_enabled']).lower()} as sync_enabled,
            current_timestamp() as created_at
        ) AS source
        ON target.user_id = source.user_id AND target.account_id = source.account_id
        WHEN MATCHED THEN UPDATE SET
            email = source.email,
            token_path = source.token_path,
            is_primary = source.is_primary,
            is_active = source.is_active,
            sync_enabled = source.sync_enabled
        WHEN NOT MATCHED THEN INSERT (user_id, account_id, email, token_path, is_primary, is_active, sync_enabled, created_at)
        VALUES (source.user_id, source.account_id, source.email, source.token_path, source.is_primary, source.is_active, source.sync_enabled, source.created_at)
    """)
    print(f"  ✓ robert/{account['account_id']} ({account['email']})")

print(f"✓ {len(ROBERT_EMAIL_ACCOUNTS)} email accounts for robert")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sherry's Email Accounts
# MAGIC 
# MAGIC Sherry's Gmail account.

# COMMAND ----------

# Get Sherry's user_id
sherry_id = spark.sql(f"SELECT user_id FROM {TABLES['users']} WHERE username = 'sherry'").collect()[0]['user_id']
print(f"Sherry's user_id: {sherry_id}")

SHERRY_EMAIL_ACCOUNTS = [
    {
        'account_id': 'personal',
        'email': 's1h1erry@gmail.com',
        'is_primary': True,
        'sync_enabled': True,
    },
]

for account in SHERRY_EMAIL_ACCOUNTS:
    token_path = f"{TOKEN_BASE}/gmail_token_{sherry_id}_{account['account_id']}.json"
    
    spark.sql(f"""
        MERGE INTO {TABLES['user_email_accounts']} AS target
        USING (SELECT 
            {sherry_id} as user_id,
            '{account['account_id']}' as account_id,
            '{account['email']}' as email,
            '{token_path}' as token_path,
            {str(account['is_primary']).lower()} as is_primary,
            true as is_active,
            {str(account['sync_enabled']).lower()} as sync_enabled,
            current_timestamp() as created_at
        ) AS source
        ON target.user_id = source.user_id AND target.account_id = source.account_id
        WHEN MATCHED THEN UPDATE SET
            email = source.email,
            token_path = source.token_path,
            is_primary = source.is_primary,
            is_active = source.is_active,
            sync_enabled = source.sync_enabled
        WHEN NOT MATCHED THEN INSERT (user_id, account_id, email, token_path, is_primary, is_active, sync_enabled, created_at)
        VALUES (source.user_id, source.account_id, source.email, source.token_path, source.is_primary, source.is_active, source.sync_enabled, source.created_at)
    """)
    print(f"  ✓ sherry/{account['account_id']} ({account['email']})")

print(f"✓ {len(SHERRY_EMAIL_ACCOUNTS)} email accounts for sherry")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

print("=" * 60)
print("DEFAULT USER DATA LOADED")
print("=" * 60)

print("\n👤 Users:")
display(spark.sql(f"SELECT user_id, username, display_name, primary_email, is_active FROM {TABLES['users']}"))

# COMMAND ----------

print("📧 Email Accounts:")
display(spark.sql(f"""
    SELECT user_id, account_id, email, is_primary, sync_enabled 
    FROM {TABLES['user_email_accounts']}
    ORDER BY user_id, is_primary DESC
"""))

# COMMAND ----------

print("\n→ Next: Run spheres_scopes/init.py and spheres_scopes/defaults.py")
