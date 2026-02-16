# Databricks notebook source
# MAGIC %md
# MAGIC # Gmail Sync
# MAGIC 
# MAGIC Fetches emails and labels for a user's Gmail accounts.
# MAGIC 
# MAGIC **Prerequisites:**
# MAGIC 1. Run `users/init.py` + `users/defaults.py`
# MAGIC 2. Run `messages/init.py`
# MAGIC 3. Run `messages/setup.py` (authorize accounts)
# MAGIC 
# MAGIC **Usage:**
# MAGIC - **Initial fetch**: Set `days_back` to 30-90
# MAGIC - **Hourly sync**: Set `days_back` to 1-2

# COMMAND ----------

# Widgets
dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
dbutils.widgets.text("username", "robert", "Username")
dbutils.widgets.text("days_back", "7", "Days to fetch")
dbutils.widgets.text("max_results", "1000", "Max emails per account")
dbutils.widgets.text("query_filter", "", "Gmail query filter")

# COMMAND ----------

# Install packages
%pip install --quiet google-auth google-auth-oauthlib google-auth-httplib2 google-api-python-client

dbutils.library.restartPython()

# COMMAND ----------

# =============================================================================
# CONFIGURATION
# =============================================================================

import os
import json
import uuid
from datetime import datetime, timedelta, timezone
import base64
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build

# From widgets
CATALOG = dbutils.widgets.get("catalog")
USERNAME = dbutils.widgets.get("username")
DAYS_TO_FETCH = int(dbutils.widgets.get("days_back"))
MAX_RESULTS = int(dbutils.widgets.get("max_results"))
QUERY_FILTER = dbutils.widgets.get("query_filter").strip()

# Tables (cross-schema references)
USERS_TABLE = f"{CATALOG}.users.bronze_users"
ACCOUNTS_TABLE = f"{CATALOG}.users.bronze_user_email_accounts"
MESSAGES_TABLE = f"{CATALOG}.messages.bronze_gmail_messages"
LABELS_TABLE = f"{CATALOG}.messages.bronze_gmail_labels"

print(f"📦 Catalog: {CATALOG}")

# Get user_id from username
user_row = spark.sql(f"SELECT user_id FROM {USERS_TABLE} WHERE username = '{USERNAME}'").collect()
if not user_row:
    raise Exception(f"User '{USERNAME}' not found. Run users/defaults.py first.")
USER_ID = user_row[0]['user_id']

# OAuth scopes
SCOPES = [
    'https://www.googleapis.com/auth/gmail.readonly',
    'https://www.googleapis.com/auth/gmail.labels',
    'https://www.googleapis.com/auth/gmail.send',
    'https://www.googleapis.com/auth/gmail.compose',
    'https://www.googleapis.com/auth/gmail.modify',
]

# Sync ID for this run
SYNC_ID = str(uuid.uuid4())[:8]

print(f"✓ User: {USERNAME} (id: {USER_ID})")
print(f"✓ Config: {DAYS_TO_FETCH} days, max {MAX_RESULTS}/account")
print(f"✓ Sync ID: {SYNC_ID}")
if QUERY_FILTER:
    print(f"✓ Filter: {QUERY_FILTER}")

# COMMAND ----------

# =============================================================================
# LOAD USER'S ACCOUNTS
# =============================================================================

# Get accounts from database
accounts_df = spark.sql(f"""
    SELECT account_id, email, token_path, sync_enabled
    FROM {ACCOUNTS_TABLE}
    WHERE user_id = {USER_ID} AND sync_enabled = true
    ORDER BY account_id
""")

ACCOUNTS = {row['account_id']: {
    'email': row['email'],
    'token_path': row['token_path'],
} for row in accounts_df.collect()}

if not ACCOUNTS:
    raise Exception(f"No enabled accounts for user '{USERNAME}'. Run users/defaults.py and emails/setup.py first.")

print(f"\n📧 Accounts to sync:")
for acc_id, info in ACCOUNTS.items():
    print(f"  - {acc_id}: {info['email']}")

# COMMAND ----------

# =============================================================================
# CONNECT TO GMAIL
# =============================================================================

def get_service(account_id):
    """Get Gmail service for an account."""
    info = ACCOUNTS.get(account_id)
    if not info:
        return None
    
    token_path = info['token_path']
    
    if not os.path.exists(token_path):
        print(f"  ⚠ No token for {account_id} - run emails/setup.py")
        return None
    
    try:
        creds = Credentials.from_authorized_user_file(token_path, SCOPES)
        
        if not creds.valid:
            if creds.expired and creds.refresh_token:
                creds.refresh(Request())
                with open(token_path, 'w') as f:
                    f.write(creds.to_json())
            else:
                return None
        
        return build('gmail', 'v1', credentials=creds)
    except Exception as e:
        print(f"  ⚠ Error: {e}")
        return None


# Connect to all accounts
services = {}
print("\nConnecting...")
for account_id in ACCOUNTS:
    service = get_service(account_id)
    if service:
        print(f"  ✓ {account_id}")
        services[account_id] = service
    else:
        print(f"  ✗ {account_id} (not authorized)")

if not services:
    raise Exception("No accounts connected! Run emails/setup.py first.")

print(f"\n✓ {len(services)} account(s) ready")

# COMMAND ----------

# =============================================================================
# SYNC LABELS
# =============================================================================

def fetch_labels(service, account_id):
    """Fetch all labels for an account."""
    print(f"\n🏷️  [{account_id}] Fetching labels...")
    
    results = service.users().labels().list(userId='me').execute()
    labels_list = results.get('labels', [])
    
    labels = []
    for label in labels_list:
        try:
            detail = service.users().labels().get(userId='me', id=label['id']).execute()
        except:
            detail = label
        
        name = detail.get('name', '')
        parts = name.split('/')
        depth = len(parts) - 1
        
        # Derive sphere/scope from hierarchy
        is_user_label = detail.get('type') == 'user'
        is_sphere = is_user_label and depth == 0
        is_scope = is_user_label and depth > 0
        sphere_name = parts[0] if is_user_label else None
        scope_name = '/'.join(parts[1:]) if depth > 0 else None
        
        labels.append({
            'user_id': USER_ID,
            'account_id': account_id,
            'label_id': detail['id'],
            'name': name,
            'label_type': detail.get('type', 'user'),
            'message_list_visibility': detail.get('messageListVisibility'),
            'label_list_visibility': detail.get('labelListVisibility'),
            'depth': depth,
            'parent_name': '/'.join(parts[:-1]) if depth > 0 else None,
            'leaf_name': parts[-1],
            'is_sphere': is_sphere,
            'is_scope': is_scope,
            'sphere_name': sphere_name,
            'scope_name': scope_name,
            'messages_total': detail.get('messagesTotal'),
            'messages_unread': detail.get('messagesUnread'),
            'threads_total': detail.get('threadsTotal'),
            'threads_unread': detail.get('threadsUnread'),
            'fetched_at': datetime.now(timezone.utc).isoformat(),
        })
    
    print(f"  ✓ {len(labels)} labels")
    return labels


# Fetch labels from all accounts
all_labels = []
for account_id, service in services.items():
    labels = fetch_labels(service, account_id)
    all_labels.extend(labels)

print(f"\n🏷️  Total: {len(all_labels)} labels")

# COMMAND ----------

# Save labels
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType, BooleanType
from pyspark.sql.functions import to_timestamp, current_timestamp

if all_labels:
    labels_schema = StructType([
        StructField("user_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("label_id", StringType(), False),
        StructField("name", StringType(), False),
        StructField("label_type", StringType(), True),
        StructField("message_list_visibility", StringType(), True),
        StructField("label_list_visibility", StringType(), True),
        StructField("depth", IntegerType(), True),
        StructField("parent_name", StringType(), True),
        StructField("leaf_name", StringType(), True),
        StructField("is_sphere", BooleanType(), True),
        StructField("is_scope", BooleanType(), True),
        StructField("sphere_name", StringType(), True),
        StructField("scope_name", StringType(), True),
        StructField("messages_total", LongType(), True),
        StructField("messages_unread", LongType(), True),
        StructField("threads_total", LongType(), True),
        StructField("threads_unread", LongType(), True),
        StructField("fetched_at", StringType(), True),
    ])
    
    labels_df = spark.createDataFrame(all_labels, schema=labels_schema)
    labels_df = labels_df.withColumn("fetched_at", to_timestamp("fetched_at"))
    labels_df.createOrReplaceTempView("new_labels")
    
    spark.sql(f"""
        MERGE INTO {LABELS_TABLE} AS target
        USING new_labels AS source
        ON target.user_id = source.user_id 
           AND target.account_id = source.account_id 
           AND target.label_id = source.label_id
        WHEN MATCHED THEN UPDATE SET
            target.name = source.name,
            target.label_type = source.label_type,
            target.message_list_visibility = source.message_list_visibility,
            target.label_list_visibility = source.label_list_visibility,
            target.depth = source.depth,
            target.parent_name = source.parent_name,
            target.leaf_name = source.leaf_name,
            target.is_sphere = source.is_sphere,
            target.is_scope = source.is_scope,
            target.sphere_name = source.sphere_name,
            target.scope_name = source.scope_name,
            target.messages_total = source.messages_total,
            target.messages_unread = source.messages_unread,
            target.threads_total = source.threads_total,
            target.threads_unread = source.threads_unread,
            target.fetched_at = source.fetched_at,
            target.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
            user_id, account_id, label_id, name, label_type,
            message_list_visibility, label_list_visibility, depth,
            parent_name, leaf_name, is_sphere, is_scope, sphere_name,
            scope_name, messages_total, messages_unread, threads_total,
            threads_unread, fetched_at, created_at
        ) VALUES (
            source.user_id, source.account_id, source.label_id, source.name, source.label_type,
            source.message_list_visibility, source.label_list_visibility, source.depth,
            source.parent_name, source.leaf_name, source.is_sphere, source.is_scope, source.sphere_name,
            source.scope_name, source.messages_total, source.messages_unread, source.threads_total,
            source.threads_unread, source.fetched_at, current_timestamp()
        )
    """)
    print(f"✓ Labels synced")

# COMMAND ----------

# =============================================================================
# FETCH EMAILS
# =============================================================================

def get_header(headers, name):
    for h in headers:
        if h['name'].lower() == name.lower():
            return h['value']
    return None


def get_body(payload):
    if 'body' in payload and payload['body'].get('data'):
        return base64.urlsafe_b64decode(payload['body']['data']).decode('utf-8', errors='ignore')
    if 'parts' in payload:
        for part in payload['parts']:
            if part.get('mimeType') == 'text/plain' and part['body'].get('data'):
                return base64.urlsafe_b64decode(part['body']['data']).decode('utf-8', errors='ignore')
        for part in payload['parts']:
            if part.get('mimeType') == 'text/html' and part['body'].get('data'):
                return base64.urlsafe_b64decode(part['body']['data']).decode('utf-8', errors='ignore')
            if 'parts' in part:
                return get_body(part)
    return ""


def fetch_emails(service, account_id):
    after_date = datetime.now() - timedelta(days=DAYS_TO_FETCH)
    query = f"after:{after_date.strftime('%Y/%m/%d')}"
    if QUERY_FILTER:
        query = f"{query} {QUERY_FILTER}"
    
    print(f"\n📧 [{account_id}] Query: {query}")
    
    emails = []
    page_token = None
    
    while len(emails) < MAX_RESULTS:
        results = service.users().messages().list(
            userId='me', q=query,
            maxResults=min(100, MAX_RESULTS - len(emails)),
            pageToken=page_token
        ).execute()
        
        messages = results.get('messages', [])
        if not messages:
            break
        
        for msg in messages:
            try:
                full = service.users().messages().get(userId='me', id=msg['id'], format='full').execute()
                headers = full.get('payload', {}).get('headers', [])
                labels = full.get('labelIds', [])
                
                emails.append({
                    'user_id': USER_ID,
                    'account_id': account_id,
                    'message_id': full['id'],
                    'thread_id': full['threadId'],
                    'label_ids': json.dumps(labels),  # Store as JSON string
                    'snippet': full.get('snippet', ''),
                    'subject': get_header(headers, 'Subject'),
                    'from_email': get_header(headers, 'From'),
                    'to_email': get_header(headers, 'To'),
                    'cc_email': get_header(headers, 'Cc'),
                    'date_header': get_header(headers, 'Date'),
                    'in_reply_to': get_header(headers, 'In-Reply-To'),
                    'references': get_header(headers, 'References'),
                    'internal_date': datetime.fromtimestamp(int(full['internalDate']) / 1000, tz=timezone.utc).isoformat(),
                    'body_text': get_body(full.get('payload', {}))[:10000],
                    'size_estimate': full.get('sizeEstimate', 0),
                    'is_unread': 'UNREAD' in labels,
                    'is_important': 'IMPORTANT' in labels,
                    'is_starred': 'STARRED' in labels,
                    'fetched_at': datetime.now(timezone.utc).isoformat(),
                    'sync_id': SYNC_ID,
                })
            except Exception as e:
                print(f"  ⚠ Error: {e}")
        
        page_token = results.get('nextPageToken')
        if not page_token:
            break
    
    print(f"  ✓ {len(emails)} emails")
    return emails


# Fetch from all accounts
all_emails = []
for account_id, service in services.items():
    emails = fetch_emails(service, account_id)
    all_emails.extend(emails)

print(f"\n{'='*50}")
print(f"TOTAL: {len(all_emails)} emails")
print("="*50)

# COMMAND ----------

# =============================================================================
# SAVE EMAILS
# =============================================================================

if all_emails:
    schema = StructType([
        StructField("user_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("message_id", StringType(), False),
        StructField("thread_id", StringType(), True),
        StructField("label_ids", StringType(), True),  # JSON string
        StructField("snippet", StringType(), True),
        StructField("subject", StringType(), True),
        StructField("from_email", StringType(), True),
        StructField("to_email", StringType(), True),
        StructField("cc_email", StringType(), True),
        StructField("date_header", StringType(), True),
        StructField("in_reply_to", StringType(), True),
        StructField("references", StringType(), True),
        StructField("internal_date", StringType(), True),
        StructField("body_text", StringType(), True),
        StructField("size_estimate", IntegerType(), True),
        StructField("is_unread", BooleanType(), True),
        StructField("is_important", BooleanType(), True),
        StructField("is_starred", BooleanType(), True),
        StructField("fetched_at", StringType(), True),
        StructField("sync_id", StringType(), True),
    ])
    
    df = spark.createDataFrame(all_emails, schema=schema)
    df = df.withColumn("internal_date", to_timestamp("internal_date"))
    df = df.withColumn("fetched_at", to_timestamp("fetched_at"))
    df.createOrReplaceTempView("new_emails")
    
    spark.sql(f"""
        MERGE INTO {MESSAGES_TABLE} AS target
        USING new_emails AS source
        ON target.user_id = source.user_id 
           AND target.account_id = source.account_id 
           AND target.message_id = source.message_id
        WHEN MATCHED THEN UPDATE SET
            target.thread_id = source.thread_id,
            target.label_ids = source.label_ids,
            target.snippet = source.snippet,
            target.subject = source.subject,
            target.from_email = source.from_email,
            target.to_email = source.to_email,
            target.cc_email = source.cc_email,
            target.date_header = source.date_header,
            target.in_reply_to = source.in_reply_to,
            target.references = source.references,
            target.internal_date = source.internal_date,
            target.body_text = source.body_text,
            target.size_estimate = source.size_estimate,
            target.is_unread = source.is_unread,
            target.is_important = source.is_important,
            target.is_starred = source.is_starred,
            target.fetched_at = source.fetched_at,
            target.sync_id = source.sync_id,
            target.updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
            user_id, account_id, message_id, thread_id, label_ids, snippet,
            subject, from_email, to_email, cc_email, date_header,
            in_reply_to, references, internal_date, body_text, size_estimate,
            is_unread, is_important, is_starred, fetched_at, sync_id, created_at
        ) VALUES (
            source.user_id, source.account_id, source.message_id, source.thread_id, 
            source.label_ids, source.snippet, source.subject, source.from_email, 
            source.to_email, source.cc_email, source.date_header, source.in_reply_to, 
            source.references, source.internal_date, source.body_text, source.size_estimate,
            source.is_unread, source.is_important, source.is_starred, source.fetched_at, 
            source.sync_id, current_timestamp()
        )
    """)
    
    # Update account sync status
    for account_id in services.keys():
        spark.sql(f"""
            UPDATE {ACCOUNTS_TABLE}
            SET last_sync_at = current_timestamp()
            WHERE user_id = {USER_ID} AND account_id = '{account_id}'
        """)
    
    total = spark.sql(f"SELECT COUNT(*) as cnt FROM {MESSAGES_TABLE} WHERE user_id = {USER_ID}").collect()[0]['cnt']
    print(f"\n✓ Sync complete! {USERNAME} has {total} emails in table")
else:
    print("⚠ No emails to sync")

# COMMAND ----------

# =============================================================================
# SUMMARY
# =============================================================================

print(f"📊 Summary for {USERNAME}:\n")
display(spark.sql(f"""
    SELECT 
        account_id,
        COUNT(*) as total_emails,
        SUM(CASE WHEN is_unread THEN 1 ELSE 0 END) as unread,
        MIN(internal_date) as oldest,
        MAX(internal_date) as newest
    FROM {MESSAGES_TABLE}
    WHERE user_id = {USER_ID}
    GROUP BY account_id
    ORDER BY account_id
"""))

# COMMAND ----------

print(f"\n🏷️  Spheres & Scopes for {USERNAME}:\n")
display(spark.sql(f"""
    SELECT 
        account_id,
        sphere_name as sphere,
        scope_name as scope,
        name as gmail_label,
        messages_total,
        messages_unread
    FROM {LABELS_TABLE}
    WHERE user_id = {USER_ID} 
      AND label_type = 'user'
      AND (is_sphere = true OR is_scope = true)
    ORDER BY account_id, sphere_name, scope_name
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scheduling
# MAGIC 
# MAGIC To schedule hourly sync:
# MAGIC 1. Click **Schedule**
# MAGIC 2. Set **Parameters**:
# MAGIC    - `username`: robert
# MAGIC    - `days_back`: 1 (for hourly)
# MAGIC    - `max_results`: 500
# MAGIC 3. Set frequency: Hourly
