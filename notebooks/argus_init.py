# Databricks notebook source
# MAGIC %md
# MAGIC # Argus Core Tables Initialization
# MAGIC 
# MAGIC **Run once** to create core Argus tables:
# MAGIC 
# MAGIC | Table | Purpose |
# MAGIC |-------|---------|
# MAGIC | `users` | User profiles |
# MAGIC | `spheres` | Top-level life areas (Work, Personal, etc.) |
# MAGIC | `sphere_members` | Who has access to each sphere |
# MAGIC | `scopes` | Sub-categories under spheres |
# MAGIC | `scope_members` | Who has access to each scope |
# MAGIC 
# MAGIC **Key design:** Spheres and scopes are global entities, shared via membership tables.

# COMMAND ----------

# Configuration
CATALOG = "dev"
SCHEMA = "argus"

TABLES = {
    "users": f"{CATALOG}.{SCHEMA}.users",
    "spheres": f"{CATALOG}.{SCHEMA}.spheres",
    "sphere_members": f"{CATALOG}.{SCHEMA}.sphere_members",
    "scopes": f"{CATALOG}.{SCHEMA}.scopes",
    "scope_members": f"{CATALOG}.{SCHEMA}.scope_members",
}

print("Will create:")
for name, table in TABLES.items():
    print(f"  - {table}")

# COMMAND ----------

# Create schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"✓ Schema: {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Users Table

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['users']} (
    user_id             STRING NOT NULL,
    display_name        STRING,
    email               STRING,
    avatar_url          STRING,
    timezone            STRING DEFAULT 'America/New_York',
    settings            STRING,           -- JSON preferences
    onboarding_complete BOOLEAN DEFAULT false,
    is_active           BOOLEAN DEFAULT true,
    created_at          TIMESTAMP DEFAULT current_timestamp(),
    updated_at          TIMESTAMP,
    last_login_at       TIMESTAMP,
    
    CONSTRAINT users_pk PRIMARY KEY (user_id)
)
USING DELTA
COMMENT 'Argus user profiles'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['users']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Spheres Table
# MAGIC 
# MAGIC Top-level containers for organizing life areas.
# MAGIC 
# MAGIC Examples: Work, Personal, Harvard, Health

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['spheres']} (
    -- Identity
    sphere_id           STRING NOT NULL,
    
    -- Display
    name                STRING NOT NULL,
    description         STRING,
    color               STRING,           -- Hex color code
    icon                STRING,           -- Icon name/emoji
    
    -- AI Configuration
    ai_principles       STRING,           -- JSON: How AI should handle items in this sphere
    ai_voice            STRING,           -- JSON: Tone/style for AI-generated content
    ai_priority_weight  DOUBLE DEFAULT 1.0,  -- Relative importance for scheduling
    
    -- Gmail Integration
    gmail_label_name    STRING,           -- If linked to a Gmail label
    
    -- Metadata
    created_by          STRING NOT NULL,  -- user_id who created it
    is_archived         BOOLEAN DEFAULT false,
    created_at          TIMESTAMP DEFAULT current_timestamp(),
    updated_at          TIMESTAMP,
    
    CONSTRAINT spheres_pk PRIMARY KEY (sphere_id)
)
USING DELTA
COMMENT 'Spheres - top-level life area containers (Work, Personal, etc.)'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['spheres']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sphere Members Table
# MAGIC 
# MAGIC Controls who has access to each sphere.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['sphere_members']} (
    -- Identity
    sphere_id           STRING NOT NULL,
    user_id             STRING NOT NULL,
    
    -- Access
    role                STRING NOT NULL,  -- owner | editor | viewer
    
    -- Notifications
    notify_new_items    BOOLEAN DEFAULT true,
    notify_mentions     BOOLEAN DEFAULT true,
    
    -- Tracking
    invited_by          STRING,           -- user_id who invited them
    joined_at           TIMESTAMP DEFAULT current_timestamp(),
    last_accessed_at    TIMESTAMP,
    
    CONSTRAINT sphere_members_pk PRIMARY KEY (sphere_id, user_id)
)
USING DELTA
COMMENT 'Sphere membership - who has access to each sphere'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['sphere_members']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scopes Table
# MAGIC 
# MAGIC Sub-categories under spheres. More specific contexts.
# MAGIC 
# MAGIC Examples: Work/Argus, Work/Hiring, Harvard/Leverett

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['scopes']} (
    -- Identity
    scope_id            STRING NOT NULL,
    sphere_id           STRING NOT NULL,  -- Parent sphere
    
    -- Display
    name                STRING NOT NULL,
    full_name           STRING,           -- "Sphere/Scope" computed for convenience
    description         STRING,
    color               STRING,           -- Null = inherit from sphere
    icon                STRING,
    
    -- AI Configuration
    ai_principles       STRING,           -- JSON: Scope-specific AI rules
    ai_voice            STRING,           -- JSON: Override sphere voice if needed
    ai_priority_weight  DOUBLE,           -- Null = inherit from sphere
    
    -- Gmail Integration  
    gmail_label_name    STRING,           -- If linked to a Gmail label
    
    -- Metadata
    created_by          STRING NOT NULL,
    is_archived         BOOLEAN DEFAULT false,
    created_at          TIMESTAMP DEFAULT current_timestamp(),
    updated_at          TIMESTAMP,
    
    CONSTRAINT scopes_pk PRIMARY KEY (scope_id)
)
USING DELTA
COMMENT 'Scopes - sub-categories under spheres (Work/Argus, Harvard/Leverett)'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['scopes']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Scope Members Table
# MAGIC 
# MAGIC Controls who has access to each scope.
# MAGIC 
# MAGIC Access can be:
# MAGIC - **Inherited** from sphere membership (automatic)
# MAGIC - **Explicit** invitation to just this scope

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['scope_members']} (
    -- Identity
    scope_id            STRING NOT NULL,
    user_id             STRING NOT NULL,
    
    -- Access
    role                STRING NOT NULL,  -- owner | editor | viewer
    inherited           BOOLEAN DEFAULT false,  -- true if access comes from sphere membership
    
    -- Notifications
    notify_new_items    BOOLEAN DEFAULT true,
    notify_mentions     BOOLEAN DEFAULT true,
    
    -- Tracking
    invited_by          STRING,
    joined_at           TIMESTAMP DEFAULT current_timestamp(),
    last_accessed_at    TIMESTAMP,
    
    CONSTRAINT scope_members_pk PRIMARY KEY (scope_id, user_id)
)
USING DELTA
COMMENT 'Scope membership - who has access to each scope'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['scope_members']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Relationship Tables
# MAGIC 
# MAGIC Track related spheres and scopes.

# COMMAND ----------

# Sphere-to-Sphere relationships
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.related_spheres (
    sphere_id           STRING NOT NULL,
    related_sphere_id   STRING NOT NULL,
    relationship_type   STRING,  -- related | overlaps | depends_on
    notes               STRING,
    created_by          STRING,
    created_at          TIMESTAMP,
    
    CONSTRAINT related_spheres_pk PRIMARY KEY (sphere_id, related_sphere_id)
)
USING DELTA
COMMENT 'Sphere-to-sphere relationships'
""")
print(f"✓ {CATALOG}.{SCHEMA}.related_spheres")

# COMMAND ----------

# Scope-to-Scope relationships (can be cross-sphere)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.related_scopes (
    scope_id            STRING NOT NULL,
    related_scope_id    STRING NOT NULL,
    relationship_type   STRING,  -- related | overlaps | depends_on | blocks
    notes               STRING,
    created_by          STRING,
    created_at          TIMESTAMP,
    
    CONSTRAINT related_scopes_pk PRIMARY KEY (scope_id, related_scope_id)
)
USING DELTA
COMMENT 'Scope-to-scope relationships (including cross-sphere)'
""")
print(f"✓ {CATALOG}.{SCHEMA}.related_scopes")

# COMMAND ----------

# Scope-to-Sphere relationships (scope related to a sphere beyond its primary)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.scope_sphere_relations (
    scope_id            STRING NOT NULL,
    sphere_id           STRING NOT NULL,  -- Related sphere (NOT the primary sphere)
    relationship_type   STRING,  -- related | contributes_to | impacts
    notes               STRING,
    created_by          STRING,
    created_at          TIMESTAMP,
    
    CONSTRAINT scope_sphere_relations_pk PRIMARY KEY (scope_id, sphere_id)
)
USING DELTA
COMMENT 'Scope-to-sphere relationships (secondary sphere associations)'
""")
print(f"✓ {CATALOG}.{SCHEMA}.scope_sphere_relations")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Views
# MAGIC 
# MAGIC Convenient views for querying user access.

# COMMAND ----------

# View: What spheres can a user access?
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_user_spheres AS
SELECT 
    sm.user_id,
    s.sphere_id,
    s.name,
    s.description,
    s.color,
    s.icon,
    s.ai_principles,
    sm.role,
    s.created_by,
    s.created_at
FROM {TABLES['spheres']} s
JOIN {TABLES['sphere_members']} sm ON s.sphere_id = sm.sphere_id
WHERE s.is_archived = false
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_user_spheres")

# COMMAND ----------

# View: What scopes can a user access?
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_user_scopes AS

-- Explicit scope membership
SELECT 
    scm.user_id,
    sc.scope_id,
    sc.sphere_id,
    sp.name as sphere_name,
    sc.name as scope_name,
    CONCAT(sp.name, '/', sc.name) as full_name,
    sc.description,
    COALESCE(sc.color, sp.color) as color,
    COALESCE(sc.icon, sp.icon) as icon,
    sc.ai_principles,
    scm.role,
    scm.inherited,
    sc.created_by,
    sc.created_at
FROM {TABLES['scopes']} sc
JOIN {TABLES['scope_members']} scm ON sc.scope_id = scm.scope_id
JOIN {TABLES['spheres']} sp ON sc.sphere_id = sp.sphere_id
WHERE sc.is_archived = false

UNION

-- Inherited from sphere membership
SELECT 
    sm.user_id,
    sc.scope_id,
    sc.sphere_id,
    sp.name as sphere_name,
    sc.name as scope_name,
    CONCAT(sp.name, '/', sc.name) as full_name,
    sc.description,
    COALESCE(sc.color, sp.color) as color,
    COALESCE(sc.icon, sp.icon) as icon,
    sc.ai_principles,
    sm.role,
    true as inherited,
    sc.created_by,
    sc.created_at
FROM {TABLES['scopes']} sc
JOIN {TABLES['spheres']} sp ON sc.sphere_id = sp.sphere_id
JOIN {TABLES['sphere_members']} sm ON sp.sphere_id = sm.sphere_id
WHERE sc.is_archived = false
  AND NOT EXISTS (
    -- Don't duplicate if already has explicit scope membership
    SELECT 1 FROM {TABLES['scope_members']} scm 
    WHERE scm.scope_id = sc.scope_id AND scm.user_id = sm.user_id
  )
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_user_scopes")

# COMMAND ----------

# View: All spheres a scope is associated with (primary + related)
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_scope_all_spheres AS

-- Primary sphere
SELECT 
    sc.scope_id,
    sc.name as scope_name,
    sp.sphere_id,
    sp.name as sphere_name,
    'primary' as relationship_type
FROM {TABLES['scopes']} sc
JOIN {TABLES['spheres']} sp ON sc.sphere_id = sp.sphere_id

UNION ALL

-- Related spheres
SELECT 
    sc.scope_id,
    sc.name as scope_name,
    sp.sphere_id,
    sp.name as sphere_name,
    ssr.relationship_type
FROM {TABLES['scopes']} sc
JOIN {CATALOG}.{SCHEMA}.scope_sphere_relations ssr ON sc.scope_id = ssr.scope_id
JOIN {TABLES['spheres']} sp ON ssr.sphere_id = sp.sphere_id
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_scope_all_spheres")

# COMMAND ----------

# View: Related spheres for a sphere
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_related_spheres AS
SELECT 
    s1.sphere_id,
    s1.name as sphere_name,
    s2.sphere_id as related_sphere_id,
    s2.name as related_sphere_name,
    rs.relationship_type,
    rs.notes
FROM {CATALOG}.{SCHEMA}.related_spheres rs
JOIN {TABLES['spheres']} s1 ON rs.sphere_id = s1.sphere_id
JOIN {TABLES['spheres']} s2 ON rs.related_sphere_id = s2.sphere_id
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_related_spheres")

# COMMAND ----------

# View: Related scopes for a scope
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.v_related_scopes AS
SELECT 
    sc1.scope_id,
    sc1.name as scope_name,
    sp1.name as sphere_name,
    sc2.scope_id as related_scope_id,
    sc2.name as related_scope_name,
    sp2.name as related_sphere_name,
    rs.relationship_type,
    rs.notes
FROM {CATALOG}.{SCHEMA}.related_scopes rs
JOIN {TABLES['scopes']} sc1 ON rs.scope_id = sc1.scope_id
JOIN {TABLES['spheres']} sp1 ON sc1.sphere_id = sp1.sphere_id
JOIN {TABLES['scopes']} sc2 ON rs.related_scope_id = sc2.scope_id
JOIN {TABLES['spheres']} sp2 ON sc2.sphere_id = sp2.sphere_id
""")
print(f"✓ {CATALOG}.{SCHEMA}.v_related_scopes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Default Data
# MAGIC 
# MAGIC Add initial users and example spheres.

# COMMAND ----------

from pyspark.sql.functions import current_timestamp
import uuid

def gen_id(prefix):
    return f"{prefix}_{uuid.uuid4().hex[:8]}"

# COMMAND ----------

# Add users
users_data = [
    ("robert", "Robert Roessler", "rob3rtroessler@gmail.com"),
    # ("partner", "Partner Name", "partner@email.com"),  # Uncomment when ready
]

for user_id, display_name, email in users_data:
    spark.sql(f"""
        MERGE INTO {TABLES['users']} AS target
        USING (SELECT '{user_id}' as user_id) AS source
        ON target.user_id = source.user_id
        WHEN NOT MATCHED THEN INSERT (user_id, display_name, email)
        VALUES ('{user_id}', '{display_name}', '{email}')
    """)
print("✓ Users initialized")

# COMMAND ----------

# Add example spheres for Robert
spheres_data = [
    ("sph_work", "Work", "Professional work and career", "#3B82F6", "💼"),
    ("sph_personal", "Personal", "Personal life and relationships", "#10B981", "🏠"),
    ("sph_harvard", "Harvard", "Harvard-related activities", "#A51C30", "🎓"),
]

for sphere_id, name, description, color, icon in spheres_data:
    # Create sphere
    spark.sql(f"""
        MERGE INTO {TABLES['spheres']} AS target
        USING (SELECT '{sphere_id}' as sphere_id) AS source
        ON target.sphere_id = source.sphere_id
        WHEN NOT MATCHED THEN INSERT (sphere_id, name, description, color, icon, created_by)
        VALUES ('{sphere_id}', '{name}', '{description}', '{color}', '{icon}', 'robert')
    """)
    
    # Add Robert as owner
    spark.sql(f"""
        MERGE INTO {TABLES['sphere_members']} AS target
        USING (SELECT '{sphere_id}' as sphere_id, 'robert' as user_id) AS source
        ON target.sphere_id = source.sphere_id AND target.user_id = source.user_id
        WHEN NOT MATCHED THEN INSERT (sphere_id, user_id, role)
        VALUES ('{sphere_id}', 'robert', 'owner')
    """)

print("✓ Spheres initialized")

# COMMAND ----------

# Add example scopes
scopes_data = [
    ("scp_argus", "sph_work", "Argus", "Building Argus app", None, "🔮"),
    ("scp_codametrix", "sph_work", "CodaMetrix", "CodaMetrix work", None, "🏥"),
    ("scp_leverett", "sph_harvard", "Leverett", "Leverett House duties", None, "🏛️"),
    ("scp_hiring", "sph_harvard", "Hiring", "Tutor hiring process", None, "👥"),
]

for scope_id, sphere_id, name, description, color, icon in scopes_data:
    spark.sql(f"""
        MERGE INTO {TABLES['scopes']} AS target
        USING (SELECT '{scope_id}' as scope_id) AS source
        ON target.scope_id = source.scope_id
        WHEN NOT MATCHED THEN INSERT (scope_id, sphere_id, name, description, color, icon, created_by)
        VALUES ('{scope_id}', '{sphere_id}', '{name}', '{description}', {f"'{color}'" if color else 'NULL'}, '{icon}', 'robert')
    """)

print("✓ Scopes initialized")

# COMMAND ----------

# Add example relationships
relationships = [
    # Work and Personal spheres are related (work-life balance!)
    ("related_spheres", "sph_work", "sph_personal"),
    
    # Argus scope is also relevant to Personal sphere (passion project)
    ("scope_sphere", "scp_argus", "sph_personal"),
]

# Sphere-to-sphere
spark.sql(f"""
    MERGE INTO {CATALOG}.{SCHEMA}.related_spheres AS target
    USING (SELECT 'sph_work' as sphere_id, 'sph_personal' as related_sphere_id) AS source
    ON target.sphere_id = source.sphere_id AND target.related_sphere_id = source.related_sphere_id
    WHEN NOT MATCHED THEN INSERT (sphere_id, related_sphere_id, relationship_type, created_by, created_at)
    VALUES (source.sphere_id, source.related_sphere_id, 'related', 'robert', current_timestamp())
""")

# Also store reverse direction for easy querying
spark.sql(f"""
    MERGE INTO {CATALOG}.{SCHEMA}.related_spheres AS target
    USING (SELECT 'sph_personal' as sphere_id, 'sph_work' as related_sphere_id) AS source
    ON target.sphere_id = source.sphere_id AND target.related_sphere_id = source.related_sphere_id
    WHEN NOT MATCHED THEN INSERT (sphere_id, related_sphere_id, relationship_type, created_by, created_at)
    VALUES (source.sphere_id, source.related_sphere_id, 'related', 'robert', current_timestamp())
""")

# Scope-to-sphere (Argus is also relevant to Personal)
spark.sql(f"""
    MERGE INTO {CATALOG}.{SCHEMA}.scope_sphere_relations AS target
    USING (SELECT 'scp_argus' as scope_id, 'sph_personal' as sphere_id) AS source
    ON target.scope_id = source.scope_id AND target.sphere_id = source.sphere_id
    WHEN NOT MATCHED THEN INSERT (scope_id, sphere_id, relationship_type, created_by, created_at)
    VALUES (source.scope_id, source.sphere_id, 'related', 'robert', current_timestamp())
""")

print("✓ Relationships initialized")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Setup

# COMMAND ----------

print("👤 Users:")
display(spark.sql(f"SELECT * FROM {TABLES['users']}"))

# COMMAND ----------

print("🌐 Spheres:")
display(spark.sql(f"SELECT * FROM {TABLES['spheres']}"))

# COMMAND ----------

print("📂 Scopes:")
display(spark.sql(f"SELECT scope_id, sphere_id, name, description, icon FROM {TABLES['scopes']}"))

# COMMAND ----------

print("🔍 Robert's accessible spheres (via view):")
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.v_user_spheres WHERE user_id = 'robert'"))

# COMMAND ----------

print("🔍 Robert's accessible scopes (via view):")
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.v_user_scopes WHERE user_id = 'robert'"))

# COMMAND ----------

print("🔗 Related spheres:")
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.v_related_spheres"))

# COMMAND ----------

print("🔗 Scope-sphere relationships (e.g., Argus is also related to Personal):")
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.v_scope_all_spheres ORDER BY scope_name, relationship_type"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sharing Example
# MAGIC 
# MAGIC To share the Argus scope with your partner:
# MAGIC 
# MAGIC ```python
# MAGIC # Add partner as user (if not already)
# MAGIC spark.sql("""
# MAGIC     INSERT INTO dev.argus.users (user_id, display_name, email)
# MAGIC     VALUES ('partner', 'Partner Name', 'partner@email.com')
# MAGIC """)
# MAGIC 
# MAGIC # Share Argus scope with partner as editor
# MAGIC spark.sql("""
# MAGIC     INSERT INTO dev.argus.scope_members (scope_id, user_id, role, invited_by)
# MAGIC     VALUES ('scp_argus', 'partner', 'editor', 'robert')
# MAGIC """)
# MAGIC 
# MAGIC # OR share entire Work sphere (gives access to all scopes under it)
# MAGIC spark.sql("""
# MAGIC     INSERT INTO dev.argus.sphere_members (sphere_id, user_id, role, invited_by)
# MAGIC     VALUES ('sph_work', 'partner', 'editor', 'robert')
# MAGIC """)
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next Steps
# MAGIC 
# MAGIC 1. Run `gmail_init.py` - sets up email tables
# MAGIC 2. Run `gmail_setup.py` - authorizes Gmail accounts
# MAGIC 3. Run `gmail_sync.py` - syncs emails
# MAGIC 4. Later: Create tasks, notes, events tables with same sphere/scope pattern
