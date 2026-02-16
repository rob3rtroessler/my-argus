# Databricks notebook source
# MAGIC %md
# MAGIC # Spheres & Scopes - Table Initialization
# MAGIC 
# MAGIC This notebook creates and documents all tables related to **Spheres** and **Scopes** - 
# MAGIC the core organizational paradigm of Argus.
# MAGIC 
# MAGIC ## What are Spheres and Scopes?
# MAGIC 
# MAGIC - **Spheres**: Top-level life areas (Work, Personal, Harvard, Health, etc.)
# MAGIC - **Scopes**: Sub-categories within spheres (Work/Argus, Work/CodaMetrix, Harvard/Leverett)
# MAGIC 
# MAGIC Everything in Argus - messages, tasks, notes, events - can be classified into spheres/scopes.
# MAGIC Each sphere and scope can have AI-specific configuration (principles, voice, priority weights).
# MAGIC 
# MAGIC ## Tables Created
# MAGIC 
# MAGIC | Table | Purpose |
# MAGIC |-------|---------|
# MAGIC | `spheres` | Sphere definitions (name, color, AI config) |
# MAGIC | `sphere_members` | User access to spheres (ownership, sharing) |
# MAGIC | `scopes` | Scope definitions with primary sphere |
# MAGIC | `scope_members` | User access to scopes |
# MAGIC | `related_spheres` | Sphere-to-sphere relationships |
# MAGIC | `related_scopes` | Scope-to-scope relationships |
# MAGIC | `scope_sphere_relations` | Scope-to-sphere secondary associations |
# MAGIC 
# MAGIC ## Usage
# MAGIC 
# MAGIC ```
# MAGIC # Run this notebook to create/recreate tables
# MAGIC # Then run defaults.py to populate with your default data
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

# Accept catalog from parent notebook or default to "dev"
dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "spheres"

# Table names (bronze_ prefix for raw data layer)
TABLES = {
    'spheres': f"{CATALOG}.{SCHEMA}.bronze_spheres",
    'sphere_members': f"{CATALOG}.{SCHEMA}.bronze_sphere_members",
    'scopes': f"{CATALOG}.{SCHEMA}.bronze_scopes",
    'scope_members': f"{CATALOG}.{SCHEMA}.bronze_scope_members",
    'related_spheres': f"{CATALOG}.{SCHEMA}.bronze_related_spheres",
    'related_scopes': f"{CATALOG}.{SCHEMA}.bronze_related_scopes",
    'scope_sphere_relations': f"{CATALOG}.{SCHEMA}.bronze_scope_sphere_relations",
}

print(f"📦 Catalog: {CATALOG}")
print(f"📁 Schema: {SCHEMA}")
print(f"📋 Tables: {list(TABLES.keys())}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reset Tables (Development)
# MAGIC 
# MAGIC Drop old tables (with or without bronze_ prefix) before creating new ones.

# COMMAND ----------

# Drop old tables (without bronze_ prefix) if they exist
OLD_TABLES = [
    f"{CATALOG}.{SCHEMA}.spheres",
    f"{CATALOG}.{SCHEMA}.sphere_members",
    f"{CATALOG}.{SCHEMA}.scopes",
    f"{CATALOG}.{SCHEMA}.scope_members",
    f"{CATALOG}.{SCHEMA}.related_spheres",
    f"{CATALOG}.{SCHEMA}.related_scopes",
    f"{CATALOG}.{SCHEMA}.scope_sphere_relations",
]
for table in OLD_TABLES:
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    print(f"  Dropped (if existed): {table}")

# Drop old views (without bronze_ prefix)
OLD_VIEWS = [
    f"{CATALOG}.{SCHEMA}.v_user_spheres",
    f"{CATALOG}.{SCHEMA}.v_user_scopes",
    f"{CATALOG}.{SCHEMA}.v_scope_all_spheres",
    f"{CATALOG}.{SCHEMA}.v_related_spheres",
    f"{CATALOG}.{SCHEMA}.v_related_scopes",
]
for view in OLD_VIEWS:
    spark.sql(f"DROP VIEW IF EXISTS {view}")
    print(f"  Dropped (if existed): {view}")

# Drop current tables/views to reset
for table in TABLES.values():
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    print(f"  Dropped (if existed): {table}")

print("✓ Tables reset")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Spheres Table
# MAGIC 
# MAGIC Top-level life area containers.
# MAGIC 
# MAGIC **Key Fields:**
# MAGIC - `sphere_id`: Unique identifier (e.g., `sph_work`)
# MAGIC - `name`: Display name (e.g., "Work")
# MAGIC - `ai_principles`: JSON - AI behavioral guidelines for this sphere
# MAGIC - `ai_voice`: JSON - Tone/style preferences for AI responses
# MAGIC - `ai_priority_weight`: How important is this sphere (for scheduling/prioritization)
# MAGIC - `gmail_label_name`: Maps to Gmail label (for email classification)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['spheres']} (
    sphere_id           STRING NOT NULL,
    name                STRING NOT NULL,
    description         STRING,
    color               STRING,
    icon                STRING,
    ai_principles       STRING,       -- JSON: AI behavioral guidelines
    ai_voice            STRING,       -- JSON: tone, formality, style
    ai_priority_weight  DOUBLE,       -- Importance weight for scheduling
    gmail_label_name    STRING,       -- Maps to Gmail label
    created_by          BIGINT NOT NULL,  -- FK to users.user_id
    is_archived         BOOLEAN,
    created_at          TIMESTAMP,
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
# MAGIC ## 2. Sphere Members Table
# MAGIC 
# MAGIC Controls which users can access which spheres.
# MAGIC Enables sphere sharing between users.
# MAGIC 
# MAGIC **Roles:**
# MAGIC - `owner`: Full control, can share with others
# MAGIC - `editor`: Can modify content within sphere
# MAGIC - `viewer`: Read-only access

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['sphere_members']} (
    user_id             BIGINT NOT NULL,  -- FK to users.user_id
    sphere_id           STRING NOT NULL,
    role                STRING NOT NULL,  -- owner | editor | viewer
    invited_by          BIGINT,           -- FK to users.user_id
    created_at          TIMESTAMP,
    
    CONSTRAINT sphere_members_pk PRIMARY KEY (user_id, sphere_id)
)
USING DELTA
COMMENT 'Sphere membership - maps users to spheres with roles'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['sphere_members']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Scopes Table
# MAGIC 
# MAGIC Sub-categories within spheres. Each scope belongs to exactly ONE primary sphere,
# MAGIC but can be related to other spheres via `scope_sphere_relations`.
# MAGIC 
# MAGIC **Examples:**
# MAGIC - Work/Argus (sphere_id: sph_work)
# MAGIC - Work/CodaMetrix (sphere_id: sph_work)
# MAGIC - Harvard/Leverett (sphere_id: sph_harvard)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['scopes']} (
    scope_id            STRING NOT NULL,
    sphere_id           STRING NOT NULL,  -- Primary sphere (FK to spheres)
    name                STRING NOT NULL,
    full_name           STRING,           -- "Sphere/Scope" for display
    description         STRING,
    color               STRING,
    icon                STRING,
    ai_principles       STRING,           -- JSON: scope-specific AI guidelines
    ai_voice            STRING,           -- JSON: scope-specific tone/style
    ai_priority_weight  DOUBLE,           -- Scope importance within sphere
    gmail_label_name    STRING,           -- Maps to Gmail label
    created_by          BIGINT NOT NULL,  -- FK to users.user_id
    is_archived         BOOLEAN,
    created_at          TIMESTAMP,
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
# MAGIC ## 4. Scope Members Table
# MAGIC 
# MAGIC Controls which users can access which scopes.
# MAGIC Independent from sphere membership (can have scope access without sphere access).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['scope_members']} (
    user_id             BIGINT NOT NULL,  -- FK to users.user_id
    scope_id            STRING NOT NULL,
    role                STRING NOT NULL,  -- owner | editor | viewer
    invited_by          BIGINT,           -- FK to users.user_id
    created_at          TIMESTAMP,
    
    CONSTRAINT scope_members_pk PRIMARY KEY (user_id, scope_id)
)
USING DELTA
COMMENT 'Scope membership - maps users to scopes with roles'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")
print(f"✓ {TABLES['scope_members']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Relationship Tables
# MAGIC 
# MAGIC These tables capture "related" connections without changing the primary hierarchy.
# MAGIC 
# MAGIC ### Use Cases:
# MAGIC - **related_spheres**: Work and Personal are related (work-life balance)
# MAGIC - **related_scopes**: Hiring scope and Leverett scope are related (interviewing tutors)
# MAGIC - **scope_sphere_relations**: Argus scope is also relevant to Personal sphere (passion project)
# MAGIC 
# MAGIC ### Relationship Types:
# MAGIC - `related`: Generally associated
# MAGIC - `overlaps`: Shares content/context
# MAGIC - `depends_on`: One requires the other
# MAGIC - `contributes_to`: Feeds into
# MAGIC - `impacts`: Changes in one affect the other

# COMMAND ----------

# Sphere-to-Sphere relationships
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['related_spheres']} (
    sphere_id           STRING NOT NULL,
    related_sphere_id   STRING NOT NULL,
    relationship_type   STRING,           -- related | overlaps | depends_on
    notes               STRING,
    created_by          BIGINT,           -- FK to users.user_id
    created_at          TIMESTAMP,
    
    CONSTRAINT related_spheres_pk PRIMARY KEY (sphere_id, related_sphere_id)
)
USING DELTA
COMMENT 'Sphere-to-sphere relationships'
""")
print(f"✓ {TABLES['related_spheres']}")

# COMMAND ----------

# Scope-to-Scope relationships (can be cross-sphere)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['related_scopes']} (
    scope_id            STRING NOT NULL,
    related_scope_id    STRING NOT NULL,
    relationship_type   STRING,           -- related | overlaps | depends_on | blocks
    notes               STRING,
    created_by          BIGINT,           -- FK to users.user_id
    created_at          TIMESTAMP,
    
    CONSTRAINT related_scopes_pk PRIMARY KEY (scope_id, related_scope_id)
)
USING DELTA
COMMENT 'Scope-to-scope relationships (including cross-sphere)'
""")
print(f"✓ {TABLES['related_scopes']}")

# COMMAND ----------

# Scope-to-Sphere relationships (secondary sphere associations)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLES['scope_sphere_relations']} (
    scope_id            STRING NOT NULL,
    sphere_id           STRING NOT NULL,  -- Related sphere (NOT the primary sphere)
    relationship_type   STRING,           -- related | contributes_to | impacts
    notes               STRING,
    created_by          BIGINT,           -- FK to users.user_id
    created_at          TIMESTAMP,
    
    CONSTRAINT scope_sphere_relations_pk PRIMARY KEY (scope_id, sphere_id)
)
USING DELTA
COMMENT 'Scope-to-sphere secondary associations'
""")
print(f"✓ {TABLES['scope_sphere_relations']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Helper Views
# MAGIC 
# MAGIC Convenient views for common queries.

# COMMAND ----------

# View: User's accessible spheres with details
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.view_bronze_user_spheres AS
SELECT 
    sm.user_id,
    sm.role,
    s.sphere_id,
    s.name,
    s.description,
    s.color,
    s.icon,
    s.ai_priority_weight,
    s.gmail_label_name
FROM {TABLES['sphere_members']} sm
JOIN {TABLES['spheres']} s ON sm.sphere_id = s.sphere_id
WHERE s.is_archived IS NOT TRUE
""")
print(f"✓ {CATALOG}.{SCHEMA}.view_bronze_user_spheres")

# COMMAND ----------

# View: User's accessible scopes with sphere info
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.view_bronze_user_scopes AS
SELECT 
    scm.user_id,
    scm.role,
    sc.scope_id,
    sc.name as scope_name,
    sc.full_name,
    sc.description,
    sc.color,
    sc.icon,
    sc.ai_priority_weight,
    sc.gmail_label_name,
    sp.sphere_id,
    sp.name as sphere_name,
    sp.color as sphere_color
FROM {TABLES['scope_members']} scm
JOIN {TABLES['scopes']} sc ON scm.scope_id = sc.scope_id
JOIN {TABLES['spheres']} sp ON sc.sphere_id = sp.sphere_id
WHERE sc.is_archived IS NOT TRUE
""")
print(f"✓ {CATALOG}.{SCHEMA}.view_bronze_user_scopes")

# COMMAND ----------

# View: All spheres a scope is associated with (primary + related)
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.view_bronze_scope_all_spheres AS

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
JOIN {TABLES['scope_sphere_relations']} ssr ON sc.scope_id = ssr.scope_id
JOIN {TABLES['spheres']} sp ON ssr.sphere_id = sp.sphere_id
""")
print(f"✓ {CATALOG}.{SCHEMA}.view_bronze_scope_all_spheres")

# COMMAND ----------

# View: Related spheres
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.view_bronze_related_spheres AS
SELECT 
    s1.sphere_id,
    s1.name as sphere_name,
    s2.sphere_id as related_sphere_id,
    s2.name as related_sphere_name,
    rs.relationship_type,
    rs.notes
FROM {TABLES['related_spheres']} rs
JOIN {TABLES['spheres']} s1 ON rs.sphere_id = s1.sphere_id
JOIN {TABLES['spheres']} s2 ON rs.related_sphere_id = s2.sphere_id
""")
print(f"✓ {CATALOG}.{SCHEMA}.view_bronze_related_spheres")

# COMMAND ----------

# View: Related scopes
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.view_bronze_related_scopes AS
SELECT 
    sc1.scope_id,
    sc1.name as scope_name,
    sp1.name as sphere_name,
    sc2.scope_id as related_scope_id,
    sc2.name as related_scope_name,
    sp2.name as related_sphere_name,
    rs.relationship_type,
    rs.notes
FROM {TABLES['related_scopes']} rs
JOIN {TABLES['scopes']} sc1 ON rs.scope_id = sc1.scope_id
JOIN {TABLES['spheres']} sp1 ON sc1.sphere_id = sp1.sphere_id
JOIN {TABLES['scopes']} sc2 ON rs.related_scope_id = sc2.scope_id
JOIN {TABLES['spheres']} sp2 ON sc2.sphere_id = sp2.sphere_id
""")
print(f"✓ {CATALOG}.{SCHEMA}.view_bronze_related_scopes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary
# MAGIC 
# MAGIC Tables and views created:

# COMMAND ----------

print("=" * 60)
print("SPHERES & SCOPES INITIALIZATION COMPLETE")
print("=" * 60)
print("\nTables:")
for name, table in TABLES.items():
    print(f"  ✓ {table}")

print("\nViews:")
for view in ['view_bronze_user_spheres', 'view_bronze_user_scopes', 'view_bronze_scope_all_spheres', 'view_bronze_related_spheres', 'view_bronze_related_scopes']:
    print(f"  ✓ {CATALOG}.{SCHEMA}.{view}")

print("\n→ Next: Run defaults.py to populate with your default data")
