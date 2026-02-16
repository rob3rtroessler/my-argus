# Databricks notebook source
# MAGIC %md
# MAGIC # Spheres & Scopes - Default Data
# MAGIC 
# MAGIC Populates spheres and scopes tables with Robert's default configuration.
# MAGIC 
# MAGIC **Run this after:**
# MAGIC 1. `users/init.py` + `users/defaults.py` (creates users)
# MAGIC 2. `spheres/init.py` (creates tables)
# MAGIC 
# MAGIC **Safe to re-run:** Uses MERGE to upsert data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

from datetime import datetime, timezone

# Accept catalog from parent notebook or default to "dev"
dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "spheres"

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

# Get user IDs
ROBERT_ID = spark.sql(f"SELECT user_id FROM {CATALOG}.users.bronze_users WHERE username = 'robert'").collect()[0]['user_id']
print(f"👤 Robert (id: {ROBERT_ID})")

# Try to get Sherry's ID for sharing (may not exist yet)
sherry_rows = spark.sql(f"SELECT user_id FROM {CATALOG}.users.bronze_users WHERE username = 'sherry'").collect()
SHERRY_ID = sherry_rows[0]['user_id'] if sherry_rows else None
if SHERRY_ID:
    print(f"👤 Sherry (id: {SHERRY_ID})")
else:
    print("⚠️  Sherry not found - shared scopes will only be created for Robert")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Robert's Spheres
# MAGIC 
# MAGIC | Sphere | Description |
# MAGIC |--------|-------------|
# MAGIC | Harvard | Academic teaching and mentoring |
# MAGIC | Leverett House | Residential tutor duties |
# MAGIC | CodaMetrix | Day job - healthcare AI |
# MAGIC | House | Home and renovations |
# MAGIC | Family | Family relationships and events |
# MAGIC | Body & Health | Physical wellbeing |

# COMMAND ----------

SPHERES = [
    {
        'sphere_id': 'sph_harvard',
        'name': 'Harvard',
        'description': 'Academic teaching and mentoring responsibilities',
        'color': '#A51C30',  # Harvard Crimson
        'icon': 'bi-mortarboard',  # Bootstrap Icons
        'ai_priority_weight': 0.9,
        'gmail_label_name': 'Harvard',
    },
    {
        'sphere_id': 'sph_leverett',
        'name': 'Leverett House',
        'description': 'Residential tutor duties at Leverett House',
        'color': '#DC2626',  # Red
        'icon': 'bi-house-door',  # Bootstrap Icons
        'ai_priority_weight': 0.85,
        'gmail_label_name': 'Leverett House',
    },
    {
        'sphere_id': 'sph_codametrix',
        'name': 'CodaMetrix',
        'description': 'Healthcare AI company - day job',
        'color': '#0EA5E9',  # Sky blue
        'icon': 'bi-building',  # Bootstrap Icons
        'ai_priority_weight': 1.0,
        'gmail_label_name': 'CodaMetrix',
    },
    {
        'sphere_id': 'sph_house',
        'name': 'House',
        'description': 'Home management and renovations',
        'color': '#F59E0B',  # Amber
        'icon': 'bi-house',  # Bootstrap Icons
        'ai_priority_weight': 0.7,
        'gmail_label_name': 'House',
    },
    {
        'sphere_id': 'sph_family',
        'name': 'Family',
        'description': 'Family relationships and events',
        'color': '#EC4899',  # Pink
        'icon': 'bi-people',  # Bootstrap Icons
        'ai_priority_weight': 0.95,
        'gmail_label_name': 'Family',
    },
    {
        'sphere_id': 'sph_health',
        'name': 'Body & Health',
        'description': 'Physical wellbeing, fitness, and medical',
        'color': '#10B981',  # Green
        'icon': 'bi-heart-pulse',  # Bootstrap Icons
        'ai_priority_weight': 0.8,
        'gmail_label_name': 'Body & Health',
    },
]

# Insert spheres
for sphere in SPHERES:
    spark.sql(f"""
        MERGE INTO {TABLES['spheres']} AS target
        USING (SELECT 
            '{sphere['sphere_id']}' as sphere_id,
            '{sphere['name']}' as name,
            '{sphere['description']}' as description,
            '{sphere['color']}' as color,
            '{sphere['icon']}' as icon,
            NULL as ai_principles,
            NULL as ai_voice,
            {sphere['ai_priority_weight']} as ai_priority_weight,
            '{sphere['gmail_label_name']}' as gmail_label_name,
            {ROBERT_ID} as created_by,
            false as is_archived,
            current_timestamp() as created_at
        ) AS source
        ON target.sphere_id = source.sphere_id
        WHEN MATCHED THEN UPDATE SET
            name = source.name,
            description = source.description,
            color = source.color,
            icon = source.icon,
            ai_priority_weight = source.ai_priority_weight,
            gmail_label_name = source.gmail_label_name,
            updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (sphere_id, name, description, color, icon, ai_principles, ai_voice, ai_priority_weight, gmail_label_name, created_by, is_archived, created_at)
        VALUES (source.sphere_id, source.name, source.description, source.color, source.icon, source.ai_principles, source.ai_voice, source.ai_priority_weight, source.gmail_label_name, source.created_by, source.is_archived, source.created_at)
    """)
    print(f"  ✓ {sphere['name']}")

print(f"✓ {len(SPHERES)} spheres upserted")

# COMMAND ----------

# Grant Robert ownership of all spheres
for sphere in SPHERES:
    spark.sql(f"""
        MERGE INTO {TABLES['sphere_members']} AS target
        USING (SELECT 
            {ROBERT_ID} as user_id,
            '{sphere['sphere_id']}' as sphere_id,
            'owner' as role,
            current_timestamp() as created_at
        ) AS source
        ON target.user_id = source.user_id AND target.sphere_id = source.sphere_id
        WHEN NOT MATCHED THEN INSERT (user_id, sphere_id, role, created_at)
        VALUES (source.user_id, source.sphere_id, source.role, source.created_at)
    """)

print(f"✓ Robert granted ownership of all spheres")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Robert's Scopes
# MAGIC 
# MAGIC | Sphere | Scopes |
# MAGIC |--------|--------|
# MAGIC | Harvard | Teaching, Mentoring, Misc. |
# MAGIC | Leverett House | Tutor Hiring, Student Initiated Funding, Study Breaks*, Mentoring, Misc. |
# MAGIC | CodaMetrix | Misc. |
# MAGIC | House | Moving, Top-Floor Renovation, Kitchen Renovation, Misc. |
# MAGIC | Family | Wedding in Germany*, Wedding in China*, Parents |
# MAGIC | Body & Health | Nutrition, Workouts, Knee, Back |
# MAGIC 
# MAGIC *shared with Sherry

# COMMAND ----------

SCOPES = [
    # Harvard scopes
    {'scope_id': 'scp_harvard_teaching', 'sphere_id': 'sph_harvard', 'name': 'Teaching', 'full_name': 'Harvard/Teaching', 'color': '#A51C30', 'icon': 'academic-cap'},
    {'scope_id': 'scp_harvard_mentoring', 'sphere_id': 'sph_harvard', 'name': 'Mentoring', 'full_name': 'Harvard/Mentoring', 'color': '#B91C1C', 'icon': 'user-group'},
    {'scope_id': 'scp_harvard_misc', 'sphere_id': 'sph_harvard', 'name': 'Misc.', 'full_name': 'Harvard/Misc.', 'color': '#991B1B', 'icon': 'folder'},
    
    # Leverett House scopes
    {'scope_id': 'scp_leverett_hiring', 'sphere_id': 'sph_leverett', 'name': 'Tutor Hiring', 'full_name': 'Leverett House/Tutor Hiring', 'color': '#DC2626', 'icon': 'user-plus'},
    {'scope_id': 'scp_leverett_sif', 'sphere_id': 'sph_leverett', 'name': 'Student Initiated Funding', 'full_name': 'Leverett House/Student Initiated Funding', 'color': '#EF4444', 'icon': 'currency-dollar'},
    {'scope_id': 'scp_leverett_studybreaks', 'sphere_id': 'sph_leverett', 'name': 'Study Breaks', 'full_name': 'Leverett House/Study Breaks', 'color': '#F87171', 'icon': 'cake', 'shared_with_sherry': True},
    {'scope_id': 'scp_leverett_mentoring', 'sphere_id': 'sph_leverett', 'name': 'Mentoring', 'full_name': 'Leverett House/Mentoring', 'color': '#FCA5A5', 'icon': 'chat-bubble-left-right'},
    {'scope_id': 'scp_leverett_misc', 'sphere_id': 'sph_leverett', 'name': 'Misc.', 'full_name': 'Leverett House/Misc.', 'color': '#FECACA', 'icon': 'folder'},
    
    # CodaMetrix scopes
    {'scope_id': 'scp_codametrix_misc', 'sphere_id': 'sph_codametrix', 'name': 'Misc.', 'full_name': 'CodaMetrix/Misc.', 'color': '#0EA5E9', 'icon': 'folder'},
    
    # House scopes
    {'scope_id': 'scp_house_moving', 'sphere_id': 'sph_house', 'name': 'Moving', 'full_name': 'House/Moving', 'color': '#F59E0B', 'icon': 'truck'},
    {'scope_id': 'scp_house_topfloor', 'sphere_id': 'sph_house', 'name': 'Top-Floor Renovation', 'full_name': 'House/Top-Floor Renovation', 'color': '#FBBF24', 'icon': 'wrench-screwdriver'},
    {'scope_id': 'scp_house_kitchen', 'sphere_id': 'sph_house', 'name': 'Kitchen Renovation', 'full_name': 'House/Kitchen Renovation', 'color': '#FCD34D', 'icon': 'fire'},
    {'scope_id': 'scp_house_misc', 'sphere_id': 'sph_house', 'name': 'Misc.', 'full_name': 'House/Misc.', 'color': '#FDE68A', 'icon': 'folder'},
    
    # Family scopes
    {'scope_id': 'scp_family_wedding_de', 'sphere_id': 'sph_family', 'name': 'Wedding in Germany', 'full_name': 'Family/Wedding in Germany', 'color': '#EC4899', 'icon': 'heart', 'shared_with_sherry': True},
    {'scope_id': 'scp_family_wedding_cn', 'sphere_id': 'sph_family', 'name': 'Wedding in China', 'full_name': 'Family/Wedding in China', 'color': '#F472B6', 'icon': 'heart', 'shared_with_sherry': True},
    {'scope_id': 'scp_family_parents', 'sphere_id': 'sph_family', 'name': 'Parents', 'full_name': 'Family/Parents', 'color': '#F9A8D4', 'icon': 'users'},
    
    # Body & Health scopes
    {'scope_id': 'scp_health_nutrition', 'sphere_id': 'sph_health', 'name': 'Nutrition', 'full_name': 'Body & Health/Nutrition', 'color': '#10B981', 'icon': 'cake'},
    {'scope_id': 'scp_health_workouts', 'sphere_id': 'sph_health', 'name': 'Workouts', 'full_name': 'Body & Health/Workouts', 'color': '#34D399', 'icon': 'fire'},
    {'scope_id': 'scp_health_knee', 'sphere_id': 'sph_health', 'name': 'Knee', 'full_name': 'Body & Health/Knee', 'color': '#6EE7B7', 'icon': 'clipboard-document-list'},
    {'scope_id': 'scp_health_back', 'sphere_id': 'sph_health', 'name': 'Back', 'full_name': 'Body & Health/Back', 'color': '#A7F3D0', 'icon': 'clipboard-document-list'},
]

# Insert scopes
for scope in SCOPES:
    gmail_label = scope['full_name'].replace(' ', '-')  # e.g., "Leverett-House/Study-Breaks"
    spark.sql(f"""
        MERGE INTO {TABLES['scopes']} AS target
        USING (SELECT 
            '{scope['scope_id']}' as scope_id,
            '{scope['sphere_id']}' as sphere_id,
            '{scope['name']}' as name,
            '{scope['full_name']}' as full_name,
            NULL as description,
            '{scope['color']}' as color,
            '{scope['icon']}' as icon,
            NULL as ai_principles,
            NULL as ai_voice,
            0.5 as ai_priority_weight,
            '{gmail_label}' as gmail_label_name,
            {ROBERT_ID} as created_by,
            false as is_archived,
            current_timestamp() as created_at
        ) AS source
        ON target.scope_id = source.scope_id
        WHEN MATCHED THEN UPDATE SET
            sphere_id = source.sphere_id,
            name = source.name,
            full_name = source.full_name,
            color = source.color,
            icon = source.icon,
            gmail_label_name = source.gmail_label_name,
            updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (scope_id, sphere_id, name, full_name, description, color, icon, ai_principles, ai_voice, ai_priority_weight, gmail_label_name, created_by, is_archived, created_at)
        VALUES (source.scope_id, source.sphere_id, source.name, source.full_name, source.description, source.color, source.icon, source.ai_principles, source.ai_voice, source.ai_priority_weight, source.gmail_label_name, source.created_by, source.is_archived, source.created_at)
    """)
    print(f"  ✓ {scope['full_name']}")

print(f"✓ {len(SCOPES)} scopes upserted")

# COMMAND ----------

# Grant Robert ownership of all scopes
for scope in SCOPES:
    spark.sql(f"""
        MERGE INTO {TABLES['scope_members']} AS target
        USING (SELECT 
            {ROBERT_ID} as user_id,
            '{scope['scope_id']}' as scope_id,
            'owner' as role,
            current_timestamp() as created_at
        ) AS source
        ON target.user_id = source.user_id AND target.scope_id = source.scope_id
        WHEN NOT MATCHED THEN INSERT (user_id, scope_id, role, created_at)
        VALUES (source.user_id, source.scope_id, source.role, source.created_at)
    """)

print(f"✓ Robert granted ownership of all scopes")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Share Scopes with Sherry
# MAGIC 
# MAGIC The following scopes are shared with Sherry as a collaborator:
# MAGIC - Leverett House/Study Breaks
# MAGIC - Family/Wedding in Germany
# MAGIC - Family/Wedding in China

# COMMAND ----------

if SHERRY_ID:
    SHARED_SCOPES = [s for s in SCOPES if s.get('shared_with_sherry')]
    
    for scope in SHARED_SCOPES:
        spark.sql(f"""
            MERGE INTO {TABLES['scope_members']} AS target
            USING (SELECT 
                {SHERRY_ID} as user_id,
                '{scope['scope_id']}' as scope_id,
                'collaborator' as role,
                {ROBERT_ID} as invited_by,
                current_timestamp() as created_at
            ) AS source
            ON target.user_id = source.user_id AND target.scope_id = source.scope_id
            WHEN NOT MATCHED THEN INSERT (user_id, scope_id, role, invited_by, created_at)
            VALUES (source.user_id, source.scope_id, source.role, source.invited_by, source.created_at)
        """)
        print(f"  ✓ Shared {scope['full_name']} with Sherry")
    
    print(f"✓ {len(SHARED_SCOPES)} scopes shared with Sherry")
else:
    print("⚠️  Skipping Sherry sharing (user not found)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

print("=" * 60)
print("DEFAULT DATA LOADED")
print("=" * 60)

print(f"\n📊 Spheres:")
display(spark.sql(f"SELECT sphere_id, name, color, ai_priority_weight FROM {TABLES['spheres']} ORDER BY ai_priority_weight DESC"))

# COMMAND ----------

print(f"📊 Scopes:")
display(spark.sql(f"""
    SELECT sc.scope_id, sc.full_name, sc.color, sp.name as sphere
    FROM {TABLES['scopes']} sc
    JOIN {TABLES['spheres']} sp ON sc.sphere_id = sp.sphere_id
    ORDER BY sp.name, sc.name
"""))

# COMMAND ----------

print("👥 Scope Members:")
display(spark.sql(f"""
    SELECT 
        u.username,
        sc.full_name as scope,
        sm.role
    FROM {TABLES['scope_members']} sm
    JOIN {CATALOG}.users.bronze_users u ON sm.user_id = u.user_id
    JOIN {TABLES['scopes']} sc ON sm.scope_id = sc.scope_id
    ORDER BY sc.full_name, u.username
"""))
