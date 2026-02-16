# Databricks notebook source
# MAGIC %md
# MAGIC # Tasks - Default Data
# MAGIC 
# MAGIC Populates tasks table with sample tasks for Robert.
# MAGIC 
# MAGIC **Run this after:**
# MAGIC 1. `users/init.py` + `users/defaults.py`
# MAGIC 2. `spheres/init.py` + `spheres/defaults.py`
# MAGIC 3. `tasks/init.py`
# MAGIC 
# MAGIC **Safe to re-run:** Uses MERGE to upsert data.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

import json
from datetime import datetime, timezone, timedelta

dbutils.widgets.text("catalog", "dev", "Catalog (dev/prod)")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = "tasks"

TABLES = {
    'tasks': f"{CATALOG}.{SCHEMA}.bronze_tasks",
}

print(f"📦 Catalog: {CATALOG}")
print(f"📁 Schema: {SCHEMA}")

# Get Robert's user_id
ROBERT_ID = spark.sql(f"SELECT user_id FROM {CATALOG}.users.bronze_users WHERE username = 'robert'").collect()[0]['user_id']
print(f"👤 Robert (id: {ROBERT_ID})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample Tasks
# MAGIC 
# MAGIC A mix of tasks across different spheres and statuses.

# COMMAND ----------

# Helper for dates
today = datetime.now(timezone.utc).date()
tomorrow = today + timedelta(days=1)
day_after = today + timedelta(days=2)
next_week = today + timedelta(days=7)
next_month = today + timedelta(days=30)

TASKS = [
    # ===================
    # CodaMetrix tasks
    # ===================
    {
        'title': 'Review PR #234',
        'description': 'Code review for auth refactor',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'high_focus',
        'sphere_id': 'sph_codametrix',
        'scope_id': 'scp_codametrix_misc',
        'due_date': str(today),
        'estimated_minutes': 30,
        'tags': json.dumps(['code-review', 'engineering']),
    },
    {
        'title': 'Write API documentation',
        'description': 'Document new endpoints for Q1 release',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'medium',
        'sphere_id': 'sph_codametrix',
        'scope_id': 'scp_codametrix_misc',
        'due_date': str(tomorrow),
        'estimated_minutes': 90,
        'tags': json.dumps(['documentation', 'api']),
    },
    {
        'title': 'Prepare presentation slides',
        'description': 'For product review meeting',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'high_focus',
        'sphere_id': 'sph_codametrix',
        'scope_id': 'scp_codametrix_misc',
        'due_date': str(day_after),
        'estimated_minutes': 60,
        'tags': json.dumps(['presentation', 'meeting']),
    },
    
    # ===================
    # Leverett House tasks
    # ===================
    {
        'title': 'Plan next study break event',
        'description': 'Theme ideas: game night, movie screening, or cooking class',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'medium',
        'sphere_id': 'sph_leverett',
        'scope_id': 'scp_leverett_studybreaks',
        'due_date': str(next_week),
        'estimated_minutes': 60,
        'tags': json.dumps(['event', 'planning']),
    },
    {
        'title': 'Review tutor applications',
        'description': 'Screen applications for spring semester',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'high_focus',
        'sphere_id': 'sph_leverett',
        'scope_id': 'scp_leverett_hiring',
        'due_date': str(next_week),
        'estimated_minutes': 90,
        'tags': json.dumps(['hiring', 'review']),
    },
    {
        'title': 'Submit SIF budget proposal',
        'description': 'Annual funding request for student programs',
        'status': 'completed',
        'priority': 'high',
        'energy_level': 'high_focus',
        'sphere_id': 'sph_leverett',
        'scope_id': 'scp_leverett_sif',
        'due_date': str(today - timedelta(days=3)),
        'estimated_minutes': 120,
        'tags': json.dumps(['budget', 'funding']),
    },
    
    # ===================
    # Harvard tasks
    # ===================
    {
        'title': 'Prepare lecture slides for next week',
        'description': 'Topic: Introduction to Machine Learning',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'high_focus',
        'sphere_id': 'sph_harvard',
        'scope_id': 'scp_harvard_teaching',
        'due_date': str(next_week),
        'estimated_minutes': 120,
        'tags': json.dumps(['teaching', 'preparation']),
    },
    {
        'title': 'Office hours - meet with student',
        'description': 'Discuss research project proposal',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'medium',
        'sphere_id': 'sph_harvard',
        'scope_id': 'scp_harvard_mentoring',
        'due_date': str(tomorrow),
        'estimated_minutes': 45,
        'tags': json.dumps(['mentoring', 'meeting']),
    },
    
    # ===================
    # House tasks
    # ===================
    {
        'title': 'Call contractor for kitchen cabinets',
        'description': 'Get quote for cabinets',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_house',
        'scope_id': 'scp_house_kitchen',
        'due_date': str(today),
        'estimated_minutes': 20,
        'tags': json.dumps(['renovation', 'contractor']),
    },
    {
        'title': 'Get quotes for kitchen countertops',
        'description': 'Contact 3 contractors for estimates',
        'status': 'in_progress',
        'priority': 'medium',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_house',
        'scope_id': 'scp_house_kitchen',
        'due_date': str(next_week),
        'estimated_minutes': 60,
        'tags': json.dumps(['renovation', 'contractor']),
    },
    {
        'title': 'Schedule moving company',
        'description': 'Book for March 15th',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_house',
        'scope_id': 'scp_house_moving',
        'due_date': str(next_month),
        'estimated_minutes': 30,
        'tags': json.dumps(['moving', 'logistics']),
    },
    
    # ===================
    # Family - Wedding Germany tasks (from frontend)
    # ===================
    {
        'title': 'Finalize guest seating chart',
        'description': 'Assign tables for all confirmed guests, consider family dynamics',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'high_focus',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(today + timedelta(days=3)),
        'estimated_minutes': 90,
        'tags': json.dumps(['wedding', 'planning']),
    },
    {
        'title': 'Send final RSVP reminder',
        'description': 'Email pending RSVPs - deadline is Friday',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(tomorrow),
        'estimated_minutes': 30,
        'tags': json.dumps(['wedding', 'communication']),
    },
    {
        'title': 'Book airport transfer in Munich',
        'description': 'Mercedes van for people + luggage from MUC to hotel',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(today + timedelta(days=5)),
        'estimated_minutes': 20,
        'tags': json.dumps(['wedding', 'travel']),
    },
    {
        'title': 'Confirm florist delivery time',
        'description': 'Call florist - flowers need to arrive by 11am on wedding day',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(day_after),
        'estimated_minutes': 15,
        'tags': json.dumps(['wedding', 'vendor']),
    },
    {
        'title': 'Write wedding vows',
        'description': 'Personal vows for the ceremony - aim for 2-3 minutes',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'high_focus',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(next_week),
        'estimated_minutes': 120,
        'tags': json.dumps(['wedding', 'personal']),
    },
    {
        'title': 'Pick up wedding rings',
        'description': 'Rings ready at jeweler - bring ID',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(today + timedelta(days=4)),
        'estimated_minutes': 30,
        'tags': json.dumps(['wedding', 'errand']),
    },
    {
        'title': 'Pay final venue balance',
        'description': 'Wire payment to venue - deadline today!',
        'status': 'pending',
        'priority': 'urgent',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(today),
        'estimated_minutes': 15,
        'tags': json.dumps(['wedding', 'payment']),
    },
    {
        'title': 'Coordinate photographer shot list',
        'description': 'Share must-have family groupings with photographer',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'medium',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(today + timedelta(days=6)),
        'estimated_minutes': 45,
        'tags': json.dumps(['wedding', 'photography']),
    },
    {
        'title': 'Arrange welcome bags for guests',
        'description': 'Local treats, water, itinerary card - for hotel rooms',
        'status': 'pending',
        'priority': 'low',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(today + timedelta(days=10)),
        'estimated_minutes': 60,
        'tags': json.dumps(['wedding', 'hospitality']),
    },
    {
        'title': 'Finalize ceremony music',
        'description': 'Send song selections to string quartet',
        'status': 'completed',
        'priority': 'medium',
        'energy_level': 'medium',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(today + timedelta(days=3)),
        'estimated_minutes': 30,
        'tags': json.dumps(['wedding', 'music']),
    },
    {
        'title': 'Book flights to Germany',
        'description': 'Wedding is coming up - book soon for better prices',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'medium',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_wedding_de',
        'due_date': str(next_month),
        'estimated_minutes': 45,
        'tags': json.dumps(['travel', 'wedding']),
    },
    
    # ===================
    # Family - Parents tasks
    # ===================
    {
        'title': 'Call parents',
        'description': 'Weekly check-in',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_family',
        'scope_id': 'scp_family_parents',
        'due_date': str(tomorrow),
        'estimated_minutes': 30,
        'tags': json.dumps(['family', 'call']),
    },
    
    # ===================
    # Body & Health tasks
    # ===================
    {
        'title': 'Do physio exercises',
        'description': 'Knee rehab routine',
        'status': 'pending',
        'priority': 'high',
        'energy_level': 'medium',
        'sphere_id': 'sph_health',
        'scope_id': 'scp_health_knee',
        'due_date': str(today),
        'estimated_minutes': 30,
        'tags': json.dumps(['physio', 'exercise']),
    },
    {
        'title': 'Physical therapy appointment',
        'description': 'Knee rehab session with Dr. Smith',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_health',
        'scope_id': 'scp_health_knee',
        'due_date': str(day_after),
        'estimated_minutes': 60,
        'tags': json.dumps(['health', 'appointment']),
    },
    {
        'title': 'Book yoga class',
        'description': 'Sign up for Saturday morning session',
        'status': 'pending',
        'priority': 'low',
        'energy_level': 'low_energy',
        'sphere_id': 'sph_health',
        'scope_id': 'scp_health_workouts',
        'due_date': str(tomorrow),
        'estimated_minutes': 5,
        'tags': json.dumps(['fitness', 'booking']),
    },
    {
        'title': 'Meal prep for the week',
        'description': 'Focus on high-protein meals',
        'status': 'pending',
        'priority': 'medium',
        'energy_level': 'medium',
        'sphere_id': 'sph_health',
        'scope_id': 'scp_health_nutrition',
        'due_date': str(today + timedelta(days=3)),
        'estimated_minutes': 90,
        'tags': json.dumps(['nutrition', 'cooking']),
    },
]

# COMMAND ----------

# Insert tasks
for i, task in enumerate(TASKS):
    # Handle NULL values and escape quotes
    title = task['title'].replace("'", "''")
    desc = f"'{task['description'].replace(chr(39), chr(39)+chr(39))}'" if task.get('description') else "NULL"
    scope = f"'{task['scope_id']}'" if task.get('scope_id') else "NULL"
    due = f"'{task['due_date']}'" if task.get('due_date') else "NULL"
    tags = f"'{task['tags']}'" if task.get('tags') else "NULL"
    est = task.get('estimated_minutes', 'NULL')
    energy = f"'{task['energy_level']}'" if task.get('energy_level') else "NULL"
    completed_at = "current_timestamp()" if task['status'] == 'completed' else "NULL"
    
    spark.sql(f"""
        INSERT INTO {TABLES['tasks']} 
        (user_id, title, description, status, priority, energy_level, estimated_minutes, sphere_id, scope_id, due_date, tags, source, created_at, completed_at)
        VALUES (
            {ROBERT_ID},
            '{title}',
            {desc},
            '{task['status']}',
            '{task['priority']}',
            {energy},
            {est},
            '{task['sphere_id']}',
            {scope},
            {due},
            {tags},
            'manual',
            current_timestamp(),
            {completed_at}
        )
    """)
    print(f"  ✓ {task['title'][:50]}")

print(f"\n✓ {len(TASKS)} tasks inserted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

print("=" * 60)
print("SAMPLE TASKS LOADED")
print("=" * 60)

# COMMAND ----------

print("\n📊 Tasks by status:")
display(spark.sql(f"""
    SELECT status, COUNT(*) as count
    FROM {TABLES['tasks']}
    GROUP BY status
    ORDER BY 
        CASE status 
            WHEN 'urgent' THEN 1 
            WHEN 'in_progress' THEN 2 
            WHEN 'pending' THEN 3 
            WHEN 'completed' THEN 4 
            ELSE 5 
        END
"""))

# COMMAND ----------

print("\n📊 Tasks by sphere:")
display(spark.sql(f"""
    SELECT 
        s.name as sphere,
        COUNT(*) as task_count
    FROM {TABLES['tasks']} t
    JOIN {CATALOG}.spheres.bronze_spheres s ON t.sphere_id = s.sphere_id
    GROUP BY s.name
    ORDER BY task_count DESC
"""))

# COMMAND ----------

print("\n📋 All tasks:")
display(spark.sql(f"""
    SELECT 
        t.task_id,
        t.title,
        t.status,
        t.priority,
        s.name as sphere,
        sc.name as scope,
        t.due_date
    FROM {TABLES['tasks']} t
    LEFT JOIN {CATALOG}.spheres.bronze_spheres s ON t.sphere_id = s.sphere_id
    LEFT JOIN {CATALOG}.spheres.bronze_scopes sc ON t.scope_id = sc.scope_id
    ORDER BY 
        CASE t.priority 
            WHEN 'urgent' THEN 1 
            WHEN 'high' THEN 2 
            WHEN 'medium' THEN 3 
            WHEN 'low' THEN 4 
            ELSE 5 
        END,
        t.due_date
"""))
