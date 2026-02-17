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

# Helper for creating reasoning history entries
# Each entry is a snapshot of the task state at that point in time
def make_history_entry(
    input_type,          # 'manual' or 'argus'
    change_type,         # 'init' or 'update'
    reasoning,           # explanation text
    days_ago=0,
    # Task field snapshots (all optional - include what was set/changed)
    title=None,
    description=None,
    status=None,
    priority=None,
    energy_level=None,
    due_date=None,
    scheduled_start=None,
    scheduled_end=None,
    estimated_minutes=None,
):
    entry = {
        'timestamp': (datetime.now(timezone.utc) - timedelta(days=days_ago)).isoformat(),
        'input_type': input_type,      # 'manual' or 'argus'
        'change_type': change_type,    # 'init' or 'update'
        'reasoning': reasoning,
    }
    # Add field snapshots if provided
    if title is not None: entry['title'] = title
    if description is not None: entry['description'] = description
    if status is not None: entry['status'] = status
    if priority is not None: entry['priority'] = priority
    if energy_level is not None: entry['energy_level'] = energy_level
    if due_date is not None: entry['due_date'] = due_date
    if scheduled_start is not None: entry['scheduled_start'] = scheduled_start
    if scheduled_end is not None: entry['scheduled_end'] = scheduled_end
    if estimated_minutes is not None: entry['estimated_minutes'] = estimated_minutes
    return entry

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
        # AI optimized - scheduled for morning high-focus time
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{today}T09:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Created from PR notification', days_ago=2,
                title='Review PR #234', description='Code review for auth refactor',
                status='pending', priority='high', energy_level='high_focus',
                due_date=str(today), estimated_minutes=30),
            make_history_entry('argus', 'update', 'Scheduled for 9 AM - high-focus task during peak morning energy. Due today, prioritizing.', days_ago=1,
                scheduled_start=f"{today}T09:00:00"),
        ]),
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
        # Manual draft - not yet optimized
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Need to document new auth endpoints', days_ago=3,
                title='Write API documentation', description='Document new endpoints for Q1 release',
                status='pending', priority='medium', energy_level='medium',
                due_date=str(tomorrow), estimated_minutes=90),
        ]),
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
        # Manual override - user moved from AI suggestion
        'optimization_status': 'manual_override',
        'scheduled_start': f"{day_after}T14:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Product review prep', days_ago=5,
                title='Prepare presentation slides', description='For product review meeting',
                status='pending', priority='high', energy_level='high_focus',
                due_date=str(day_after), estimated_minutes=60),
            make_history_entry('argus', 'update', 'Scheduled for morning focus block - high priority presentation prep.', days_ago=2,
                scheduled_start=f"{day_after}T09:00:00"),
            make_history_entry('manual', 'update', 'Moved to afternoon - have a conflicting meeting in the morning.', days_ago=1,
                scheduled_start=f"{day_after}T14:00:00"),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{next_week - timedelta(days=2)}T15:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Time to start planning spring events', days_ago=7,
                title='Plan next study break event', description='Theme ideas: game night, movie screening, or cooking class',
                status='pending', priority='medium', energy_level='medium',
                due_date=str(next_week), estimated_minutes=60),
            make_history_entry('argus', 'update', 'Afternoon slot - medium energy task, good for post-lunch creativity. Scheduled 2 days before due date to allow review time.', days_ago=3,
                scheduled_start=f"{next_week - timedelta(days=2)}T15:00:00"),
        ]),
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
        # AI acknowledged override
        'optimization_status': 'ai_acknowledged',
        'scheduled_start': f"{tomorrow}T10:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Applications deadline passed, time to review', days_ago=4,
                title='Review tutor applications', description='Screen applications for spring semester',
                status='pending', priority='high', energy_level='high_focus',
                due_date=str(next_week), estimated_minutes=90),
            make_history_entry('argus', 'update', 'Scheduled day before deadline for final review.', days_ago=3,
                scheduled_start=f"{next_week - timedelta(days=1)}T09:00:00"),
            make_history_entry('manual', 'update', 'Want to do this sooner to have time for follow-up interviews.', days_ago=2,
                scheduled_start=f"{tomorrow}T10:00:00"),
            make_history_entry('argus', 'update', 'Acknowledged earlier scheduling. Updated calendar constraints to account for this preference for earlier hiring reviews.', days_ago=1),
        ]),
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
        'optimization_status': 'ai_optimized',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Annual SIF submission', days_ago=14,
                title='Submit SIF budget proposal', description='Annual funding request for student programs',
                status='pending', priority='high', energy_level='high_focus',
                due_date=str(today - timedelta(days=3)), estimated_minutes=120),
            make_history_entry('argus', 'update', 'High-focus morning slot, day before deadline.', days_ago=7,
                scheduled_start=f"{today - timedelta(days=4)}T09:00:00"),
            make_history_entry('manual', 'update', 'Submitted on time!', days_ago=3,
                status='completed'),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'CS50 guest lecture prep', days_ago=10,
                title='Prepare lecture slides for next week', description='Topic: Introduction to Machine Learning',
                status='pending', priority='high', energy_level='high_focus',
                due_date=str(next_week), estimated_minutes=120),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{tomorrow}T14:30:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Sarah wants to discuss her thesis direction', days_ago=5,
                title='Office hours - meet with student', description='Discuss research project proposal',
                status='pending', priority='medium', energy_level='medium',
                due_date=str(tomorrow), estimated_minutes=45),
            make_history_entry('argus', 'update', 'Scheduled during your usual office hours slot. Medium energy - good for collaborative discussion.', days_ago=2,
                scheduled_start=f"{tomorrow}T14:30:00"),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{today}T12:30:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Need cabinet quotes before finalizing kitchen plan', days_ago=3,
                title='Call contractor for kitchen cabinets', description='Get quote for cabinets',
                status='pending', priority='high', energy_level='low_energy',
                due_date=str(today), estimated_minutes=20),
            make_history_entry('argus', 'update', 'Low-energy phone call - perfect for lunch break. Short duration, easy to fit between focus blocks.', days_ago=1,
                scheduled_start=f"{today}T12:30:00"),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Part of kitchen renovation project', days_ago=7,
                title='Get quotes for kitchen countertops', description='Contact 3 contractors for estimates',
                status='pending', priority='medium', energy_level='low_energy',
                due_date=str(next_week), estimated_minutes=60),
            make_history_entry('manual', 'update', 'Started reaching out to contractors', days_ago=2,
                status='in_progress'),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Need to book movers well in advance', days_ago=14,
                title='Schedule moving company', description='Book for March 15th',
                status='pending', priority='high', energy_level='low_energy',
                due_date=str(next_month), estimated_minutes=30),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{today + timedelta(days=2)}T09:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Need to finalize seating before printing place cards', days_ago=10,
                title='Finalize guest seating chart', description='Assign tables for all confirmed guests, consider family dynamics',
                status='pending', priority='high', energy_level='high_focus',
                due_date=str(today + timedelta(days=3)), estimated_minutes=90),
            make_history_entry('argus', 'update', 'High-focus task requiring concentration. Scheduled morning slot day before due date.', days_ago=3,
                scheduled_start=f"{today + timedelta(days=2)}T09:00:00"),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Some guests still havent responded', days_ago=5,
                title='Send final RSVP reminder', description='Email pending RSVPs - deadline is Friday',
                status='pending', priority='high', energy_level='low_energy',
                due_date=str(tomorrow), estimated_minutes=30),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{today + timedelta(days=3)}T13:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Family arriving at MUC airport', days_ago=8,
                title='Book airport transfer in Munich', description='Mercedes van for people + luggage from MUC to hotel',
                status='pending', priority='medium', energy_level='low_energy',
                due_date=str(today + timedelta(days=5)), estimated_minutes=20),
            make_history_entry('argus', 'update', 'Low-energy booking task - scheduled for post-lunch dip. Quick task, no rush.', days_ago=2,
                scheduled_start=f"{today + timedelta(days=3)}T13:00:00"),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Critical to confirm timing', days_ago=4,
                title='Confirm florist delivery time', description='Call florist - flowers need to arrive by 11am on wedding day',
                status='pending', priority='medium', energy_level='low_energy',
                due_date=str(day_after), estimated_minutes=15),
        ]),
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
        # Manual override - very personal task
        'optimization_status': 'manual_override',
        'scheduled_start': f"{next_week - timedelta(days=3)}T20:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Want these to be heartfelt and personal', days_ago=30,
                title='Write wedding vows', description='Personal vows for the ceremony - aim for 2-3 minutes',
                status='pending', priority='high', energy_level='high_focus',
                due_date=str(next_week), estimated_minutes=120),
            make_history_entry('argus', 'update', 'High-focus deep work - scheduled quiet morning slot.', days_ago=5,
                scheduled_start=f"{next_week - timedelta(days=2)}T09:00:00"),
            make_history_entry('manual', 'update', 'Prefer to write in the evening when I feel more reflective and creative.', days_ago=3,
                scheduled_start=f"{next_week - timedelta(days=3)}T20:00:00"),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Jeweler called - rings are ready', days_ago=2,
                title='Pick up wedding rings', description='Rings ready at jeweler - bring ID',
                status='pending', priority='high', energy_level='low_energy',
                due_date=str(today + timedelta(days=4)), estimated_minutes=30),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{today}T11:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Final payment due', days_ago=7,
                title='Pay final venue balance', description='Wire payment to venue - deadline today!',
                status='pending', priority='urgent', energy_level='low_energy',
                due_date=str(today), estimated_minutes=15),
            make_history_entry('argus', 'update', 'URGENT - Due today! Scheduled for late morning. Low energy, quick task.', days_ago=1,
                scheduled_start=f"{today}T11:00:00"),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Want to make sure we get all the family photos', days_ago=14,
                title='Coordinate photographer shot list', description='Share must-have family groupings with photographer',
                status='pending', priority='medium', energy_level='medium',
                due_date=str(today + timedelta(days=6)), estimated_minutes=45),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Nice touch for out-of-town guests', days_ago=21,
                title='Arrange welcome bags for guests', description='Local treats, water, itinerary card - for hotel rooms',
                status='pending', priority='low', energy_level='low_energy',
                due_date=str(today + timedelta(days=10)), estimated_minutes=60),
        ]),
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
        'optimization_status': 'ai_optimized',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'String quartet needs final list', days_ago=10,
                title='Finalize ceremony music', description='Send song selections to string quartet',
                status='pending', priority='medium', energy_level='medium',
                due_date=str(today + timedelta(days=3)), estimated_minutes=30),
            make_history_entry('argus', 'update', 'Creative task - scheduled afternoon when musical creativity peaks.', days_ago=5,
                scheduled_start=f"{today - timedelta(days=2)}T16:00:00"),
            make_history_entry('manual', 'update', 'Sent list! Going with Pachelbel for processional.', days_ago=2,
                status='completed'),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Prices going up - need to book ASAP', days_ago=7,
                title='Book flights to Germany', description='Wedding is coming up - book soon for better prices',
                status='pending', priority='high', energy_level='medium',
                due_date=str(next_month), estimated_minutes=45),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{tomorrow}T18:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Weekly family call', days_ago=1,
                title='Call parents', description='Weekly check-in',
                status='pending', priority='medium', energy_level='low_energy',
                due_date=str(tomorrow), estimated_minutes=30),
            make_history_entry('argus', 'update', 'Evening slot for personal call. Time zone friendly for parents.', days_ago=0,
                scheduled_start=f"{tomorrow}T18:00:00"),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{today}T07:30:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'PT prescribed daily exercises', days_ago=30,
                title='Do physio exercises', description='Knee rehab routine',
                status='pending', priority='high', energy_level='medium',
                due_date=str(today), estimated_minutes=30),
            make_history_entry('argus', 'update', 'Morning routine slot - exercises best done early. Recurring task pattern detected.', days_ago=1,
                scheduled_start=f"{today}T07:30:00"),
        ]),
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
        'optimization_status': 'manual_init',
        'scheduled_start': f"{day_after}T10:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Bi-weekly PT session', days_ago=7,
                title='Physical therapy appointment', description='Knee rehab session with Dr. Smith',
                status='pending', priority='medium', energy_level='low_energy',
                due_date=str(day_after), estimated_minutes=60),
            make_history_entry('manual', 'update', 'Appointment time confirmed by clinic', days_ago=5,
                scheduled_start=f"{day_after}T10:00:00"),
        ]),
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
        'optimization_status': 'manual_init',
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Want to try the new yoga studio', days_ago=3,
                title='Book yoga class', description='Sign up for Saturday morning session',
                status='pending', priority='low', energy_level='low_energy',
                due_date=str(tomorrow), estimated_minutes=5),
        ]),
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
        'optimization_status': 'ai_optimized',
        'scheduled_start': f"{today + timedelta(days=2)}T17:00:00",
        'reasoning_history': json.dumps([
            make_history_entry('manual', 'init', 'Weekly meal prep routine', days_ago=5,
                title='Meal prep for the week', description='Focus on high-protein meals',
                status='pending', priority='medium', energy_level='medium',
                due_date=str(today + timedelta(days=3)), estimated_minutes=90),
            make_history_entry('argus', 'update', 'Early evening - good time for cooking. Medium energy, creative task.', days_ago=2,
                scheduled_start=f"{today + timedelta(days=2)}T17:00:00"),
        ]),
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
    
    # New AI optimization fields
    opt_status = f"'{task['optimization_status']}'" if task.get('optimization_status') else "'manual_init'"
    reasoning_hist = f"'{task['reasoning_history'].replace(chr(39), chr(39)+chr(39))}'" if task.get('reasoning_history') else "NULL"
    sched_start = f"'{task['scheduled_start']}'" if task.get('scheduled_start') else "NULL"
    # Set last_ai_optimization_at if task was AI optimized
    last_ai_opt = "current_timestamp()" if task.get('optimization_status') in ['ai_optimized', 'ai_acknowledged'] else "NULL"
    
    spark.sql(f"""
        INSERT INTO {TABLES['tasks']} 
        (user_id, title, description, status, priority, energy_level, estimated_minutes, sphere_id, scope_id, due_date, scheduled_start, tags, source, optimization_status, reasoning_history, last_ai_optimization_at, created_at, completed_at)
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
            {sched_start},
            {tags},
            'manual',
            {opt_status},
            {reasoning_hist},
            {last_ai_opt},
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
