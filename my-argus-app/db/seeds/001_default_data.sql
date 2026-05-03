-- Seed 001: Default Data
-- Robert's complete sphere/scope structure
-- 
-- Run with: psql -U argus -d argus -f 001_default_data.sql
-- Or via: python db/scripts/init_db.py

-- ============================================================================
-- DEFAULT USER
-- ============================================================================

INSERT INTO users (username, primary_email, display_name, timezone, preferences)
VALUES (
    'robert',
    'robert@example.com',
    'Robert',
    'America/New_York',
    '{"theme": "dark", "defaultView": "tasks"}'::jsonb
)
ON CONFLICT (username) DO NOTHING;

-- ============================================================================
-- SPHERES
-- ============================================================================
-- Robert's life spheres with AI configuration

INSERT INTO spheres (sphere_id, name, description, color, icon, ai_priority_weight, gmail_label_name, created_by)
VALUES 
    -- Harvard - Academic teaching and mentoring
    ('sph_harvard', 'Harvard', 'Academic teaching and mentoring responsibilities', '#A51C30', 'bi-mortarboard', 0.9, 'Harvard', 1),
    
    -- Leverett House - Residential tutor duties
    ('sph_leverett', 'Leverett House', 'Residential tutor duties at Leverett House', '#DC2626', 'bi-house-door', 0.85, 'Leverett House', 1),
    
    -- CodaMetrix - Day job (highest priority)
    ('sph_codametrix', 'CodaMetrix', 'Healthcare AI company - day job', '#0EA5E9', 'bi-building', 1.0, 'CodaMetrix', 1),
    
    -- House - Home management
    ('sph_house', 'House', 'Home management and renovations', '#F59E0B', 'bi-house', 0.7, 'House', 1),
    
    -- Family - Relationships and events (high priority)
    ('sph_family', 'Family', 'Family relationships and events', '#EC4899', 'bi-people', 0.95, 'Family', 1),
    
    -- Body & Health - Physical wellbeing
    ('sph_health', 'Body & Health', 'Physical wellbeing, fitness, and medical', '#10B981', 'bi-heart-pulse', 0.8, 'Body & Health', 1)
ON CONFLICT (sphere_id) DO UPDATE SET
    name = EXCLUDED.name,
    description = EXCLUDED.description,
    color = EXCLUDED.color,
    icon = EXCLUDED.icon,
    ai_priority_weight = EXCLUDED.ai_priority_weight,
    gmail_label_name = EXCLUDED.gmail_label_name,
    updated_at = CURRENT_TIMESTAMP;

-- Add user as owner of all spheres
INSERT INTO sphere_members (user_id, sphere_id, role)
VALUES 
    (1, 'sph_harvard', 'owner'),
    (1, 'sph_leverett', 'owner'),
    (1, 'sph_codametrix', 'owner'),
    (1, 'sph_house', 'owner'),
    (1, 'sph_family', 'owner'),
    (1, 'sph_health', 'owner')
ON CONFLICT (user_id, sphere_id) DO NOTHING;

-- ============================================================================
-- SCOPES
-- ============================================================================

INSERT INTO scopes (scope_id, sphere_id, name, full_name, description, color, icon, ai_priority_weight, gmail_label_name, created_by)
VALUES 
    -- ================================
    -- HARVARD SCOPES
    -- ================================
    ('scp_harvard_teaching', 'sph_harvard', 'Teaching', 'Harvard/Teaching', 
     'Course instruction and curriculum development', '#A51C30', 'academic-cap', 0.9, 'Harvard/Teaching', 1),
    
    ('scp_harvard_mentoring', 'sph_harvard', 'Mentoring', 'Harvard/Mentoring', 
     'Student advising and research supervision', '#B91C1C', 'user-group', 0.85, 'Harvard/Mentoring', 1),
    
    ('scp_harvard_misc', 'sph_harvard', 'Misc.', 'Harvard/Misc.', 
     'Other Harvard-related activities', '#991B1B', 'folder', 0.5, 'Harvard/Misc', 1),

    -- ================================
    -- LEVERETT HOUSE SCOPES
    -- ================================
    ('scp_leverett_hiring', 'sph_leverett', 'Tutor Hiring', 'Leverett House/Tutor Hiring', 
     'Hiring committee work for residential tutors', '#DC2626', 'user-plus', 0.8, 'Leverett-House/Tutor-Hiring', 1),
    
    ('scp_leverett_sif', 'sph_leverett', 'Student Initiated Funding', 'Leverett House/Student Initiated Funding', 
     'Student funding proposals and grants', '#EF4444', 'currency-dollar', 0.75, 'Leverett-House/SIF', 1),
    
    ('scp_leverett_studybreaks', 'sph_leverett', 'Study Breaks', 'Leverett House/Study Breaks', 
     'Planning and hosting study breaks for residents', '#F87171', 'cake', 0.6, 'Leverett-House/Study-Breaks', 1),
    
    ('scp_leverett_mentoring', 'sph_leverett', 'Mentoring', 'Leverett House/Mentoring', 
     'Student mentoring and advising', '#FCA5A5', 'chat-bubble-left-right', 0.85, 'Leverett-House/Mentoring', 1),
    
    ('scp_leverett_misc', 'sph_leverett', 'Misc.', 'Leverett House/Misc.', 
     'Other Leverett House activities', '#FECACA', 'folder', 0.5, 'Leverett-House/Misc', 1),

    -- ================================
    -- CODAMETRIX SCOPES
    -- ================================
    ('scp_codametrix_argus', 'sph_codametrix', 'Argus', 'CodaMetrix/Argus', 
     'Argus analytics and reporting platform development', '#38BDF8', 'chart-bar', 0.95, 'CodaMetrix/Argus', 1),
    
    ('scp_codametrix_misc', 'sph_codametrix', 'Misc.', 'CodaMetrix/Misc.', 
     'Other CodaMetrix work', '#0EA5E9', 'folder', 0.5, 'CodaMetrix/Misc', 1),

    -- ================================
    -- HOUSE SCOPES
    -- ================================
    ('scp_house_moving', 'sph_house', 'Moving', 'House/Moving', 
     'Move planning and logistics', '#F59E0B', 'truck', 0.8, 'House/Moving', 1),
    
    ('scp_house_topfloor', 'sph_house', 'Top-Floor Renovation', 'House/Top-Floor Renovation', 
     'Third floor renovation project', '#FBBF24', 'wrench-screwdriver', 0.75, 'House/Top-Floor', 1),
    
    ('scp_house_kitchen', 'sph_house', 'Kitchen Renovation', 'House/Kitchen Renovation', 
     'Kitchen renovation project', '#FCD34D', 'fire', 0.7, 'House/Kitchen', 1),
    
    ('scp_house_misc', 'sph_house', 'Misc.', 'House/Misc.', 
     'General home maintenance and other', '#FDE68A', 'folder', 0.5, 'House/Misc', 1),

    -- ================================
    -- FAMILY SCOPES
    -- ================================
    ('scp_family_wedding_de', 'sph_family', 'Wedding in Germany', 'Family/Wedding in Germany', 
     'German wedding planning and logistics', '#EC4899', 'heart', 0.95, 'Family/Wedding-Germany', 1),
    
    ('scp_family_wedding_cn', 'sph_family', 'Wedding in China', 'Family/Wedding in China', 
     'Chinese wedding planning and logistics', '#F472B6', 'heart', 0.95, 'Family/Wedding-China', 1),
    
    ('scp_family_parents', 'sph_family', 'Parents', 'Family/Parents', 
     'Parent-related matters and care', '#F9A8D4', 'users', 0.9, 'Family/Parents', 1),

    -- ================================
    -- BODY & HEALTH SCOPES
    -- ================================
    ('scp_health_nutrition', 'sph_health', 'Nutrition', 'Body & Health/Nutrition', 
     'Diet, meal planning, and nutrition tracking', '#10B981', 'cake', 0.7, 'Health/Nutrition', 1),
    
    ('scp_health_workouts', 'sph_health', 'Workouts', 'Body & Health/Workouts', 
     'Exercise routines and fitness training', '#34D399', 'fire', 0.75, 'Health/Workouts', 1),
    
    ('scp_health_knee', 'sph_health', 'Knee', 'Body & Health/Knee', 
     'Knee injury recovery and PT', '#6EE7B7', 'clipboard-document-list', 0.8, 'Health/Knee', 1),
    
    ('scp_health_back', 'sph_health', 'Back', 'Body & Health/Back', 
     'Back pain management and treatment', '#A7F3D0', 'clipboard-document-list', 0.8, 'Health/Back', 1)

ON CONFLICT (scope_id) DO UPDATE SET
    sphere_id = EXCLUDED.sphere_id,
    name = EXCLUDED.name,
    full_name = EXCLUDED.full_name,
    description = EXCLUDED.description,
    color = EXCLUDED.color,
    icon = EXCLUDED.icon,
    ai_priority_weight = EXCLUDED.ai_priority_weight,
    gmail_label_name = EXCLUDED.gmail_label_name,
    updated_at = CURRENT_TIMESTAMP;

-- Add user as owner of all scopes
INSERT INTO scope_members (user_id, scope_id, role)
SELECT 1, scope_id, 'owner' FROM scopes
ON CONFLICT (user_id, scope_id) DO NOTHING;

-- ============================================================================
-- SAMPLE TASKS (for testing)
-- ============================================================================

INSERT INTO tasks (user_id, title, description, status, priority, energy_level, scope_id, sphere_id, due_date)
VALUES 
    -- CodaMetrix tasks
    (1, 'Review Argus migration plan', 'Go through GCP migration steps and validate approach', 
     'pending', 'high', 'high_focus', 'scp_codametrix_argus', 'sph_codametrix', CURRENT_DATE + 1),
    
    (1, 'Set up Cloud SQL', 'Configure PostgreSQL on GCP with proper security', 
     'pending', 'high', 'high_focus', 'scp_codametrix_argus', 'sph_codametrix', CURRENT_DATE + 2),
    
    -- Leverett task
    (1, 'Review tutor applications', 'Go through spring hiring applications', 
     'pending', 'medium', 'medium', 'scp_leverett_hiring', 'sph_leverett', CURRENT_DATE + 5),
    
    -- Health task
    (1, 'PT appointment', 'Knee physical therapy session', 
     'pending', 'medium', 'low_energy', 'scp_health_knee', 'sph_health', CURRENT_DATE + 3),
    
    -- Family task
    (1, 'Call parents', 'Weekly catch-up call', 
     'pending', 'high', 'low_energy', 'scp_family_parents', 'sph_family', CURRENT_DATE)
ON CONFLICT DO NOTHING;

-- ============================================================================
-- VERIFICATION
-- ============================================================================

SELECT 
    'Seed complete!' as status,
    (SELECT COUNT(*) FROM spheres) as spheres,
    (SELECT COUNT(*) FROM scopes) as scopes,
    (SELECT COUNT(*) FROM tasks) as tasks;
